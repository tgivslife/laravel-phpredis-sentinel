<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use ErrorException;
use Illuminate\Support\Str;
use Psr\Log\LoggerInterface;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisSentinelConnector;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Throwable;

/**
 * The failover retry budget, and the one definition of what "the master moved" looks like.
 *
 * {@see PhpRedisSentinelConnector} runs opening a connection through it and {@see PhpRedisSentinelConnection} every command.
 * Opening needs it too: php-fpm rebuilds every connection per request, so a request that arrives during an election
 * fails while connecting and never reaches the command loop.
 *
 * `attempts` caps the re-runs and `deadlineMs` the wall clock. The deadline is the bound that matters, since one
 * attempt against a dead master can cost a connect timeout, a read timeout, phpredis' own retries and a sweep of every sentinel.
 * It is one instant ({@see RecoveryDeadline}), moved later only by an operation's expected wait ({@see self::run()}).
 *
 * Once it has passed, no package-controlled work starts: no attempt, rediscovery, sentinel probe or client setup stage.
 * Socket waits are cut to what is left, except in blocking operations: a subscription has no deadline
 * ({@see self::forBlockingOperations()}), and a blocking pop's deadline moves by its wait: only its headroom is cut.
 * It cannot cut a wait already under way, or work inside phpredis (DNS, TCP and TLS setup, its own reconnects and backoff),
 * so a recovery can end after the deadline; by how much has not been measured, and no maximum is promised.
 *
 * @internal
 */
class SentinelRetryPolicy
{
    /**
     * Message fragments that mean "the master is gone: rediscover and retry", matched case-insensitively on a
     * RedisException or an ErrorException.
     *
     * Includes every fragment Laravel's PhpRedisConnection::command() recovers from, since the connection bypasses
     * that loop, except the RedisCluster-only `Error processing response from Redis node` and `Can't communicate with
     * any node in the cluster`.
     *
     * `instance state changed` is the `UNBLOCKED` error a demoted master gives its blocked clients.
     * `actively refused` and `did not properly respond` are how Windows words a refused and an unanswered connect.
     * On Linux the C library words them: an unanswered connect is `connection timed out` on glibc (Debian) and
     * `operation timed out` on musl (Alpine), an unreachable host `no route to host` and `host is unreachable`.
     * `handshake timed out` is PHP's, for a server that accepts a TLS connection and then hangs. One that closes it
     * reads `Failed to enable crypto`, left out: it names no cause, and a refused TLS setup reads the same.
     * `bytes failed with errno=` is PHP's too, for a send that failed, whatever the cause: `Resource temporarily
     * unavailable` from a server that hangs and stops reading. A server does not run a command it got half of.
     * `:bad length` is OpenSSL's, for a send on a TLS socket where a longer one was cut off, which PHP did not report.
     *
     * `NOREPLICAS` is left out on purpose: after a failover the new master refuses writes with it until a replica has
     * synced, which can outlast any budget, so retrying would only add the deadline to every write. One from a master
     * that has been replaced is retried, as a {@see MasterMovedException}: the connection asks the sentinels.
     *
     * @var list<string>
     */
    protected const array RETRYABLE_ERROR_FRAGMENTS = [
        ':bad length',
        'actively refused',
        "can't write against a read only replica",
        'broken pipe',
        'bytes failed with errno=',
        'connection closed',
        'connection lost',
        'connection refused',
        'connection reset',
        'connection timed out',
        'did not properly respond',
        'error while reading',
        'failed while reconnecting',
        'getaddrinfo',
        'handshake timed out',
        'host is unreachable',
        'instance state changed',
        'is loading the dataset in memory',
        'masterdown',
        'name or service not known',
        'no route to host',
        'operation timed out',
        'php_network_getaddresses',
        'read error on connection',
        'readonly',
        'socket',
        'went away',
    ];

    /**
     * @param  LoggerInterface  $logger  Receives a warning for every retry.
     * @param  int  $attempts  Retries after the initial failure (`retry_attempts`).
     * @param  int  $delayMs  Wait between attempts in milliseconds (`retry_delay`).
     * @param  int  $deadlineMs  Total wall clock for one recovery (`retry_deadline`); 0 disables the bound.
     * @param  bool  $blocking  Whether the operation blocks indefinitely by design; see forBlockingOperations().
     * @param  MonotonicClock  $clock  Measures the budget and waits out the delay.
     */
    public function __construct(
        protected readonly LoggerInterface $logger,
        protected readonly int $attempts = 3,
        protected readonly int $delayMs = 500,
        protected readonly int $deadlineMs = 5000,
        protected readonly bool $blocking = false,
        protected readonly MonotonicClock $clock = new SystemClock,
    ) {}

    /**
     * Build the policy from a `database.redis.*` connection configuration.
     *
     * @param  array<string, mixed>  $config  The connection configuration, discovery keys included.
     *
     * @throws SentinelConfigurationException When a retry setting is not a whole number of 0 or more.
     */
    public static function fromConfig(array $config, LoggerInterface $logger, MonotonicClock $clock = new SystemClock): self
    {
        return new self(
            $logger,
            ConnectionSettings::wholeNumber($config, 'retry_attempts', 3),
            ConnectionSettings::wholeNumber($config, 'retry_delay', 500, 'milliseconds'),
            ConnectionSettings::wholeNumber($config, 'retry_deadline', 5000, 'milliseconds'),
            clock: $clock,
        );
    }

    /**
     * A copy for operations that block by design, (p)subscribe so far, keeping the logger and the clock.
     *
     * The budget bounds one recovery, but a subscriber's run() lasts as long as the process. So the copy enforces no
     * deadline, which a long healthy subscription would otherwise have spent before its first failover, and resets
     * the attempt count after an attempt long enough to have been working, or a subscriber would survive only
     * `attempts` failovers in its lifetime.
     */
    public function forBlockingOperations(): self
    {
        return new self($this->logger, $this->attempts, $this->delayMs, $this->deadlineMs, blocking: true, clock: $this->clock);
    }

    /**
     * Run an operation, re-running it while its failure looks like a failover, unless it says that the operation may
     * have run and must not be sent again: see {@see MayHaveRunException}.
     *
     * Both callables get the recovery deadline (null when unbounded) to clamp their socket waits to; a rediscovery
     * that spends it ends the loop. An operation that waits by design (a blocking pop) passes its expected wait:
     * each attempt's deadline moves later by it, and what an attempt spent, up to that wait, is not recovery time.
     *
     * A rediscovery that fails is reported in the next attempt's warning, or in the give-up message, rather than on a
     * line of its own: one warning per retry.
     *
     * @template TResult
     *
     * @param  callable(?RecoveryDeadline): TResult  $operation  The client operation.
     * @param  callable(?RecoveryDeadline): ?string  $onRetry  Runs between attempts; forced rediscovery lives here.
     *                                                         Returns why the rediscovery failed, or null.
     * @param  string  $context  Names the caller in the log lines and the give-up message.
     * @param  int<0, max>  $expectedWaitMs  How long each attempt is expected to wait, in milliseconds.
     * @param  (callable(): string)|null  $outcome  Says, for the warning, whether the attempt that failed may have run.
     * @return TResult The first successful result.
     *
     * @throws SentinelFailoverException When the attempt budget or the deadline is spent, or at a MayHaveRunException.
     * @throws Throwable Anything that is not failover-class, propagated untouched.
     */
    public function run(
        callable $operation,
        callable $onRetry,
        string $context,
        int $expectedWaitMs = 0,
        ?callable $outcome = null,
    ): mixed {
        $attempts = 0;
        $startedAt = $this->clock->now();
        $deadline = $this->deadlineFrom($startedAt);
        $rediscoveryFailure = null;

        while (true) {
            $attemptStartedAt = $this->clock->now();

            try {
                // The attempt may wait its whole expected wait, so it gets that much more for its own socket waits.
                return $operation($deadline?->extendedBy($expectedWaitMs));
            } catch (Throwable $exception) {
                if (! $this->isRetryable($exception)) {
                    throw $exception;
                }
            }

            // Only the time the attempt actually took, up to its expected wait, is kept off the recovery.
            $deadline = $deadline?->extendedBy(max(0, min($expectedWaitMs, $this->elapsedMs($attemptStartedAt))));

            if ($this->attemptDidWork($attemptStartedAt)) {
                $attempts = 0;
                $startedAt = $this->clock->now();
                $rediscoveryFailure = null;
            }

            if ($this->mustGiveUp($exception, $attempts, $deadline)) {
                throw $this->exhausted($context, $attempts, $startedAt, $exception, $rediscoveryFailure);
            }

            $attempts++;

            $this->logger->warning(sprintf(
                'Redis sentinel %s: retryable failure (attempt %d/%d, %dms elapsed)%s, rediscovering master: %s%s',
                $context,
                $attempts,
                $this->attempts,
                $this->elapsedMs($startedAt),
                $outcome === null ? '' : ", {$outcome()}",
                $exception->getMessage(),
                static::rediscoveryClause($rediscoveryFailure),
            ));

            $rediscoveryFailure = $this->rediscover($onRetry, $deadline, $rediscoveryFailure);

            if ($deadline?->spent()) {
                throw $this->exhausted($context, $attempts, $startedAt, $exception, $rediscoveryFailure);
            }
        }
    }

    /**
     * Whether the failure signals master loss or demotion rather than an application error.
     */
    public function isRetryable(Throwable $exception): bool
    {
        // A budget that is already spent cannot be spent again; guards against nesting two policies.
        if ($exception instanceof SentinelFailoverException) {
            return false;
        }

        if ($exception instanceof MasterMovedException) {
            return true;
        }

        if ($exception instanceof SentinelDiscoveryException) {
            return $exception->anySentinelAnswered;
        }

        // phpredis on Linux reports a failed mid-write send as a notice, which Laravel turns into an ErrorException.
        if (! $exception instanceof RedisException && ! $exception instanceof ErrorException) {
            return false;
        }

        return Str::contains($exception->getMessage(), static::RETRYABLE_ERROR_FRAGMENTS, ignoreCase: true);
    }

    /**
     * The deadline for a run starting at the given instant; null when there is no bound or the operation blocks.
     */
    protected function deadlineFrom(int $startedAtNs): ?RecoveryDeadline
    {
        return ! $this->blocking && $this->deadlineMs > 0
            ? RecoveryDeadline::after($this->clock, $startedAtNs, $this->deadlineMs)
            : null;
    }

    /**
     * Whether a failover-class failure is raised rather than retried: the operation must not be sent again, retries
     * are disabled, or the budget is spent.
     */
    protected function mustGiveUp(Throwable $exception, int $attempts, ?RecoveryDeadline $deadline): bool
    {
        return $exception instanceof MayHaveRunException
            || PhpRedisSentinel::retriesDisabled()
            || $attempts >= $this->attempts
            || $this->deadlineWouldPass($deadline);
    }

    /**
     * Wait out the delay, then rediscover the master; returns why that failed, or null.
     *
     * A sleep only promises a minimum: one that ran past the deadline starts no rediscovery, and the last failure
     * stands.
     *
     * @param  callable(?RecoveryDeadline): ?string  $onRetry
     */
    protected function rediscover(callable $onRetry, ?RecoveryDeadline $deadline, ?string $lastFailure): ?string
    {
        if ($this->delayMs > 0) {
            $this->clock->sleep($this->delayMs);
        }

        return $deadline?->spent() ? $lastFailure : $onRetry($deadline);
    }

    protected function exhausted(string $context, int $attempts, int $startedAt, Throwable $exception, ?string $rediscoveryFailure): SentinelFailoverException
    {
        return new SentinelFailoverException(sprintf(
            'Redis sentinel %s gave up after %d %s and %dms: %s%s',
            $context,
            $attempts,
            $attempts === 1 ? 'retry' : 'retries',
            $this->elapsedMs($startedAt),
            $exception->getMessage(),
            static::rediscoveryClause($rediscoveryFailure),
        ), 0, $exception);
    }

    /**
     * The suffix naming the last rediscovery's failure, after the attempt's own error so the message keeps its prefix;
     * empty on the first attempt and after a rediscovery that succeeded.
     */
    protected static function rediscoveryClause(?string $failure): string
    {
        return $failure === null ? '' : "; last rediscovery failed: {$failure}";
    }

    /**
     * Whether another attempt, counting the delay before it, would outlive the deadline.
     * Never without one: blocking operations, whose elapsed time is healthy subscription time, and a budget with no wall-clock bound.
     */
    protected function deadlineWouldPass(?RecoveryDeadline $deadline): bool
    {
        return $deadline !== null && $this->delayMs >= $deadline->remainingMs();
    }

    /**
     * Whether a failed blocking attempt had been working rather than failing to start: it outlived the whole
     * recovery budget (at least 1 s), so it cannot have been recovery. A misjudgement costs one retry at most.
     *
     * Ordinary commands never qualify: one that runs this long and then fails is what the deadline exists to stop.
     */
    protected function attemptDidWork(int $attemptStartedAt): bool
    {
        return $this->blocking && $this->elapsedMs($attemptStartedAt) >= max($this->deadlineMs, 1000);
    }

    protected function elapsedMs(int $startedAt): int
    {
        return intdiv($this->clock->now() - $startedAt, 1_000_000);
    }
}
