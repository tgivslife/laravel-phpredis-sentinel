<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use ErrorException;
use Illuminate\Support\Str;
use Psr\Log\LoggerInterface;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Throwable;

/**
 * The failover retry budget, and the one definition of what "the master moved" looks like.
 *
 * Opening a connection runs through it, and every command. Once the deadline has passed, the package starts nothing
 * new, but a wait already under way is not cut short.
 *
 * @internal
 */
class SentinelRetryPolicy
{
    /**
     * Message fragments that mean "the master is gone: rediscover and retry", matched case-insensitively on a
     * RedisException or an ErrorException.
     *
     * Where each comes from, and why NOREPLICAS is not one of them, is in docs/how-it-works.md.
     *
     * @var list<string>
     */
    protected const array RETRYABLE_ERROR_FRAGMENTS = [
        ':bad length',
        'actively refused',
        'address not available',
        "can't write against a read only replica",
        'broken pipe',
        'bytes failed with errno=',
        'cannot assign requested address',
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
        'network is unreachable',
        'network unreachable',
        'no route to host',
        'operation timed out',
        'php_network_getaddresses',
        'read error on connection',
        'readonly',
        'socket',
        'went away',
    ];

    /**
     * The codes of the error replies that mean the master is gone. Any other reply can hold a fragment by chance: a
     * NOPERM quotes the user's name, and a script words its errors as it likes.
     *
     * @var list<string>
     */
    protected const array RETRYABLE_ERROR_CODES = ['LOADING', 'MASTERDOWN', 'READONLY', 'UNBLOCKED'];

    /**
     * An error reply, which begins with its code in capitals. phpredis words a reconnect that failed at its AUTH or
     * SELECT like one.
     */
    protected const string ERROR_REPLY = '/^(?!(?:AUTH|SELECT) failed )([A-Z][A-Z0-9_]+) /';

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
     * A copy for operations that last as long as the process, which is a subscription: it has no deadline, and counts
     * the attempts anew after one that had been working.
     */
    public function forBlockingOperations(): self
    {
        return new self($this->logger, $this->attempts, $this->delayMs, $this->deadlineMs, blocking: true, clock: $this->clock);
    }

    /**
     * Run an operation, re-running it while its failure looks like a failover.
     *
     * Both callables get the deadline to clamp their socket waits to. An operation that waits by design, a blocking
     * pop, passes its expected wait, which does not count as recovery time.
     *
     * @template TResult
     *
     * @param  callable(?RecoveryDeadline): TResult  $operation  The client operation.
     * @param  callable(?RecoveryDeadline): ?string  $onRetry  Runs between attempts; forced rediscovery lives here.
     *                                                         Returns why the rediscovery failed, or null.
     * @param  string  $context  Names the caller in the log lines and the give-up message.
     * @param  int<0, max>  $expectedWaitMs  How long each attempt is expected to wait, in milliseconds.
     * @param  (callable(): string)|null  $outcome  Says, for the warning, whether the attempt that failed may have run.
     * @param  (callable(): ?string)|null  $unclear  Says, for the final error, that an attempt may have run; null if
     *                                               none did.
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
        ?callable $unclear = null,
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
                throw $this->exhausted($context, $attempts, $startedAt, $exception, $rediscoveryFailure, $unclear);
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
                throw $this->exhausted($context, $attempts, $startedAt, $exception, $rediscoveryFailure, $unclear);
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

        // Whatever their message says, which for a write refused with NOREPLICAS names no failover.
        if ($exception instanceof MasterMovedException || $exception instanceof MayHaveRunException) {
            return true;
        }

        if ($exception instanceof SentinelDiscoveryException) {
            return $exception->anySentinelAnswered;
        }

        // phpredis on Linux reports a failed mid-write send as a notice, or from PHP 8.6 on as a warning, which Laravel
        // turns into an ErrorException.
        if (! $exception instanceof RedisException && ! $exception instanceof ErrorException) {
            return false;
        }

        $message = $exception->getMessage();

        if (preg_match(static::ERROR_REPLY, $message, $reply) === 1 && ! in_array($reply[1], static::RETRYABLE_ERROR_CODES, true)) {
            return false;
        }

        return Str::contains($message, static::RETRYABLE_ERROR_FRAGMENTS, ignoreCase: true);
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

    /**
     * The error that ends the loop. Its previous is the failure itself, not the loop's own exception around it.
     *
     * @param  (callable(): ?string)|null  $unclear  As for run(). A MayHaveRunException says it itself.
     */
    protected function exhausted(
        string $context,
        int $attempts,
        int $startedAt,
        Throwable $exception,
        ?string $rediscoveryFailure,
        ?callable $unclear,
    ): SentinelFailoverException {
        $notSentAgain = $exception instanceof MayHaveRunException;
        $mayHaveRun = $notSentAgain || $unclear === null ? null : $unclear();
        $failure = $notSentAgain || $exception instanceof MasterMovedException ? $exception->getPrevious() : $exception;

        return new SentinelFailoverException(sprintf(
            'Redis sentinel %s gave up after %d %s and %dms%s: %s%s',
            $context,
            $attempts,
            $attempts === 1 ? 'retry' : 'retries',
            $this->elapsedMs($startedAt),
            $mayHaveRun === null ? '' : ", {$mayHaveRun}",
            $exception->getMessage(),
            static::rediscoveryClause($rediscoveryFailure),
        ), 0, $failure, mayHaveRun: $notSentAgain || $mayHaveRun !== null);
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
     * Whether another attempt, counting the delay before it, would outlive the deadline; never without one.
     */
    protected function deadlineWouldPass(?RecoveryDeadline $deadline): bool
    {
        return $deadline !== null && $this->delayMs >= $deadline->remainingMs();
    }

    /**
     * Whether a failed blocking attempt had been working rather than failing to start: it outlived the whole
     * recovery budget, at least 1 s, so it cannot have been recovery.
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
