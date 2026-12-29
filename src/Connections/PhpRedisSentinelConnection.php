<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Closure;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Redis\Events\CommandFailed;
use Illuminate\Support\Str;
use Psr\Log\LoggerInterface;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\Concerns\DetectsUnreadReplies;
use Tgi\LaravelPhpRedisSentinel\Connections\Concerns\ManagesSubscriptions;
use Tgi\LaravelPhpRedisSentinel\Connections\Concerns\ManagesTransactions;
use Tgi\LaravelPhpRedisSentinel\Connections\Concerns\RunsBlockingPops;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MasterMovedException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MayHaveRunException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Recovery\UnretriedException;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\ReadTimeout;
use Throwable;

/**
 * A phpredis connection that survives a Sentinel failover inside the failing command.
 *
 * What is retried and what is not, and why, is in docs/how-it-works.md.
 *
 * @internal
 */
class PhpRedisSentinelConnection extends PhpRedisConnection
{
    use DetectsUnreadReplies, ManagesSubscriptions, ManagesTransactions, RunsBlockingPops;

    /**
     * The commands that may be sent again though they may have run: Laravel's, the other reads, and those that only
     * concern the connection, which a retry makes anew.
     *
     * @var list<string>
     */
    protected const array RETRYABLE_COMMANDS = [
        ...parent::RETRYABLE_COMMANDS,
        'bitrangeintarray',
        'command',
        'digest',
        'echo',
        'eval_ro',
        'evalsha_ro',
        'expiretime',
        'fcall_ro',
        'georadius_ro',
        'georadiusbymember_ro',
        'getwithmeta',
        'hexpiretime',
        'hgetwithmeta',
        'hpexpiretime',
        'hpttl',
        'hrandfield',
        'hscan',
        'httl',
        'info',
        'lastsave',
        'lcs',
        'multi',
        'object',
        'pexpiretime',
        'pfcount',
        'pubsub',
        'role',
        'scan',
        'sdiffcard',
        'select',
        'sintercard',
        'sort_ro',
        'sscan',
        'sunioncard',
        'touch',
        'unwatch',
        'vcard',
        'vdim',
        'vemb',
        'vgetattr',
        'vinfo',
        'vismember',
        'vlinks',
        'vrandmember',
        'vrange',
        'vsim',
        'watch',
        'xread',
        'zdiff',
        'zinter',
        'zintercard',
        'zrandmember',
        'zrangebylex',
        'zrangebyscore',
        'zrevrange',
        'zrevrangebylex',
        'zrevrangebyscore',
        'zscan',
        'zunion',
    ];

    /**
     * How long the old master has for each of the two replies asked of it when its client is left, in seconds.
     */
    protected const float LEAVING_SECONDS = 0.1;

    /**
     * How the error replies begin that are retried, and that a server gives instead of running the command.
     *
     * @var list<string>
     */
    protected const array REFUSALS = ['LOADING', 'MASTERDOWN', 'NOREPLICAS', 'READONLY', 'UNBLOCKED'];

    /**
     * Whether an exhausted budget left the client dead, to be rebuilt before the next operation.
     */
    protected bool $clientIsStale = false;

    /**
     * While withoutSerializationOrCompression() runs, the phpredis options it turned off, keyed by option, with the
     * values to restore; a client that replaces the current one mid-callback gets them turned off too.
     *
     * @var array<int, mixed>|null
     */
    protected ?array $unpackedOptions = null;

    /**
     * The database the client was on when last seen connected, for a client that replaces it; null before the first
     * operation.
     */
    protected ?int $database = null;

    /**
     * A client of the new master, opened to see whether the master has moved, for the retry that follows; otherwise
     * null.
     *
     * @var Redis|null Untyped, as Laravel's `$client` property is.
     */
    protected $newMaster = null;

    /**
     * The connector, kept with its real signature: Laravel's `$connector` property is documented as a bare callable.
     *
     * @var Closure(bool=, ?RecoveryDeadline=, ?Redis=, ?int=): Redis
     */
    protected readonly Closure $rediscover;

    /**
     * The connector takes a refresh flag, `true` forcing a fresh discovery, and the deadline that clamps its waits.
     * Given the client in use, it hands that back if its node is still the master. Given a database, it opens the
     * client on that one rather than the configured one. Laravel allows no connector, and then the client given here
     * is kept.
     *
     * @param  Redis  $client  The connected phpredis client.
     * @param  (callable(bool=, ?RecoveryDeadline=, ?Redis=, ?int=): Redis)|null  $connector  Builds a client.
     * @param  array<string, mixed>  $config  The connection configuration, discovery keys already stripped.
     * @param  SentinelRetryPolicy  $retryPolicy  The failover budget shared with the connector.
     * @param  LoggerInterface  $logger  Receives the warning when a scan restarts from the start cursor.
     * @param  bool  $named  Whether its clients get a name (CLIENT SETNAME), as `name` in the configuration they are
     *                       built from says.
     * @param  (Closure(Redis, ?int): Redis)|null  $follow  Hands back the client in use, or one of the new master, on
     *                                                      the given database, if the master has moved; null to find
     *                                                      out only from a failure.
     * @param  float  $subscriptionTimeout  How long a subscription waits for a message before it checks the master, in
     *                                      seconds.
     */
    public function __construct(
        $client,
        ?callable $connector,
        array $config,
        protected readonly SentinelRetryPolicy $retryPolicy,
        protected readonly LoggerInterface $logger,
        protected readonly bool $named = false,
        protected readonly ?Closure $follow = null,
        protected readonly float $subscriptionTimeout = ConnectionSettings::DEFAULT_SUBSCRIPTION_TIMEOUT,
    ) {
        parent::__construct($client, $connector, $config);

        $this->rediscover = Closure::fromCallable($connector ?? fn () => $this->client);
    }

    /**
     * {@inheritdoc}
     *
     * Runs in the package's own loop, as Laravel's never rediscovers the master, and keeps track of a WATCH.
     *
     * @param  string  $method
     * @param  array<array-key, mixed>  $parameters
     */
    #[\Override]
    public function command($method, array $parameters = [])
    {
        $name = strtolower($method);
        $mode = in_array($name, ['exec', 'discard'], true) ? $this->client->getMode() : Redis::ATOMIC;

        return match (true) {
            $mode === Redis::MULTI => $this->endTransaction($method, $parameters),
            $mode === Redis::PIPELINE && $name === 'exec' => $this->sendPipeline($method, $parameters),
            $mode === Redis::PIPELINE => $this->dropPipeline($method, $parameters),
            $name === 'watch' => $this->startWatch($method, $parameters),
            $name === 'unwatch' => $this->endWatch($method, $parameters),
            default => $this->runWithRetries($method, $parameters),
        };
    }

    /**
     * {@inheritdoc}
     *
     * Sends the script itself, with one EVAL. Laravel's SCRIPT LOAD and EVALSHA can reach two different masters, and
     * one that was never given the script answers false, without running it.
     */
    #[\Override]
    public function evalsha($script, $numkeys, ...$arguments)
    {
        return $this->eval($script, $numkeys, ...$arguments);
    }

    /**
     * {@inheritdoc}
     *
     * @param  array<string, mixed>  $options
     */
    #[\Override]
    public function scan($cursor, $options = [])
    {
        return $this->retryScan('scan', $cursor, fn ($cursor) => parent::scan($cursor, $options));
    }

    /**
     * {@inheritdoc}
     *
     * @param  array<string, mixed>  $options
     */
    #[\Override]
    public function zscan($key, $cursor, $options = [])
    {
        return $this->retryScan('zscan', $cursor, fn ($cursor) => parent::zscan($key, $cursor, $options));
    }

    /**
     * {@inheritdoc}
     *
     * @param  array<string, mixed>  $options
     */
    #[\Override]
    public function hscan($key, $cursor, $options = [])
    {
        return $this->retryScan('hscan', $cursor, fn ($cursor) => parent::hscan($key, $cursor, $options));
    }

    /**
     * {@inheritdoc}
     *
     * @param  array<string, mixed>  $options
     */
    #[\Override]
    public function sscan($key, $cursor, $options = [])
    {
        return $this->retryScan('sscan', $cursor, fn ($cursor) => parent::sscan($key, $cursor, $options));
    }

    /**
     * {@inheritdoc}
     *
     * A client that replaces the current one in the callback gets the options turned off, and restored, too.
     */
    #[\Override]
    public function withoutSerializationOrCompression(callable $callback)
    {
        $unpacked = array_filter([
            Redis::OPT_SERIALIZER => $this->serialized() ? $this->client->getOption(Redis::OPT_SERIALIZER) : null,
            Redis::OPT_COMPRESSION => $this->compressed() ? $this->client->getOption(Redis::OPT_COMPRESSION) : null,
        ], static fn (mixed $value): bool => $value !== null);

        if ($unpacked === []) {
            return $callback();
        }

        $this->unpackedOptions = $unpacked;
        $this->unpack();

        try {
            return $callback();
        } finally {
            $this->unpackedOptions = null;

            foreach ($unpacked as $option => $value) {
                $this->client->setOption($option, $value);
            }
        }
    }

    /**
     * Whether the failure is the client's own: it lost its socket, or the failure is its last error reply.
     *
     * A send cut off midway leaves neither sign on phpredis 6.3, which reports it as a notice that names its method.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    protected static function failedOn($client, Throwable $exception): bool
    {
        return ! $client->isConnected()
            || $client->getLastError() === $exception->getMessage()
            || str_starts_with($exception->getMessage(), 'Redis::');
    }

    /**
     * Run a command through the retry loop: a blocking pop under its own timeout, or in slices without one.
     *
     * A blocking pop is sent again though it may have run: that hands nothing out twice.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function runWithRetries(string $method, array $parameters): mixed
    {
        $timeout = $this->blockingTimeout($method, $parameters);

        if ($timeout === null || $timeout[1] < 0) {
            return $this->retryOnFailure(
                fn () => $this->runCommand($method, $parameters),
                strtolower($method),
                repeatable: $this->isRetryable($method, $parameters),
            );
        }

        [$position, $wait] = $timeout;

        if ($wait > 0) {
            return $this->retryOnFailure(
                fn (?RecoveryDeadline $deadline) => $this->pop($method, $parameters, $deadline),
                strtolower($method),
                wait: $wait,
                repeatable: true,
            );
        }

        return $this->popInSlices($method, $parameters, $position);
    }

    /**
     * Run one command on the client and dispatch its event, as Laravel's Connection::command() does.
     *
     * The package's own, so that an error a listener raises can be told from the command's.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function runCommand(string $method, array $parameters): mixed
    {
        $start = microtime(true);

        try {
            $result = ClientCall::run($this->client, $method, $parameters);

            if ($result === false) {
                static::raiseIfCutOff($this->client, $method, microtime(true) - $start);
            }
        } catch (Throwable $exception) {
            // Before the event, whose listeners may run a command on this client.
            $this->giveUpIfUnanswered($this->client, $exception);

            $this->dispatchEvent(new CommandFailed($method, $this->parseParametersForEvent($parameters), $exception, $this));

            throw $exception;
        }

        $time = round((microtime(true) - $start) * 1000, 2);

        $this->dispatchEvent(new CommandExecuted($method, $this->parseParametersForEvent($parameters), $time, $this));

        return $result;
    }

    /**
     * Dispatch a command event, letting a listener's error through the retry loop, whatever its message.
     */
    protected function dispatchEvent(CommandExecuted|CommandFailed $event): void
    {
        try {
            $this->events?->dispatch($event);
        } catch (Throwable $exception) {
            throw new UnretriedException($exception);
        }
    }

    /**
     * Run the operation, rediscovering the master and retrying on failover-class errors.
     *
     * @template TResult
     *
     * @param  callable(?RecoveryDeadline): TResult  $callback  The client operation.
     * @param  string|null  $name  The operation's name: see {@see Operation}, also for `$wait` and `$repeatable`.
     * @param  SentinelRetryPolicy|null  $policy  Overrides the connection's budget, for blocking operations.
     * @param  int  $unclearAttempts  How many attempts may have run of the operation this is a part of; those made here
     *                                are added.
     * @return TResult
     *
     * @throws SentinelFailoverException When the retry budget is spent, or the operation may have run and must not be
     *                                   repeated (the last failure as previous, if any).
     * @throws Throwable When the error is not failover-class, or not retried (propagated untouched).
     */
    protected function retryOnFailure(
        callable $callback,
        ?string $name = null,
        ?SentinelRetryPolicy $policy = null,
        ?float $wait = null,
        bool $repeatable = false,
        int &$unclearAttempts = 0,
    ): mixed {
        // One that an earlier operation left may be old by now, or on another database.
        $this->newMaster = null;
        $this->reclaimHandedOut();
        $this->noteDatabase();
        $this->followMaster();

        $startedOn = $this->client;
        $database = $this->database;
        $operation = new Operation($name, $wait, $repeatable, $database);
        $operation->unclearAttempts = $unclearAttempts;

        try {
            return ($policy ?? $this->retryPolicy)->run(
                fn (?RecoveryDeadline $deadline) => $this->attempt($operation, $callback, $deadline),
                // On the database it began on, as a pipeline that has selected another is replayed whole.
                fn (?RecoveryDeadline $deadline): ?string => $this->refreshClient($deadline, $database),
                sprintf('connection [%s]', $this->getName() ?? 'unknown'),
                max(0, (int) ceil(($wait ?? 0) * 1000)),
                $name === null ? null : $operation->outcome(...),
                $operation->unclear(...),
            );
        } catch (UnretriedException $unretried) {
            throw $unretried->failure;
        } catch (SentinelFailoverException $exception) {
            // Flag for a lazy rebuild, since rebuilding now would spend time the deadline refused;
            // a client rebuilt in this operation that nothing has failed on is kept.
            $this->clientIsStale = $this->client === $startedOn || $this->client === $operation->failedOn;

            throw $exception;
        } finally {
            $unclearAttempts = $operation->unclearAttempts;
            $this->noteDatabase();
        }
    }

    /**
     * Take note of the database the client is on, which select() may have changed, also on phpredis directly.
     *
     * Not once the connection is lost: phpredis then answers false, or reconnects a closed client to answer.
     */
    protected function noteDatabase(): void
    {
        if (! $this->client->isConnected()) {
            return;
        }

        /** @var int|false $database False when a client that was reset cannot log in again. */
        $database = $this->client->getDbNum();

        if ($database !== false) {
            $this->database = $database;
        }
    }

    /**
     * Run one attempt of an operation within the deadline, and raise its failure as the retry loop is to take it.
     *
     * @template TResult
     *
     * @param  callable(?RecoveryDeadline): TResult  $callback
     * @return TResult
     *
     * @throws Throwable When the attempt fails.
     */
    protected function attempt(Operation $operation, callable $callback, ?RecoveryDeadline $deadline): mixed
    {
        // Until the client is ready, nothing is sent.
        $operation->mayHaveRun = false;

        $readTimeout = $this->startAttempt($operation, $deadline);
        $client = $this->client;
        $openedByHand = $this->openedByHand();
        $bytesBefore = static::transferredBytes($client);

        if ($operation->name === 'transaction') {
            $this->sentBeforeExec = null;
        }

        $attempt = static fn () => $callback($deadline);

        try {
            return $readTimeout === null
                ? $this->withReadTimeoutWithin($deadline, $attempt)
                : $this->withReadTimeout($readTimeout, $attempt);
        } catch (Throwable $failure) {
            $operation->failedOn = $client;
            $operation->mayHaveRun = $this->mayHaveRun($client, $failure, $operation->name, $bytesBefore);
            $operation->unclearAttempts += (int) $operation->mayHaveRun;

            $this->giveUpIfUnanswered($client, $failure);

            throw $this->failureToRaise($client, $operation, $failure, $openedByHand, $deadline);
        }
    }

    /**
     * The failure of an attempt as the retry loop is to take it: as it came, which the loop judges, or one that tells
     * the loop to retry it, to let it through, or to end.
     *
     * Nothing opened by hand is retried, nor, beyond `command_retries`, what may have run and does harm twice.
     *
     * @param  Redis  $client  The client it failed on; untyped, as Laravel's `$client` property is.
     */
    protected function failureToRaise($client, Operation $operation, Throwable $failure, bool $openedByHand, ?RecoveryDeadline $deadline): Throwable
    {
        $exception = $this->asMasterMoved($client, $failure, $deadline, $operation->database) ?? $failure;
        $retryable = $this->retryPolicy->isRetryable($exception);

        if ($retryable && ($openedByHand || ($operation->name !== 'transaction' && static::lostWatch($exception)))) {
            $this->abandonClient();

            return new UnretriedException($failure);
        }

        // Opened by hand, as transaction() has discarded its own. Left open, it would queue every later command.
        if ($exception instanceof RedisException && $client->getMode() === Redis::MULTI) {
            $this->discardOrClose($client);
            $this->watching = false;
        }

        if ($retryable && $operation->mayHaveRun && ! $operation->repeatable
            && $operation->unclearAttempts > ConnectionSettings::commandRetries($this->config)) {
            return new MayHaveRunException((string) $operation->name, $failure);
        }

        return $exception;
    }

    /**
     * Whether a failed attempt may have run, for a pipeline in part: false only when it surely did not.
     *
     * Goes by the bytes phpredis has sent, as it can word a command it never sent like one whose reply was lost. A
     * message that begins with phpredis's method is a send that failed midway.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  array{int, int}  $bytesBefore  How many bytes it had sent and received when the attempt began.
     */
    protected function mayHaveRun($client, Throwable $failure, ?string $operation, array $bytesBefore): bool
    {
        [$sentBefore, $receivedBefore] = $bytesBefore;

        if ($operation === 'transaction') {
            if ($this->sentBeforeExec === null) {
                return false;
            }

            $sentBefore = $this->sentBeforeExec;
        }

        $message = $failure->getMessage();
        [$sent, $received] = static::transferredBytes($client);

        if ($sent === $sentBefore || str_ends_with($message, 'failed while reconnecting')) {
            return false;
        }

        return match ($operation) {
            'pipeline' => ! static::refusedWhole($failure, $received - $receivedBefore),
            'transaction' => ! str_starts_with($message, 'Redis::'),
            default => ! Str::startsWith($message, ['Redis::', ...static::REFUSALS]),
        };
    }

    /**
     * Whether the server refused every command of a pipeline, so that none of it ran.
     *
     * phpredis chains the refusals. If they make up all it has received, no command got another reply.
     *
     * @param  int  $received  How many bytes the attempt has received.
     */
    protected static function refusedWhole(Throwable $failure, int $received): bool
    {
        for ($refusal = $failure; $refusal !== null; $refusal = $refusal->getPrevious()) {
            if (! Str::startsWith($refusal->getMessage(), static::REFUSALS)) {
                return false;
            }

            $received -= strlen("-{$refusal->getMessage()}\r\n");
        }

        return $received === 0;
    }

    /**
     * How many bytes phpredis has sent and received for the client so far, over every socket it had.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @return array{int, int}
     */
    protected static function transferredBytes($client): array
    {
        /** @var array{int, int} $bytes PHPStan takes it for a list of such pairs. */
        $bytes = $client->getTransferredBytes();

        return $bytes;
    }

    /**
     * A write refused with NOREPLICAS as the failover it is if the master has moved; null for any other failure, or if
     * the sentinels still name the client's node, or cannot tell.
     *
     * The client of the new master that tells is kept for the retry.
     *
     * @param  Redis  $client  The client that was refused; untyped, as Laravel's `$client` property is.
     * @param  int|null  $database  The database to open the new one on; null for the configured one.
     */
    protected function asMasterMoved($client, Throwable $failure, ?RecoveryDeadline $deadline, ?int $database): ?MasterMovedException
    {
        if (! $failure instanceof RedisException || $failure instanceof MasterMovedException
            || ! str_starts_with($failure->getMessage(), 'NOREPLICAS')) {
            return null;
        }

        try {
            $found = ($this->rediscover)(true, $deadline, $client, $database);
        } catch (Throwable) {
            return null;
        }

        if ($found === $client) {
            return null;
        }

        $this->newMaster = $found;

        return new MasterMovedException($failure);
    }

    /**
     * Get an attempt under way: rebuild a stale client, and give up when the deadline is spent before the command
     * runs; returns a blocking pop's read timeout, or null.
     *
     * @throws SentinelFailoverException When the deadline is spent, or a blocking pop's wait no longer fits in it.
     */
    protected function startAttempt(Operation $operation, ?RecoveryDeadline $deadline): ?float
    {
        $unreachable = $this->refreshStaleClient($deadline);

        $wait = $operation->wait;
        $readTimeout = $wait === null ? null : $this->blockingReadTimeout($deadline, $wait);

        if ($deadline?->spent() || ($readTimeout !== null && $readTimeout <= $wait)) {
            $unclear = $operation->unclear();

            throw new SentinelFailoverException(sprintf(
                'Redis sentinel connection [%s] gave up%s: the recovery deadline was spent rebuilding the client%s',
                $this->getName() ?? 'unknown',
                $unclear === null ? '' : ", {$unclear}",
                $unreachable === null ? '' : ': '.$unreachable->getMessage(),
            ), 0, $unreachable, mayHaveRun: $unclear !== null);
        }

        return $readTimeout;
    }

    /**
     * Run one scan page, restarting from the start cursor on any attempt that may reach another server, where the
     * cursor means nothing. Keys already returned may come back.
     *
     * @template TResult
     *
     * @param  callable(mixed): TResult  $scan  Runs one page from the given cursor.
     * @return TResult
     */
    protected function retryScan(string $method, mixed $cursor, callable $scan): mixed
    {
        $client = $this->client;
        $attempts = 0;
        $warned = false;

        // The start value and a finished scan have nothing to restart.
        $midIteration = ! in_array($cursor, [null, 0, '0'], true);

        return $this->retryOnFailure(function () use ($cursor, $scan, $client, $midIteration, &$attempts, &$warned) {
            $restart = $midIteration && ($attempts++ > 0 || $this->client !== $client);

            // Every retry is logged already; the restart once per call.
            if ($restart && ! $warned) {
                $warned = true;
                $this->logger->warning(sprintf(
                    'Redis sentinel connection [%s]: scan restarted from the start cursor, as its server may have changed; keys already returned may come back',
                    $this->getName() ?? 'unknown',
                ));
            }

            return $scan($restart ? null : $cursor);
        }, $method, repeatable: true);
    }

    /**
     * Rebuild a client that an exhausted budget left for dead, before the attempt uses it.
     *
     * When no sentinel answers, the old client gets the attempt, and that exception is returned.
     */
    protected function refreshStaleClient(?RecoveryDeadline $deadline): ?SentinelDiscoveryException
    {
        if (! $this->clientIsStale) {
            return null;
        }

        try {
            $this->replaceClient(($this->rediscover)(true, $deadline, null, $this->database));
        } catch (SentinelDiscoveryException $exception) {
            if ($exception->anySentinelAnswered) {
                throw $exception;
            }

            $this->clientIsStale = false;

            return $exception;
        }

        return null;
    }

    /**
     * Replace the client with one for the freshly discovered master; returns why the rediscovery failed, or null.
     *
     * A refusal for want of replicas has discovered it already. A failed rediscovery keeps the old client, which may
     * still serve reads.
     *
     * @param  int|null  $database  The database to open it on; null for the configured one.
     */
    protected function refreshClient(?RecoveryDeadline $deadline, ?int $database): ?string
    {
        $client = $this->newMaster;
        $this->newMaster = null;

        try {
            $this->replaceClient($client ?? ($this->rediscover)(true, $deadline, null, $database));
        } catch (Throwable $exception) {
            return $exception->getMessage();
        }

        return null;
    }

    /**
     * Move to the new master if the master has moved, which the old one does not tell its clients for a while.
     *
     * Not while something is open on the client. With the retries disabled it does, as a health check would otherwise
     * pass on the old master, and fail once that is demoted, though Redis is well.
     *
     * @throws RedisException When the old client had a WATCH the connection did not see.
     */
    protected function followMaster(): void
    {
        if ($this->follow === null || $this->clientIsStale || $this->subscription !== null || $this->openedByHand()) {
            return;
        }

        $old = $this->client;
        $client = ($this->follow)($old, $this->database);

        if ($client === $old) {
            return;
        }

        $this->replaceClient($client);
        $this->logger->info(sprintf(
            'Redis sentinel connection [%s]: the master has moved, continuing on %s:%d',
            $this->getName() ?? 'unknown',
            $client->getHost(),
            $client->getPort(),
        ));

        static::leave($old);
    }

    /**
     * Leave a client for one of the new master, raising phpredis's own error if a WATCH was lost with it.
     *
     * phpredis tells only once it finds the socket closed, so the server is asked to close it, and given a moment to.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     *
     * @throws RedisException When the client had a WATCH.
     */
    protected static function leave($client): void
    {
        // Closed, it has no WATCH left to lose, and phpredis would reconnect it, to a node that may be gone.
        if (! $client->isConnected()) {
            return;
        }

        try {
            $client->setOption(Redis::OPT_READ_TIMEOUT, static::LEAVING_SECONDS);
            $client->rawCommand('QUIT');
            usleep(1000);
            $client->ping();
        } catch (Throwable $exception) {
            if (static::lostWatch($exception)) {
                throw $exception;
            }
        }
    }

    /**
     * Use a freshly built client from now on.
     *
     * The old one is not closed: its socket may be a persistent one that another connection shares.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    protected function replaceClient($client): void
    {
        $this->client = $client;
        $this->clientIsStale = false;
        $this->watching = false;
        $this->unfinished = null;

        if ($this->unpackedOptions !== null) {
            $this->unpack();
        }
    }

    /**
     * Run a call whose failure changes nothing: the client is being given up on either way.
     */
    protected static function bestEffort(Closure $call): void
    {
        try {
            $call();
        } catch (Throwable) {
            //
        }
    }

    /**
     * Turn off, on the current client, the options withoutSerializationOrCompression() has turned off.
     */
    protected function unpack(): void
    {
        foreach (array_keys($this->unpackedOptions ?? []) as $option) {
            $this->client->setOption($option, $option === Redis::OPT_SERIALIZER ? Redis::SERIALIZER_NONE : Redis::COMPRESSION_NONE);
        }
    }

    /**
     * Run one attempt with the read timeout cut to what the deadline has left; unchanged when there is no deadline.
     *
     * @template TResult
     *
     * @param  callable(): TResult  $callback
     * @return TResult
     */
    protected function withReadTimeoutWithin(?RecoveryDeadline $deadline, callable $callback): mixed
    {
        if ($deadline === null) {
            return $callback();
        }

        $configured = ReadTimeout::effective($this->client->getOption(Redis::OPT_READ_TIMEOUT));

        return $this->withReadTimeout($deadline->clamp($configured), $callback);
    }

    /**
     * Run a callback under a temporary read timeout, restored in a finally on the client it was set on: the callback
     * may replace the connection's client, and the replacement keeps its own.
     *
     * @template TResult
     *
     * @param  callable(): TResult  $callback
     * @return TResult
     */
    protected function withReadTimeout(float $seconds, callable $callback): mixed
    {
        $client = $this->client;
        $previous = ReadTimeout::effective($client->getOption(Redis::OPT_READ_TIMEOUT));

        $client->setOption(Redis::OPT_READ_TIMEOUT, $seconds);

        try {
            return $callback();
        } finally {
            $client->setOption(Redis::OPT_READ_TIMEOUT, $previous);
        }
    }
}
