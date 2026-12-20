<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Closure;
use ErrorException;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Redis\Events\CommandFailed;
use Illuminate\Support\Str;
use Psr\Log\LoggerInterface;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MasterMovedException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MayHaveRunException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\RetrySuppression;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\ReadTimeout;
use Throwable;

/**
 * A phpredis connection that survives a Sentinel failover inside the failing command.
 *
 * Laravel's own recovery reconnects to the address it already has, which after a failover is the old master.
 * Here each method that talks to the client runs in the retry policy's loop, and a retry rediscovers the master first.
 * The rest (`__call`, `eval`, `flushdb`, …) already goes through command(), and wrapping it again would nest two loops.
 * A blocking pop waits out its own timeout (without one, in slices of the read timeout) instead of failing at the read timeout.
 * A failover-class error reply that phpredis leaves behind an empty reply, such as READONLY, is retried too.
 *
 * A write that may have run, its reply lost, is raised rather than sent again, unless `command_retries` allows it. What
 * does no harm twice is sent again either way, and a scan may return keys it already returned.
 * A retry's warning says whether the failed attempt may have run: see mayHaveRun().
 *
 * Nothing is retried inside a transaction, pipeline or WATCH opened by hand: the retry would run on a new client,
 * outside it. The failure is raised as phpredis raised it, and the next operation rebuilds the client.
 * transaction() and pipeline() with a callback replay the whole callback instead.
 *
 * A master that was replaced goes on taking writes for a while, which are lost, so between operations the connection
 * asks now and then whether the master has moved: see followMaster().
 *
 * @internal
 */
final class PhpRedisSentinelConnection extends PhpRedisConnection
{
    /**
     * The commands that may be sent again though they may have run: Laravel's, the other reads, and those that only
     * concern the connection, which a retry makes anew.
     *
     * The reads are the commands Redis flags as read-only. A command that also has subcommands that write, such as
     * CONFIG, is left out, as are scripts and raw commands: the connection cannot tell what they do.
     *
     * @var list<string>
     */
    protected const array RETRYABLE_COMMANDS = [
        ...parent::RETRYABLE_COMMANDS,
        'command',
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
        'select',
        'sintercard',
        'sort_ro',
        'sscan',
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
     * The blocking pops, and the argument each takes its timeout in: an index, or -1 for the last argument.
     *
     * @var array<string, int>
     */
    private const array BLOCKING_TIMEOUT_POSITIONS = [
        'blmove' => 4,
        'blmpop' => 0,
        'blpop' => -1,
        'brpop' => -1,
        'brpoplpush' => 2,
        'bzmpop' => 0,
        'bzpopmax' => -1,
        'bzpopmin' => -1,
    ];

    /**
     * What a blocking pop uses for a read timeout that has no limit, as headroom and as a slice's length, in seconds.
     */
    private const float NO_LIMIT_STANDIN_SECONDS = 2.0;

    /**
     * How long the old master has for each of the two replies asked of it when its client is left, in seconds.
     */
    private const float LEAVING_SECONDS = 0.1;

    /**
     * How the error replies begin that are retried, and that a server gives instead of running the command.
     *
     * @var list<string>
     */
    private const array REFUSALS = ['LOADING', 'MASTERDOWN', 'NOREPLICAS', 'READONLY', 'UNBLOCKED'];

    /**
     * Whether an exhausted budget left the client dead, to be rebuilt before the next operation.
     */
    private bool $clientIsStale = false;

    /**
     * Whether the client's socket carries a WATCH sent through the connection. phpredis's mode does not show it.
     */
    private bool $watching = false;

    /**
     * Whether the pipeline open by hand holds a transaction's EXEC, queued after the last WATCH: sending it ends that
     * WATCH.
     */
    private bool $watchEndsWithPipeline = false;

    /**
     * How many bytes phpredis had sent just before transaction() called for its EXEC; null until the attempt gets
     * there.
     */
    private ?int $sentBeforeExec = null;

    /**
     * The pipeline pipeline() handed back open, in phpredis the client itself, until the connection sees it sent.
     *
     * @var Redis|null Untyped, as Laravel's `$client` property is.
     */
    private $handedOut = null;

    /**
     * The subscription that is running, for its callback to leave: see unsubscribe().
     */
    private ?Subscription $subscription = null;

    /**
     * The subscription whose channels phpredis may still have on the client, or null for none: see runSubscription().
     */
    private ?Subscription $unfinished = null;

    /**
     * While withoutSerializationOrCompression() runs, the phpredis options it turned off, keyed by option, with the
     * values to restore; a client that replaces the current one mid-callback gets them turned off too.
     *
     * @var array<int, mixed>|null
     */
    private ?array $unpackedOptions = null;

    /**
     * The connector, kept with its real signature: Laravel's `$connector` property is documented as a bare callable.
     *
     * @var (Closure(bool=, ?RecoveryDeadline=, ?Redis=): Redis)|null
     */
    private readonly ?Closure $rediscover;

    /**
     * The connector takes a refresh flag, `true` forcing a fresh discovery, and the deadline that clamps its waits.
     * Given the client in use, it hands that back if its node is still the master.
     *
     * @param  Redis  $client  The connected phpredis client.
     * @param  (callable(bool=, ?RecoveryDeadline=, ?Redis=): Redis)|null  $connector  Builds a client.
     * @param  array<string, mixed>  $config  The connection configuration, discovery keys already stripped.
     * @param  SentinelRetryPolicy  $retryPolicy  The failover budget shared with the connector.
     * @param  LoggerInterface  $logger  Receives the warning when a scan restarts from the start cursor.
     * @param  bool  $named  Whether its clients get a name (CLIENT SETNAME), as `name` in the configuration they are
     *                       built from says.
     * @param  (Closure(Redis): Redis)|null  $follow  Hands back the client in use, or one of the new master if the
     *                                                master has moved; null to find out only from a failure.
     */
    public function __construct(
        $client,
        ?callable $connector,
        array $config,
        private readonly SentinelRetryPolicy $retryPolicy,
        private readonly LoggerInterface $logger,
        private readonly bool $named = false,
        private readonly ?Closure $follow = null,
    ) {
        parent::__construct($client, $connector, $config);

        $this->rediscover = $connector === null ? null : Closure::fromCallable($connector);
    }

    /**
     * {@inheritdoc}
     *
     * The package's own, not Laravel's, whose loop rebuilds the client from the cached address and retries there, which
     * would charge extra connects to the deadline without ever rediscovering the master.
     *
     * Keeps track of WATCH: UNWATCH ends it, and so do a transaction's EXEC, whatever its reply, and DISCARD, but not
     * a pipeline's, and so does a closed socket, which each attempt checks for. A transaction's EXEC queued in a
     * pipeline opened by hand ends it when the pipeline is sent, unless a WATCH was queued after it.
     * A WATCH queued in a pipeline counts as soon as it is queued, since the server runs it with the pipeline. One
     * queued in a transaction, which Redis refuses, counts too, until the transaction ends. A transaction queued on
     * phpredis directly, in a pipeline() callback say, is not seen: the WATCH it ends still counts, holding back the
     * retries of later commands until the connection sees one end.
     *
     * The EXEC of a pipeline opened by hand that fails, or answers false, may leave replies unread: see
     * giveUpOutOfStep(). Laravel's command events are dispatched before that, so a listener that runs a command on
     * this connection would read them, unless the pipeline came from pipeline(), whose client every operation checks
     * first: see reclaimHandedOut().
     *
     * @param  string  $method
     * @param  array<array-key, mixed>  $parameters
     */
    #[\Override]
    public function command($method, array $parameters = [])
    {
        $name = strtolower($method);
        $mode = in_array($name, ['exec', 'discard'], true) && ! $this->clientIsStale ? $this->client->getMode() : Redis::ATOMIC;
        $endsTransaction = $mode === Redis::MULTI;
        $sendsPipeline = $name === 'exec' && $mode === Redis::PIPELINE;
        $client = $this->client;

        try {
            $result = $this->dispatch($method, $parameters);
        } catch (Throwable $exception) {
            if ($sendsPipeline) {
                $this->giveUpOutOfStep($client);
            }

            // A transaction's EXEC or DISCARD ends a WATCH even when raised. A pipeline's leaves the socket closed or
            // lost, which ends it too, as openedByHand() finds.
            if ($endsTransaction) {
                $this->watching = false;
            }

            throw $exception;
        }

        // Inside a pipeline, a transaction's EXEC is only queued, and phpredis hands back the client.
        $queued = $sendsPipeline && $result === $client;

        if ($sendsPipeline && ! $queued) {
            $this->handedOut = null;

            if ($result === false) {
                $this->giveUpOutOfStep($client);
            }
        }

        if ($name === 'watch' && $result !== false) {
            // Not one an EXEC queued before it ends.
            $this->watching = true;
            $this->watchEndsWithPipeline = false;
        } elseif ($queued) {
            $this->watchEndsWithPipeline = true;
        } elseif ($name === 'unwatch' || $endsTransaction || ($sendsPipeline && $this->watchEndsWithPipeline)) {
            $this->watching = false;
        }

        if ($mode === Redis::PIPELINE && ! $queued) {
            // Sent or dropped, the pipeline has no EXEC left.
            $this->watchEndsWithPipeline = false;
        }

        return $result;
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
     * The package's own, not Laravel's, which retries opening and rebuilds the client from the cached address after
     * a failed EXEC: its recovery hooks are never reached. A retry re-runs the whole pipeline, unless it may have run
     * in part: what the callback queues goes to phpredis directly, so one that only reads counts as a write.
     *
     * Without a callback, the client is handed back in pipeline mode; one sent on phpredis directly is checked at the
     * connection's next operation: see reclaimHandedOut().
     *
     * @param  (callable(Redis): mixed)|null  $callback
     * @return Redis|array<array-key, mixed>|false
     *
     * @phpstan-return ($callback is null ? Redis : array<array-key, mixed>|false)
     */
    #[\Override]
    public function pipeline(?callable $callback = null)
    {
        return $this->runPipeline($callback);
    }

    /**
     * {@inheritdoc}
     *
     * The package's own, not Laravel's, as pipeline() is. With a callback, the transaction ends in EXEC or DISCARD,
     * and so does any WATCH before it.
     *
     * @param  (callable(Redis): mixed)|null  $callback
     * @return Redis|array<array-key, mixed>|false
     *
     * @phpstan-return ($callback is null ? Redis : array<array-key, mixed>|false)
     */
    #[\Override]
    public function transaction(?callable $callback = null)
    {
        try {
            return $this->retryOnFailure(fn () => $this->runOpened($this->openTransaction(), $callback), 'transaction');
        } finally {
            if ($callback !== null) {
                $this->watching = false;
            }
        }
    }

    /**
     * GET each key in one pipeline, sent as pipeline() sends it, and answer the replies in the keys' order. It only
     * reads, so it is sent again though it may have run.
     *
     * Replaces Laravel's, which RedisStore's manyViaPipeline() calls for a tagged cache's many(), and which recovers
     * through Laravel's own retry and rebuild instead of the package's loop. `$rest` takes any parameter a later
     * release adds, so that release still loads the package; a test pins Laravel's parameters, so the change is seen.
     *
     * @param  array<array-key, string>  $keys
     * @param  mixed  ...$rest  Ignored.
     * @return array<array-key, mixed>|false
     */
    #[\Override]
    public function getManyViaPipeline(array $keys, mixed ...$rest)
    {
        // Untyped, as the client is.
        return $this->runPipeline(static function ($pipeline) use ($keys): void {
            foreach ($keys as $key) {
                $pipeline->get($key);
            }
        }, repeatable: true);
    }

    /**
     * Run the callback in one pipeline, sent as pipeline() sends it, inside MULTI and EXEC when atomic, and answer the
     * replies; atomic, the EXEC reply alone, which holds the results of the commands in the transaction.
     *
     * Replaces Laravel's, which RedisStore's putMany(), foreverMany() and forgetManyKeys() use, for the same reasons
     * as getManyViaPipeline(). As under Laravel's, the callback may run more than once: a retry sends the whole
     * pipeline again, and its commands can safely run twice, so that it may have run does not hold a retry back.
     *
     * @param  bool  $atomic  Whether to wrap the commands in MULTI and EXEC.
     * @param  mixed  ...$rest  Ignored.
     * @return mixed
     */
    #[\Override]
    public function idempotentPipeline(callable $callback, bool $atomic = false, mixed ...$rest)
    {
        // Untyped, as the client is.
        $results = $this->runPipeline(static function ($pipeline) use ($callback, $atomic): void {
            if ($atomic) {
                $pipeline->multi();
            }

            $callback($pipeline);

            if ($atomic) {
                $pipeline->exec();
            }
        }, repeatable: true);

        return $atomic && is_array($results) ? end($results) : $results;
    }

    /**
     * {@inheritdoc}
     *
     * The callback ends it with unsubscribe(). An exception in the callback ends it too, and is raised: see
     * runSubscription().
     *
     * @param  array<array-key, string>|string  $channels
     */
    #[\Override]
    public function subscribe($channels, Closure $callback)
    {
        $this->runSubscription(new Subscription($this->client, (array) $channels), $callback);
    }

    /**
     * {@inheritdoc}
     *
     * The callback ends it with punsubscribe(). An exception in the callback ends it too, and is raised: see
     * runSubscription().
     *
     * @param  array<array-key, string>|string  $channels
     */
    #[\Override]
    public function psubscribe($channels, Closure $callback)
    {
        $this->runSubscription(new Subscription($this->client, (array) $channels, patterns: true), $callback);
    }

    /**
     * Unsubscribe from a set of given channels, in the callback of subscribe(), which ends once none is left.
     *
     * Safe while more messages are on their way, and before other commands in the callback, as phpredis's own, called
     * on client(), is not: see leaveSubscription().
     *
     * @param  array<array-key, string>|string  $channels
     */
    public function unsubscribe($channels): void
    {
        $this->leaveSubscription((array) $channels, patterns: false);
    }

    /**
     * Unsubscribe from a set of given patterns, in the callback of psubscribe(), as unsubscribe() does from channels.
     *
     * @param  array<array-key, string>|string  $channels
     */
    public function punsubscribe($channels): void
    {
        $this->leaveSubscription((array) $channels, patterns: true);
    }

    /**
     * {@inheritdoc}
     *
     * Laravel turns the options off on the client it holds at the start and restores them on that client, but a
     * failover inside the callback replaces it: the retried command would run packed, and the restore would go to
     * the dropped client. Here the replacement gets them turned off too, and the restore goes to the current client.
     * A nested call finds them off already and leaves them to the outer one.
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
     * Run a pipeline through the retry loop; without a callback, hand it back open.
     *
     * @param  (callable(Redis): mixed)|null  $callback
     * @param  bool  $repeatable  Whether its commands can safely run twice.
     * @return Redis|array<array-key, mixed>|false
     *
     * @phpstan-return ($callback is null ? Redis : array<array-key, mixed>|false)
     */
    private function runPipeline(?callable $callback, bool $repeatable = false)
    {
        return $this->retryOnFailure(
            fn () => $this->runOpened($this->client->pipeline(), $callback, pipelined: true),
            'pipeline',
            repeatable: $repeatable,
        );
    }

    /**
     * Open transaction()'s MULTI, which phpredis sends at once, or only queues inside a pipeline.
     *
     * A MULTI that fails to open because a WATCH was lost with the connection is let through: retrying it would open
     * the transaction on a client that watches nothing. This catches a WATCH sent on the client itself, which the
     * connection does not see.
     *
     * @return Redis
     */
    private function openTransaction()
    {
        try {
            return $this->client->multi();
        } catch (Throwable $exception) {
            if (self::lostWatch($exception) && $this->retryPolicy->isRetryable($exception)) {
                $this->abandonClient();

                throw new UnretriedFailure($exception);
            }

            throw $exception;
        }
    }

    /**
     * Run the callback on a pipeline or transaction just opened, then send it; without a callback, hand it back open.
     *
     * A failure is raised for the retry loop to judge, except the callback's own: see runCallback(). One that leaves
     * the pipeline or transaction open, a callback that throws or an error reply inside a MULTI, first discards what
     * pipeline() or multi() opened, best-effort, so it is not left open: on the client they were called on, not
     * whichever one the connection holds by then, since a callback that carries on after a failed call gets a rebuilt
     * client. For a transaction nested in a pipeline that is the whole outer pipeline, which phpredis drops with it, as
     * under Laravel's transaction(). A socket failure has ended it already, and is not discarded: after a read error
     * phpredis would reconnect to the client's address, after a failover the old master, and send its AUTH and SELECT
     * there.
     *
     * A pipeline whose EXEC fails, or answers false, may leave replies unread: see giveUpOutOfStep(). Only one that
     * is still a pipeline when its EXEC runs: the callback may have sent it, through a nested pipeline(), or dropped
     * it, through a nested transaction() that failed, and EXEC then answers false without reaching the server.
     *
     * @param  Redis  $opened  What pipeline() or multi() handed back, in phpredis the client itself; untyped, as the
     *                         client is.
     * @param  bool  $pipelined  Whether pipeline() opened it, so that its EXEC sends everything queued.
     * @return Redis|array<array-key, mixed>|false
     */
    private function runOpened($opened, ?callable $callback, bool $pipelined = false)
    {
        if ($callback === null) {
            // Sent on phpredis directly, its EXEC never reaches command(): see reclaimHandedOut().
            if ($pipelined) {
                $opened->clearLastError();
                $this->handedOut = $opened;
            }

            return $opened;
        }

        $sends = false;

        try {
            self::runCallback($opened, $callback);

            if (! $pipelined) {
                $this->sentBeforeExec = self::transferredBytes($opened)[0];
            }

            $sends = $pipelined && $opened->getMode() === Redis::PIPELINE;
            $start = microtime(true);
            $result = $opened->exec();

            if ($result === false && $sends) {
                self::raiseIfCutOff($opened, 'exec', microtime(true) - $start);
            }
        } catch (Throwable $exception) {
            if ($opened->getMode() !== Redis::ATOMIC) {
                self::discardOrClose($opened);
            } elseif ($sends) {
                $this->giveUpOutOfStep($opened, retried: $this->retryPolicy->isRetryable($exception));
            }

            throw $exception;
        }

        if ($result === false && $sends) {
            $this->giveUpOutOfStep($opened);
        }

        return $result;
    }

    /**
     * Run a subscription through the retry loop until it ends, and raise what its callback throws.
     *
     * phpredis reads on after the callback throws, runs it no more, and does not let the exception out. So the
     * exception is kept and the client closed, which ends the subscription at once, with an error of phpredis's own.
     * An UNSUBSCRIBE would take a message already on its way for its reply, and leave the rest to later commands.
     *
     * phpredis keeps the channels of a subscription that failed, and while it has any, subscribing only adds to them
     * and returns at once, as if it had ended. So a client that is still in use, no sentinel having answered say, is
     * first unsubscribed from them.
     *
     * The same goes for a callback that unsubscribes phpredis itself, on client(), while more messages are on their
     * way: the subscription ends with replies unread, and maybe with a channel left. A PING finds them, and the client
     * is closed.
     *
     * A callback that leaves every channel with unsubscribe() ends the subscription as an exception does, with nothing
     * to raise. The client is closed once more after it, as a command of its own has reconnected it, and phpredis
     * would read on there for good. Nothing is retried from then on, as there is no channel to subscribe to again.
     *
     * A subscription Redis refuses, for want of a permission say, phpredis answers with false, which Laravel drops.
     * Only the callback can end one, so if it never ran, the last error reply is the refusal, and is raised. Without
     * one, nothing was sent, or the subscription was queued in a transaction opened by hand, as a PING would be.
     *
     * @param  Closure  $callback  Takes a message and its channel.
     *
     * @throws RedisException When Redis refuses the subscription.
     */
    private function runSubscription(Subscription $subscription, Closure $callback): void
    {
        $outer = $this->subscription;

        $this->retryOnFailure(function () use ($subscription, $callback, $outer): void {
            $this->unfinished?->clear();
            $this->unfinished = null;

            $client = $this->client;
            $client->clearLastError();
            /** @var bool $handled */
            $handled = false;
            /** @var Throwable|null $failure */
            $failure = null;

            $handler = function (mixed $message, string $channel) use ($subscription, $client, $callback, &$handled, &$failure): void {
                $handled = true;

                try {
                    $callback($message, $channel);
                } catch (Throwable $exception) {
                    $failure = ! $subscription->ended() && self::failedOn($client, $exception)
                        ? $exception
                        : new UnretriedFailure($exception);
                }

                if ($failure !== null || $subscription->ended()) {
                    $this->giveUpOutOfStep($client);
                }
            };

            $this->subscription = $subscription;

            try {
                $this->withoutReadTimeout(fn () => $subscription->run($client, $handler));
            } catch (Throwable $exception) {
                $this->leaveUnfinished($subscription);

                if ($failure === null && $subscription->ended()) {
                    return;
                }

                throw $failure ?? $exception;
            } finally {
                $this->subscription = $outer;
            }

            // The callback unsubscribed before it threw.
            if ($failure !== null) {
                throw $failure;
            }

            if (! $handled && ($refusal = $client->getLastError()) !== null) {
                throw new RedisException($refusal);
            }

            if ($handled && $client->isConnected() && ! self::answersPing($client)) {
                $this->giveUpOutOfStep($client);
                $this->leaveUnfinished($subscription);
            }
        }, policy: $this->retryPolicy->forBlockingOperations(), repeatable: true);
    }

    /**
     * Leave channels or patterns of the running subscription, and end it once none is left.
     *
     * phpredis takes whatever comes next for the reply to UNSUBSCRIBE, so with messages on their way it may go on
     * waiting for a channel the server has ended, or leave replies for the next command. So the server is sent nothing:
     * the messages of a channel that was left are dropped, and after the last one the client is closed. A command of
     * the callback's own then runs on a new socket, or on a new client if the connection names them.
     *
     * With no subscription running, or only one started on client(), phpredis is left to it.
     *
     * @param  array<array-key, string>  $channels
     */
    private function leaveSubscription(array $channels, bool $patterns): void
    {
        $subscription = $this->subscription;

        if ($subscription === null) {
            $this->command($patterns ? 'punsubscribe' : 'unsubscribe', [$channels]);

            return;
        }

        $subscription->leave($channels, $patterns);

        if ($subscription->ended()) {
            $this->giveUpOutOfStep($subscription->client);
            $this->leaveUnfinished($subscription);
        }
    }

    /**
     * Note that phpredis may still have the subscription's channels, for the next one to clear: see runSubscription().
     *
     * Not on a client the callback's own commands have put in its place, nor over a subscription the callback has
     * started since.
     */
    private function leaveUnfinished(Subscription $subscription): void
    {
        if ($subscription->client === $this->client) {
            $this->unfinished ??= $subscription;
        }
    }

    /**
     * Run the callback of a pipeline or transaction, letting an error of its own through the retry loop.
     *
     * The loop goes by the message, and an application's error can read like a failover: a missing array key named
     * `socket`, or another server that refuses a connection.
     *
     * @param  Redis  $opened  Untyped, as Laravel's `$client` property is.
     */
    private static function runCallback($opened, callable $callback): void
    {
        try {
            $callback($opened);
        } catch (Throwable $exception) {
            throw self::failedOn($opened, $exception) ? $exception : new UnretriedFailure($exception);
        }
    }

    /**
     * Whether the failure is the client's own: it lost its socket, or the failure is its last error reply.
     *
     * A send cut off midway leaves neither sign. phpredis reports it as a notice, which names its method.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    private static function failedOn($client, Throwable $exception): bool
    {
        return ! $client->isConnected()
            || $client->getLastError() === $exception->getMessage()
            || str_starts_with($exception->getMessage(), 'Redis::');
    }

    /**
     * Run a command through the retry loop: a blocking pop under its own timeout, or in slices without one.
     *
     * A blocking pop is sent again though it may have run. A crash nearly always finds it waiting, with nothing taken,
     * so every idle consumer would fail in one. Had it taken an element, that one is lost whether or not it is sent
     * again, and the next pop takes another: nothing is handed out twice.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    private function dispatch(string $method, array $parameters): mixed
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
     * The package's own, so that an error a listener raises can be told from the command's: see dispatchEvent(). The
     * arguments are converted as Laravel's are: see ClientCall.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    private function runCommand(string $method, array $parameters): mixed
    {
        $start = microtime(true);

        try {
            $result = ClientCall::run($this->client, $method, $parameters);

            if ($result === false) {
                self::raiseIfCutOff($this->client, $method, microtime(true) - $start);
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
     * Dispatch a command event, letting a listener's error through the retry loop, whatever its message: taken for a
     * failover, it would run again a command the server has answered.
     */
    private function dispatchEvent(CommandExecuted|CommandFailed $event): void
    {
        try {
            $this->events?->dispatch($event);
        } catch (Throwable $exception) {
            throw new UnretriedFailure($exception);
        }
    }

    /**
     * Run the operation, rediscovering the master and retrying on failover-class errors.
     *
     * Under a deadline, every attempt, the first included, runs with the read timeout cut to what is left.
     * A blocking pop's attempts run with their wait plus headroom instead, the deadline moved later by the wait.
     * A stale client rebuilt on the way in that spent the deadline doing so ends the operation before the command runs.
     * Before any of it, a pipeline handed back open and since sent is looked at, and the master followed if it has
     * moved: see reclaimHandedOut() and followMaster().
     *
     * An attempt that starts inside a transaction, pipeline or WATCH opened by hand is not retried, nor is one that
     * fails because phpredis lost a WATCH with the connection. The client is abandoned and the failure raised as it
     * came. transaction()'s own MULTI gives its failures the lost-WATCH message too, so that check is left to the
     * opening of the transaction there, and the rest of the transaction is replayed.
     *
     * Any other refusal inside a transaction opened by hand discards it, which ends a WATCH too, before it is raised.
     * The caller's sequence ends there, and may have no cleanup, as RedisStore::putMany()'s had none before Laravel
     * 13.44: left open, the transaction would queue every later command on the client for good. Redis has flagged
     * it, so its EXEC could only abort. A caller that catches the refusal and goes on queuing runs those commands
     * outside a transaction, and its exec() answers false. A failure that does not come from Redis or phpredis leaves
     * it to the caller.
     *
     * An operation that may have run, and does harm twice, is sent again `command_retries` times, 0 by default, as by
     * Laravel's command(), which reads the same setting. Then it is raised, for the caller to decide.
     *
     * @template TResult
     *
     * @param  callable(?RecoveryDeadline): TResult  $callback  The client operation.
     * @param  string|null  $operation  The command, `pipeline` or `transaction`, the last opening a MULTI of its own;
     *                                  null for a subscription, which a retry does not repeat.
     * @param  SentinelRetryPolicy|null  $policy  Overrides the connection's budget, for blocking operations.
     * @param  float|null  $wait  A blocking pop's timeout in seconds; null for everything else.
     * @param  bool  $repeatable  Whether the operation does no harm twice, so that one that may have run is repeated.
     * @return TResult
     *
     * @throws SentinelFailoverException When the retry budget is spent, or the operation may have run and must not be
     *                                   repeated (the last failure as previous, if any).
     * @throws Throwable When the error is not failover-class, or not retried (propagated untouched).
     */
    private function retryOnFailure(
        callable $callback,
        ?string $operation = null,
        ?SentinelRetryPolicy $policy = null,
        ?float $wait = null,
        bool $repeatable = false,
    ): mixed {
        $this->reclaimHandedOut();
        $this->followMaster();

        $startedOn = $this->client;
        $failedOn = null;
        /** @var bool $mayHaveRun */
        $mayHaveRun = false;
        $repeats = 0;

        try {
            return ($policy ?? $this->retryPolicy)->run(
                function (?RecoveryDeadline $deadline) use ($callback, $operation, $wait, $repeatable, &$failedOn, &$mayHaveRun, &$repeats) {
                    // Until the client is ready, nothing is sent.
                    $mayHaveRun = false;

                    $readTimeout = $this->startAttempt($deadline, $wait);
                    $client = $this->client;
                    $openedByHand = $this->openedByHand();
                    $opensTransaction = $operation === 'transaction';
                    $bytesBefore = self::transferredBytes($client);

                    if ($opensTransaction) {
                        $this->sentBeforeExec = null;
                    }

                    $attempt = static fn () => $callback($deadline);

                    try {
                        return $readTimeout === null
                            ? $this->withReadTimeoutWithin($deadline, $attempt)
                            : $this->withReadTimeout($readTimeout, $attempt);
                    } catch (Throwable $failure) {
                        $failedOn = $client;
                        $mayHaveRun = $this->mayHaveRun($client, $failure, $operation, $bytesBefore);

                        $this->giveUpIfUnanswered($client, $failure);

                        $exception = $this->asMasterMoved($client, $failure, $deadline) ?? $failure;

                        if (($openedByHand || (! $opensTransaction && self::lostWatch($exception)))
                            && $this->retryPolicy->isRetryable($exception)) {
                            $this->abandonClient();

                            throw new UnretriedFailure($failure);
                        }

                        // Opened by hand: transaction() discards its own before the failure gets here.
                        if ($exception instanceof RedisException && $client->getMode() === Redis::MULTI) {
                            self::bestEffort(fn () => $client->discard());
                            $this->watching = false;
                        }

                        if ($mayHaveRun && ! $repeatable && $this->retryPolicy->isRetryable($exception)
                            && $repeats++ >= ConnectionSettings::commandRetries($this->config)) {
                            throw new MayHaveRunException((string) $operation, $failure);
                        }

                        throw $exception;
                    }
                },
                $this->refreshClient(...),
                sprintf('connection [%s]', $this->getName() ?? 'unknown'),
                max(0, (int) ceil(($wait ?? 0) * 1000)),
                $operation === null ? null : function () use ($operation, &$mayHaveRun): string {
                    return $operation.($mayHaveRun ? ' may have run' : ' did not run');
                },
            );
        } catch (UnretriedFailure $unretried) {
            throw $unretried->failure;
        } catch (SentinelFailoverException $exception) {
            // Flag for a lazy rebuild, since rebuilding now would spend time the deadline refused;
            // a client rebuilt in this operation that nothing has failed on is kept.
            $this->clientIsStale = $this->client === $startedOn || $this->client === $failedOn;

            throw $exception;
        }
    }

    /**
     * Whether a failed attempt may have run, for a pipeline in part: false only when it surely did not.
     *
     * Redis runs a command once it has all of it, and phpredis can word a command it never sent as one whose reply was
     * lost, `Connection lost`, so its count of the bytes it has sent tells them apart. A send that failed midway is a
     * notice, which begins with phpredis's method, as raiseIfCutOff()'s message does; a reply that never came is a
     * RedisException. phpredis logs in again before it sends the command, which counts as bytes sent too.
     *
     * Of a pipeline, the server runs every command it has got: those before the one that was cut off, or that came
     * first, if the master was demoted in the middle of it and refused the rest. One it refused whole did not run: see
     * refusedWhole(). Of a transaction it runs nothing before the EXEC, and everything then, so a refusal after it
     * comes from a script in it, among commands that ran. An EXEC the callback sends itself is not seen.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  array{int, int}  $bytesBefore  How many bytes it had sent and received when the attempt began.
     */
    private function mayHaveRun($client, Throwable $failure, ?string $operation, array $bytesBefore): bool
    {
        [$sentBefore, $receivedBefore] = $bytesBefore;

        if ($operation === 'transaction') {
            if ($this->sentBeforeExec === null) {
                return false;
            }

            $sentBefore = $this->sentBeforeExec;
        }

        $message = $failure->getMessage();
        [$sent, $received] = self::transferredBytes($client);

        if ($sent === $sentBefore || str_ends_with($message, 'failed while reconnecting')) {
            return false;
        }

        return match ($operation) {
            'pipeline' => ! self::refusedWhole($failure, $received - $receivedBefore),
            'transaction' => ! str_starts_with($message, 'Redis::'),
            default => ! Str::startsWith($message, ['Redis::', ...self::REFUSALS]),
        };
    }

    /**
     * Whether the server refused every command of a pipeline, so that none of it ran.
     *
     * phpredis raises the refusal of each command, with the one before it as previous. If they make up all it has
     * received, no command got another reply. One that only read, or a transaction's MULTI, does get one, and the
     * pipeline then counts as run in part.
     *
     * @param  int  $received  How many bytes the attempt has received.
     */
    private static function refusedWhole(Throwable $failure, int $received): bool
    {
        for ($refusal = $failure; $refusal !== null; $refusal = $refusal->getPrevious()) {
            if (! Str::startsWith($refusal->getMessage(), self::REFUSALS)) {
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
    private static function transferredBytes($client): array
    {
        /** @var array{int, int} $bytes PHPStan takes it for a list of such pairs. */
        $bytes = $client->getTransferredBytes();

        return $bytes;
    }

    /**
     * A write refused with NOREPLICAS as the failover it is if the master has moved; null for any other failure, or if
     * the sentinels still name the client's node, or cannot tell.
     *
     * Under `min-replicas-to-write` a master that has been replaced refuses writes once its replicas have left, and is
     * demoted, which would tell the connection, only about 10 s after the sentinels named the new one. The refused
     * command did not run. The new master refuses writes too until a replica has synced, and a master that has only
     * lost its replicas until they are back: that refusal is raised, as waiting could take any time.
     *
     * The client found is not kept: the retry rediscovers, as after any failover.
     *
     * @param  Redis  $client  The client that was refused; untyped, as Laravel's `$client` property is.
     */
    private function asMasterMoved($client, Throwable $failure, ?RecoveryDeadline $deadline): ?MasterMovedException
    {
        if ($this->rediscover === null || ! $failure instanceof RedisException
            || $failure instanceof MasterMovedException || ! str_starts_with($failure->getMessage(), 'NOREPLICAS')) {
            return null;
        }

        try {
            return ($this->rediscover)(true, $deadline, $client) === $client ? null : new MasterMovedException($failure);
        } catch (Throwable) {
            return null;
        }
    }

    /**
     * Get an attempt under way: rebuild a stale client, and give up when the deadline is spent before the command
     * runs; returns a blocking pop's read timeout, or null.
     *
     * Giving up here is not retryable, so the loop lets it through. A pop whose whole wait no longer fits counts as
     * spent too: even an empty wait would end in an error. A rebuild that found no sentinel answering is the cause,
     * and names the hosts.
     *
     * @throws SentinelFailoverException When the deadline is spent, or a blocking pop's wait no longer fits in it.
     */
    private function startAttempt(?RecoveryDeadline $deadline, ?float $wait): ?float
    {
        $unreachable = $this->refreshStaleClient($deadline);

        $readTimeout = $wait === null ? null : $this->blockingReadTimeout($deadline, $wait);

        if ($deadline?->spent() || ($readTimeout !== null && $readTimeout <= $wait)) {
            throw new SentinelFailoverException(sprintf(
                'Redis sentinel connection [%s] gave up: the recovery deadline was spent rebuilding the client%s',
                $this->getName() ?? 'unknown',
                $unreachable === null ? '' : ': '.$unreachable->getMessage(),
            ), 0, $unreachable);
        }

        return $readTimeout;
    }

    /**
     * Whether the client has a transaction, pipeline or WATCH opened by hand: a retry would run on a new client,
     * outside it.
     *
     * A WATCH ends with its socket, and the flag is cleared here: phpredis reconnects on the next command, to a socket
     * that watches nothing. A socket that died unnoticed still reports connected, and its WATCH counts as lost.
     */
    private function openedByHand(): bool
    {
        if ($this->watching && ! $this->client->isConnected()) {
            $this->watching = false;
        }

        return $this->client->getMode() !== Redis::ATOMIC || $this->watching;
    }

    /**
     * Run one scan page, restarting from the start cursor on any attempt that may reach another server.
     *
     * A cursor is a position in one server's hash table, and each Redis process seeds its hash at random, so after a
     * retry, or a stale client rebuilt on the way in, the scan starts over and the caller's loop carries on from the
     * new cursor. Keys already returned may come back. 0 is left as it is: it ends a scan without asking Redis.
     *
     * @template TResult
     *
     * @param  callable(mixed): TResult  $scan  Runs one page from the given cursor.
     * @return TResult
     */
    private function retryScan(string $method, mixed $cursor, callable $scan): mixed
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
     * Rebuild a client that an exhausted budget left for dead before the attempt uses it; the loop owns the rest.
     *
     * A rebuild is a connect, and mostly fails like one: a failover-class failure is the attempt's failure, retried
     * with its own message in the warning and nothing sent to the dead client, and any other is let through (a
     * WRONGPASS names a configuration error). The exception is no sentinel answering, which says nothing about the
     * data node: the old client gets the attempt, as it would between retries, and is unflagged first, so a working
     * one is not rebuilt again before every later operation. If it fails, the loop carries on, and a budget it runs out
     * flags it again. Returns that no-sentinel exception, the cause should the rebuild have spent the deadline.
     */
    private function refreshStaleClient(?RecoveryDeadline $deadline): ?SentinelDiscoveryException
    {
        if (! $this->clientIsStale) {
            return null;
        }

        if ($this->rediscover === null) {
            $this->clientIsStale = false;

            return null;
        }

        try {
            $this->replaceClient(($this->rediscover)(true, $deadline));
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
     * Replace the client with one for the freshly discovered master, its waits clamped to the deadline; returns why
     * the rediscovery failed, or null. The retry loop reports it in the next attempt's warning.
     *
     * A failed rediscovery keeps the old client, which may still serve reads.
     */
    private function refreshClient(?RecoveryDeadline $deadline = null): ?string
    {
        if ($this->rediscover === null) {
            return null;
        }

        try {
            $this->replaceClient(($this->rediscover)(true, $deadline));
        } catch (Throwable $exception) {
            return $exception->getMessage();
        }

        return null;
    }

    /**
     * Move to the new master if the master has moved, which the old one does not tell its clients for a while.
     *
     * Not inside a transaction, pipeline or WATCH opened by hand, nor in a subscription's callback, all of which belong
     * to the client. Nor with the retries suppressed, which is to see Redis as it is, or on a client to be rebuilt
     * anyway.
     *
     * @throws RedisException When the old client had a WATCH the connection did not see: see leave().
     */
    private function followMaster(): void
    {
        if ($this->follow === null || $this->clientIsStale || $this->subscription !== null
            || RetrySuppression::active() || $this->openedByHand()) {
            return;
        }

        $old = $this->client;
        $client = ($this->follow)($old);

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

        self::leave($old);
    }

    /**
     * Leave a client for one of the new master, raising phpredis's own error if a WATCH was lost with it.
     *
     * phpredis knows of a WATCH sent on the client itself, which the connection does not see, but tells only once it
     * finds the socket closed. So the server is asked to close it, and given a moment to.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     *
     * @throws RedisException When the client had a WATCH.
     */
    private static function leave($client): void
    {
        try {
            $client->setOption(Redis::OPT_READ_TIMEOUT, self::LEAVING_SECONDS);
            $client->rawCommand('QUIT');
            usleep(1000);
            $client->ping();
        } catch (Throwable $exception) {
            if (self::lostWatch($exception)) {
                throw $exception;
            }
        }
    }

    /**
     * Use a freshly built client from now on.
     *
     * The old client is not closed here: its socket may be a persistent one another connection shares, and dropping
     * it is enough. One that may hold unread replies is closed first, whatever its socket: see giveUpOutOfStep().
     *
     * The new client has no WATCH. Every path here has cleared the flag already, since a watching client is given up
     * on rather than retried; clearing it again keeps that true of any path added later.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    private function replaceClient($client): void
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
     * Give up on a client whose transaction, pipeline or WATCH a failure has broken; the next operation rebuilds it.
     *
     * What is still open on it is ended as far as the socket allows: a transaction is discarded, which ends a WATCH
     * too; a pipeline is dropped, and a WATCH it leaves on the server is ended, since a persistent socket would carry
     * it into the next connection. Each is best-effort: the socket may be gone.
     */
    private function abandonClient(): void
    {
        $client = $this->client;
        $mode = $client->getMode();

        if ($mode === Redis::MULTI) {
            self::discardOrClose($client);
        } else {
            // A pipeline's DISCARD only drops what it queued here; the server has seen none of it.
            if ($mode === Redis::PIPELINE) {
                $client->discard();
            }

            if ($this->watching && $client->isConnected()) {
                self::bestEffort(fn () => $client->unwatch());
            }
        }

        $this->watching = false;
        $this->clientIsStale = true;
    }

    /**
     * Discard the transaction or pipeline open on a client, and close the client if that does not get through.
     *
     * A send cut off midway leaves a transaction open in phpredis, on a socket that is gone. Its destructor would send
     * a DISCARD there when the client is dropped, and fail in whatever the application runs by then.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    private static function discardOrClose($client): void
    {
        self::bestEffort(fn () => $client->discard());

        if ($client->getMode() !== Redis::ATOMIC) {
            self::bestEffort(fn () => $client->close());
        }
    }

    /**
     * Raise a send cut off midway that phpredis only answered with false, as a lost connection.
     *
     * Over TLS, PHP reports nothing when the server stops reading and the read timeout passes. The socket stays open,
     * and the next command, if it is as long or longer, would end up in this one's value.
     *
     * Such a send lasts the read timeout at least, on the clock microtime() reads. A reply that is false rarely does,
     * and a PING tells the two apart: after a cut-off send, OpenSSL refuses it at once. Inside a transaction it would
     * be queued with the rest, and is not needed: a command that was queued never answers false.
     *
     * A command sent on phpredis directly, in a transaction() callback say, is not seen. The next one fails, and the
     * transaction is replayed, unless the server reads on before it and it is as long or longer. It then ends up in
     * the first one's value, and its own end reaches the server as separate commands, which spoil the transaction: it
     * is replayed, or answers false with nothing stored. Only an end of blank lines, which Redis skips, lets it run.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  float  $seconds  How long the call took.
     *
     * @throws RedisException When the send was cut off.
     */
    private static function raiseIfCutOff($client, string $method, float $seconds): void
    {
        $readTimeout = ReadTimeout::effective($client->getOption(Redis::OPT_READ_TIMEOUT));

        if ($readTimeout < 0 || $seconds < $readTimeout) {
            return;
        }

        if ($client->getMode() === Redis::ATOMIC && self::answersPing($client)) {
            return;
        }

        throw new RedisException("Redis::{$method}(): connection lost, the server stopped reading before the whole command was sent");
    }

    /**
     * Whether the client gets the answer to a PING, its own text, and not one still unread from before.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    private static function answersPing($client): bool
    {
        try {
            return $client->ping('in step') === 'in step';
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Give up on a client that failed before it had sent the whole command, or read the whole reply, with its socket
     * still up: the server would take the next command for the rest of the one before it, and store it in its value,
     * or the next command would read what is still to come as its own reply.
     *
     * A send that fails is a notice, which an error handler like Laravel's raises as an ErrorException, or over TLS
     * maybe nothing: see raiseIfCutOff(). phpredis's warnings about a call's arguments are raised the same way, but
     * send nothing and are not failover-class.
     *
     * phpredis leaves the socket open when a value stops halfway, and for some commands, EVAL, raw ones and the scans
     * among them, when no reply comes in time at all. An error reply is a whole one, and its text is phpredis's last
     * error. Any other RedisException counts, whatever its message: a needless close costs a reconnect.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    private function giveUpIfUnanswered($client, Throwable $exception): void
    {
        $retried = $this->retryPolicy->isRetryable($exception);

        if (($exception instanceof ErrorException && $retried)
            || ($exception instanceof RedisException && $client->getLastError() !== $exception->getMessage())) {
            $this->giveUpOutOfStep($client, $retried);
        }
    }

    /**
     * Give up on a client that may hold replies phpredis never read, which later commands would read as their own:
     * one that stopped waiting for a reply, or whose pipeline's EXEC failed, or answered false, with its socket still
     * up.
     *
     * Inside a pipeline, phpredis reads a transaction's replies expecting QUEUED for each command and stops at the
     * first refusal, raised (NOREPLICAS, READONLY) or answered with false (an error reply starting ERR), leaving the
     * rest on the socket. So the client is closed, best-effort: phpredis reconnects it on its next command, to a
     * socket with nothing left on it, sending AUTH and SELECT again but not CLIENT SETNAME.
     *
     * The close is all it needs. A failure the loop retries is rediscovered from before the retry, and a rediscovery
     * that fails leaves the client in use, as after any other command; flagged, it would be rebuilt again before the
     * retry, where a second failure would end the operation or spend the attempt. A budget that runs out flags it in
     * the loop. Otherwise the master is still the same, and the client is flagged for the next operation to rebuild,
     * if the connection still holds it, only to get its name back.
     *
     * A persistent socket is closed too. With phpredis's pooling turned off, every persistent client with the same
     * host and persistent ID uses one socket, and closing it crashes PHP on another's next command, as phpredis's own
     * close after a read error does; left open, its unread replies would outlive the connection, read by every later
     * one with that persistent ID.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  bool  $retried  Whether the retry loop takes the failure on, rediscovering first.
     */
    private function giveUpOutOfStep($client, bool $retried = false): void
    {
        if (! $client->isConnected()) {
            return;
        }

        self::bestEffort(fn () => $client->close());

        if (! $retried && $this->named && $client === $this->client) {
            $this->clientIsStale = true;
        }
    }

    /**
     * Give up on the pipeline pipeline() handed back open, if it has since been sent on phpredis directly and met an
     * error reply.
     *
     * Sent that way, its EXEC never reaches command(), so the connection reads phpredis's last error, cleared when
     * the pipeline was handed back, at its next operation; one still open is left to the checks for what was opened
     * by hand. Any error reply counts, though only a refused transaction leaves replies unread: a needless close
     * costs a reconnect.
     */
    private function reclaimHandedOut(): void
    {
        $handedOut = $this->handedOut;

        if ($handedOut === null) {
            return;
        }

        if ($handedOut !== $this->client) {
            $this->handedOut = null;

            return;
        }

        if ($handedOut->getMode() !== Redis::ATOMIC) {
            return;
        }

        $this->handedOut = null;

        if ($handedOut->getLastError() !== null) {
            $this->giveUpOutOfStep($handedOut);
        }
    }

    /**
     * Run a call whose failure changes nothing: the client is being given up on either way.
     */
    private static function bestEffort(Closure $call): void
    {
        try {
            $call();
        } catch (Throwable) {
            //
        }
    }

    /**
     * Whether phpredis reports the connection lost with a transaction or a WATCH open on it, which it knows of even
     * for a WATCH sent on the client itself.
     */
    private static function lostWatch(Throwable $exception): bool
    {
        return str_contains($exception->getMessage(), 'MULTI/watching mode');
    }

    /**
     * Turn off, on the current client, the options withoutSerializationOrCompression() has turned off.
     */
    private function unpack(): void
    {
        foreach (array_keys($this->unpackedOptions ?? []) as $option) {
            $this->client->setOption($option, $option === Redis::OPT_SERIALIZER ? Redis::SERIALIZER_NONE : Redis::COMPRESSION_NONE);
        }
    }

    /**
     * Where a blocking pop's timeout sits in its arguments, and its value in seconds; null for any other command.
     *
     * A numeric string counts only where phpredis takes one: brpoplpush, blmove, blmpop and bzmpop wait it out,
     * while the pops that take their timeout last refuse it at once, and are left to do so.
     *
     * @param  array<array-key, mixed>  $parameters
     * @return array{array-key, float}|null
     */
    private function blockingTimeout(string $method, array $parameters): ?array
    {
        $position = self::BLOCKING_TIMEOUT_POSITIONS[strtolower($method)] ?? null;

        if ($position === null || $parameters === []) {
            return null;
        }

        $key = $position === -1 ? array_key_last($parameters) : $position;
        $timeout = $parameters[$key] ?? null;

        if (is_int($timeout) || is_float($timeout) || ($position !== -1 && is_numeric($timeout))) {
            return [$key, (float) $timeout];
        }

        return null;
    }

    /**
     * Run a blocking pop that has no timeout as finite waits, one slice each, until a slice is not empty.
     *
     * Lifting the read timeout instead would leave a hung master unnoticed. Each slice is a pop of its own, so it
     * recovers under a deadline of its own, a failover-class error reply included (pop() raises it). Any other error
     * reply is `false` too, so an empty reply loops only without one.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    private function popInSlices(string $method, array $parameters, int|string $position): mixed
    {
        while (true) {
            $parameters[$position] = $slice = $this->finiteReadTimeout();

            $result = $this->retryOnFailure(
                fn (?RecoveryDeadline $deadline) => $this->pop($method, $parameters, $deadline),
                strtolower($method),
                wait: $slice,
                repeatable: true,
            );

            if (! self::isEmptyReply($result) || $this->client->getLastError() !== null) {
                return $result;
            }
        }
    }

    /**
     * Run one blocking pop, raising a failover-class error reply an empty reply can hide.
     *
     * phpredis throws some error replies (READONLY, UNBLOCKED) for brpoplpush and blmove, but returns the rest as
     * `false`, and for the other six pops returns them all as an empty reply, the text only in getLastError(). Among
     * them: READONLY from a node that is no longer master, such as one reached through a stale cached address, and
     * `UNBLOCKED … instance state changed` from a master demoted by a plain REPLICAOF. Those the retry policy
     * classifies as failover-class are raised, so they are retried, as is a NOREPLICAS if the master has moved; any
     * other, such as WRONGTYPE, stays an empty reply, as in Laravel. The text outlives later commands, so it is
     * cleared first.
     *
     * @param  array<array-key, mixed>  $parameters
     *
     * @throws RedisException When the pop got a failover-class error reply.
     */
    private function pop(string $method, array $parameters, ?RecoveryDeadline $deadline): mixed
    {
        $this->client->clearLastError();

        $result = $this->runCommand($method, $parameters);

        if (self::isEmptyReply($result) && ($error = $this->client->getLastError()) !== null) {
            $exception = new RedisException($error);
            $exception = $this->asMasterMoved($this->client, $exception, $deadline) ?? $exception;

            if ($this->retryPolicy->isRetryable($exception)) {
                throw $exception;
            }
        }

        return $result;
    }

    /**
     * Whether a blocking pop came back empty: `[]` from the pops that take their timeout last, `false` from the rest.
     */
    private static function isEmptyReply(mixed $result): bool
    {
        return $result === false || $result === null || $result === [];
    }

    /**
     * A blocking pop's read timeout: its wait plus the socket's own read timeout as headroom, cut to the deadline.
     *
     * The deadline has moved later by the wait, so only the headroom is cut, unless a stale rebuild spent the budget.
     * The result is then at most the wait, and the caller refuses the pop.
     */
    private function blockingReadTimeout(?RecoveryDeadline $deadline, float $wait): float
    {
        $timeout = $wait + $this->finiteReadTimeout();

        return $deadline?->clamp($timeout) ?? $timeout;
    }

    /**
     * The socket's own read timeout, or 2.0 s when it has no limit: a blocking pop's headroom, and a slice's length.
     *
     * Without a limit the headroom would end the read before the wait does, and a slice would never end.
     */
    private function finiteReadTimeout(): float
    {
        $configured = ReadTimeout::effective($this->client->getOption(Redis::OPT_READ_TIMEOUT));

        return $configured > 0 ? $configured : self::NO_LIMIT_STANDIN_SECONDS;
    }

    /**
     * Run a subscription with the read timeout lifted, restored afterward.
     *
     * An idle subscriber would otherwise hit the read timeout every few seconds with a failover-class read error.
     */
    private function withoutReadTimeout(Closure $callback): mixed
    {
        return $this->withReadTimeout(-1.0, $callback);
    }

    /**
     * Run one attempt with the read timeout cut to what the deadline has left; unchanged when there is no deadline.
     *
     * @template TResult
     *
     * @param  callable(): TResult  $callback
     * @return TResult
     */
    private function withReadTimeoutWithin(?RecoveryDeadline $deadline, callable $callback): mixed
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
    private function withReadTimeout(float $seconds, callable $callback): mixed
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
