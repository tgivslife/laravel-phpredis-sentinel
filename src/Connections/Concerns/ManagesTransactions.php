<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections\Concerns;

use Redis;
use Tgi\LaravelPhpRedisSentinel\Recovery\UnretriedException;
use Throwable;

/**
 * The connection's transactions, pipelines and WATCH.
 *
 * One run with a callback is replayed whole by a retry. One opened by hand ends with its client, so a failure inside it
 * is raised instead.
 *
 * @internal
 */
trait ManagesTransactions
{
    /**
     * Whether the client's socket carries a WATCH sent through the connection. phpredis's mode does not show it.
     *
     * A transaction queued on phpredis directly, in a pipeline() callback say, is not seen: the WATCH it ends still
     * counts, holding back the retries of later commands until the connection sees one end.
     */
    protected bool $watching = false;

    /**
     * Whether the pipeline open by hand holds a transaction's EXEC, queued after the last WATCH: sending it ends that
     * WATCH.
     */
    protected bool $watchEndsWithPipeline = false;

    /**
     * How many bytes phpredis had sent just before transaction() called for its EXEC; null until the attempt gets
     * there.
     */
    protected ?int $sentBeforeExec = null;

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
     * Run a pipeline through the retry loop; without a callback, hand it back open.
     *
     * @param  (callable(Redis): mixed)|null  $callback
     * @param  bool  $repeatable  Whether its commands can safely run twice.
     * @return Redis|array<array-key, mixed>|false
     *
     * @phpstan-return ($callback is null ? Redis : array<array-key, mixed>|false)
     */
    protected function runPipeline(?callable $callback, bool $repeatable = false)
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
    protected function openTransaction()
    {
        try {
            return $this->client->multi();
        } catch (Throwable $exception) {
            if (static::lostWatch($exception) && $this->retryPolicy->isRetryable($exception)) {
                $this->abandonClient();

                throw new UnretriedException($exception);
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
    protected function runOpened($opened, ?callable $callback, bool $pipelined = false)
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
            static::runCallback($opened, $callback);

            if (! $pipelined) {
                $this->sentBeforeExec = static::transferredBytes($opened)[0];
            }

            $sends = $pipelined && $opened->getMode() === Redis::PIPELINE;
            $start = microtime(true);
            $result = $opened->exec();

            if ($result === false && $sends) {
                static::raiseIfCutOff($opened, 'exec', microtime(true) - $start);
            }
        } catch (Throwable $exception) {
            if ($opened->getMode() !== Redis::ATOMIC) {
                static::discardOrClose($opened);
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
     * Run the callback of a pipeline or transaction, letting an error of its own through the retry loop.
     *
     * The loop goes by the message, and an application's error can read like a failover: a missing array key named
     * `socket`, or another server that refuses a connection.
     *
     * @param  Redis  $opened  Untyped, as Laravel's `$client` property is.
     */
    protected static function runCallback($opened, callable $callback): void
    {
        try {
            $callback($opened);
        } catch (Throwable $exception) {
            throw static::failedOn($opened, $exception) ? $exception : new UnretriedException($exception);
        }
    }

    /**
     * Run a WATCH, which counts as soon as it is queued in a pipeline, since the server runs it with the pipeline. One
     * queued in a transaction, which Redis refuses, counts too, until the transaction ends.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function startWatch(string $method, array $parameters): mixed
    {
        $result = $this->runWithRetries($method, $parameters);

        if ($result !== false) {
            // Not one an EXEC queued before it ends.
            $this->watching = true;
            $this->watchEndsWithPipeline = false;
        }

        return $result;
    }

    /**
     * Run an UNWATCH.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function endWatch(string $method, array $parameters): mixed
    {
        $result = $this->runWithRetries($method, $parameters);

        $this->watching = false;

        return $result;
    }

    /**
     * Run the EXEC or DISCARD of a transaction opened by hand, which ends a WATCH whatever its reply, even when raised.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function endTransaction(string $method, array $parameters): mixed
    {
        try {
            return $this->runWithRetries($method, $parameters);
        } finally {
            $this->watching = false;
        }
    }

    /**
     * Run an EXEC in a pipeline opened by hand: the pipeline's own, which sends it, or that of a transaction inside it,
     * which is only queued, and ends a WATCH once the pipeline is sent.
     *
     * One that sends it and fails, or answers false, may leave replies unread: see giveUpOutOfStep(). Raised, it leaves
     * the socket closed or lost, which ends a WATCH too, as openedByHand() finds. Laravel's command events are
     * dispatched before that, so a listener that runs a command on this connection would read those replies, unless the
     * pipeline came from pipeline(), whose client every operation checks first: see reclaimHandedOut().
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function sendPipeline(string $method, array $parameters): mixed
    {
        $client = $this->client;

        try {
            $result = $this->runWithRetries($method, $parameters);
        } catch (Throwable $exception) {
            $this->giveUpOutOfStep($client);

            throw $exception;
        }

        // Only queued: phpredis hands back the client.
        if ($result === $client) {
            $this->watchEndsWithPipeline = true;

            return $result;
        }

        $this->handedOut = null;

        if ($result === false) {
            $this->giveUpOutOfStep($client);
        }

        $this->watching = $this->watching && ! $this->watchEndsWithPipeline;
        $this->watchEndsWithPipeline = false;

        return $result;
    }

    /**
     * Run the DISCARD of a pipeline opened by hand, which drops a transaction's EXEC queued in it.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function dropPipeline(string $method, array $parameters): mixed
    {
        $result = $this->runWithRetries($method, $parameters);

        $this->watchEndsWithPipeline = false;

        return $result;
    }

    /**
     * Whether the client has a transaction, pipeline or WATCH opened by hand: a retry would run on a new client,
     * outside it.
     *
     * A WATCH ends with its socket, and the flag is cleared here: phpredis reconnects on the next command, to a socket
     * that watches nothing. A socket that died unnoticed still reports connected, and its WATCH counts as lost.
     */
    protected function openedByHand(): bool
    {
        if ($this->watching && ! $this->client->isConnected()) {
            $this->watching = false;
        }

        return $this->client->getMode() !== Redis::ATOMIC || $this->watching;
    }

    /**
     * Give up on a client whose transaction, pipeline or WATCH a failure has broken; the next operation rebuilds it.
     *
     * What is still open on it is ended as far as the socket allows: a transaction is discarded, which ends a WATCH
     * too; a pipeline is dropped, and a WATCH it leaves on the server is ended, since a persistent socket would carry
     * it into the next connection. Each is best-effort: the socket may be gone.
     */
    protected function abandonClient(): void
    {
        $client = $this->client;
        $mode = $client->getMode();

        if ($mode === Redis::MULTI) {
            static::discardOrClose($client);
        } else {
            // A pipeline's DISCARD only drops what it queued here; the server has seen none of it.
            if ($mode === Redis::PIPELINE) {
                $client->discard();
            }

            if ($this->watching && $client->isConnected()) {
                static::bestEffort(fn () => $client->unwatch());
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
    protected static function discardOrClose($client): void
    {
        static::bestEffort(fn () => $client->discard());

        if ($client->getMode() !== Redis::ATOMIC) {
            static::bestEffort(fn () => $client->close());
        }
    }

    /**
     * Whether phpredis reports the connection lost with a transaction or a WATCH open on it, which it knows of even
     * for a WATCH sent on the client itself.
     */
    protected static function lostWatch(Throwable $exception): bool
    {
        return str_contains($exception->getMessage(), 'MULTI/watching mode');
    }
}
