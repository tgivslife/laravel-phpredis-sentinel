<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections\Concerns;

use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Support\ReadTimeout;

/**
 * The connection's blocking pops, which wait longer than the read timeout by design.
 *
 * One with a timeout waits it out; one without is run as finite waits, so that a hung master is still noticed.
 *
 * @internal
 */
trait RunsBlockingPops
{
    /**
     * The blocking pops, and the argument each takes its timeout in: an index, or -1 for the last argument.
     *
     * @var array<string, int>
     */
    protected const array BLOCKING_TIMEOUT_POSITIONS = [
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
    protected const float NO_LIMIT_STANDIN_SECONDS = 2.0;

    /**
     * Where a blocking pop's timeout sits in its arguments, and its value in seconds; null for any other command.
     *
     * A numeric string counts only where phpredis takes one: brpoplpush, blmove, blmpop and bzmpop wait it out,
     * while the pops that take their timeout last refuse it at once, and are left to do so.
     *
     * @param  array<array-key, mixed>  $parameters
     * @return array{array-key, float}|null
     */
    protected function blockingTimeout(string $method, array $parameters): ?array
    {
        $position = static::BLOCKING_TIMEOUT_POSITIONS[strtolower($method)] ?? null;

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
    protected function popInSlices(string $method, array $parameters, int|string $position): mixed
    {
        while (true) {
            $parameters[$position] = $slice = $this->finiteReadTimeout();

            $result = $this->retryOnFailure(
                fn (?RecoveryDeadline $deadline) => $this->pop($method, $parameters, $deadline),
                strtolower($method),
                wait: $slice,
                repeatable: true,
            );

            if (! static::isEmptyReply($result) || $this->client->getLastError() !== null) {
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
    protected function pop(string $method, array $parameters, ?RecoveryDeadline $deadline): mixed
    {
        $this->client->clearLastError();

        $result = $this->runCommand($method, $parameters);

        if (static::isEmptyReply($result) && ($error = $this->client->getLastError()) !== null) {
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
    protected static function isEmptyReply(mixed $result): bool
    {
        return $result === false || $result === null || $result === [];
    }

    /**
     * A blocking pop's read timeout: its wait plus the socket's own read timeout as headroom, cut to the deadline.
     *
     * The deadline has moved later by the wait, so only the headroom is cut, unless a stale rebuild spent the budget.
     * The result is then at most the wait, and the caller refuses the pop.
     */
    protected function blockingReadTimeout(?RecoveryDeadline $deadline, float $wait): float
    {
        $timeout = $wait + $this->finiteReadTimeout();

        return $deadline?->clamp($timeout) ?? $timeout;
    }

    /**
     * The socket's own read timeout, or 2.0 s when it has no limit: a blocking pop's headroom, and a slice's length.
     *
     * Without a limit the headroom would end the read before the wait does, and a slice would never end.
     */
    protected function finiteReadTimeout(): float
    {
        $configured = ReadTimeout::effective($this->client->getOption(Redis::OPT_READ_TIMEOUT));

        return $configured > 0 ? $configured : static::NO_LIMIT_STANDIN_SECONDS;
    }
}
