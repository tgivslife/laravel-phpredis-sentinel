<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections\Concerns;

use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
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
     * The blocking pops, and the argument each takes its timeout in: an index, or -1 for the last argument, and
     * phpredis's name for it, which a call with named arguments passes it under.
     *
     * @var array<string, array{int, string}>
     */
    protected const array BLOCKING_TIMEOUTS = [
        'blmove' => [4, 'timeout'],
        'blmovem' => [4, 'timeout'],
        'blmpop' => [0, 'timeout'],
        'blpop' => [-1, 'timeout_or_key'],
        'brpop' => [-1, 'timeout_or_key'],
        'brpoplpush' => [2, 'timeout'],
        'bzmpop' => [0, 'timeout'],
        'bzpopmax' => [-1, 'timeout_or_key'],
        'bzpopmin' => [-1, 'timeout_or_key'],
    ];

    /**
     * What a blocking pop uses for a read timeout that has no limit, as headroom and as a slice's length, in seconds.
     */
    protected const float NO_LIMIT_STANDIN_SECONDS = 2.0;

    /**
     * Where a blocking pop's timeout sits in its arguments, and its value in seconds; null for any other command.
     *
     * A numeric string counts only where phpredis takes one: the pops that take their timeout last refuse it at once,
     * and are left to do so, while the others wait it out.
     *
     * A timeout too long to measure counts as the longest wait there is, and Redis is still sent the one given.
     *
     * @param  array<array-key, mixed>  $parameters
     * @return array{array-key, float}|null
     */
    protected function blockingTimeout(string $method, array $parameters): ?array
    {
        $argument = static::BLOCKING_TIMEOUTS[strtolower($method)] ?? null;

        if ($argument === null || $parameters === []) {
            return null;
        }

        [$position, $name] = $argument;
        $key = match (true) {
            array_key_exists($name, $parameters) => $name,
            $position === -1 => array_key_last($parameters),
            default => $position,
        };
        $timeout = $parameters[$key] ?? null;

        if (is_int($timeout) || is_float($timeout) || ($position !== -1 && is_numeric($timeout))) {
            return [$key, (float) min((float) $timeout, ConnectionSettings::LONGEST_WAIT)];
        }

        return null;
    }

    /**
     * Run a blocking pop that has no timeout as finite waits, one slice each, until a slice is not empty.
     *
     * Each slice is a pop of its own, under a deadline of its own. An empty reply with an error behind it ends the pop.
     * If a slice may have run, it may have taken an element, so the ones after it take that along for the final error.
     *
     * @param  array<array-key, mixed>  $parameters
     */
    protected function popInSlices(string $method, array $parameters, int|string $position): mixed
    {
        $unclearAttempts = 0;

        while (true) {
            $parameters[$position] = $slice = $this->finiteReadTimeout();

            $result = $this->retryOnFailure(
                fn (?RecoveryDeadline $deadline) => $this->pop($method, $parameters, $deadline),
                strtolower($method),
                wait: $slice,
                repeatable: true,
                unclearAttempts: $unclearAttempts,
            );

            if (! static::isEmptyReply($result) || $this->client->getLastError() !== null) {
                return $result;
            }
        }
    }

    /**
     * Run one blocking pop, raising a failover-class error reply an empty reply can hide.
     *
     * Any other error reply, such as WRONGTYPE, stays an empty reply, as in Laravel.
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
            $exception = $this->asMasterMoved($this->client, $exception, $deadline, $this->database) ?? $exception;

            if ($this->retryPolicy->isRetryable($exception)) {
                throw $exception;
            }
        }

        return $result;
    }

    /**
     * Whether a blocking pop came back empty: `[]` from blmovem and the pops that take their timeout last, `false` from
     * the rest.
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
