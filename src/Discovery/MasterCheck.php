<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Discovery;

use Closure;
use Redis;
use Tgi\LaravelPhpRedisSentinel\Recovery\MonotonicClock;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Throwable;

/**
 * Asks the sentinels now and then which node is the master, so that a connection held open leaves one that has been
 * replaced.
 *
 * After a planned failover Redis lets the old master take writes for about 10 s more, and drops them when it becomes a
 * replica; only then does it close its clients, which is the first they hear of it.
 *
 * A node counts as the master once more than half of the configured sentinels name it. A failover takes that many
 * too, and no sentinel goes back to an older one, so one that is outdated cannot take a connection back.
 *
 * A check delays the command it runs before by `sentinel_timeout` at most, opening the new client included. The more it
 * took, the longer until the next one, and a sentinel that did not answer is asked last from then on.
 *
 * One check serves every connection of the process that has the same settings.
 *
 * @internal
 */
class MasterCheck
{
    /**
     * How many times as long as a check took the process goes without another: at most a twentieth of its time goes
     * into them.
     */
    protected const int REST = 20;

    /**
     * The node most sentinels named at the last check; null if they named none, or it has been found wrong since.
     *
     * @var array{0: string, 1: int}|null
     */
    protected ?array $master = null;

    /**
     * When the next check is due, in nanoseconds on the clock.
     */
    protected int $dueAt;

    /**
     * @param  array<int, array{0: string, 1: int}>  $hosts  The sentinels, in the order they are asked.
     * @param  int  $intervalMs  How often they are asked, in milliseconds.
     * @param  float  $timeout  How long a check may take, in seconds.
     */
    public function __construct(
        protected array $hosts,
        protected readonly int $intervalMs,
        protected readonly float $timeout,
        protected readonly MonotonicClock $clock,
    ) {
        $this->dueAt = $clock->now() + $intervalMs * 1_000_000;
    }

    /**
     * The client in use, or a client of the new master if the master has moved.
     *
     * Nothing is raised: a check that fails leaves the connection where it is, as does a new master that cannot be used
     * yet, until the next one is due.
     *
     * @param  array{0: string, 1: int}|null  $node  The node the client is on.
     * @param  Closure(string, int, RecoveryDeadline): (array{0: string, 1: int}|null)  $ask  The master one sentinel
     *                                                                                        names, or null.
     * @param  Closure(string, int, RecoveryDeadline): Redis  $open  Opens a client of the new master, which has to call
     *                                                               itself one.
     */
    public function follow(Redis $client, ?array $node, Closure $ask, Closure $open): Redis
    {
        $startedAt = $this->clock->now();
        $due = $startedAt >= $this->dueAt;

        if (! $due && ($this->master === null || $this->master === $node)) {
            return $client;
        }

        $deadline = RecoveryDeadline::after($this->clock, $startedAt, (int) ceil($this->timeout * 1000));

        try {
            if ($due) {
                $this->master = $this->namedByMost($ask, $deadline);
            }

            return $this->master === null || $this->master === $node
                ? $client
                : $open($this->master[0], $this->master[1], $deadline);
        } catch (Throwable) {
            $this->master = null;

            return $client;
        } finally {
            $now = $this->clock->now();
            $this->dueAt = $now + max($this->intervalMs * 1_000_000, static::REST * ($now - $startedAt));
        }
    }

    /**
     * Take note of where a connection has found the master since: the last answer, if another, may be the older one.
     *
     * @param  array{0: string, 1: int}  $node
     */
    public function foundOn(array $node): void
    {
        if ($this->master !== $node) {
            $this->master = null;
        }
    }

    /**
     * The node that more than half of the sentinels name, or null when there is none.
     *
     * @param  Closure(string, int, RecoveryDeadline): (array{0: string, 1: int}|null)  $ask
     * @return array{0: string, 1: int}|null
     */
    protected function namedByMost(Closure $ask, RecoveryDeadline $deadline): ?array
    {
        $most = intdiv(count($this->hosts), 2) + 1;
        $named = [];

        foreach ($this->hosts as $key => [$host, $port]) {
            if ($deadline->spent()) {
                break;
            }

            $master = $ask($host, $port, $deadline);

            if ($master === null) {
                unset($this->hosts[$key]);
                $this->hosts[] = [$host, $port];

                continue;
            }

            $named[] = $master;

            if (count(array_keys($named, $master, true)) >= $most) {
                return $master;
            }
        }

        return null;
    }
}
