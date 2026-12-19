<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use Redis;
use ReflectionProperty;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisSentinelConnector;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Child;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Connections held across one SENTINEL FAILOVER after another follow each of them, and keep nothing per failover: no
 * socket, no memory, no attempt counted against the next one.
 *
 * Two forked children hold the connections, as long-lived processes that store nothing per round themselves, so what
 * they measure can be compared from round to round. They report it as progress lines, which the test keeps.
 *
 * Not in the `failover` group, although built around SENTINEL FAILOVER: CI's job for that group is the longer one.
 */
final class RepeatedFailoversTest extends IntegrationTestCase
{
    /**
     * More than the 3 retries of the default budget, which a subscriber that kept counting would run out of.
     *
     * A round takes about 16 s. A list gaining a small value per round shows in memory only at its ninth, PHP having
     * allocated the first eight slots at once: to look for one, raise this for a run by hand.
     */
    private const int ROUNDS = 5;

    private const string CHANNEL = 'rounds';

    /**
     * The connections the worker holds, by the name of their clients. The two that ask do so by default, every second,
     * whether the master has moved.
     *
     * @var list<string>
     */
    private const array HELD_BY_THE_WORKER = ['plain', 'persistent', 'asking', 'asking-persistent'];

    /**
     * The sockets a sentinel has when no client is left open: one from each of its two peers, and the one that asks.
     */
    private const int SENTINEL_CLIENTS = 3;

    /**
     * In a process of its own: a child forked from the suite's inherits what earlier tests left open, in applications
     * not collected yet and in phpredis's pool of persistent sockets, and what it uses changes as that goes.
     */
    #[RunInSeparateProcess]
    public function test_held_connections_follow_every_failover_and_nothing_grows(): void
    {
        $children = ['worker' => $this->worker(), 'subscriber' => $this->subscriber()];
        $memory = ['worker' => [], 'subscriber' => []];

        // Round 0 runs on the first master, before any failover.
        for ($round = 0; $round <= self::ROUNDS; $round++) {
            $master = $round === 0 ? Servers::MASTER : $this->failOverAgain();
            $value = self::value($round);
            $retries = $round === 0 ? 0 : 1;

            Servers::waitUntil(fn (): bool => Servers::subscribers($master, self::CHANNEL) > 0, self::RECOVERY_SECONDS, "the subscriber on {$master}");
            Servers::node($master)->publish(self::CHANNEL, $value);

            $work = $this->report($children['worker']);
            $this->assertSame(array_fill_keys([...self::HELD_BY_THE_WORKER, 'later'], $master), $work['ports'], "round {$round}");
            $this->assertSame([[Servers::HOST, $master]], $work['cached_masters'], "round {$round}");
            $this->assertRetried($retries, $work['warnings']['plain'], 'Connection lost');
            $this->assertRetried($retries, $work['warnings']['persistent'], 'Connection lost');
            $this->assertSame([], $work['warnings']['asking'], "round {$round}");
            $this->assertSame([], $work['warnings']['asking-persistent'], "round {$round}");
            $this->assertSame([], $work['warnings']['later'], "round {$round}: the cached master is the current one");
            $this->assertSame(
                array_fill(0, 2 * $retries, 'Redis sentinel connection [default]: the master has moved, continuing on '.Servers::HOST.":{$master}"),
                $work['moves'],
                "round {$round}: the two that ask, once each",
            );

            $received = $this->report($children['subscriber']);
            $this->assertSame([$value, $master], [$received['message'], $received['port']], "round {$round}");
            $this->assertRetried($retries, $received['warnings'], 'read error on connection');

            // Read before the servers are: here a child that failed says why, there its clients would only be missing.
            $usage = array_map($this->report(...), $children);

            $this->assertOnlyTheHeldClientsAreOpen($master);

            $this->assertSame(
                ['worker' => count(self::HELD_BY_THE_WORKER), 'subscriber' => 1],
                array_map(static fn (array $used): int => $used['descriptors'], $usage),
                "round {$round}: one descriptor for each connection held",
            );

            foreach ($usage as $name => $used) {
                $memory[$name][] = $used['memory'];
            }
        }

        $written = [...self::HELD_BY_THE_WORKER, 'later'];
        $this->assertSame(array_fill(0, count($written), $value), Servers::node($master)->mGet($written));

        // Only now: a subscriber gone earlier would be missing from the servers' clients above.
        Servers::node($master)->publish(self::CHANNEL, 'stop');
        $this->assertSame(1.0, $children['subscriber']->result(5), 'the read timeout is back');

        // The first failover loads the code that recovers; from the second on nothing new is needed.
        foreach ($memory as $name => $bytes) {
            $this->assertCount(1, array_unique(array_slice($bytes, 2)), "{$name}, memory by round: ".implode(', ', $bytes));
        }
    }

    /**
     * A process that writes the round's number through a plain and a persistent connection held all along, once the
     * node they are on is demoted, and through one opened after it, as a later request in the same process would be.
     *
     * Two more connections, one plain and one persistent, ask whether the master has moved, and write all through the
     * failover, so that they leave the old master while their sockets to it are still open.
     *
     * It reports twice a round: what it did, then what it uses. It goes on until the test ends and kills it.
     */
    private function worker(): Child
    {
        return $this->fork(function (Closure $progress): never {
            $inherited = self::descriptors();
            $held = [];

            foreach (self::HELD_BY_THE_WORKER as $name) {
                $held[$name] = $this->sentinelConnection([
                    'name' => $name,
                    'persistent' => str_ends_with($name, 'persistent'),
                    'sentinel_check_interval' => str_starts_with($name, 'asking') ? 1000 : 0,
                ]);
            }

            for ($round = 0; ; $round++) {
                if ($round > 0) {
                    $port = $held['plain']->client()->getPort();
                    Servers::waitUntil(function () use ($held, $port): bool {
                        $held['asking']->set('meanwhile', 'asking');
                        $held['asking-persistent']->set('meanwhile', 'asking-persistent');

                        return Servers::role($port) === 'slave';
                    }, 60, "the demotion of {$port}");
                }

                $progress($this->work($held, self::value($round)));
                $progress(self::usage($inherited));
            }
        });
    }

    /**
     * @param  array<string, PhpRedisSentinelConnection>  $held
     */
    private function work(array $held, string $value): string
    {
        $ports = $warnings = [];

        $write = function (string $name, PhpRedisSentinelConnection $connection) use ($value, &$ports, &$warnings): void {
            $connection->set($name, $value);
            $ports[$name] = $connection->client()->getPort();
            $warnings[$name] = $this->logger->takeWarnings();
        };

        foreach ($held as $name => $connection) {
            $write($name, $connection);
        }

        // Opened only now: it takes the master the held ones cached when they recovered, with no discovery of its own.
        $later = $this->sentinelConnection();
        $write('later', $later);
        $later->disconnect();

        return json_encode([
            'ports' => $ports,
            'warnings' => $warnings,
            'moves' => $this->logger->takeInfos(),
            'cached_masters' => array_values((new ReflectionProperty(PhpRedisSentinelConnector::class, 'resolvedMasters'))->getValue()),
        ], JSON_THROW_ON_ERROR);
    }

    /**
     * A process in one subscribe() for the whole test, so every failover passes through one run of the retry loop.
     *
     * It reports twice a message, as the worker does a round, and leaves on `stop`, returning its read timeout.
     */
    private function subscriber(): Child
    {
        return $this->fork(function (Closure $progress): float {
            $inherited = self::descriptors();
            $connection = $this->sentinelConnection(['name' => 'subscriber', 'read_timeout' => 1.0]);

            $connection->subscribe(self::CHANNEL, function (string $message) use ($connection, $progress, $inherited): void {
                if ($message === 'stop') {
                    $connection->client()->unsubscribe([self::CHANNEL]);

                    return;
                }

                $progress(json_encode([
                    'message' => $message,
                    'port' => $connection->client()->getPort(),
                    'warnings' => $this->logger->takeWarnings(),
                ], JSON_THROW_ON_ERROR));
                $progress(self::usage($inherited));
            });

            return $connection->client()->getOption(Redis::OPT_READ_TIMEOUT);
        });
    }

    /**
     * What the process uses now: its memory, and how many descriptors it has open besides those it was forked with.
     *
     * Descriptors are counted first: collecting the cycles would close the sockets of clients leaked in one.
     *
     * @param  list<string>  $inherited
     */
    private static function usage(array $inherited): string
    {
        $descriptors = count(array_diff(self::descriptors(), $inherited));
        gc_collect_cycles();

        return json_encode(['descriptors' => $descriptors, 'memory' => memory_get_usage()], JSON_THROW_ON_ERROR);
    }

    /**
     * What each of the process's descriptors refers to, `socket:[12345]` say.
     *
     * @return list<string>
     */
    private static function descriptors(): array
    {
        // glob()'s own handle is listed too, and closed by the time it is looked at.
        return array_values(array_map(readlink(...), array_filter(glob('/proc/self/fd/*') ?: [], is_link(...))));
    }

    /**
     * The round's number, at one width: PHP shares one-character strings and allocates longer ones, so a number
     * gaining a digit would read as growth.
     */
    private static function value(int $round): string
    {
        return sprintf('%03d', $round);
    }

    private function failOverAgain(): int
    {
        Servers::waitUntil(Servers::readyForFailover(...), self::RECOVERY_SECONDS, 'the servers to be ready for another failover');

        return Servers::failover();
    }

    /**
     * @return array<string, mixed>
     */
    private function report(Child $child): array
    {
        return json_decode($child->nextProgress(self::RECOVERY_SECONDS), true, flags: JSON_THROW_ON_ERROR);
    }

    /**
     * One warning per failover, and a first attempt each time: an incident of its own, not the last one's next retry.
     *
     * @param  list<string>  $warnings
     */
    private function assertRetried(int $times, array $warnings, string $failure): void
    {
        $this->assertCount($times, $warnings, implode("\n", $warnings));

        foreach ($warnings as $warning) {
            $this->assertStringContainsString('(attempt 1/3,', $warning);
            $this->assertStringContainsString($failure, $warning);
        }
    }

    /**
     * The held connections have one client each, on the current master, and no discovery left one on a sentinel.
     */
    private function assertOnlyTheHeldClientsAreOpen(int $master): void
    {
        foreach ([Servers::MASTER, ...Servers::REPLICAS] as $port) {
            $names = [...self::HELD_BY_THE_WORKER, 'subscriber'];
            $held = array_values(array_intersect(Servers::clientNames($port), $names));

            $this->assertEqualsCanonicalizing($port === $master ? $names : [], $held, "the held clients on {$port}");
        }

        // Waited for, not read once: the containers' health checks connect to the sentinels for a moment too.
        foreach (Servers::SENTINELS as $port) {
            Servers::waitUntil(
                fn (): bool => count(Servers::clientNames($port)) === self::SENTINEL_CLIENTS,
                5,
                "sentinel {$port} to have no client but its two peers and the one asking",
            );
        }
    }
}
