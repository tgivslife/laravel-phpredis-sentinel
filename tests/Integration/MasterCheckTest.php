<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\Group;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A connection held open that asks the sentinels every `sentinel_check_interval` whether the master has moved, here
 * mostly by default, every second. Redis lets the old master of a planned failover take writes for about 10 s more, and
 * drops them when it becomes a replica.
 */
final class MasterCheckTest extends IntegrationTestCase
{
    /**
     * How long a connection may go on writing to the old master: the second until it asks, and the moment the
     * sentinels take to agree, with room to spare for a slow runner.
     */
    private const float FOLLOWS_WITHIN_SECONDS = 2.5;

    #[Group('failover')]
    public function test_a_held_connection_leaves_the_old_master_long_before_it_is_demoted(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 1000]);
        $connection->set('before', '1');

        $master = Servers::failover();
        $named = hrtime(true);
        $written = [];

        for ($i = 0; Servers::role(Servers::MASTER) === 'master'; $i++) {
            $seconds = (hrtime(true) - $named) / 1e9;
            $this->assertTrue($connection->set("write:{$i}", '1'));
            $written["write:{$i}"] = $seconds;
            usleep(5000);
        }

        $this->assertSame($master, $connection->client()->getPort());
        $this->assertSame([], $this->logger->warnings(), 'no command failed');
        $this->assertSame(
            ["Redis sentinel connection [default]: the master has moved, continuing on 127.0.0.1:{$master}"],
            $this->logger->infos(),
        );

        $this->assertGreaterThan(5.0, max($written), 'the old master took writes for long after');
        $stored = Servers::node($master)->mGet(array_keys($written));
        $this->assertIsArray($stored);
        $lost = array_filter(array_combine(array_keys($written), $stored), static fn (mixed $value): bool => $value === false);
        $this->assertLessThan(self::FOLLOWS_WITHIN_SECONDS, max([0.0, ...array_intersect_key($written, $lost)]), 'when the last write was lost');
    }

    /**
     * A health check has the retries off. On the old master it would pass until that is demoted, and then fail once.
     * One that opens a connection each time would never leave it, as the process keeps the master's address.
     */
    #[Group('failover')]
    public function test_a_health_check_leaves_the_old_master_too(): void
    {
        $settings = ['sentinel_check_interval' => 1000];
        $held = $this->sentinelConnection($settings);

        $master = Servers::failover();
        usleep(1_100_000);

        foreach (['opened for the check' => $this->sentinelConnection($settings), 'held' => $held] as $which => $connection) {
            $this->assertSame(Servers::MASTER, $connection->client()->getPort(), $which);
            $this->assertTrue(PhpRedisSentinel::withoutRetries(static fn (): mixed => $connection->ping()));
            $this->assertSame($master, $connection->client()->getPort(), $which);
        }

        $this->assertSame('master', Servers::role(Servers::MASTER), 'not demoted yet');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * What follows a WATCH sent on phpredis itself, which the connection does not see, would run on the new master,
     * which watches nothing.
     */
    #[Group('failover')]
    public function test_a_watch_sent_on_phpredis_is_raised_as_lost_when_the_connection_moves(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 1000]);
        $connection->set('stock', '1');
        $connection->client()->watch('stock');

        $master = Servers::failover();
        usleep(1_100_000);

        try {
            $connection->transaction(static fn (object $multi): mixed => $multi->set('stock', '0'));
            $this->fail('Expected the lost WATCH to be raised.');
        } catch (RedisException $exception) {
            $this->assertSame('Connection lost and socket is in MULTI/watching mode', $exception->getMessage());
        }

        $this->assertSame('1', $connection->get('stock'));
        $this->assertSame($master, $connection->client()->getPort());
        $this->assertSame([], $this->logger->warnings(), 'not retried');
    }

    /**
     * Two nodes call themselves the master, as after a failover, and the first sentinel is outdated. A connection that
     * opens through it is on the old one until it has asked the others, and stays with them.
     */
    public function test_an_outdated_first_sentinel_does_not_keep_the_connection_on_the_old_master(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 100]);
        $this->nameAnotherMaster(Servers::REPLICAS[0], Servers::SENTINELS[1], Servers::SENTINELS[2]);
        $this->assertSame(Servers::MASTER, Servers::namedMaster(), 'by the first sentinel');
        $this->assertSame(Servers::MASTER, $connection->client()->getPort());

        // For ten checks.
        for ($i = 0; $i < 10; $i++) {
            usleep(110_000);
            $connection->set('k', 'v');
            $this->assertSame(Servers::REPLICAS[0], $connection->client()->getPort(), "check {$i}");
        }

        $this->assertSame('master', Servers::role(Servers::MASTER), 'the old one all along');
        $this->assertCount(1, $this->logger->infos(), implode("\n", $this->logger->infos()));
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_one_sentinel_of_three_does_not_move_the_connection(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 100]);
        $this->nameAnotherMaster(Servers::REPLICAS[0], Servers::SENTINELS[0]);
        $this->assertSame(Servers::REPLICAS[0], Servers::namedMaster(), 'by the first sentinel');

        usleep(110_000);
        $connection->set('k', 'v');

        $this->assertSame(Servers::MASTER, $connection->client()->getPort());
        $this->assertSame([], $this->logger->infos());
    }

    /**
     * A check waits for a hung sentinel as long as `sentinel_timeout`, once: from then on the others are asked first.
     */
    public function test_a_hung_sentinel_delays_one_command_and_no_other(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 100, 'sentinel_timeout' => 0.2]);
        Servers::pause(Servers::SENTINELS[0]);
        usleep(110_000);

        // The timeout is the most a check takes, and PHP rounds what is left of it down to whole milliseconds.
        $this->assertGreaterThan(0.19, $this->seconds(fn () => $connection->set('k', 'v')));

        $slowest = 0.0;

        // Past the next check, which is 20 times as long away as the first one took.
        for ($started = hrtime(true); hrtime(true) - $started < 5e9;) {
            $slowest = max($slowest, $this->seconds(fn () => $connection->set('k', 'v')));
            usleep(10_000);
        }

        $this->assertLessThan(0.1, $slowest);
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_with_every_sentinel_stopped_the_connection_goes_on_without_a_word(): void
    {
        $connection = $this->sentinelConnection(['sentinel_check_interval' => 100]);
        Servers::stop(...Servers::SENTINELS);

        for ($i = 0; $i < 5; $i++) {
            usleep(110_000);
            $this->assertLessThan(0.1, $this->seconds(fn () => $this->assertTrue($connection->set('k', 'v'))));
        }

        $this->assertSame(Servers::MASTER, $connection->client()->getPort());
        $this->assertSame([[], []], [$this->logger->infos(), $this->logger->warnings()]);
    }

    /**
     * Have a replica call itself the master, and the given sentinels name it. They do not correct each other, as no
     * failover has given either side the newer configuration, and turn it back into a replica only after 8 s.
     * differences() sees the change, so the next test's setUp() resets the servers.
     */
    private function nameAnotherMaster(int $port, int ...$sentinels): void
    {
        $this->assertTrue(Servers::node($port)->rawCommand('REPLICAOF', 'NO', 'ONE'));

        foreach ($sentinels as $sentinel) {
            $sentinel = Servers::node($sentinel);

            $this->assertTrue($sentinel->rawCommand('SENTINEL', 'REMOVE', Servers::SERVICE));
            $this->assertTrue($sentinel->rawCommand('SENTINEL', 'MONITOR', Servers::SERVICE, Servers::HOST, (string) $port, '2'));
        }
    }

    /**
     * How long the given code takes to run, in seconds.
     */
    private function seconds(Closure $code): float
    {
        $started = hrtime(true);
        $code();

        return (hrtime(true) - $started) / 1e9;
    }
}
