<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Sentinels, and a replica, out of service, in the two ways a server can be: stopped, when its port refuses at once,
 * or paused, when its port accepts and never answers, so every probe waits out its timeout: a fifth of
 * `sentinel_timeout` at first, 0.1 s by default, and all of it, 0.5 s, only if half of the sentinels or more don't answer.
 */
final class SentinelOutageTest extends IntegrationTestCase
{
    public function test_with_the_first_sentinel_stopped_a_connection_opens_through_the_next_at_once(): void
    {
        Servers::stop(Servers::SENTINELS[0]);

        $seconds = $this->seconds(fn () => $this->assertOpenOnTheMaster());

        $this->assertLessThan(0.5, $seconds);
        $this->assertSame([], $this->logger->warnings(), 'a probe that fails is not a retry');
    }

    public function test_with_the_first_sentinel_paused_a_connection_opens_through_the_next_after_its_timeout(): void
    {
        Servers::pause(Servers::SENTINELS[0]);

        $seconds = $this->seconds(fn () => $this->assertOpenOnTheMaster());

        $this->assertGreaterThan(0.09, $seconds, 'the first probe waited out its timeout');
        $this->assertLessThan(0.4, $seconds);
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_a_sentinel_that_hung_is_asked_last_by_the_next_discovery(): void
    {
        $connection = $this->sentinelConnection(['retry_delay' => 0, 'sentinel_timeout' => 2.5]);
        Servers::pause(Servers::SENTINELS[0]);
        $seconds = [];

        foreach ([1, 2] as $discovery) {
            Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'KILL', 'TYPE', 'normal');
            $seconds[$discovery] = $this->seconds(fn () => $this->assertTrue($connection->ping()));
            $this->assertCount($discovery, $this->logger->warnings(), 'rediscovered');
        }

        $this->assertGreaterThan(0.45, $seconds[1]);
        $this->assertLessThan(0.2, $seconds[2]);
    }

    /**
     * Every sentinel stalls for longer than its first probe waits, as on a machine that is short of time.
     */
    public function test_a_connection_opens_once_sentinels_that_all_stalled_answer(): void
    {
        Servers::pause(...Servers::SENTINELS);

        $child = $this->fork(function (Closure $progress): array {
            $progress('opening');
            $seconds = $this->seconds(fn () => $this->assertOpenOnTheMaster(['sentinel_timeout' => 5.0, 'retry_deadline' => 0]));

            return [$seconds, $this->logger->warnings()];
        });
        $child->waitFor('opening', 5);
        // Past the three first probes, of a second each, and into the next one.
        usleep(3_500_000);
        Servers::unpause(...Servers::SENTINELS);
        [$seconds, $warnings] = $child->result(10);

        $this->assertGreaterThan(3.0, $seconds);
        $this->assertSame([], $warnings, 'not a retry');
    }

    public function test_with_every_sentinel_stopped_opening_fails_at_once_naming_every_sentinel(): void
    {
        Servers::stop(...Servers::SENTINELS);

        $seconds = $this->seconds(fn () => $this->assertOpeningFailsNamingEverySentinel());

        $this->assertLessThan(0.5, $seconds);
    }

    public function test_with_every_sentinel_paused_opening_fails_once_every_probe_times_out_naming_every_sentinel(): void
    {
        Servers::pause(...Servers::SENTINELS);

        $seconds = $this->seconds(fn () => $this->assertOpeningFailsNamingEverySentinel());

        $this->assertGreaterThan(1.75, $seconds, 'three probes of 0.1 s, then three of 0.5 s');
        $this->assertLessThan(2.8, $seconds);
    }

    /**
     * A held connection that ran out its budget while its node hung, and so is flagged stale, keeps working on that
     * node once it answers again, although no sentinel does: the rebuild finds none answering, and the old client
     * gets the attempt. Only that operation pays the sentinel round; the next one runs at once.
     */
    public function test_with_every_sentinel_paused_a_held_stale_connection_keeps_working_on_its_node(): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.5, 'retry_attempts' => 1]);
        $this->assertTrue($connection->ping());

        Servers::pause(...Servers::SENTINELS);
        Servers::pause(Servers::MASTER);

        try {
            $connection->ping();
            $this->fail('Expected the budget to run out while the node hangs.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        Servers::unpause(Servers::MASTER);
        $warnings = count($this->logger->warnings());

        $rebuilding = $this->seconds(fn () => $this->assertTrue($connection->ping()));
        $next = $this->seconds(fn () => $this->assertTrue($connection->ping()));

        $this->assertGreaterThan(1.75, $rebuilding, 'the rebuild waited out every probe');
        $this->assertLessThan(2.8, $rebuilding, 'one search, then the old client at once');
        $this->assertCount($warnings, $this->logger->warnings(), 'the old client worked on its first attempt');
        $this->assertLessThan(0.2, $next, 'no sentinel round before the next operation');
        $this->assertSame(Servers::MASTER, $connection->client()->getPort());
    }

    /**
     * The same, the budget run out on commands whose reply phpredis leaves on its way when it gives up waiting: once
     * the node answers again, the next command on the old client gets its own reply, not the late one.
     */
    public function test_with_every_sentinel_paused_a_reply_that_comes_late_is_not_taken_for_the_next_commands(): void
    {
        $commands = [
            'EVAL' => static fn (PhpRedisSentinelConnection $c): mixed => $c->eval("return 'the reply to EVAL'", 0),
            'a raw command' => static fn (PhpRedisSentinelConnection $c): mixed => $c->executeRaw(['ECHO', 'the reply to ECHO']),
            'a scan page' => static fn (PhpRedisSentinelConnection $c): mixed => $c->zscan('scores', null),
        ];
        $connections = array_map(fn (): PhpRedisSentinelConnection => $this->sentinelConnection(
            ['read_timeout' => 0.5, 'sentinel_timeout' => 0.2, 'retry_attempts' => 0],
        ), $commands);
        $connections['EVAL']->set('mine', 'my own value');
        $connections['EVAL']->zadd('scores', 1, 'member');

        Servers::pause(...Servers::SENTINELS);
        Servers::pause(Servers::MASTER);

        foreach ($commands as $name => $command) {
            try {
                $command($connections[$name]);
                $this->fail("Expected the budget to run out on {$name} while the node hangs.");
            } catch (SentinelFailoverException) {
                // Flagged stale on the way out.
            }
        }

        Servers::unpause(Servers::MASTER);

        foreach ($connections as $name => $connection) {
            $this->assertSame('my own value', $connection->get('mine'), "after {$name}");
            $this->assertSame(Servers::MASTER, $connection->client()->getPort());
        }
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): void, Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function subscriptions(): iterable
    {
        yield 'subscribe' => [
            static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->subscribe('news', $handler),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->client()->unsubscribe(['news']),
        ];
        yield 'psubscribe' => [
            static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->psubscribe('new*', $handler),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->client()->punsubscribe(['new*']),
        ];
    }

    /**
     * A subscriber's connection is lost, as an output buffer that overflows loses it, while its node is up: it listens
     * again on the client it has, on which phpredis would otherwise answer the subscription at once.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     * @param  Closure(PhpRedisSentinelConnection): mixed  $unsubscribe
     */
    #[DataProvider('subscriptions')]
    public function test_with_every_sentinel_stopped_a_subscriber_that_loses_its_connection_listens_again(Closure $subscribe, Closure $unsubscribe): void
    {
        $child = $this->fork(function () use ($subscribe, $unsubscribe): array {
            $connection = $this->sentinelConnection();
            $received = [];

            $subscribe($connection, static function (string $message) use ($connection, $unsubscribe, &$received): void {
                $received[] = $message;
                $unsubscribe($connection);
            });

            return [
                'received' => $received,
                'port' => $connection->client()->getPort(),
                'warnings' => count($this->logger->warnings()),
            ];
        });

        $master = Servers::node(Servers::MASTER);
        $subscribed = static fn (): bool => Servers::subscribers(Servers::MASTER, 'news') > 0 || $master->pubsub('numpat') > 0;

        Servers::waitUntil($subscribed, 5, 'the subscription');
        Servers::stop(...Servers::SENTINELS);
        $master->rawCommand('CLIENT', 'KILL', 'TYPE', 'pubsub');

        Servers::waitUntil($subscribed, 5, 'the subscription after the loss');
        $master->publish('news', 'after the loss');

        $this->assertSame(['received' => ['after the loss'], 'port' => Servers::MASTER, 'warnings' => 1], $child->result(5));
    }

    /**
     * A sentinel that does not monitor the service answers, with no master: the next one is asked.
     */
    public function test_an_unknown_service_on_the_first_sentinel_does_not_stop_discovery(): void
    {
        // Changes a sentinel's configuration, which differences() sees, so the next test's setUp() resets it.
        $this->assertTrue(Servers::node(Servers::SENTINELS[0])->rawCommand('SENTINEL', 'REMOVE', Servers::SERVICE));

        $this->assertOpenOnTheMaster();
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * The first sentinel names a node that is gone: the next one is asked within the same attempt.
     */
    public function test_an_outdated_first_sentinel_that_names_a_dead_node_does_not_block_opening(): void
    {
        $this->outdateTheFirstSentinel(6399);

        $seconds = $this->seconds(fn () => $this->assertOpenOnTheMaster());

        $this->assertLessThan(0.5, $seconds);
        $this->assertSame([], $this->logger->warnings(), 'not a retry');
    }

    /**
     * The first sentinel names a replica, which answers reads, so only a write finds out. The retry's role check
     * refuses the replica, and the next sentinel is asked.
     */
    public function test_an_outdated_first_sentinel_that_names_a_replica_does_not_block_writing(): void
    {
        $this->outdateTheFirstSentinel(Servers::REPLICAS[0]);

        $connection = $this->sentinelConnection();

        $this->assertTrue($connection->set('written', '1'));
        $this->assertSame(Servers::MASTER, $connection->client()->getPort());
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
    }

    public function test_with_a_replica_stopped_a_failover_promotes_the_other_and_a_held_connection_follows(): void
    {
        $connection = $this->sentinelConnection();
        $this->assertTrue($connection->ping());

        Servers::stop(Servers::REPLICAS[0]);
        $this->assertTrue($connection->set('before', '1'), 'the master is unaffected');
        $this->assertSame([], $this->logger->warnings());

        $master = $this->failOverAndWaitForTheDemotion();

        $this->assertSame(Servers::REPLICAS[1], $master, 'the replica still up');
        $this->assertTrue($connection->set('after', '1'));
        $this->assertSame($master, $connection->client()->getPort());
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
    }

    /**
     * Have the first sentinel name the node on the given port as the master, and keep the others from correcting it:
     * they do so by publishing to it. differences() sees the change, so the next test's setUp() resets the servers.
     */
    private function outdateTheFirstSentinel(int $port): void
    {
        $sentinel = Servers::node(Servers::SENTINELS[0]);

        $this->assertTrue($sentinel->rawCommand('ACL', 'SETUSER', 'default', '-publish'));
        $this->assertTrue($sentinel->rawCommand('SENTINEL', 'REMOVE', Servers::SERVICE));
        $this->assertTrue($sentinel->rawCommand('SENTINEL', 'MONITOR', Servers::SERVICE, Servers::HOST, (string) $port, '2'));
        $this->assertSame($port, Servers::namedMaster());
    }

    /**
     * @param  array<string, mixed>  $settings
     */
    private function assertOpenOnTheMaster(array $settings = []): void
    {
        $this->assertSame(Servers::MASTER, $this->sentinelConnection($settings)->client()->getPort());
    }

    private function assertOpeningFailsNamingEverySentinel(): void
    {
        try {
            $this->sentinelConnection();
            $this->fail('Expected opening to fail.');
        } catch (SentinelDiscoveryException $exception) {
            $this->assertFalse($exception->anySentinelAnswered);

            foreach (Servers::SENTINELS as $port) {
                $this->assertStringContainsString(Servers::HOST.":{$port} (", $exception->getMessage());
            }
        }

        $this->assertSame([], $this->logger->warnings(), 'not retried');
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
