<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * The master killed outright, as a crash would: no SENTINEL FAILOVER, so the sentinels first have to notice it is down
 * (down-after-milliseconds 5000 in docker/compose.yaml) and then elect a replica. Until then they keep naming the dead
 * master, whose port refuses connections, and every attempt fails fast.
 *
 * The deadline here covers that detection; one shorter than the failover is a separate case.
 */
final class MasterDeathTest extends IntegrationTestCase
{
    private const int DEADLINE_MS = 15_000;

    private const array SETTINGS = ['retry_attempts' => 100, 'retry_delay' => 250, 'retry_deadline' => self::DEADLINE_MS];

    public function test_a_held_connection_recovers_on_the_new_master_within_the_deadline(): void
    {
        $connection = $this->sentinelConnection(self::SETTINGS);
        $this->assertTrue($connection->ping(), 'held: open on the master');

        Servers::kill(Servers::MASTER);
        $started = hrtime(true);
        $this->assertTrue($connection->set('after', 'held'));
        $seconds = (hrtime(true) - $started) / 1e9;

        $master = $this->electedMaster();
        $this->assertSame($master, $connection->client()->getPort());
        $this->assertSame('held', Servers::node($master)->get('after'));
        $this->assertLessThan(self::DEADLINE_MS / 1000, $seconds);
        $this->assertNotSame([], $this->logger->warnings(), 'recovered by retrying, not by chance');
    }

    public function test_a_cold_connection_opened_during_the_outage_opens_on_the_new_master_within_the_deadline(): void
    {
        Servers::kill(Servers::MASTER);

        // Opened after the kill with nothing cached, as a new php-fpm request would be: it recovers while connecting.
        $started = hrtime(true);
        $connection = $this->sentinelConnection(self::SETTINGS);
        $seconds = (hrtime(true) - $started) / 1e9;

        $master = $this->electedMaster();
        $this->assertSame($master, $connection->client()->getPort());
        $this->assertTrue($connection->set('after', 'cold'));
        $this->assertLessThan(self::DEADLINE_MS / 1000, $seconds);
        $this->assertNotSame([], $this->logger->warnings(), 'recovered by retrying, not by chance');
    }

    /**
     * A subscription has no deadline: its attempts have to last until the sentinels have named a new master, which the
     * three it has by default do not.
     */
    public function test_a_held_subscriber_with_enough_retries_goes_on_on_the_new_master(): void
    {
        $child = $this->fork(function (Closure $progress): array {
            $connection = $this->sentinelConnection(self::SETTINGS);
            $received = [];

            $connection->subscribe('news', static function (string $message) use ($connection, $progress, &$received): void {
                $received[] = $message;
                $progress("received {$message}");

                if ($message === 'after') {
                    $connection->unsubscribe('news');
                }
            });

            return ['received' => $received, 'port' => $connection->client()->getPort(), 'warnings' => $this->logger->warnings()];
        });
        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'news') > 0, 5, 'the subscription');
        Servers::node(Servers::MASTER)->publish('news', 'before');
        $child->waitFor('received before', 5);

        Servers::kill(Servers::MASTER);
        Servers::waitUntil(
            static fn (): bool => in_array(Servers::namedMaster(), Servers::REPLICAS, true),
            self::RECOVERY_SECONDS,
            'a new master',
        );
        $master = Servers::namedMaster();
        Servers::waitUntil(static fn (): bool => Servers::subscribers($master, 'news') > 0, 5, "a subscriber on {$master}");
        Servers::node($master)->publish('news', 'after');
        $result = $child->result(5);

        $this->assertSame(['before', 'after'], $result['received']);
        $this->assertSame($master, $result['port']);
        $this->assertGreaterThan(3, count($result['warnings']), 'more retries than the default');
    }

    /**
     * The master the sentinels elected in place of the dead one, as the first sentinel names it. A connection can be
     * on it a moment sooner: while the first still names the dead one, the next sentinel is asked.
     */
    private function electedMaster(): int
    {
        Servers::waitUntil(
            fn (): bool => in_array(Servers::namedMaster(), Servers::REPLICAS, true),
            5,
            'the first sentinel to name a replica',
        );

        return Servers::namedMaster();
    }
}
