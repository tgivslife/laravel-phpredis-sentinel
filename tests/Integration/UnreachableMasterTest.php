<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Redis;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Sentinels that name a master at an address the application has no route to, as an internal one can be.
 *
 * They watch it as a service of its own, beside the usual one. The address is a multicast one: Linux refuses a TCP
 * connection to it at once, whatever network the container is on.
 */
final class UnreachableMasterTest extends IntegrationTestCase
{
    private const string SERVICE = 'elsewhere';

    private const string NO_ROUTE = '224.0.0.1';

    protected function tearDown(): void
    {
        foreach (Servers::SENTINELS as $sentinel) {
            self::sentinel($sentinel, 'REMOVE', self::SERVICE);
        }

        parent::tearDown();
    }

    public function test_the_failure_names_the_address(): void
    {
        foreach (Servers::SENTINELS as $sentinel) {
            self::sentinel($sentinel, 'MONITOR', self::SERVICE, self::NO_ROUTE, '6379', '2');
        }

        $this->expectException(SentinelFailoverException::class);
        // Without the "is" on musl, the C library of Alpine.
        $this->expectExceptionMessageMatches('/for service \[elsewhere\] can be used: 224\.0\.0\.1:6379 \(Network (is )?unreachable\)/');

        $this->sentinelConnection(['sentinel_service' => self::SERVICE]);
    }

    public function test_a_connection_opens_on_the_master_the_next_sentinel_names(): void
    {
        [$first, $second, $third] = Servers::SENTINELS;
        self::sentinel($first, 'MONITOR', self::SERVICE, self::NO_ROUTE, '6379', '2');
        self::sentinel($second, 'MONITOR', self::SERVICE, Servers::HOST, (string) Servers::MASTER, '2');
        self::sentinel($third, 'MONITOR', self::SERVICE, Servers::HOST, (string) Servers::MASTER, '2');

        $connection = $this->sentinelConnection(['sentinel_service' => self::SERVICE]);

        $this->assertSame(Servers::MASTER, $connection->client()->getPort());
        $this->assertSame([], $this->logger->warnings(), 'not a retry');
    }

    private static function sentinel(int $port, string ...$command): void
    {
        $redis = new Redis;
        $redis->connect(Servers::HOST, $port, 1.0);
        $redis->rawCommand('SENTINEL', ...$command);
        $redis->close();
    }
}
