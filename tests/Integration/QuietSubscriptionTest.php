<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Child;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A subscription that gets no message for its timeout: it checks the master and subscribes again, since the master may
 * be gone without having closed the connection. A paused master stands in for that one: its sockets stay open too.
 */
final class QuietSubscriptionTest extends IntegrationTestCase
{
    /**
     * @return iterable<string, array{array<string, mixed>, string}>
     */
    public static function connections(): iterable
    {
        yield 'with the check of the master' => [['sentinel_check_interval' => 100], ''];
        yield 'without it' => [['sentinel_check_interval' => 0], ''];
        yield 'with a name' => [['sentinel_check_interval' => 100, 'name' => 'listener'], 'listener'];
        yield 'on a persistent socket' => [['sentinel_check_interval' => 100, 'persistent' => true], ''];
    }

    /**
     * More often than it has retries.
     *
     * @param  array<string, mixed>  $settings
     */
    #[DataProvider('connections')]
    public function test_a_quiet_subscription_subscribes_again_and_logs_nothing(array $settings, string $name): void
    {
        $child = $this->subscriber(['sentinel_subscription_timeout' => 0.3] + $settings);
        $names = [];

        Servers::waitUntil(static function () use (&$names): bool {
            $names += self::subscribers(Servers::MASTER);

            return count($names) > 5;
        }, 10, 'the sixth subscription');

        $this->publish(Servers::MASTER, 'still there');

        $this->assertSame(['received' => ['still there'], 'port' => Servers::MASTER, 'warnings' => []], $child->result(5));
        $this->assertSame([$name], array_values(array_unique($names)));
    }

    public function test_a_subscription_on_a_master_that_hangs_goes_on_on_the_new_one(): void
    {
        $child = $this->subscriber([
            'sentinel_subscription_timeout' => 1.0, 'read_timeout' => 0.5, 'retry_attempts' => 100, 'retry_delay' => 250,
        ]);
        Servers::waitUntil(static fn (): bool => self::subscribers(Servers::MASTER) !== [], 5, 'the subscription');

        Servers::pause(Servers::MASTER);
        Servers::waitUntil(
            static fn (): bool => in_array(Servers::namedMaster(), Servers::REPLICAS, true),
            self::RECOVERY_SECONDS,
            'a new master',
        );
        $master = Servers::namedMaster();
        $this->publish($master, 'after');
        $result = $child->result(5);

        $this->assertSame(['after'], $result['received']);
        $this->assertSame($master, $result['port']);
    }

    /**
     * A child subscribed to `news` until the first message.
     *
     * @param  array<string, mixed>  $settings
     */
    private function subscriber(array $settings): Child
    {
        return $this->fork(function (Closure $progress) use ($settings): array {
            $connection = $this->sentinelConnection($settings);
            $received = [];

            $connection->subscribe('news', static function (string $message) use ($connection, &$received): void {
                $received[] = $message;
                $connection->unsubscribe('news');
            });

            return ['received' => $received, 'port' => $connection->client()->getPort(), 'warnings' => $this->logger->warnings()];
        });
    }

    /**
     * The clients subscribed on the node on the given port, but the sentinels': the name of each, by its ID.
     *
     * @return array<int, string>
     */
    private static function subscribers(int $port): array
    {
        $clients = Servers::node($port)->client('list');
        $subscribers = array_filter(
            is_array($clients) ? $clients : [],
            static fn (array $client): bool => (int) $client['sub'] > 0 && ! str_starts_with($client['name'], 'sentinel-'),
        );

        return array_map(strval(...), array_column($subscribers, 'name', 'id'));
    }

    /**
     * Publish the message until a subscriber gets it: one that is subscribing again misses it.
     */
    private function publish(int $port, string $message): void
    {
        Servers::waitUntil(
            static fn (): bool => Servers::node($port)->publish('news', $message) > 0,
            self::RECOVERY_SECONDS,
            "a subscriber on {$port}",
        );
    }
}
