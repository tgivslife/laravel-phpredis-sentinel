<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A subscription whose handler throws: phpredis itself would go on reading for good, with the exception kept inside.
 */
final class SubscriptionHandlerTest extends IntegrationTestCase
{
    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): void}>
     */
    public static function subscriptions(): iterable
    {
        yield 'subscribe' => [static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->subscribe('news', $handler)];
        yield 'psubscribe' => [static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->psubscribe('new*', $handler)];
    }

    /**
     * Three messages arrive at once, so two are still unread when the handler throws on the first. The next command
     * gets its own reply, and the connection can subscribe again.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     */
    #[DataProvider('subscriptions')]
    public function test_an_exception_in_the_handler_ends_the_subscription_and_is_raised(Closure $subscribe): void
    {
        $master = Servers::node(Servers::MASTER);
        $master->set('key', 'its own value');

        $child = $this->fork(function (Closure $progress) use ($subscribe): array {
            $connection = $this->sentinelConnection();
            $handled = [];
            $raised = null;

            try {
                $subscribe($connection, static function (string $message) use ($progress, &$handled): void {
                    $handled[] = $message;
                    $progress("handling {$message}");

                    throw new LogicException("A bug on message {$message}.");
                });
            } catch (LogicException $exception) {
                $raised = $exception->getMessage();
            }

            $value = $connection->get('key');

            $connection->subscribe('more', static function (string $message) use ($connection, &$handled): void {
                $handled[] = $message;
                $connection->client()->unsubscribe(['more']);
            });

            return ['handled' => $handled, 'raised' => $raised, 'value' => $value, 'warnings' => $this->logger->warnings()];
        });

        // By name: the sentinels hold subscriptions of their own on the master, though none to a pattern.
        Servers::waitUntil(
            static fn (): bool => Servers::subscribers(Servers::MASTER, 'news') > 0 || $master->pubsub('numpat') > 0,
            5,
            'the subscription',
        );
        $master->multi();
        array_map(static fn (string $message) => $master->publish('news', $message), ['one', 'two', 'three']);
        $master->exec();
        $child->waitFor('handling one', 5);

        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'more') > 0, 5, 'the second subscription');
        $master->publish('more', 'four');

        $this->assertSame([
            'handled' => ['one', 'four'],
            'raised' => 'A bug on message one.',
            'value' => 'its own value',
            'warnings' => [],
        ], $child->result(5));
    }
}
