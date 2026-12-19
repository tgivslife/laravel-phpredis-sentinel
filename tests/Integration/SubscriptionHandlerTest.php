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
 * And one whose handler unsubscribes while more messages wait: phpredis itself would leave them to the next command.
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

        $this->publishAtOnce(['one', 'two', 'three']);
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

    /**
     * @return iterable<string, array{string, string, list<string>}>
     */
    public static function unsubscribes(): iterable
    {
        yield 'a channel' => ['subscribe', 'unsubscribe', ['news']];
        yield 'a pattern' => ['psubscribe', 'punsubscribe', ['new*']];
        yield 'several channels' => ['subscribe', 'unsubscribe', ['news', 'weather']];
    }

    /**
     * Five messages arrive at once, and the handler unsubscribes on the first. phpredis takes the next for the reply,
     * or for both replies, which leaves it one channel, and the rest are unread when the subscription ends. The next
     * command gets its own reply, and the connection can subscribe again.
     *
     * @param  list<string>  $channels
     */
    #[DataProvider('unsubscribes')]
    public function test_messages_left_by_an_unsubscribe_are_not_read_by_the_next_command(string $subscribe, string $unsubscribe, array $channels): void
    {
        $master = Servers::node(Servers::MASTER);
        $master->set('key', 'its own value');

        $child = $this->fork(function (Closure $progress) use ($subscribe, $unsubscribe, $channels): array {
            $connection = $this->sentinelConnection();
            $handled = [];

            $connection->{$subscribe}($channels, static function (string $message) use ($connection, $unsubscribe, $channels, &$handled): void {
                $handled[] = $message;
                $connection->client()->{$unsubscribe}($channels);
            });

            $progress('read '.json_encode($connection->get('key')));

            $connection->subscribe('more', static function (string $message) use ($connection, &$handled): void {
                $handled[] = $message;
                $connection->client()->unsubscribe(['more']);
            });

            return ['handled' => $handled, 'warnings' => $this->logger->warnings()];
        });

        $this->publishAtOnce(['one', 'two', 'three', 'four', 'five']);
        $child->waitFor('read "its own value"', 5);

        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'more') > 0, 5, 'the second subscription');
        $master->publish('more', 'six');

        $this->assertSame(['handled' => ['one', 'six'], 'warnings' => []], $child->result(5));
    }

    /**
     * @return iterable<string, array{string, string, list<string>}>
     */
    public static function leaves(): iterable
    {
        yield 'channels' => ['subscribe', 'unsubscribe', ['news', 'weather']];
        yield 'patterns' => ['psubscribe', 'punsubscribe', ['new*', 'wea*']];
    }

    /**
     * Two messages arrive at once, and the handler leaves both channels on the first. phpredis's own unsubscribe()
     * would take the second for one of the replies, and wait for good.
     *
     * @param  list<string>  $channels
     */
    #[DataProvider('leaves')]
    public function test_a_handler_that_leaves_every_channel_ends_the_subscription_with_a_message_waiting(string $subscribe, string $unsubscribe, array $channels): void
    {
        $master = Servers::node(Servers::MASTER);
        $master->set('key', 'its own value');

        $child = $this->fork(function (Closure $progress) use ($subscribe, $unsubscribe, $channels): array {
            $connection = $this->sentinelConnection();
            $handled = [];

            $connection->{$subscribe}($channels, static function (string $message) use ($connection, $unsubscribe, $channels, &$handled): void {
                $handled[] = $message;
                $connection->{$unsubscribe}($channels);
            });

            $progress('ended');
            $value = $connection->get('key');

            $connection->subscribe('more', static function (string $message) use ($connection, &$handled): void {
                $handled[] = $message;
                $connection->unsubscribe(['more']);
            });

            return ['handled' => $handled, 'value' => $value, 'warnings' => $this->logger->warnings()];
        });

        $this->publishAtOnce(['one', 'two']);
        $child->waitFor('ended', 5);

        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'more') > 0, 5, 'the second subscription');
        $master->publish('more', 'three');

        $this->assertSame([
            'handled' => ['one', 'three'],
            'value' => 'its own value',
            'warnings' => [],
        ], $child->result(5));
    }

    /**
     * The handler leaves the news on the first message. phpredis's own unsubscribe() would take the second, for the
     * other channel, for the reply. With phpredis's prefix, which is in the channel's name a handler gets, and not in
     * the one it leaves.
     */
    public function test_a_handler_that_leaves_one_channel_still_gets_the_others_messages(): void
    {
        $master = Servers::node(Servers::MASTER);

        $child = $this->fork(function (): array {
            $connection = $this->sentinelConnection(options: ['prefix' => 'app:']);
            $handled = [];

            $connection->subscribe(['news', 'weather'], static function (string $message, string $channel) use ($connection, &$handled): void {
                $handled[] = "{$message} on {$channel}";

                match ($message) {
                    'one' => $connection->unsubscribe(['news']),
                    'four' => $connection->unsubscribe(['weather']),
                    default => null,
                };
            });

            return ['handled' => $handled, 'warnings' => $this->logger->warnings()];
        });

        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'app:weather') > 0, 5, 'the subscription');
        $master->multi();
        $master->publish('app:news', 'one');
        $master->publish('app:weather', 'two');
        $master->publish('app:news', 'three');
        $master->publish('app:weather', 'four');
        $master->publish('app:weather', 'five');
        $master->exec();

        $this->assertSame([
            'handled' => ['one on app:news', 'two on app:weather', 'four on app:weather'],
            'warnings' => [],
        ], $child->result(5));
    }

    /**
     * The handler's next command gets its own reply, not a message, and so does its next subscription.
     */
    public function test_a_handler_can_run_a_command_and_leave_its_channel_for_another_with_messages_waiting(): void
    {
        $master = Servers::node(Servers::MASTER);
        $master->set('key', 'its own value');

        $child = $this->fork(function (Closure $progress): array {
            $connection = $this->sentinelConnection();
            $handled = [];

            $connection->subscribe('news', static function (string $message) use ($connection, $progress, &$handled): void {
                $handled[] = $message;
                $connection->unsubscribe(['news']);
                $progress('read '.json_encode($connection->get('key')));

                $connection->subscribe('more', static function (string $message) use ($connection, &$handled): void {
                    $handled[] = $message;
                    $connection->unsubscribe(['more']);
                });
            });

            return ['handled' => $handled, 'warnings' => $this->logger->warnings()];
        });

        $this->publishAtOnce(['one', 'two', 'three']);
        $child->waitFor('read "its own value"', 5);

        Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'more') > 0, 5, 'the second subscription');
        $master->publish('more', 'four');

        $this->assertSame(['handled' => ['one', 'four'], 'warnings' => []], $child->result(5));
    }

    /**
     * Once the child has subscribed, publish the messages in one transaction, so that Redis has sent them all before it
     * sees anything the handler of the first one does.
     *
     * @param  list<string>  $messages
     */
    private function publishAtOnce(array $messages): void
    {
        $master = Servers::node(Servers::MASTER);

        // By name: the sentinels hold subscriptions of their own on the master, though none to a pattern.
        Servers::waitUntil(
            static fn (): bool => Servers::subscribers(Servers::MASTER, 'news') > 0 || $master->pubsub('numpat') > 0,
            5,
            'the subscription',
        );

        $master->multi();
        array_map(static fn (string $message) => $master->publish('news', $message), $messages);
        $master->exec();
    }
}
