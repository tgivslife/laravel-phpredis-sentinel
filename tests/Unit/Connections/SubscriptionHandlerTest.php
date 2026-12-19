<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use ErrorException;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * A subscription whose handler throws, or whose socket is lost. phpredis would keep the exception to itself and go on
 * reading, so the connection ends the subscription and raises it. Either way phpredis still has the channels, and would
 * not listen on that client again, so the connection unsubscribes it first.
 *
 * And one whose handler unsubscribes while more messages wait, which phpredis leaves for later commands to read; and
 * one Redis refuses, which phpredis only answers with false.
 */
final class SubscriptionHandlerTest extends TestCase
{
    private const string NO_PERMISSION = 'NOPERM No permissions to access a channel';

    private RecordingLogger $logger;

    /**
     * How often the connector was asked for a client.
     */
    private int $rediscoveries = 0;

    /**
     * The messages the handler was given, in order.
     *
     * @var list<string>
     */
    private array $handled = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): void, Throwable}>
     */
    public static function handlerFailures(): iterable
    {
        $subscribe = static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->subscribe('news', $handler);
        $psubscribe = static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->psubscribe('new*', $handler);

        yield 'subscribe' => [$subscribe, new LogicException('A bug.')];
        yield 'psubscribe' => [$psubscribe, new LogicException('A bug.')];
        yield 'an error that reads like a failover' => [$subscribe, new ErrorException('Undefined array key "socket"')];
        yield "another server's" => [$subscribe, new RedisException('Connection refused')];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     */
    #[DataProvider('handlerFailures')]
    public function test_an_exception_in_the_handler_ends_the_subscription_and_is_raised_as_it_came(Closure $subscribe, Throwable $failure): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $this->client());

        $this->assertSame($failure, $this->thrownBy(fn () => $subscribe($connection, function (string $message, string $channel) use ($failure): void {
            $this->handled[] = "{$message} on {$channel}";

            throw $failure;
        })));

        $this->assertSame(['one on news'], $this->handled);
        $this->assertFalse($client->connected);
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * Unsubscribed once from the channel the exception left behind, and from nothing before the subscription after it.
     */
    public function test_after_an_exception_the_connection_subscribes_again_on_the_same_client(): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $this->client());
        $this->thrownBy(fn () => $connection->subscribe('news', static fn () => throw new LogicException('A bug.')));

        $this->takeOneMessageOn($connection, 'more');
        $this->takeOneMessageOn($connection, 'more');

        $this->assertSame(['one', 'one'], $this->handled);
        $this->assertSame([
            'subscribe news', 'unsubscribe news',
            'subscribe more', 'unsubscribe more',
            'subscribe more', 'unsubscribe more',
        ], $client->calls);
        $this->assertSame(0, $this->rediscoveries);
    }

    /**
     * The close loses the name, as any reconnect does.
     */
    public function test_after_an_exception_a_connection_that_names_its_clients_goes_on_with_a_new_one(): void
    {
        $connection = $this->connection($this->client(), $replacement = $this->client(), named: true);
        $this->thrownBy(fn () => $connection->subscribe('news', static fn () => throw new LogicException('A bug.')));

        $this->takeOneMessageOn($connection, 'news');

        $this->assertSame($replacement, $connection->client());
        $this->assertSame(['subscribe news', 'unsubscribe news'], $replacement->calls);
        $this->assertSame(1, $this->rediscoveries);
    }

    public function test_an_exception_thrown_after_unsubscribing_is_raised(): void
    {
        $connection = $this->connection($this->client(), $this->client());
        $failure = new LogicException('A bug.');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->subscribe('news', static function () use ($connection, $failure): void {
            $connection->client()->unsubscribe(['news']);

            throw $failure;
        })));
    }

    /**
     * The handler runs a command on the subscribed client itself, whose socket is lost: the subscription's own failure,
     * so it is subscribed again.
     */
    public function test_a_lost_connection_met_in_the_handler_is_retried(): void
    {
        $connection = $this->connection($this->client(losesItsSocket: true), $this->client());

        $this->takeOneMessageOn($connection, 'news');

        $this->assertSame(['one', 'one'], $this->handled);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
        $this->assertStringEndsWith('read error on connection to 10.0.0.1:6379', $this->logger->warnings()[0]);
    }

    /**
     * The handler's command finds the socket lost, and moves the connection to a new client, on which nothing has
     * failed, and which has no channels.
     */
    public function test_a_client_that_replaced_the_subscribed_one_meanwhile_is_kept(): void
    {
        $connection = $this->connection($this->client(losesItsSocket: true), $replacement = $this->client());
        $failure = new LogicException('A bug.');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->subscribe('news', static function () use ($connection, $failure): void {
            $connection->get('k');

            throw $failure;
        })));

        $this->takeOneMessageOn($connection, 'news');

        $this->assertSame($replacement, $connection->client());
        $this->assertSame(['get k', 'subscribe news', 'unsubscribe news'], $replacement->calls);
        $this->assertSame(1, $this->rediscoveries);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): void, Closure(PhpRedisSentinelConnection): mixed, string, string}>
     */
    public static function subscriptions(): iterable
    {
        yield 'subscribe' => [
            static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->subscribe('news', $handler),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->client()->unsubscribe(['news']),
            'subscribe news',
            'unsubscribe news',
        ];
        yield 'psubscribe' => [
            static fn (PhpRedisSentinelConnection $c, Closure $handler) => $c->psubscribe('new*', $handler),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->client()->punsubscribe(['new*']),
            'psubscribe new*',
            'punsubscribe new*',
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     * @param  Closure(PhpRedisSentinelConnection): mixed  $unsubscribe
     */
    #[DataProvider('subscriptions')]
    public function test_with_no_sentinel_answering_a_lost_subscription_is_taken_up_on_the_same_client(
        Closure $subscribe,
        Closure $unsubscribe,
        string $subscribed,
        string $unsubscribed,
    ): void {
        $client = $this->client(killed: true);
        $connection = $this->connection($client, null);

        $subscribe($connection, function (string $message) use ($connection, $unsubscribe): void {
            $this->handled[] = $message;
            $unsubscribe($connection);
        });

        $this->assertSame(['one'], $this->handled);
        $this->assertSame([$subscribed, $unsubscribed, $subscribed, $unsubscribed], $client->calls);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The node is still away at the first retry, so the second has the channels to clear all the same.
     */
    public function test_a_retry_that_could_not_unsubscribe_leaves_it_to_the_next(): void
    {
        $client = $this->client(losesItsSocket: true, killed: true);
        $connection = $this->connection($client, null);

        $this->takeOneMessageOn($connection, 'news');

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(
            ['subscribe news', 'unsubscribe news', 'unsubscribe news', 'subscribe news', 'unsubscribe news'],
            $client->calls,
        );
        $this->assertCount(2, $this->logger->warnings());
    }

    public function test_a_lost_subscription_moves_to_a_new_client_with_nothing_to_unsubscribe(): void
    {
        $connection = $this->connection($this->client(killed: true), $replacement = $this->client());

        $this->takeOneMessageOn($connection, 'news');

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(['subscribe news', 'unsubscribe news'], $replacement->calls);
    }

    /**
     * The handler unsubscribes while more messages wait, and phpredis takes the first of them for the reply.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     * @param  Closure(PhpRedisSentinelConnection): mixed  $unsubscribe
     */
    #[DataProvider('subscriptions')]
    public function test_a_command_after_a_subscription_does_not_read_the_messages_it_left(
        Closure $subscribe,
        Closure $unsubscribe,
        string $subscribed,
        string $unsubscribed,
    ): void {
        $client = $this->client(waiting: 2);
        $connection = $this->connection($client, $this->client());

        $subscribe($connection, function (string $message) use ($connection, $unsubscribe): void {
            $this->handled[] = $message;
            $unsubscribe($connection);
        });

        $this->assertSame('value', $connection->get('k'));
        $this->assertSame(['one'], $this->handled);
        $this->assertSame([$subscribed, $unsubscribed, 'get k'], $client->calls);
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * The three messages are all news, so phpredis still has the other channel when the subscription ends.
     */
    public function test_after_messages_left_by_several_channels_the_connection_subscribes_again(): void
    {
        $client = $this->client(waiting: 3);
        $connection = $this->connection($client, $this->client());

        $connection->subscribe(['news', 'weather'], function (string $message) use ($connection): void {
            $this->handled[] = $message;
            $connection->client()->unsubscribe(['news', 'weather']);
        });
        $this->takeOneMessageOn($connection, 'more');

        $this->assertSame(['one', 'one'], $this->handled);
        $this->assertSame([
            'subscribe news weather', 'unsubscribe news weather',
            'unsubscribe news weather',
            'subscribe more', 'unsubscribe more',
        ], $client->calls);
    }

    /**
     * Only a close loses the name.
     */
    public function test_a_connection_that_names_its_clients_goes_on_with_a_new_one_only_after_messages_were_left(): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $this->client(), named: true);
        $this->takeOneMessageOn($connection, 'news');
        $connection->get('k');

        $this->assertTrue($client->connected);
        $this->assertSame($client, $connection->client());

        $connection = $this->connection($this->client(waiting: 2), $replacement = $this->client(), named: true);
        $this->takeOneMessageOn($connection, 'news');
        $connection->get('k');

        $this->assertSame($replacement, $connection->client());
        $this->assertSame(1, $this->rediscoveries);
    }

    /**
     * Nothing is left on a socket that is gone, and to ask would reconnect it, to a node that may be down.
     */
    public function test_a_client_closed_after_unsubscribing_is_not_reconnected(): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $this->client());

        $connection->subscribe('news', static function () use ($connection): void {
            $connection->client()->unsubscribe(['news']);
            $connection->client()->close();
        });

        $this->assertFalse($client->connected);
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, Closure): void  $subscribe
     * @param  Closure(PhpRedisSentinelConnection): mixed  $unsubscribe
     */
    #[DataProvider('subscriptions')]
    public function test_a_subscription_redis_refuses_is_raised_and_the_client_kept(
        Closure $subscribe,
        Closure $unsubscribe,
        string $subscribed,
        string $unsubscribed,
    ): void {
        $client = $this->client(refusal: self::NO_PERMISSION);
        $connection = $this->connection($client, $this->client());
        $handler = function (string $message) use ($connection, $unsubscribe): void {
            $this->handled[] = $message;
            $unsubscribe($connection);
        };

        $exception = $this->thrownBy(fn () => $subscribe($connection, $handler));

        $this->assertInstanceOf(RedisException::class, $exception);
        $this->assertSame(self::NO_PERMISSION, $exception->getMessage());
        $this->assertSame([], $this->handled);

        $subscribe($connection, $handler);

        $this->assertSame(['one'], $this->handled);
        $this->assertSame([$subscribed, $subscribed, $unsubscribed], $client->calls);
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_a_lost_subscription_refused_on_the_new_client_is_raised(): void
    {
        $connection = $this->connection($this->client(killed: true), $this->client(refusal: self::NO_PERMISSION));

        $exception = $this->thrownBy(fn () => $this->takeOneMessageOn($connection, 'news'));

        $this->assertSame(self::NO_PERMISSION, $exception?->getMessage());
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * phpredis sends nothing for no channels, and keeps the error of the command before.
     */
    public function test_an_earlier_commands_error_is_not_taken_for_a_refusal(): void
    {
        $connection = $this->connection($this->client(), $this->client());

        $this->assertFalse($connection->command('get', ['a list']));
        $connection->subscribe([], static fn () => null);

        $this->assertNull($connection->client()->getLastError());
    }

    public function test_the_error_of_a_command_in_the_handler_is_not_taken_for_a_refusal(): void
    {
        $connection = $this->connection($this->client(), $this->client());

        $connection->subscribe('news', function (string $message) use ($connection): void {
            $this->handled[] = $message;
            $connection->client()->unsubscribe(['news']);
            $connection->command('get', ['a list']);
        });

        $this->assertSame(['one'], $this->handled);
        $this->assertNotNull($connection->client()->getLastError());
    }

    /**
     * The subscription is only queued, so there is nothing to end, and a PING would be queued after it.
     */
    public function test_a_subscription_in_a_transaction_opened_by_hand_leaves_the_transaction_open(): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $this->client());
        $connection->multi();

        $connection->subscribe('news', static fn () => null);

        $this->assertSame(Redis::MULTI, $client->getMode());
        $this->assertSame(['multi', 'subscribe news'], $client->calls);
        $this->assertTrue($client->connected);
    }

    /**
     * Subscribe, and unsubscribe on the first message.
     */
    private function takeOneMessageOn(PhpRedisSentinelConnection $connection, string $channel): void
    {
        $connection->subscribe($channel, function (string $message) use ($connection, $channel): void {
            $this->handled[] = $message;
            $connection->client()->unsubscribe([$channel]);
        });
    }

    /**
     * A client that delivers two messages, "one" and "two", as phpredis does: it keeps an exception of the handler to
     * itself, its subscription ends with UNSUBSCRIBE or the socket, and after the socket it still has the channel, and
     * answers a new subscription at once, without listening. UNSUBSCRIBE takes whatever comes next for its replies.
     *
     * @param  bool  $losesItsSocket  Whether the socket is lost at the first command, UNSUBSCRIBE included.
     * @param  bool  $killed  Whether the socket is lost while the first subscription waits for a message.
     * @param  int  $waiting  How many more messages, all for its first channel, wait behind the first one.
     * @param  string|null  $refusal  The error reply to the first subscription, or null to accept it.
     */
    private function client(bool $losesItsSocket = false, bool $killed = false, int $waiting = 0, ?string $refusal = null): object
    {
        return new class($losesItsSocket, $killed, $waiting, $refusal)
        {
            public bool $connected = true;

            /**
             * Each command but PING, in order, with its arguments.
             *
             * @var list<string>
             */
            public array $calls = [];

            /**
             * The channels or patterns subscribed to, kept after the socket is lost.
             *
             * @var list<string>
             */
            private array $subscriptions = [];

            /**
             * What waits on the socket, a message or a reply to UNSUBSCRIBE, by the channel it is for.
             *
             * @var list<string>
             */
            private array $unread = [];

            private int $mode = Redis::ATOMIC;

            private ?string $lastError = null;

            public function __construct(
                private bool $losesItsSocket,
                private bool $killed,
                private int $waiting,
                private ?string $refusal,
            ) {}

            /**
             * @param  list<string>  $channels
             */
            public function subscribe(array $channels, Closure $handler): bool
            {
                $this->calls[] = 'subscribe '.implode(' ', $channels);

                return $this->deliver($channels, fn (string $message) => $handler($this, $channels[0], $message));
            }

            /**
             * @param  list<string>  $patterns
             */
            public function psubscribe(array $patterns, Closure $handler): bool
            {
                $this->calls[] = 'psubscribe '.implode(' ', $patterns);

                return $this->deliver($patterns, fn (string $message) => $handler($this, $patterns[0], 'news', $message));
            }

            /**
             * @param  list<string>  $channels
             */
            public function unsubscribe(array $channels): bool
            {
                $this->send('unsubscribe '.implode(' ', $channels));

                return $this->endSubscriptions($channels);
            }

            /**
             * @param  list<string>  $patterns
             */
            public function punsubscribe(array $patterns): bool
            {
                $this->send('punsubscribe '.implode(' ', $patterns));

                return $this->endSubscriptions($patterns);
            }

            public function get(string $key): string|false
            {
                $this->send("get {$key}");

                if ($key === 'a list') {
                    $this->lastError = 'WRONGTYPE Operation against a key holding the wrong kind of value';

                    return false;
                }

                return $this->unread === [] ? 'value' : '*3';
            }

            public function multi(): self
            {
                $this->send('multi');
                $this->mode = Redis::MULTI;

                return $this;
            }

            /**
             * @return string|list<string>|self
             */
            public function ping(string $message): string|array|self
            {
                $this->connected = true;

                if ($this->mode === Redis::MULTI) {
                    return $this;
                }

                return $this->unread === [] ? $message : ['message', $this->unread[0], 'two'];
            }

            public function close(): bool
            {
                $this->connected = false;
                $this->unread = [];
                $this->mode = Redis::ATOMIC;

                return true;
            }

            public function isConnected(): bool
            {
                return $this->connected;
            }

            public function getLastError(): ?string
            {
                return $this->lastError;
            }

            public function clearLastError(): bool
            {
                $this->lastError = null;

                return true;
            }

            public function getMode(): int
            {
                return $this->mode;
            }

            public function getOption(int $option): float
            {
                return 2.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                return true;
            }

            /**
             * A command, for which phpredis reconnects a closed client.
             */
            private function send(string $call): void
            {
                $this->calls[] = $call;
                $this->connected = ! $this->losesItsSocket;
                $this->losesItsSocket = false;
                $this->failIfDisconnected('read error on connection to 10.0.0.1:6379');
            }

            /**
             * Reads one reply per channel, and ends the subscription each is for, a message's too.
             *
             * @param  list<string>  $channels
             */
            private function endSubscriptions(array $channels): bool
            {
                array_push($this->unread, ...$channels);
                $read = array_splice($this->unread, 0, count($channels));
                $this->subscriptions = array_values(array_diff($this->subscriptions, $read));

                return true;
            }

            /**
             * @param  list<string>  $subscriptions
             */
            private function deliver(array $subscriptions, Closure $handle): bool
            {
                // It has channels already, or only queues this.
                if ($this->subscriptions !== [] || $this->mode === Redis::MULTI) {
                    return true;
                }

                if ($subscriptions === []) {
                    return false;
                }

                if ($this->refusal !== null) {
                    $this->lastError = $this->refusal;
                    $this->refusal = null;

                    return false;
                }

                $this->subscriptions = $subscriptions;
                $this->connected = ! $this->killed;
                $this->killed = false;
                $this->failIfDisconnected('read error on connection to 10.0.0.1:6379');

                $this->unread = array_fill(0, $this->waiting, $subscriptions[0]);
                $this->waiting = 0;

                foreach (['one', 'two'] as $message) {
                    try {
                        $handle($message);
                    } catch (Throwable) {
                        throw new RuntimeException('The handler let an exception out, which phpredis would not.');
                    }

                    if ($this->subscriptions === []) {
                        return true;
                    }

                    $this->failIfDisconnected('Connection closed');

                    // The next message is for a channel it no longer has.
                    if (! in_array($subscriptions[0], $this->subscriptions, true)) {
                        return false;
                    }
                }

                throw new RuntimeException('Still subscribed after the last message.');
            }

            private function failIfDisconnected(string $message): void
            {
                if (! $this->connected) {
                    throw new RedisException($message);
                }
            }
        };
    }

    /**
     * A connection on the given client, whose rediscoveries hand out the replacement; without one, no sentinel answers.
     */
    private function connection(object $client, ?object $replacement, bool $named = false): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = false) use ($replacement): object {
                $this->rediscoveries++;

                return $replacement ?? throw new SentinelDiscoveryException('No sentinel answered');
            },
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
            $named,
        );
    }

    /**
     * What the operation threw, or null.
     */
    private function thrownBy(Closure $operation): ?Throwable
    {
        try {
            $operation();
        } catch (Throwable $exception) {
            return $exception;
        }

        return null;
    }
}
