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
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * A subscription whose handler throws. phpredis would keep the exception to itself and go on reading, so the connection
 * ends the subscription and raises it.
 */
final class SubscriptionHandlerTest extends TestCase
{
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
     * On the closed client, phpredis would answer a subscribe() at once, without listening.
     */
    public function test_the_connection_subscribes_again_on_a_new_client(): void
    {
        $client = $this->client();
        $connection = $this->connection($client, $replacement = $this->client());
        $this->thrownBy(fn () => $connection->subscribe('news', static fn () => throw new LogicException('A bug.')));

        $connection->subscribe('news', function (string $message) use ($connection): void {
            $this->handled[] = $message;
            $connection->client()->unsubscribe(['news']);
        });

        $this->assertSame(['one'], $this->handled);
        $this->assertSame($replacement, $connection->client());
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
        $client = $this->client(losesItsSocket: true);
        $connection = $this->connection($client, $this->client());

        $connection->subscribe('news', function (string $message) use ($connection): void {
            $this->handled[] = $message;
            $connection->client()->unsubscribe(['news']);
        });

        $this->assertSame(['one', 'one'], $this->handled);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
        $this->assertStringEndsWith('read error on connection to 10.0.0.1:6379', $this->logger->warnings()[0]);
    }

    /**
     * The handler's command finds the socket lost, and moves the connection to a new client, on which nothing has
     * failed.
     */
    public function test_a_client_that_replaced_the_subscribed_one_meanwhile_is_kept(): void
    {
        $connection = $this->connection($this->client(losesItsSocket: true), $replacement = $this->client());
        $failure = new LogicException('A bug.');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->subscribe('news', static function () use ($connection, $failure): void {
            $connection->get('k');

            throw $failure;
        })));

        $this->assertSame('value', $connection->get('k'));
        $this->assertSame($replacement, $connection->client());
        $this->assertSame(1, $this->rediscoveries);
    }

    /**
     * A client that delivers two messages, "one" and "two", as phpredis does: it keeps an exception of the handler to
     * itself, its subscription ends with UNSUBSCRIBE or the socket, and after the socket it does not listen again.
     *
     * @param  bool  $losesItsSocket  Whether the socket is lost at the first command, UNSUBSCRIBE included.
     */
    private function client(bool $losesItsSocket = false): object
    {
        return new class($losesItsSocket)
        {
            public bool $connected = true;

            private bool $listening = false;

            public function __construct(private bool $losesItsSocket) {}

            /**
             * @param  list<string>  $channels
             */
            public function subscribe(array $channels, Closure $handler): bool
            {
                return $this->deliver(fn (string $message) => $handler($this, $channels[0], $message));
            }

            /**
             * @param  list<string>  $patterns
             */
            public function psubscribe(array $patterns, Closure $handler): bool
            {
                return $this->deliver(fn (string $message) => $handler($this, $patterns[0], 'news', $message));
            }

            /**
             * @param  list<string>  $channels
             */
            public function unsubscribe(array $channels): bool
            {
                $this->send();
                $this->listening = false;

                return true;
            }

            public function get(string $key): string
            {
                $this->send();

                return 'value';
            }

            public function close(): bool
            {
                $this->connected = false;

                return true;
            }

            public function isConnected(): bool
            {
                return $this->connected;
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            public function getOption(int $option): float
            {
                return 2.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                return true;
            }

            private function send(): void
            {
                if ($this->losesItsSocket) {
                    $this->losesItsSocket = false;
                    $this->connected = false;

                    throw new RedisException('read error on connection to 10.0.0.1:6379');
                }
            }

            private function deliver(Closure $handle): bool
            {
                if ($this->listening) {
                    return true;
                }

                $this->listening = true;

                foreach (['one', 'two'] as $message) {
                    try {
                        $handle($message);
                    } catch (Throwable) {
                        throw new RuntimeException('The handler let an exception out, which phpredis would not.');
                    }

                    if (! $this->listening) {
                        return true;
                    }

                    if (! $this->connected) {
                        throw new RedisException('Connection closed');
                    }
                }

                throw new RuntimeException('Still subscribed after the last message.');
            }
        };
    }

    private function connection(object $client, object $replacement): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = false) use ($replacement): object {
                $this->rediscoveries++;

                return $replacement;
            },
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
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
