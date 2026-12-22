<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * A subscription that gets no message for its timeout: its master may be gone without having closed the connection, so
 * it checks, and starts over. phpredis closes the client then, and words that like a connection the server closed.
 */
final class QuietSubscriptionTest extends TestCase
{
    private const float TIMEOUT = 0.02;

    private RecordingLogger $logger;

    /**
     * How often the connector was asked for a client.
     */
    private int $rediscoveries = 0;

    /**
     * @var list<string>
     */
    private array $handled = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    public function test_it_starts_over_more_often_than_it_has_retries_and_logs_nothing(): void
    {
        $client = $this->client(quiet: 5);

        $this->subscribe($this->connection($client, $this->client(), follow: static fn ($client) => $client));

        $this->assertSame(['one'], $this->handled);
        $this->assertSame([
            'subscribe news',
            // Or phpredis, which still has the channel, would take the next one for an addition, and not listen.
            ...array_merge(...array_fill(0, 5, ['unsubscribe news', 'subscribe news'])),
        ], $client->calls);
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{bool, (Closure(object): object)|null}>
     */
    public static function connectionsThatLookTheMasterUp(): iterable
    {
        yield 'with a name, which phpredis would reconnect without' => [true, static fn (object $client): object => $client];
        yield 'without the check of the master' => [false, null];
    }

    /**
     * @param  (Closure(object): object)|null  $follow
     */
    #[DataProvider('connectionsThatLookTheMasterUp')]
    public function test_it_starts_over_on_a_client_of_the_node_the_sentinels_name(bool $named, ?Closure $follow): void
    {
        $client = $this->client(quiet: 1);
        $master = $this->client();

        $this->subscribe($this->connection($client, $master, $follow, $named));

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(['subscribe news'], $client->calls);
        $this->assertSame(['subscribe news'], $master->calls);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * The old client is closed already. A command would reconnect it, and wait out the timeout if its node is gone.
     */
    public function test_it_goes_on_on_the_new_master_and_asks_nothing_of_the_old_one(): void
    {
        $client = $this->client(quiet: 1);
        $master = $this->client();
        $quiet = static fn (object $current): object => $client->calls === [] ? $current : $master;

        $this->subscribe($this->connection($client, $this->client(), $quiet));

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(['subscribe news'], $client->calls);
        $this->assertSame(['subscribe news'], $master->calls);
        $this->assertSame([], $this->logger->warnings());
        $this->assertSame(['Redis sentinel connection [unknown]: the master has moved, continuing on 10.0.0.1:6379'], $this->logger->infos());
    }

    public function test_a_master_that_hangs_is_a_failure_and_not_another_quiet_wait(): void
    {
        $client = $this->client(quiet: 1, hangs: true);
        $master = $this->client();

        $this->subscribe($this->connection($client, $master, static fn (object $client): object => $client));

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(['subscribe news', 'unsubscribe news'], $client->calls);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The same error, but before the timeout: the server has closed the connection, as an old master does.
     */
    public function test_a_connection_closed_before_the_timeout_is_a_failure(): void
    {
        $client = $this->client(quiet: 1);

        $this->subscribe($this->connection($client, $this->client(), static fn (object $client): object => $client, timeout: 60.0));

        $this->assertSame(['one'], $this->handled);
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The handler takes longer than the timeout, and leaves a channel, whose next message is dropped but still ends the
     * wait. So the connection the server closes after that is a failure.
     */
    public function test_only_the_time_without_a_message_counts(): void
    {
        $client = $this->client(messages: ['slow' => 'news', 'dropped' => 'news'], closes: true);
        $connection = $this->connection($client, $this->client(), static fn (object $client): object => $client, timeout: 0.25);

        $connection->subscribe(['weather', 'news'], function (string $message) use ($connection): void {
            $this->handled[] = $message;

            if ($message === 'slow') {
                usleep(300_000);
                $connection->unsubscribe('news');
            } else {
                $connection->unsubscribe('weather');
            }
        });

        $this->assertSame(['slow', 'one'], $this->handled);
        $this->assertSame(['subscribe weather news'], $client->calls, 'not started over');
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * Subscribe to the news until the first message.
     */
    private function subscribe(PhpRedisSentinelConnection $connection): void
    {
        $connection->subscribe('news', function (string $message) use ($connection): void {
            $this->handled[] = $message;
            $connection->unsubscribe('news');
        });
    }

    /**
     * A client whose subscription gets the messages given, and then "one" on its first channel.
     *
     * @param  int  $quiet  How many subscriptions get no message, and end after TIMEOUT.
     * @param  bool  $hangs  Whether the server answers no command after the first subscription.
     * @param  array<string, string>  $messages  Messages for the first subscription, with their channels, 150 ms apart.
     * @param  bool  $closes  Whether the server closes the connection 150 ms after those.
     */
    private function client(int $quiet = 0, bool $hangs = false, array $messages = [], bool $closes = false): object
    {
        return new class($quiet, $hangs, $messages, $closes, self::TIMEOUT)
        {
            private bool $connected = true;

            /**
             * @var list<string>
             */
            public array $calls = [];

            /**
             * @param  array<string, string>  $messages
             */
            public function __construct(
                private int $quiet,
                private bool $hangs,
                private array $messages,
                private bool $closes,
                private float $timeout,
            ) {}

            /**
             * @param  list<string>  $channels
             */
            public function subscribe(array $channels, Closure $handler): bool
            {
                $this->calls[] = 'subscribe '.implode(' ', $channels);
                $this->connected = true;

                if ($this->quiet-- > 0) {
                    usleep((int) ($this->timeout * 1_000_000));
                    $this->fail();
                }

                [$messages, $this->messages, $closes, $this->closes] = [$this->messages, [], $this->closes, false];

                foreach ($messages as $message => $channel) {
                    usleep(150_000);
                    $handler($this, $channel, $message);
                }

                if ($closes) {
                    usleep(150_000);
                    $this->fail();
                }

                $handler($this, $channels[0], 'one');
                $this->fail();
            }

            /**
             * @param  list<string>  $channels
             */
            public function unsubscribe(array $channels): bool
            {
                $this->calls[] = 'unsubscribe '.implode(' ', $channels);

                if ($this->hangs) {
                    $this->fail();
                }

                return $this->connected = true;
            }

            /**
             * @param  list<mixed>  $arguments
             */
            public function __call(string $command, array $arguments): never
            {
                $this->calls[] = $command;
                $this->fail();
            }

            public function _prefix(string $key): string
            {
                return $key;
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

            public function getHost(): string
            {
                return '10.0.0.1';
            }

            public function getPort(): int
            {
                return 6379;
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function clearLastError(): bool
            {
                return true;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getOption(int $option): float
            {
                return 2.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                return true;
            }

            private function fail(): never
            {
                $this->connected = false;

                throw new RedisException('read error on connection to 10.0.0.1:6379');
            }
        };
    }

    /**
     * A connection on the given client, whose rediscoveries hand out the replacement.
     *
     * @param  (Closure(object): object)|null  $follow  The check of the master, or null for none.
     */
    private function connection(
        object $client,
        object $replacement,
        ?Closure $follow,
        bool $named = false,
        float $timeout = self::TIMEOUT,
    ): PhpRedisSentinelConnection {
        return new PhpRedisSentinelConnection(
            $client,
            function () use ($replacement): object {
                $this->rediscoveries++;

                return $replacement;
            },
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
            $named,
            $follow,
            $timeout,
        );
    }
}
