<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use ReflectionClassConstant;
use ReflectionMethod;
use ReflectionProperty;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * The connection's retry loop against scripted clients, driven through its public methods.
 */
final class PhpRedisSentinelConnectionTest extends TestCase
{
    private FakeClock $clock;

    private RecordingLogger $logger;

    protected function setUp(): void
    {
        parent::setUp();

        $this->clock = new FakeClock;
        $this->logger = new RecordingLogger;
    }

    private function policy(int $attempts = 3, int $delayMs = 0, int $deadlineMs = 0): SentinelRetryPolicy
    {
        return new SentinelRetryPolicy($this->logger, $attempts, $delayMs, $deadlineMs, clock: $this->clock);
    }

    /**
     * A connection whose client is scripted and whose connector records its refresh flags.
     *
     * @param  object  $client  The initial, possibly failing, client.
     * @param  object|null  $replacement  What the connector hands back on a rebuild; the initial client when null.
     * @param  list<bool>  $refreshes  Filled with the refresh flag of every connector call.
     */
    private function connection(
        object $client,
        ?object $replacement,
        array &$refreshes,
        int $attempts = 3,
        int $deadlineMs = 0,
        int $delayMs = 0,
    ): PhpRedisSentinelConnection {
        $connector = function (bool $refresh = false) use (&$refreshes, $replacement, $client): object {
            $refreshes[] = $refresh;

            return $replacement ?? $client;
        };

        return new PhpRedisSentinelConnection(
            $client, $connector, [], $this->policy($attempts, $delayMs, $deadlineMs), $this->logger,
        );
    }

    /**
     * A client whose ping() fails a given number of times before succeeding, recording every read-timeout change.
     *
     * @param  RedisException|string  $failure  What each failing ping throws; a string becomes a RedisException.
     * @param  int  $pingMs  How far each ping moves the clock.
     */
    private function flakyClient(int $failures, RedisException|string $failure, int $pingMs = 0): object
    {
        return new class($failures, $failure, $this->clock, $pingMs)
        {
            /** @var list<float> Every value OPT_READ_TIMEOUT was set to, in order. */
            public array $readTimeouts = [];

            public int $pings = 0;

            private float $readTimeout = 2.0;

            public function __construct(
                private int $failures,
                private readonly RedisException|string $failure,
                private readonly FakeClock $clock,
                private readonly int $pingMs,
            ) {}

            public function ping(): string
            {
                $this->pings++;
                $this->clock->advance($this->pingMs);

                if ($this->failures-- > 0) {
                    throw is_string($this->failure) ? new RedisException($this->failure) : $this->failure;
                }

                return 'PONG';
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function close(): bool
            {
                return true;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }

            public function getOption(int $option): float
            {
                return $option === Redis::OPT_READ_TIMEOUT ? $this->readTimeout : 0.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                if ($option === Redis::OPT_READ_TIMEOUT) {
                    $this->readTimeout = (float) $value;
                    $this->readTimeouts[] = (float) $value;
                }

                return true;
            }
        };
    }

    /**
     * A client that fails the first $failures subscriptions and every ping(), recording every read-timeout change.
     */
    private function subscriberClient(int $failures): object
    {
        return new class($failures)
        {
            /** @var list<float> Every value OPT_READ_TIMEOUT was set to, in order. */
            public array $readTimeouts = [];

            public int $subscribes = 0;

            private float $readTimeout = 2.0;

            public function __construct(private int $failures) {}

            public function ping(): never
            {
                throw new RedisException('Connection lost');
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function clearLastError(): bool
            {
                return true;
            }

            public function close(): bool
            {
                return true;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }

            public function getOption(int $option): float
            {
                return $option === Redis::OPT_READ_TIMEOUT ? $this->readTimeout : 0.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                if ($option === Redis::OPT_READ_TIMEOUT) {
                    $this->readTimeout = (float) $value;
                    $this->readTimeouts[] = (float) $value;
                }

                return true;
            }

            /**
             * Delivers one message, as phpredis calls the handler: ($redis, $channel, $message).
             *
             * @param  array<array-key, string>  $channels
             */
            public function subscribe(array $channels, callable $callback): void
            {
                $this->establish();

                $callback($this, $channels[0] ?? '', 'message');
            }

            /**
             * Delivers one message, as phpredis calls the handler: ($redis, $pattern, $channel, $message).
             *
             * @param  array<array-key, string>  $patterns
             */
            public function psubscribe(array $patterns, callable $callback): void
            {
                $this->establish();

                $callback($this, $patterns[0] ?? '', 'channel', 'message');
            }

            /**
             * Count the subscription, and fail it while failures are left.
             */
            private function establish(): void
            {
                $this->subscribes++;

                if ($this->failures-- > 0) {
                    throw new RedisException('Connection lost');
                }
            }
        };
    }

    /**
     * A client whose pipeline() hands out a pipeline, or fails: while opening it, or at exec().
     */
    private function pipelineClient(string $failAt = ''): object
    {
        return new class($failAt)
        {
            public int $opens = 0;

            public function __construct(private readonly string $failAt) {}

            public function pipeline(): object
            {
                $this->opens++;

                if ($this->failAt === 'open') {
                    throw new RedisException('Redis server went away');
                }

                return new class($this->failAt === 'exec')
                {
                    public function __construct(private readonly bool $fails) {}

                    /**
                     * @return list<int>
                     */
                    public function exec(): array
                    {
                        if ($this->fails) {
                            throw new RedisException('Redis server went away');
                        }

                        return [1, 1];
                    }

                    public function getMode(): int
                    {
                        // Asked only after exec() failed: a lost connection, which ends the pipeline.
                        return Redis::ATOMIC;
                    }

                    public function isConnected(): bool
                    {
                        // Asked only after exec() failed: a lost connection, which closes the socket.
                        return false;
                    }
                };
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function close(): bool
            {
                return true;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }
        };
    }

    /**
     * A client that answers any command (the blocking pops, xread) by following a script, one step per call.
     *
     * Each step may move the clock ('ms'), then throws ('throw'), leaves an error for getLastError() ('error'), and
     * returns ('return'). Every call is recorded with its arguments and the read timeout in force.
     *
     * @param  list<array{ms?: int, throw?: string, error?: string, return?: mixed}>  $script
     */
    private function blockingClient(array $script, float $readTimeout = 2.0, ?string $lastError = null): object
    {
        return new class($script, $readTimeout, $lastError, $this->clock)
        {
            /** @var list<array{string, list<mixed>, float}> Every command: its name, arguments and read timeout. */
            public array $calls = [];

            /** @var list<float> Every value OPT_READ_TIMEOUT was set to, in order. */
            public array $readTimeouts = [];

            /**
             * @param  list<array{ms?: int, throw?: string, error?: string, return?: mixed}>  $script
             */
            public function __construct(
                private array $script,
                private float $readTimeout,
                private ?string $lastError,
                private readonly FakeClock $clock,
            ) {}

            /**
             * @param  list<mixed>  $arguments
             */
            public function __call(string $method, array $arguments): mixed
            {
                $this->calls[] = [$method, $arguments, $this->readTimeout];
                $step = array_shift($this->script) ?? [];

                $this->clock->advance($step['ms'] ?? 0);

                if (isset($step['throw'])) {
                    throw new RedisException($step['throw']);
                }

                if (isset($step['error'])) {
                    $this->lastError = $step['error'];
                }

                return $step['return'] ?? [];
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }

            public function getOption(int $option): float
            {
                return $option === Redis::OPT_READ_TIMEOUT ? $this->readTimeout : 0.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                if ($option === Redis::OPT_READ_TIMEOUT) {
                    $this->readTimeout = (float) $value;
                    $this->readTimeouts[] = (float) $value;
                }

                return true;
            }

            public function close(): bool
            {
                return true;
            }

            public function clearLastError(): bool
            {
                $this->lastError = null;

                return true;
            }

            public function getLastError(): ?string
            {
                return $this->lastError;
            }
        };
    }

    /**
     * A client whose scans follow a script, one step per call: each step throws ('throw'), or moves the cursor to
     * 'next' and returns 'keys'. Every cursor a scan was called with is recorded.
     *
     * @param  list<array{throw?: string, next?: int, keys?: list<string>}>  $script
     */
    private function scanClient(array $script): object
    {
        return new class($script)
        {
            /** @var list<int|string|null> The cursor of every scan call, in order. */
            public array $cursors = [];

            /**
             * @param  list<array{throw?: string, next?: int, keys?: list<string>}>  $script
             */
            public function __construct(private array $script) {}

            /**
             * @return list<string>
             */
            public function scan(int|string|null &$cursor, ?string $pattern = null, int $count = 0): array
            {
                return $this->page($cursor);
            }

            /**
             * @return list<string>
             */
            public function zscan(string $key, int|string|null &$cursor, ?string $pattern = null, int $count = 0): array
            {
                return $this->page($cursor);
            }

            /**
             * @return list<string>
             */
            public function hscan(string $key, int|string|null &$cursor, ?string $pattern = null, int $count = 0): array
            {
                return $this->page($cursor);
            }

            /**
             * @return list<string>
             */
            public function sscan(string $key, int|string|null &$cursor, ?string $pattern = null, int $count = 0): array
            {
                return $this->page($cursor);
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }

            public function getOption(int $option): float
            {
                return $option === Redis::OPT_READ_TIMEOUT ? 2.0 : 0.0;
            }

            public function setOption(int $option, mixed $value): bool
            {
                return true;
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function close(): bool
            {
                return true;
            }

            /**
             * @return list<string>
             */
            private function page(int|string|null &$cursor): array
            {
                $this->cursors[] = $cursor;
                $step = array_shift($this->script) ?? [];

                if (isset($step['throw'])) {
                    throw new RedisException($step['throw']);
                }

                $cursor = $step['next'] ?? 0;

                return $step['keys'] ?? [];
            }
        };
    }

    /**
     * A client with a serializer and a compressor: after its first $after commands, the next $failures fail with a
     * lost connection. Every command is recorded with the serializer and compressor in force when it ran.
     */
    private function packingClient(int $failures = 0, int $after = 0): object
    {
        return new class($failures, $after)
        {
            /** @var list<array{string, int, int}> Every command: its name, serializer and compressor. */
            public array $commands = [];

            /** @var array<int, int> The options this client holds, as phpredis numbers them. */
            public array $options = [Redis::OPT_SERIALIZER => Redis::SERIALIZER_PHP, Redis::OPT_COMPRESSION => 1];

            public function __construct(private int $failures, private readonly int $after) {}

            /**
             * @param  list<mixed>  $arguments
             */
            public function __call(string $method, array $arguments): mixed
            {
                $this->commands[] = [$method, $this->options[Redis::OPT_SERIALIZER], $this->options[Redis::OPT_COMPRESSION]];

                if (count($this->commands) > $this->after && $this->failures-- > 0) {
                    throw new RedisException('Connection lost');
                }

                return 1;
            }

            public function getLastError(): ?string
            {
                return null;
            }

            public function close(): bool
            {
                return true;
            }

            public function getMode(): int
            {
                return Redis::ATOMIC;
            }

            /**
             * @return array{int, int}
             */
            public function getTransferredBytes(): array
            {
                return [0, 0];
            }

            public function getDbNum(): int
            {
                return 0;
            }

            public function isConnected(): bool
            {
                return true;
            }

            public function getOption(int $option): int|float
            {
                return $option === Redis::OPT_READ_TIMEOUT ? 2.0 : ($this->options[$option] ?? 0);
            }

            public function setOption(int $option, mixed $value): bool
            {
                if ($option !== Redis::OPT_READ_TIMEOUT && is_int($value)) {
                    $this->options[$option] = $value;
                }

                return true;
            }
        };
    }

    public function test_subscriptions_get_blocking_retry_semantics(): void
    {
        // A 1 ms deadline against a 10 ms delay: a command gets no retries, a subscription is not charged for it.
        $client = $this->subscriberClient(failures: 2);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 2, deadlineMs: 1, delayMs: 10);

        $connection->subscribe(['events'], static fn () => null);

        $this->assertSame(3, $client->subscribes, 'the deadline must not be charged against a subscription');
        $this->assertSame([true, true], $refreshes);
    }

    public function test_a_command_on_the_same_connection_still_honours_the_deadline(): void
    {
        // The blocking policy is per call: a subscription, retried under it, must not leak it into later commands.
        $client = $this->subscriberClient(failures: 1);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 2, deadlineMs: 1, delayMs: 10);

        $connection->subscribe(['events'], static fn () => null);
        $this->assertSame(2, $client->subscribes, 'the subscription was retried under the blocking policy');

        try {
            $connection->command('ping');
            $this->fail('Expected the deadline to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('gave up after 0 retries', $exception->getMessage());
        }
    }

    public function test_a_subscription_runs_with_a_read_timeout_of_its_own_and_puts_the_other_back(): void
    {
        // Under the ordinary read timeout an idle subscriber would hit a failover-class read error every few seconds.
        $client = $this->subscriberClient(failures: 0);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $connection->subscribe(['events'], static fn () => null);

        $this->assertSame([60.0, 2.0], $client->readTimeouts, 'raised for the subscription, restored after it');
    }

    public function test_the_read_timeout_is_restored_even_when_the_subscription_dies(): void
    {
        // Left as it was, the next ordinary command against a dying master would hang for a minute.
        $client = $this->subscriberClient(failures: PHP_INT_MAX);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 1);

        try {
            $connection->subscribe(['events'], static fn () => null);
            $this->fail('Expected the subscription to give up.');
        } catch (SentinelFailoverException) {
            $this->assertSame([60.0, 2.0, 60.0, 2.0], $client->readTimeouts);
        }
    }

    /**
     * A message handler that uses the connection can replace its client mid-subscription; the raised read timeout
     * still goes back on the subscriber it was raised on, and the replacement keeps its own.
     */
    public function test_a_read_timeout_is_restored_on_the_client_it_was_changed_on_when_the_client_is_replaced(): void
    {
        $subscriber = $this->subscriberClient(failures: 0);
        $replacement = $this->flakyClient(0, 'unused');
        $refreshes = [];
        $connection = $this->connection($subscriber, $replacement, $refreshes);

        // The subscriber's ping fails, so the command's retry rebuilds the connection onto the replacement.
        $connection->subscribe(['events'], static function () use ($connection): void {
            $connection->command('ping');
        });

        $this->assertSame($replacement, $connection->client());
        $this->assertSame([60.0, 2.0], $subscriber->readTimeouts, 'raised and restored on the subscriber itself');
        $this->assertSame([], $replacement->readTimeouts, 'the replacement keeps its own read timeout');
    }

    public function test_psubscribe_behaves_like_subscribe(): void
    {
        $client = $this->subscriberClient(failures: 1);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 2, deadlineMs: 1, delayMs: 10);

        $connection->psubscribe(['events.*'], static fn () => null);

        $this->assertSame(2, $client->subscribes);
        $this->assertSame([60.0, 2.0, 60.0, 2.0], $client->readTimeouts);
    }

    public function test_retries_after_a_retryable_failure_with_forced_rediscovery(): void
    {
        $refreshes = [];
        $client = $this->flakyClient(1, "READONLY You can't write against a read only replica.");
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame([true], $refreshes, 'the rebuild must force fresh sentinel discovery');
    }

    public function test_the_retry_predicate_is_case_insensitive(): void
    {
        $refreshes = [];
        $client = $this->flakyClient(1, 'Connection Refused by peer');
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame('PONG', $connection->command('ping'));
    }

    public function test_discovery_failures_mid_command_spend_retry_budget_instead_of_escaping(): void
    {
        // Sentinels answering but naming no master is an election in flight: spend budget, do not escape.
        $refreshes = [];
        $client = $this->flakyClient(1, new SentinelDiscoveryException(
            'Unable to resolve the Redis master for service [mymaster]',
            anySentinelAnswered: true,
        ));
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame([true], $refreshes, 'a discovery failure must force refreshed rediscovery');
    }

    public function test_non_retryable_errors_propagate_immediately_without_rediscovery(): void
    {
        $refreshes = [];
        $client = $this->flakyClient(1, 'WRONGTYPE Operation against a key holding the wrong kind of value');
        $connection = $this->connection($client, null, $refreshes);

        try {
            $connection->command('ping');
            $this->fail('Expected the application error to propagate untouched.');
        } catch (RedisException $exception) {
            $this->assertStringContainsString('WRONGTYPE', $exception->getMessage());
            $this->assertSame([], $refreshes, 'application errors must never trigger rediscovery');
        }
    }

    public function test_exhaustion_wraps_the_original_error_after_the_configured_retries(): void
    {
        $refreshes = [];
        $client = $this->flakyClient(PHP_INT_MAX, 'Connection lost');
        $connection = $this->connection($client, null, $refreshes, attempts: 2);

        try {
            $connection->command('ping');
            $this->fail('Expected the retry budget to exhaust.');
        } catch (SentinelFailoverException $exception) {
            // A RedisException subclass, so `catch (RedisException)` around Redis work still holds.
            $this->assertInstanceOf(RedisException::class, $exception);
            $this->assertStringContainsString('gave up after 2 retries', $exception->getMessage());
            $this->assertInstanceOf(RedisException::class, $exception->getPrevious());
            $this->assertCount(2, $refreshes);
        }
    }

    public function test_pipelines_retry_like_single_commands(): void
    {
        // pipeline() talks to the client directly, bypassing command(), and must heal the same way.
        $refreshes = [];
        $failing = $this->pipelineClient(failAt: 'open');
        $connection = $this->connection($failing, $this->pipelineClient(), $refreshes);

        $this->assertSame([1, 1], $connection->pipeline(static function (): void {}));
        $this->assertSame([true], $refreshes);
        $this->assertSame(1, $failing->opens, 'the dead client is opened once: no retry outside the budget');
    }

    public function test_a_pipeline_lost_mid_exec_is_rebuilt_only_by_rediscovery(): void
    {
        // Laravel rebuilds from the cached address when exec() loses the connection; only rediscovery may here.
        $refreshes = [];
        $connection = $this->connection($this->pipelineClient(failAt: 'exec'), $this->pipelineClient(), $refreshes);

        $this->assertSame([1, 1], $connection->pipeline(static function (): void {}));
        $this->assertSame([true], $refreshes);
    }

    public function test_an_exhausted_budget_leaves_the_connection_usable_for_the_next_command(): void
    {
        // The connection stays pooled: it is flagged stale on the way out and rebuilt by the next operation.
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $handOut = $dead;
        $refreshes = [];

        $connector = function (bool $refresh = false) use (&$handOut, &$refreshes): object {
            $refreshes[] = $refresh;

            return $handOut;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Expected: nothing is reachable yet.
        }

        // The master comes back. The next command must rebuild before running anything, decided by the flag.
        $handOut = $healthy;
        $refreshes = [];

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame([true], $refreshes, 'the stale client must be rebuilt before the operation runs');
    }

    /**
     * Every attempt, the first included, runs under a read timeout cut to what the deadline has left, and gets the
     * configured one back afterwards.
     */
    public function test_every_attempt_runs_under_a_read_timeout_cut_to_the_remaining_budget(): void
    {
        $client = $this->flakyClient(1, 'Connection lost', pingMs: 20);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 2, deadlineMs: 50);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame([0.05, 2.0, 0.03, 2.0], $client->readTimeouts, 'the retry gets what is left, never more');
    }

    public function test_the_read_timeout_is_restored_after_an_attempt_that_throws(): void
    {
        $client = $this->flakyClient(PHP_INT_MAX, 'Connection lost');
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 1, deadlineMs: 50);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Every clamp is paired with a restore, the last one included.
            $this->assertSame([0.05, 2.0, 0.05, 2.0], $client->readTimeouts);
        }
    }

    /**
     * A stale client is rebuilt on the way into the next operation, under the deadline. When the rebuild alone
     * spends it, the command must not run on the fresh client: the deadline covers the whole operation.
     */
    public function test_a_stale_rebuild_that_spends_the_deadline_ends_the_operation_before_the_command(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $handOut = $dead;

        $connector = function (bool $refresh = false) use (&$handOut): object {
            $this->clock->advance(40);

            return $handOut;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1, 0, 30), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $handOut = $healthy;

        try {
            $connection->command('ping');
            $this->fail('Expected the spent rebuild to end the operation.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('rebuilding the client', $exception->getMessage());
            $this->assertSame(0, $healthy->pings, 'the command must not run on a budget the rebuild spent');
        }
    }

    /**
     * A rebuild that succeeded but spent the deadline ends its operation, and leaves a client nothing has failed on:
     * the next operation runs on it instead of rebuilding again. One forced rebuild per exhaustion.
     */
    public function test_a_successful_rebuild_that_spent_the_deadline_is_not_rebuilt_again(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $handOut = $dead;
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$handOut, &$rebuilds): object {
            $rebuilds++;
            $this->clock->advance(40);

            return $handOut;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1, 0, 30), $this->logger);

        foreach (['exhausts: flagged stale', 'the rebuild spends the deadline'] as $step) {
            try {
                $connection->command('ping');
                $this->fail("Expected the operation to give up ({$step}).");
            } catch (SentinelFailoverException) {
                $handOut = $healthy;
            }
        }

        $rebuildsBefore = $rebuilds;

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame($rebuildsBefore, $rebuilds, 'no second rebuild');
        $this->assertSame(1, $healthy->pings);
    }

    public function test_a_failed_rebuild_that_spent_the_deadline_is_rebuilt_again(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $rediscoveryFails = true;
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$rediscoveryFails, &$rebuilds, $healthy): object {
            $rebuilds++;

            if ($rediscoveryFails) {
                $this->clock->advance(40);

                throw new RedisException('Connection refused');
            }

            return $healthy;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1, 0, 30), $this->logger);

        foreach (['exhausts: flagged stale', 'the rebuild fails and spends the deadline'] as $step) {
            try {
                $connection->command('ping');
                $this->fail("Expected the operation to give up ({$step}).");
            } catch (SentinelFailoverException) {
                // The dead client is kept.
            }
        }

        $rediscoveryFails = false;
        $rebuildsBefore = $rebuilds;
        $deadPings = $dead->pings;

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame($rebuildsBefore + 1, $rebuilds, 'the dead client kept by the failed rebuild is rebuilt');
        $this->assertSame($deadPings, $dead->pings, 'before anything is sent to it again');
    }

    /**
     * The same inside the retry loop: a rediscovery that succeeded but spent the deadline leaves a client nothing has
     * failed on, while a rediscovered client whose attempt failed is flagged like any other.
     */
    public function test_a_client_rediscovered_by_the_retry_is_flagged_only_once_it_failed(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $fresh = $this->flakyClient(0, 'unused');
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$rebuilds, $fresh): object {
            $rebuilds++;
            $this->clock->advance(40);

            return $fresh;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1, 0, 30), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the rediscovery to spend the deadline.');
        } catch (SentinelFailoverException) {
            // Rediscovered once, then out of time before an attempt on it.
        }

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame(1, $rebuilds, 'the rediscovered client is used as it is');
    }

    public function test_a_rediscovered_client_that_failed_too_is_rebuilt_by_the_next_operation(): void
    {
        $first = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $second = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $handOut = [$second, $healthy];
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$handOut, &$rebuilds): object {
            $rebuilds++;

            return array_shift($handOut) ?? throw new RuntimeException('no more clients');
        };

        $connection = new PhpRedisSentinelConnection($first, $connector, [], $this->policy(1), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust on the rediscovered client too.');
        } catch (SentinelFailoverException) {
            // $second was rediscovered, and its attempt failed.
        }

        $secondPings = $second->pings;

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame(2, $rebuilds, 'the failed rediscovered client is replaced');
        $this->assertSame($secondPings, $second->pings, 'before anything is sent to it again');
        $this->assertSame(1, $healthy->pings);
    }

    public function test_a_failed_rediscovery_keeps_the_previous_client_instead_of_a_closed_one(): void
    {
        $client = $this->flakyClient(1, 'Connection lost');
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$rebuilds): never {
            $rebuilds++;

            throw new SentinelDiscoveryException('no master yet', anySentinelAnswered: true);
        };

        $connection = new PhpRedisSentinelConnection($client, $connector, [], $this->policy(), $this->logger);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame(1, $rebuilds);
        $this->assertSame($client, $connection->client(), 'the original client must survive a failed rebuild');
        $this->assertCount(1, $this->logger->warnings(), 'the failed rediscovery has no line of its own');
    }

    public function test_a_failed_rediscovery_is_reported_in_the_next_attempts_warning(): void
    {
        $client = $this->flakyClient(2, 'Connection lost');
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$rebuilds, $client): object {
            if (++$rebuilds === 1) {
                throw new SentinelDiscoveryException('no master yet', anySentinelAnswered: true);
            }

            return $client;
        };

        $connection = new PhpRedisSentinelConnection($client, $connector, [], $this->policy(), $this->logger);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame([
            'Redis sentinel connection [unknown]: retryable failure (attempt 1/3, 0ms elapsed), ping did not run, rediscovering master: Connection lost',
            'Redis sentinel connection [unknown]: retryable failure (attempt 2/3, 0ms elapsed), ping did not run, rediscovering master: Connection lost; last rediscovery failed: no master yet',
        ], $this->logger->warnings());
    }

    /**
     * A stale client's rebuild is a connect, and fails like one: a failover-class failure is the attempt's failure,
     * retried with its own message in the warning, and nothing is sent to the dead client.
     */
    public function test_a_stale_rebuild_that_fails_is_the_attempts_failure_and_is_retried(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection refused');
        $healthy = $this->flakyClient(0, 'unused');
        $handOut = [];

        $connector = function (bool $refresh = false) use (&$handOut, $dead): object {
            $next = array_shift($handOut) ?? $dead;

            return $next instanceof Throwable ? throw $next : $next;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $handOut = [new RedisException('Connection refused by the master the sentinels still name'), $healthy];
        $deadPings = $dead->pings;
        $warnings = count($this->logger->warnings());

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame($deadPings, $dead->pings, 'nothing sent to the dead client');
        $this->assertStringEndsWith(
            'rediscovering master: Connection refused by the master the sentinels still name',
            $this->logger->warnings()[$warnings] ?? '',
        );
    }

    /**
     * No sentinel answering says nothing about the data node: the stale client gets the attempt, as it would between
     * retries, unflagged first, so a working one is not rebuilt before every later operation.
     */
    public function test_with_no_sentinel_answering_a_stale_client_that_works_is_used_and_unflagged(): void
    {
        // Fails the exhausted operation's two pings, then works.
        $client = $this->flakyClient(2, 'Connection lost');
        $rebuilds = 0;

        $connector = function (bool $refresh = false) use (&$rebuilds): never {
            $rebuilds++;

            throw new SentinelDiscoveryException('No sentinel answered: s1:26379, s2:26379', anySentinelAnswered: false);
        };

        $connection = new PhpRedisSentinelConnection($client, $connector, [], $this->policy(1), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $this->assertTrue($this->isStale($connection));
        $rebuildsBefore = $rebuilds;

        $this->assertSame('PONG', $connection->command('ping'), 'the old client served it');
        $this->assertSame($rebuildsBefore + 1, $rebuilds, 'one rebuild tried');
        $this->assertFalse($this->isStale($connection));

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame($rebuildsBefore + 1, $rebuilds, 'no sentinel round before the next operation');
    }

    public function test_with_no_sentinel_answering_a_stale_client_that_is_dead_gives_up_naming_the_sentinels_and_is_flagged_again(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection lost');

        $connector = function (bool $refresh = false): never {
            throw new SentinelDiscoveryException('No sentinel answered: s1:26379, s2:26379', anySentinelAnswered: false);
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1), $this->logger);

        foreach (['exhausts: flagged stale', 'the old client is tried, fails, and the budget runs out'] as $step) {
            try {
                $connection->command('ping');
                $this->fail("Expected the budget to exhaust ({$step}).");
            } catch (SentinelFailoverException $exception) {
                $this->assertStringEndsWith('Connection lost; last rediscovery failed: No sentinel answered: s1:26379, s2:26379', $exception->getMessage());
            }
        }

        $this->assertTrue($this->isStale($connection));
    }

    /**
     * Sentinels that time out rather than refuse can spend the deadline in the rebuild: the give-up then carries the
     * no-sentinel exception, the one that says what is wrong, and the client is flagged again.
     */
    public function test_a_no_sentinel_rebuild_that_spends_the_deadline_gives_up_with_that_exception_as_the_cause(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection lost');
        $sentinelsDown = new SentinelDiscoveryException('No sentinel answered: s1:26379, s2:26379', anySentinelAnswered: false);

        $connector = function (bool $refresh = false) use ($sentinelsDown): never {
            $this->clock->advance(40);

            throw $sentinelsDown;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1, 0, 30), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $deadPings = $dead->pings;

        try {
            $connection->command('ping');
            $this->fail('Expected the rebuild to spend the deadline.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame($sentinelsDown, $exception->getPrevious());
            $this->assertStringEndsWith('rebuilding the client: No sentinel answered: s1:26379, s2:26379', $exception->getMessage());
        }

        $this->assertSame($deadPings, $dead->pings, 'the command did not run');
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * Any other failure that is not failover-class names something wrong with the rebuilt client, such as its
     * credentials, and is let through as connect() would let it; the old client is not tried behind it.
     */
    public function test_a_stale_rebuild_that_fails_on_a_configuration_error_is_let_through_without_trying_the_old_client(): void
    {
        $dead = $this->flakyClient(PHP_INT_MAX, 'Connection lost');
        $wrongPassword = new RedisException('WRONGPASS invalid username-password pair or user is disabled.');
        $handOut = [$dead];

        $connector = function (bool $refresh = false) use (&$handOut): object {
            $next = array_shift($handOut) ?? throw new RuntimeException('no more clients');

            return $next instanceof Throwable ? throw $next : $next;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(1), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $handOut = [$wrongPassword];
        $deadPings = $dead->pings;

        try {
            $connection->command('ping');
            $this->fail('Expected the failed rebuild to end the operation.');
        } catch (RedisException $exception) {
            $this->assertSame($wrongPassword, $exception, 'as connect() would let it through');
        }

        $this->assertSame($deadPings, $dead->pings, 'the old client was not tried');
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * Whether the connection will rebuild its client before the next operation.
     */
    private function isStale(PhpRedisSentinelConnection $connection): bool
    {
        return (bool) (new ReflectionProperty($connection, 'clientIsStale'))->getValue($connection);
    }

    public function test_a_failed_rediscovery_is_survivable_within_the_budget(): void
    {
        $callCount = 0;
        $client = $this->flakyClient(2, 'Connection lost');

        $connector = function (bool $refresh = false) use (&$callCount, $client): object {
            if (++$callCount === 1) {
                // Mid-failover: sentinels reachable but no master elected yet.
                throw new RuntimeException('Unable to resolve the Redis master');
            }

            return $client;
        };

        $connection = new PhpRedisSentinelConnection($client, $connector, [], $this->policy(), $this->logger);

        $this->assertSame('PONG', $connection->command('ping'));
        $this->assertSame(2, $callCount, 'the second attempt must rediscover again after the first failed');
    }

    /**
     * A healthy wait longer than the read timeout is not a failover: the pop reads under its wait plus the configured
     * read timeout as headroom, and the configured value comes back afterwards.
     */
    public function test_a_blocking_pop_waits_its_timeout_plus_headroom_without_a_rediscovery(): void
    {
        $client = $this->blockingClient([['ms' => 5000, 'return' => ['q', 'job']]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 5));
        $this->assertSame([7.0, 2.0], $client->readTimeouts);
        $this->assertSame([], $refreshes);
    }

    /**
     * While a WATCH is in force a failure is not retried, but the pop still waits under its own timeout: it would
     * otherwise fail at the read timeout, 2 s into a 5 s wait.
     */
    public function test_a_blocking_pop_while_watching_waits_its_timeout_plus_headroom_and_is_not_retried(): void
    {
        $client = $this->blockingClient([
            ['return' => true],
            ['ms' => 5000, 'return' => ['q', 'job']],
            ['ms' => 3000, 'throw' => 'read error on connection'],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $connection->watch('k');

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 5));
        $this->assertSame(['blpop', [['q'], 5], 7.0], $client->calls[1]);

        try {
            $connection->blpop(['q'], 5);
            $this->fail('Expected the failure to be let through.');
        } catch (RedisException $exception) {
            $this->assertSame('read error on connection', $exception->getMessage());
        }

        $this->assertSame([], $refreshes);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return array<string, array{string, array<array-key, mixed>, float, mixed, mixed}>
     */
    public static function blockingPops(): array
    {
        return [
            // method, arguments, read timeout at the call, reply when empty, what the caller gets back
            'blpop' => ['blpop', [['q'], 3], 5.0, [], null],
            'brpop' => ['brpop', [['q'], 3], 5.0, [], null],
            'bzpopmin' => ['bzpopmin', [['z'], 3], 5.0, [], []],
            'bzpopmax' => ['bzpopmax', [['z'], 3], 5.0, [], []],
            'brpoplpush' => ['brpoplpush', ['src', 'dst', 3], 5.0, false, false],
            'blmove' => ['blmove', ['src', 'dst', 'LEFT', 'RIGHT', 3], 5.0, false, false],
            'blmovem' => ['blmovem', ['src', 'dst', 'LEFT', 'RIGHT', 3], 5.0, [], []],
            'blmpop' => ['blmpop', [3, ['q'], 'LEFT', 1], 5.0, false, false],
            'bzmpop' => ['bzmpop', [3, ['z'], 'MIN', 1], 5.0, false, false],
            'a float timeout' => ['blpop', [['q'], 0.5], 2.5, [], null],
            'a numeric-string timeout' => ['brpoplpush', ['src', 'dst', '3'], 5.0, false, false],
            'a timeout too long to measure' => ['blpop', [['q'], PHP_INT_MAX], 2_147_483_649.0, [], null],
            'an infinite timeout' => ['brpoplpush', ['src', 'dst', INF], 2_147_483_649.0, false, false],
            'blpop, named' => ['blpop', ['timeout_or_key' => 3, 'key_or_keys' => ['q']], 5.0, [], null],
            'brpop, named' => ['brpop', ['timeout_or_key' => 3, 'key_or_keys' => ['q']], 5.0, [], null],
            'bzpopmin, named' => ['bzpopmin', ['timeout_or_key' => 3, 'key' => ['z']], 5.0, [], []],
            'bzpopmax, named' => ['bzpopmax', ['timeout_or_key' => 3, 'key' => ['z']], 5.0, [], []],
            'brpoplpush, named' => ['brpoplpush', ['src', 'dst', 'timeout' => 3], 5.0, false, false],
            'blmove, named' => ['blmove', ['src', 'dst', 'LEFT', 'RIGHT', 'timeout' => 3], 5.0, false, false],
            'blmovem, named' => ['blmovem', ['src', 'dst', 'LEFT', 'RIGHT', 'timeout' => 3], 5.0, [], []],
            'blmpop, named' => ['blmpop', ['keys' => ['q'], 'from' => 'LEFT', 'timeout' => 3], 5.0, false, false],
            'bzmpop, named' => ['bzmpop', ['timeout' => 3, 'keys' => ['z'], 'from' => 'MIN'], 5.0, false, false],
        ];
    }

    /**
     * Each pop in the table, called the way an application would (Laravel's blpop()/brpop(), __call for the rest):
     * its timeout is found in its own position or by its name, and an empty reply comes back as a normal result.
     *
     * @param  array<array-key, mixed>  $arguments
     */
    #[DataProvider('blockingPops')]
    public function test_every_blocking_pop_reads_under_its_own_timeout(
        string $method,
        array $arguments,
        float $readTimeout,
        mixed $emptyReply,
        mixed $result,
    ): void {
        $client = $this->blockingClient([['return' => $emptyReply]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame($result, $connection->{$method}(...$arguments));
        $this->assertSame([$method, $arguments, $readTimeout], $client->calls[0]);
        $this->assertSame([], $refreshes, 'an empty wait is not a failover');
    }

    /**
     * A name phpredis changes would no longer be found, and the pop be cut off at the read timeout. phpredis has
     * blmovem() since 6.4.
     */
    public function test_the_timeouts_are_looked_up_by_phpredis_own_names(): void
    {
        /** @var array<string, array{int, string}> $timeouts */
        $timeouts = (new ReflectionClassConstant(PhpRedisSentinelConnection::class, 'BLOCKING_TIMEOUTS'))->getValue();

        if (version_compare((string) phpversion('redis'), '6.4.0', '<')) {
            unset($timeouts['blmovem']);
        }

        foreach ($timeouts as $method => [$position, $name]) {
            $parameters = (new ReflectionMethod(Redis::class, $method))->getParameters();

            $this->assertSame($name, $parameters[$position === -1 ? 1 : $position]->getName(), $method);
        }
    }

    /**
     * Laravel lowercases what goes through `__call`, and PHP resolves `bLPop()` to `blpop()` by itself, but
     * `command()` passes a name on as given: `Redis::command('bRPopLPush', …)`, in phpredis' own spelling.
     */
    public function test_a_pop_named_as_phpredis_spells_it_through_command_is_found(): void
    {
        $client = $this->blockingClient([['return' => false]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertFalse($connection->command('bRPopLPush', ['src', 'dst', 3]));
        $this->assertSame(['bRPopLPush', ['src', 'dst', 3], 5.0], $client->calls[0]);
    }

    /**
     * @return array<string, array{string, list<mixed>, array{throw?: string, error?: string, return?: mixed}, mixed}>
     */
    public static function unblockedPops(): array
    {
        $unblocked = 'UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)';

        return [
            // method, arguments, the demoted master's answer, the element popped after the rediscovery
            'an empty reply, the error left behind (six pops)' => ['blpop', [['q'], 5], ['error' => $unblocked, 'return' => false], ['q', 'job']],
            'an exception (brpoplpush and blmove)' => ['brpoplpush', ['src', 'dst', 5], ['throw' => $unblocked], 'job'],
        ];
    }

    /**
     * A master demoted mid-wait by a plain REPLICAOF, which unlike Sentinel leaves its clients connected, answers
     * UNBLOCKED in one of two shapes (measured with phpredis 6.3.0 and Redis 7.4): pop() turns the empty reply into
     * an exception, and the policy's fragment makes either one a failover.
     *
     * @param  list<mixed>  $arguments
     * @param  array{throw?: string, error?: string, return?: mixed}  $answer
     */
    #[DataProvider('unblockedPops')]
    public function test_a_pop_unblocked_by_its_master_being_demoted_is_a_failover(
        string $method,
        array $arguments,
        array $answer,
        mixed $element,
    ): void {
        $client = $this->blockingClient([$answer, ['return' => $element]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame($element, $connection->{$method}(...$arguments));
        $this->assertSame([true], $refreshes, 'the demotion ended the wait: rediscover and pop again');
    }

    /**
     * @return array<string, array{string}>
     */
    public static function staleErrors(): array
    {
        return [
            'an earlier WRONGTYPE' => ['WRONGTYPE Operation against a key holding the wrong kind of value'],
            'an earlier UNBLOCKED' => ['UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)'],
        ];
    }

    /**
     * phpredis keeps the last error text after later commands succeed, so only an error the pop itself left counts.
     */
    #[DataProvider('staleErrors')]
    public function test_an_old_error_left_on_the_client_does_not_turn_an_empty_wait_into_a_failover(string $lastError): void
    {
        $client = $this->blockingClient([['return' => []]], lastError: $lastError);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertNull($connection->blpop(['q'], 5));
        $this->assertSame([], $refreshes);
        $this->assertCount(1, $client->calls);
    }

    /**
     * @return array<string, array{string}>
     */
    public static function failoverErrorReplies(): array
    {
        return [
            'READONLY, from a node that is no longer master' => ["READONLY You can't write against a read only replica."],
            'LOADING, from a node loading its dataset' => ['LOADING Redis is loading the dataset in memory'],
        ];
    }

    /**
     * phpredis returns an error reply to six of the pops as an empty reply, the text only in getLastError(). One the
     * retry policy classifies as failover-class is retried after a rediscovery, not returned as an empty wait.
     * READONLY was measured (phpredis 6.3.0, Redis 7.4, a pop on a replica); LOADING is classified the same way.
     */
    #[DataProvider('failoverErrorReplies')]
    public function test_a_failover_class_error_reply_to_a_pop_is_retried(string $error): void
    {
        $client = $this->blockingClient([['error' => $error, 'return' => false], ['return' => ['q', 'job']]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 5));
        $this->assertSame([true], $refreshes, 'rediscover and pop again');
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * Any other error reply stays what Laravel's own connection returns for it: an empty reply, so `null` from blpop().
     */
    public function test_an_error_reply_that_is_not_failover_class_stays_an_empty_reply(): void
    {
        $client = $this->blockingClient([['error' => 'WRONGTYPE Operation against a key holding the wrong kind of value', 'return' => false]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertNull($connection->blpop(['q'], 5));
        $this->assertSame([], $refreshes);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * The demotion Sentinel makes: when it reconfigures the old master it kills that master's clients, so a pop
     * waiting there gets a read error (measured: about 11 s after SENTINEL FAILOVER), not UNBLOCKED. The pop is
     * retried after a rediscovery, again with its whole wait plus headroom: the time already waited is not held
     * against it.
     * Each client gets its own read timeout back.
     */
    public function test_a_pop_whose_connection_is_closed_mid_wait_retries_with_its_whole_wait(): void
    {
        $client = $this->blockingClient([['ms' => 4500, 'throw' => 'read error on connection to 10.0.0.9:6380']]);
        $replacement = $this->blockingClient([['return' => ['q', 'job']]]);
        $refreshes = [];
        $connection = $this->connection($client, $replacement, $refreshes, deadlineMs: 5000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 5));
        $this->assertSame([true], $refreshes);
        $this->assertSame([7.0, 2.0], $client->readTimeouts);
        $this->assertSame([7.0, 2.0], $replacement->readTimeouts);
    }

    /**
     * On a master that hangs, each attempt waits its 3 s in vain, and then the headroom, 2 s or what the deadline has
     * left: 5 s for all of them. A pop that waits longer than the deadline could not be retried otherwise.
     */
    public function test_a_pop_on_a_master_that_hangs_gets_its_wait_on_top_of_the_deadline_for_each_attempt(): void
    {
        $hangs = 'read error on connection to 10.0.0.9:6380';
        $client = $this->blockingClient([['ms' => 5000, 'throw' => $hangs], ['ms' => 5000, 'throw' => $hangs], ['ms' => 4000, 'throw' => $hangs]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        try {
            $connection->blpop(['q'], 3);
            $this->fail('Expected the deadline to end the pop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('gave up after 2 retries and 14000ms', $exception->getMessage());
            $this->assertSame([5.0, 5.0, 4.0], array_column($client->calls, 2), 'the read timeout of each attempt');
        }
    }

    public function test_a_negative_timeout_takes_the_ordinary_path_and_its_false_comes_back_untouched(): void
    {
        $client = $this->blockingClient([['error' => 'ERR timeout is negative', 'return' => false]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertFalse($connection->bzmpop(-1, ['z'], 'MIN', 1));
        $this->assertSame(2.0, $client->calls[0][2]);
        $this->assertSame([], $refreshes);
    }

    public function test_the_read_timeout_goes_back_after_a_blocking_pop_that_throws(): void
    {
        $client = $this->blockingClient([['throw' => 'WRONGTYPE Operation against a key holding the wrong kind of value']]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        try {
            $connection->blpop(['q'], 5);
            $this->fail('Expected the application error to propagate.');
        } catch (RedisException $exception) {
            $this->assertStringContainsString('WRONGTYPE', $exception->getMessage());
            $this->assertSame([7.0, 2.0], $client->readTimeouts);
        }
    }

    public function test_no_pop_starts_once_the_deadline_is_spent(): void
    {
        // 1 s of wait plus 1 s of budget: the read timeout runs out at 2 s, and only the wait is credited.
        $client = $this->blockingClient([['ms' => 2000, 'throw' => 'read error on connection to 10.0.0.9:6380']]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 1000);

        try {
            $connection->blpop(['q'], 1);
            $this->fail('Expected the spent deadline to end the pop.');
        } catch (SentinelFailoverException) {
            $this->assertSame(2.0, $client->calls[0][2], 'the wait plus the 1 s left, not the whole headroom');
            $this->assertCount(1, $client->calls, 'no second pop on a spent deadline');
        }
    }

    /**
     * @return array<string, array{int}>
     */
    public static function rebuildsThatSpendTheBudget(): array
    {
        return ['past the budget' => [6000], 'ending exactly at it' => [5000]];
    }

    /**
     * A pop's attempt deadline is moved later by its wait, so a stale rebuild can spend the budget and still leave
     * that deadline unspent. The pop would then read under at most its own wait, and even an empty queue would end
     * in a read error: it is refused like any command whose budget the rebuild spent.
     */
    #[DataProvider('rebuildsThatSpendTheBudget')]
    public function test_a_stale_rebuild_that_spends_the_budget_ends_a_pop_before_it_is_sent(int $rebuildMs): void
    {
        $dead = $this->blockingClient([['throw' => 'Connection refused']]);
        $healthy = $this->blockingClient([['return' => []]]);
        $handOut = $dead;

        $connector = function (bool $refresh = false) use (&$handOut, $rebuildMs): object {
            $this->clock->advance($rebuildMs);

            return $handOut;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(0, 0, 5000), $this->logger);

        try {
            $connection->command('ping');
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $handOut = $healthy;

        try {
            $connection->blpop(['q'], 5);
            $this->fail('Expected the spent rebuild to end the pop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('rebuilding the client', $exception->getMessage());
            $this->assertSame([], $healthy->calls, 'no pop on a budget the rebuild spent');
        }
    }

    public function test_xread_takes_the_ordinary_path(): void
    {
        // Its block is an option in milliseconds, not a timeout the table knows.
        $client = $this->blockingClient([['return' => []]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $connection->xread(['s' => '$'], 1, 5000);

        $this->assertSame(2.0, $client->calls[0][2]);
    }

    public function test_an_unset_read_timeout_is_cut_to_the_deadline_from_what_the_socket_waits(): void
    {
        // A client reporting 0 waits default_socket_timeout, so a longer deadline must not lengthen that wait.
        $client = $this->blockingClient([['return' => false]], readTimeout: 0.0);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 100_000);

        $connection->get('k');

        $this->assertSame((float) ini_get('default_socket_timeout'), $client->calls[0][2]);
    }

    /**
     * @return array<string, array{float, float, float}>
     */
    public static function readTimeoutsThatAreNotPositive(): array
    {
        $default = (float) ini_get('default_socket_timeout');

        return [
            // reported read timeout, the pop's read timeout, what is put back
            // Without one the socket waits default_socket_timeout; 0 set on a live socket fails every read.
            '0 (unset)' => [0.0, 5.0 + $default, $default],
            'negative (no limit)' => [-1.0, 7.0, -1.0],
        ];
    }

    /**
     * The headroom is the read timeout the socket actually has, the same for every pop: `default_socket_timeout` when
     * none was set. Nothing validates the read timeout yet, and with no limit the headroom would end the read before
     * the end of the wait, so it is then 2.0 s. Without a deadline, as here, the pop is the only thing that changes
     * the read timeout, so what it puts back is what the next command gets.
     */
    #[DataProvider('readTimeoutsThatAreNotPositive')]
    public function test_a_read_timeout_that_is_not_positive_gives_the_headroom_the_socket_has(
        float $readTimeout,
        float $popReadTimeout,
        float $restored,
    ): void {
        $client = $this->blockingClient([['return' => ['q', 'job']], ['return' => ['q', 'job']]], readTimeout: $readTimeout);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $connection->blpop(['q'], 5);
        $connection->blpop(['q'], 5);

        $this->assertSame([$popReadTimeout, $restored, $popReadTimeout, $restored], $client->readTimeouts);
    }

    /**
     * A timeout of 0 waits for ever, which a read timeout would cut short and lifting it would leave a hung master
     * unnoticed: the pop waits in slices of the read timeout instead, each a pop of its own, until one is not empty.
     */
    public function test_a_pop_without_a_timeout_waits_in_slices_until_an_element_arrives(): void
    {
        $client = $this->blockingClient([
            ['ms' => 2000, 'return' => []],
            ['ms' => 2000, 'return' => []],
            ['return' => ['q', 'job']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 0));
        $this->assertSame(array_fill(0, 3, ['blpop', [['q'], 2.0], 4.0]), $client->calls);
        $this->assertSame([], $refreshes, 'an empty slice is not a failover');
    }

    /**
     * @return array<string, array{string, array<array-key, mixed>, array<array-key, mixed>, mixed}>
     */
    public static function popsWithoutATimeout(): array
    {
        return [
            // method, arguments, the arguments of each slice, reply when empty
            'blpop' => ['blpop', [['q'], 0], [['q'], 2.0], []],
            'brpop' => ['brpop', [['q'], 0], [['q'], 2.0], []],
            'bzpopmin' => ['bzpopmin', [['z'], 0], [['z'], 2.0], []],
            'bzpopmax' => ['bzpopmax', [['z'], 0], [['z'], 2.0], []],
            'brpoplpush' => ['brpoplpush', ['src', 'dst', 0], ['src', 'dst', 2.0], false],
            'blmove' => ['blmove', ['src', 'dst', 'LEFT', 'RIGHT', 0], ['src', 'dst', 'LEFT', 'RIGHT', 2.0], false],
            'blmovem' => ['blmovem', ['src', 'dst', 'LEFT', 'RIGHT', 0], ['src', 'dst', 'LEFT', 'RIGHT', 2.0], []],
            'blmpop' => ['blmpop', [0, ['q'], 'LEFT', 1], [2.0, ['q'], 'LEFT', 1], false],
            'bzmpop' => ['bzmpop', [0, ['z'], 'MIN', 1], [2.0, ['z'], 'MIN', 1], false],
            'a float 0' => ['blpop', [['q'], 0.0], [['q'], 2.0], []],
            'a numeric-string 0, where phpredis takes one' => ['brpoplpush', ['src', 'dst', '0'], ['src', 'dst', 2.0], false],
            'a named 0' => ['blmove', ['src', 'dst', 'LEFT', 'RIGHT', 'timeout' => 0], ['src', 'dst', 'LEFT', 'RIGHT', 'timeout' => 2.0], false],
            'a named 0 before the keys' => ['blpop', ['timeout_or_key' => 0, 'key_or_keys' => ['q']], ['timeout_or_key' => 2.0, 'key_or_keys' => ['q']], []],
        ];
    }

    /**
     * Each pop in the table gets its slice where its own timeout was, and loops on its own empty reply.
     *
     * @param  array<array-key, mixed>  $arguments
     * @param  array<array-key, mixed>  $slice
     */
    #[DataProvider('popsWithoutATimeout')]
    public function test_every_blocking_pop_without_a_timeout_waits_in_slices(
        string $method,
        array $arguments,
        array $slice,
        mixed $emptyReply,
    ): void {
        $client = $this->blockingClient([['return' => $emptyReply], ['return' => 'element']]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame('element', $connection->{$method}(...$arguments));
        $this->assertSame([[$method, $slice, 4.0], [$method, $slice, 4.0]], $client->calls);
    }

    /**
     * Each slice recovers under a deadline of its own: the time the empty slices before it took is not recovery.
     */
    public function test_a_failover_between_slices_recovers_under_a_fresh_deadline(): void
    {
        $client = $this->blockingClient([
            ['ms' => 2000, 'return' => []],
            ['ms' => 2000, 'return' => []],
            ['ms' => 2000, 'return' => []],
            ['throw' => 'read error on connection to 10.0.0.9:6380'],
            ['return' => ['q', 'job']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 1000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 0));
        $this->assertSame([true], $refreshes);
    }

    public function test_the_budget_can_run_out_inside_one_slice(): void
    {
        $client = $this->blockingClient([
            ['return' => []],
            ['throw' => 'read error on connection to 10.0.0.9:6380'],
            ['throw' => 'read error on connection to 10.0.0.9:6380'],
            ['return' => ['q', 'job']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 1, deadlineMs: 5000);

        try {
            $connection->blpop(['q'], 0);
            $this->fail('Expected the slice to give up.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('gave up after 1 retry', $exception->getMessage());
            $this->assertCount(3, $client->calls, 'no slice after the one that gave up');
        }
    }

    public function test_an_error_reply_ends_a_pop_without_a_timeout_instead_of_looping(): void
    {
        // phpredis returns an error reply as false, the text in getLastError(): that is not an empty slice.
        $client = $this->blockingClient([
            ['error' => 'WRONGTYPE Operation against a key holding the wrong kind of value', 'return' => false],
            ['return' => ['q', 'job']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertFalse($connection->brpoplpush('src', 'dst', 0));
        $this->assertCount(1, $client->calls);
    }

    public function test_a_failover_class_error_reply_to_a_slice_is_retried_instead_of_ending_the_pop(): void
    {
        // A slice on a node that is no longer master, such as one reached through a stale cached address.
        $client = $this->blockingClient([
            ['error' => "READONLY You can't write against a read only replica.", 'return' => false],
            ['return' => ['q', 'job']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertSame(['q', 'job'], $connection->blpop(['q'], 0));
        $this->assertSame([true], $refreshes);
        $this->assertCount(2, $client->calls);
    }

    /**
     * @return array<string, array{string}>
     */
    public static function stringTimeouts(): array
    {
        return ['0' => ['0'], '5' => ['5']];
    }

    /**
     * phpredis refuses a string timeout in the pops that take it last, at once and without an error to go by, so
     * the call goes to it untouched: a slice would pass a float and turn the refusal into a wait.
     */
    #[DataProvider('stringTimeouts')]
    public function test_a_string_timeout_in_a_pop_that_takes_it_last_is_left_to_phpredis(string $timeout): void
    {
        $client = $this->blockingClient([['return' => false], ['return' => ['q', 'job']]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, deadlineMs: 5000);

        $this->assertNull($connection->blpop(['q'], $timeout));
        $this->assertSame([['blpop', [['q'], $timeout], 2.0]], $client->calls, 'one ordinary call');
    }

    /**
     * @return array<string, array{float, float}>
     */
    public static function sliceLengths(): array
    {
        $default = (float) ini_get('default_socket_timeout');

        return [
            // reported read timeout, the slice
            '0 (unset)' => [0.0, $default],
            'negative (no limit)' => [-1.0, 2.0],
        ];
    }

    /**
     * A slice is as long as the headroom: the socket's own read timeout, or 2.0 s when it has no limit.
     */
    #[DataProvider('sliceLengths')]
    public function test_a_read_timeout_that_is_not_positive_gives_the_slice_the_socket_has(float $readTimeout, float $slice): void
    {
        $client = $this->blockingClient([['return' => []], ['return' => ['q', 'job']]], readTimeout: $readTimeout);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $connection->blpop(['q'], 0);

        $this->assertSame([['q'], $slice], $client->calls[0][1]);
        $this->assertSame($slice + $slice, $client->calls[0][2], 'the slice plus the same headroom');
    }

    /**
     * @return array<string, array{string, list<mixed>}>
     */
    public static function scans(): array
    {
        return [
            // method, the arguments before the cursor
            'scan' => ['scan', []],
            'zscan' => ['zscan', ['z']],
            'hscan' => ['hscan', ['h']],
            'sscan' => ['sscan', ['s']],
        ];
    }

    /**
     * @param  list<mixed>  $before
     */
    #[DataProvider('scans')]
    public function test_a_scan_that_fails_at_the_start_cursor_retries_it(string $method, array $before): void
    {
        $client = $this->scanClient([['throw' => 'Connection lost'], ['next' => 5, 'keys' => ['a']]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame([5, ['a']], $connection->{$method}(...[...$before, null]));
        $this->assertSame([null, null], $client->cursors);
        $this->assertSame([true], $refreshes);
        $this->assertCount(1, $this->logger->warnings(), 'the retry only: nothing was restarted');
    }

    /**
     * A cursor is a position in one server's hash table, and each Redis process seeds its hash function at random:
     * the old master's cursor means nothing on the new one, so the retry starts the scan over, and the caller's loop
     * carries on from the new cursor.
     *
     * @param  list<mixed>  $before
     */
    #[DataProvider('scans')]
    public function test_a_scan_that_fails_mid_iteration_restarts_from_the_start_cursor(string $method, array $before): void
    {
        $client = $this->scanClient([['throw' => 'Connection lost'], ['next' => 9, 'keys' => ['b']]]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame([9, ['b']], $connection->{$method}(...[...$before, 17]));
        $this->assertSame([17, null], $client->cursors);
        $this->assertCount(2, $this->logger->warnings());
        $this->assertStringContainsString('restarted', $this->logger->warnings()[1]);
    }

    /**
     * Every retry restarts, even on the old client when rediscovery failed: the server behind it may be a restarted process.
     * The retries are logged each time already, so the restart is logged once per call.
     */
    public function test_a_scan_retried_twice_is_restarted_each_time_and_logged_once(): void
    {
        $client = $this->scanClient([
            ['throw' => 'Connection lost'],
            ['throw' => 'Connection lost'],
            ['next' => 9, 'keys' => ['b']],
        ]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $this->assertSame([9, ['b']], $connection->scan(17));
        $this->assertSame([17, null, null], $client->cursors);

        $restarts = array_filter($this->logger->warnings(), static fn (string $warning): bool => str_contains($warning, 'restarted'));
        $this->assertCount(1, $restarts);
        $this->assertStringNotContainsString('new master', (string) reset($restarts));
    }

    public function test_a_restart_spends_retry_budget_like_any_other_attempt(): void
    {
        $client = $this->scanClient([['throw' => 'Connection lost'], ['throw' => 'Connection lost']]);
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes, attempts: 1);

        try {
            $connection->scan(17);
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('gave up after 1 retry', $exception->getMessage());
            $this->assertSame([17, null], $client->cursors);
        }
    }

    /**
     * @return array<string, array{int|string, int|string|null}>
     */
    public static function cursorsOnARebuiltClient(): array
    {
        return [
            // the caller's cursor, the cursor the rebuilt client gets
            'mid-iteration' => [17, null],
            'finished (0 ends a scan without asking Redis)' => [0, 0],
            'finished, as a string' => ['0', '0'],
        ];
    }

    /**
     * A stale client rebuilt on the way into the scan puts even its first attempt on a new master.
     */
    #[DataProvider('cursorsOnARebuiltClient')]
    public function test_a_scan_on_a_client_rebuilt_on_the_way_in_restarts_an_unfinished_cursor(
        int|string $cursor,
        int|string|null $sent,
    ): void {
        $dead = $this->scanClient([['throw' => 'Connection refused']]);
        $healthy = $this->scanClient([['next' => 0, 'keys' => []]]);
        $handOut = $dead;

        $connector = function (bool $refresh = false) use (&$handOut): object {
            return $handOut;
        };

        $connection = new PhpRedisSentinelConnection($dead, $connector, [], $this->policy(0), $this->logger);

        try {
            $connection->scan(null);
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // Flagged stale on the way out.
        }

        $handOut = $healthy;
        $connection->scan($cursor);

        $this->assertSame([$sent], $healthy->cursors);
    }

    /**
     * Laravel's RateLimiter writes its counters raw inside withoutSerializationOrCompression(), with the SETEX of
     * RedisStore::put() among others. A failover inside the callback replaces the client: the retried SETEX must run
     * raw too, or phpredis serializes the counter, the next INCRBY returns false and the limiter counts 0 hits, and
     * the options must come back on the client the connection holds afterwards, not on the one it dropped.
     */
    public function test_a_client_replaced_inside_without_serialization_or_compression_is_packed_raw_too(): void
    {
        $client = $this->packingClient(failures: 1);
        $replacement = $this->packingClient();
        $refreshes = [];
        $connection = $this->connection($client, $replacement, $refreshes);

        $connection->withoutSerializationOrCompression(fn () => $connection->command('setex', ['limiter', 60, 1]));

        $this->assertSame([true], $refreshes);
        $this->assertSame([['setex', Redis::SERIALIZER_NONE, Redis::COMPRESSION_NONE]], $replacement->commands);
        $this->assertSame([Redis::OPT_SERIALIZER => Redis::SERIALIZER_PHP, Redis::OPT_COMPRESSION => 1], $replacement->options);
    }

    public function test_without_serialization_or_compression_keeps_laravels_behaviour_without_a_failover(): void
    {
        $client = $this->packingClient();
        $refreshes = [];
        $connection = $this->connection($client, null, $refreshes);

        $connection->withoutSerializationOrCompression(fn () => $connection->command('setex', ['limiter', 60, 1]));

        $this->assertSame([['setex', Redis::SERIALIZER_NONE, Redis::COMPRESSION_NONE]], $client->commands);
        $this->assertSame([Redis::OPT_SERIALIZER => Redis::SERIALIZER_PHP, Redis::OPT_COMPRESSION => 1], $client->options);
    }

    public function test_a_nested_call_leaves_the_outer_one_raw_until_it_ends(): void
    {
        $client = $this->packingClient(failures: 1);
        $replacement = $this->packingClient();
        $refreshes = [];
        $connection = $this->connection($client, $replacement, $refreshes);

        $connection->withoutSerializationOrCompression(function () use ($connection): void {
            $connection->withoutSerializationOrCompression(fn () => $connection->command('get', ['limiter']));
            $connection->command('setex', ['limiter', 60, 1]);
        });

        $this->assertSame(
            [['get', Redis::SERIALIZER_NONE, Redis::COMPRESSION_NONE], ['setex', Redis::SERIALIZER_NONE, Redis::COMPRESSION_NONE]],
            $replacement->commands,
        );
        $this->assertSame(Redis::SERIALIZER_PHP, $replacement->options[Redis::OPT_SERIALIZER]);
    }

    public function test_the_options_come_back_on_the_current_client_when_the_callback_throws(): void
    {
        $client = $this->packingClient(failures: 1);
        $replacement = $this->packingClient();
        $refreshes = [];
        $connection = $this->connection($client, $replacement, $refreshes);

        try {
            $connection->withoutSerializationOrCompression(function () use ($connection): never {
                $connection->command('setex', ['limiter', 60, 1]);

                throw new RuntimeException('the callback failed');
            });
        } catch (RuntimeException) {
            // As expected.
        }

        $this->assertSame([Redis::OPT_SERIALIZER => Redis::SERIALIZER_PHP, Redis::OPT_COMPRESSION => 1], $replacement->options);
    }

    public function test_a_client_replaced_after_the_callback_keeps_its_packing(): void
    {
        $client = $this->packingClient(failures: 1, after: 1);
        $replacement = $this->packingClient();
        $refreshes = [];
        $connection = $this->connection($client, $replacement, $refreshes);

        $connection->withoutSerializationOrCompression(fn () => $connection->command('setex', ['limiter', 60, 1]));
        $connection->command('get', ['cached']);

        $this->assertSame([true], $refreshes);
        $this->assertSame([['get', Redis::SERIALIZER_PHP, 1]], $replacement->commands);
    }
}
