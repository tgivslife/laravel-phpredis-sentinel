<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use ErrorException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * A write whose reply was lost may have run, and sent again would run twice. So it is raised, as on Laravel's own
 * connection, unless `command_retries` says to send it again. What cannot do harm twice is sent again either way.
 */
final class CommandRetriesTest extends TestCase
{
    private const string LOST = 'Connection lost';

    private const string NO_REPLY = 'read error on connection to 10.0.0.1:6379';

    private const string DEMOTED = "READONLY You can't write against a read only replica.";

    private RecordingLogger $logger;

    /**
     * How many clients the connection has asked its connector for.
     */
    private int $rediscoveries = 0;

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string, string}>
     */
    public static function writes(): iterable
    {
        // the operation, the call whose reply is lost, what the operation is called in the message
        $increment = static function (object $client): void {
            $client->incr('runs');
        };

        yield 'a command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']), 'incr', 'incr'];
        yield 'a command in mixed case' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('hIncrBy', ['h', 'f', 1]), 'hincrby', 'hincrby'];
        yield 'a script, whatever it does' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->eval('return 1', 0), 'eval', 'eval'];
        yield 'a raw command, whatever it is' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->executeRaw(['GET', 'k']), 'rawcommand', 'rawcommand'];
        yield 'a set that only sets a missing key' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->set('k', 'v', 'EX', 10, 'NX'), 'set', 'set'];
        yield 'a pop that does not block' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('lpop', ['jobs']), 'lpop', 'lpop'];
        yield 'a pipeline' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline($increment), 'exec', 'pipeline'];
        yield 'a transaction' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction($increment), 'exec', 'transaction'];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $write
     */
    #[DataProvider('writes')]
    public function test_a_write_that_may_have_run_is_raised_and_not_sent_again(Closure $write, string $failAt, string $name): void
    {
        $connection = $this->connection([
            new LosingClient($lost = new RedisException(self::NO_REPLY), $failAt, sent: true),
            $next = new LosingClient(null),
        ]);

        $failure = $this->failureOf($write, $connection);

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertSame(
            "Redis sentinel connection [unknown] gave up after 0 retries and 0ms: {$name} may have run, so it was not sent again: ".self::NO_REPLY,
            $failure->getMessage(),
        );
        $this->assertSame($lost, $failure->getPrevious());
        $this->assertSame([0, []], [$this->rediscoveries, $this->logger->warnings()], 'no retry, so no warning');

        // The next operation does not go back to the client that failed.
        $this->assertTrue($connection->command('incr', ['runs']));
        $this->assertSame([1, ['incr']], [$this->rediscoveries, $next->sent()]);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string}>
     */
    public static function harmlessTwice(): iterable
    {
        // the operation, the call whose reply is lost
        yield 'a read Laravel retries' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('hGetAll', ['h']), 'hgetall'];
        yield 'a read Laravel leaves out' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->zrevrangebyscore('z', '+inf', '-inf'), 'zrevrangebyscore'];
        yield 'a script that can only read' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('eval_ro', ['return 1']), 'eval_ro'];
        yield 'a page of a scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->scan(null), 'scan'];
        yield 'a page of a hash scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->hscan('h', null), 'hscan'];
        yield 'a page of a set scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->sscan('s', null), 'sscan'];
        yield 'a page of a sorted set scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->zscan('z', null), 'zscan'];
        yield 'a write Laravel retries' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('mset', [['k' => 'v']]), 'mset'];
        yield 'a plain set' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->set('k', 'v'), 'set'];
        yield 'a WATCH' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('watch', ['k']), 'watch'];
        yield 'a MULTI' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('multi'), 'multi'];
        yield 'a blocking pop' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('blpop', ['jobs', 1]), 'blpop'];
        yield 'a blocking pop without a timeout' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('brpoplpush', ['jobs', 'taken', 0]), 'brpoplpush'];
        yield 'a pipeline that only reads' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->getManyViaPipeline(['a', 'b']), 'exec'];
        yield 'a pipeline that can run twice' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->idempotentPipeline(static function (object $pipeline): void {
            $pipeline->setex('k', 10, 'v');
        }), 'exec'];
        yield 'a subscription' => [static function (PhpRedisSentinelConnection $c): mixed {
            $c->subscribe('news', static function (): void {});

            return null;
        }, 'subscribe'];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('harmlessTwice')]
    public function test_what_does_no_harm_twice_is_sent_again(Closure $operation, string $failAt): void
    {
        $operation($this->connection([
            new LosingClient(new RedisException(self::NO_REPLY), $failAt, sent: true),
            $next = new LosingClient(null),
        ]));

        $this->assertSame(1, $this->rediscoveries);
        $this->assertContains($failAt, $next->sent());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, LosingClient}>
     */
    public static function writesThatDidNotRun(): iterable
    {
        $write = static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']);
        $pipeline = static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline): void {
            $pipeline->incr('runs');
            $pipeline->incr('runs');
        });

        yield 'never sent' => [$write, new LosingClient(new RedisException(self::LOST))];
        yield 'refused' => [$write, new LosingClient(new RedisException(self::DEMOTED), errorReply: true)];
        yield 'a pipeline never sent' => [$pipeline, new LosingClient(new RedisException(self::LOST), 'exec')];
        yield 'a pipeline refused whole' => [
            $pipeline,
            new LosingClient(new RedisException(self::DEMOTED, previous: new RedisException(self::DEMOTED)), 'exec', errorReply: true),
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $write
     */
    #[DataProvider('writesThatDidNotRun')]
    public function test_a_write_that_did_not_run_is_sent_again(Closure $write, LosingClient $client): void
    {
        $write($this->connection([$client, $next = new LosingClient(null)]));

        $this->assertSame(1, $this->rediscoveries);
        $this->assertContains('incr', $next->sent());
    }

    /**
     * @return iterable<string, array{LosingClient}>
     */
    public static function pipelinesThatRanInPart(): iterable
    {
        yield 'refused, after a reply of another kind' => [new LosingClient(new RedisException(self::DEMOTED), 'exec', errorReply: true, received: 4)];
        yield 'refused, along with another error' => [
            new LosingClient(new RedisException(self::DEMOTED, previous: new RedisException('OOM command not allowed')), 'exec', errorReply: true),
        ];
        yield 'cut off midway' => [new LosingClient(new ErrorException('Redis::exec(): Send of 7 bytes failed with errno=104'), 'exec', errorReply: true)];
    }

    #[DataProvider('pipelinesThatRanInPart')]
    public function test_a_pipeline_that_may_have_run_in_part_is_raised(LosingClient $client): void
    {
        $failure = $this->failureOf(
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static fn (object $pipeline): mixed => $pipeline->incr('runs')),
            $this->connection([$client]),
        );

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertStringContainsString('pipeline may have run, so it was not sent again', $failure->getMessage());
        $this->assertSame(0, $this->rediscoveries);
    }

    /**
     * The setting counts the times an operation that may have run is sent again. A retry of one that did not run is
     * none of them.
     */
    public function test_command_retries_is_how_often_a_write_that_may_have_run_is_sent_again(): void
    {
        $unanswered = static fn (): LosingClient => new LosingClient(new RedisException(self::NO_REPLY), sent: true);
        $write = static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']);

        $connection = $this->connection([$unanswered(), new LosingClient(null)], ['command_retries' => 1]);
        $this->assertTrue($write($connection));
        $this->assertStringContainsString(', incr may have run, ', $this->logger->takeWarnings()[0]);

        // As env() returns it.
        $clients = [$unanswered(), new LosingClient(new RedisException(self::LOST)), $unanswered(), $unanswered(), $last = new LosingClient(null)];
        $failure = $this->failureOf($write, $this->connection($clients, ['command_retries' => '2'], attempts: 10));

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertStringContainsString('incr may have run, so it was not sent again', $failure->getMessage());
        $this->assertSame([], $last->sent());
        $this->assertCount(3, $this->logger->takeWarnings());

        // Counted anew for each operation.
        $connection = $this->connection([$unanswered(), $unanswered(), new LosingClient(null)], ['command_retries' => 1]);
        $this->assertInstanceOf(SentinelFailoverException::class, $this->failureOf($write, $connection));
        $this->assertTrue($write($connection));
    }

    /**
     * A retry whose rediscovery failed runs on the client there is. If it goes no better, the cause would show nowhere
     * else: the warnings name it only from the next retry on.
     */
    public function test_a_write_raised_after_a_retry_names_the_last_rediscovery_failure(): void
    {
        // Gets no reply, however often it sends: LosingClient fails only once.
        $client = new class(self::NO_REPLY)
        {
            public int $sent = 0;

            public function __construct(private readonly string $failure) {}

            public function incr(): never
            {
                $this->sent++;

                throw new RedisException($this->failure);
            }

            /**
             * @param  array<array-key, mixed>  $arguments
             */
            public function __call(string $method, array $arguments): mixed
            {
                return match (strtolower($method)) {
                    'gettransferredbytes' => [$this->sent, 0],
                    'getoption' => 2.0,
                    'getmode' => Redis::ATOMIC,
                    'getdbnum' => 0,
                    default => null,
                };
            }
        };
        $connection = new PhpRedisSentinelConnection(
            $client,
            static fn (): never => throw new RedisException('NOAUTH Authentication required.'),
            ['command_retries' => 1],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
        );

        $failure = $this->failureOf(static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']), $connection);

        $this->assertSame(
            'Redis sentinel connection [unknown] gave up after 1 retry and 0ms: incr may have run, so it was not sent again: '
            .self::NO_REPLY.'; last rediscovery failed: NOAUTH Authentication required.',
            $failure->getMessage(),
        );
        $this->assertSame(2, $client->sent);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, non-empty-list<LosingClient>, int, bool, string}>
     */
    public static function failuresAfterOneRetry(): iterable
    {
        // the operation, its clients, `command_retries`, whether it may have run, how the message ends
        $write = static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']);
        $unanswered = static fn (?string $failAt = null): LosingClient => new LosingClient(new RedisException(self::NO_REPLY), $failAt, sent: true);
        $unsent = static fn (?string $failAt = null): LosingClient => new LosingClient(new RedisException(self::LOST), $failAt);
        $refused = static fn (): LosingClient => new LosingClient(new RedisException(self::DEMOTED), errorReply: true);

        yield 'its reply is lost' => [$write, [$unanswered()], 0, true, 'after 0 retries and 0ms: incr may have run, so it was not sent again: '.self::NO_REPLY];
        yield 'it is never sent' => [$write, [$unsent(), $unsent()], 0, false, 'after 1 retry and 0ms: '.self::LOST];
        yield 'it is refused' => [$write, [$refused(), $refused()], 0, false, 'after 1 retry and 0ms: '.self::DEMOTED];
        yield 'its reply is lost, and the retry is never sent' => [$write, [$unanswered(), $unsent()], 1, true, 'after 1 retry and 0ms, incr may have run: '.self::LOST];
        yield 'its reply is lost twice, and no retry is left' => [$write, [$unanswered(), $unanswered()], 5, true, 'after 1 retry and 0ms, incr may have run: '.self::NO_REPLY];
        yield 'what does no harm twice' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->set('k', 'v'),
            [$unanswered(), $unsent()],
            0,
            true,
            'after 1 retry and 0ms, set may have run: '.self::LOST,
        ];
        yield 'a subscription, which has nothing to do twice' => [
            static function (PhpRedisSentinelConnection $c): mixed {
                $c->subscribe('news', static function (): void {});

                return null;
            },
            [$unanswered('subscribe'), $unsent('subscribe')],
            0,
            false,
            'after 1 retry and 0ms: '.self::LOST,
        ];
    }

    /**
     * An application that catches the exception can do it again when it surely did not run. An earlier attempt counts
     * too, though the failure is the last one's.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     * @param  non-empty-list<LosingClient>  $clients
     */
    #[DataProvider('failuresAfterOneRetry')]
    public function test_the_exception_says_whether_the_operation_may_have_run(
        Closure $operation,
        array $clients,
        int $commandRetries,
        bool $mayHaveRun,
        string $message,
    ): void {
        $failure = $this->failureOf($operation, $this->connection($clients, ['command_retries' => $commandRetries], attempts: 1));

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertSame($mayHaveRun, $failure->mayHaveRun);
        $this->assertSame("Redis sentinel connection [unknown] gave up {$message}", $failure->getMessage());
    }

    /**
     * @return iterable<string, array{bool, string}>
     */
    public static function earlierWaits(): iterable
    {
        // whether the reply to the first is lost, how the message ends
        yield 'its reply is lost' => [true, 'after 1 retry and 0ms, brpoplpush may have run: '.self::LOST];
        yield 'it is answered, with nothing' => [false, 'after 1 retry and 0ms: '.self::LOST];
    }

    /**
     * A blocking pop without a timeout waits a while at a time. One wait may have taken an element, though its retry
     * then found none, so that still counts when a later wait is never sent.
     */
    #[DataProvider('earlierWaits')]
    public function test_a_pop_without_a_timeout_may_have_run_if_any_of_its_waits_may_have(bool $lost, string $message): void
    {
        // Answers one wait, with nothing, and fails before it sends another.
        $client = new class(self::LOST)
        {
            private int $sent = 0;

            public function __construct(private readonly string $failure) {}

            public function brpoplpush(): false
            {
                return $this->sent++ === 0 ? false : throw new RedisException($this->failure);
            }

            /**
             * @param  array<array-key, mixed>  $arguments
             */
            public function __call(string $method, array $arguments): mixed
            {
                return match (strtolower($method)) {
                    'gettransferredbytes' => [min($this->sent, 1), 0],
                    'getoption' => 2.0,
                    'getmode' => Redis::ATOMIC,
                    'getdbnum' => 0,
                    default => null,
                };
            }
        };
        $connection = new PhpRedisSentinelConnection(
            $lost ? new LosingClient(new RedisException(self::NO_REPLY), 'brpoplpush', sent: true) : $client,
            static fn (): object => $client,
            [],
            new SentinelRetryPolicy($this->logger, 1, 0, 0, clock: new FakeClock),
            $this->logger,
        );

        $failure = $this->failureOf(static fn (PhpRedisSentinelConnection $c): mixed => $c->command('brpoplpush', ['jobs', 'taken', 0]), $connection);

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertSame($lost, $failure->mayHaveRun);
        $this->assertSame("Redis sentinel connection [unknown] gave up {$message}", $failure->getMessage());
    }

    /**
     * A retry that has no time left to start is not an attempt, and what is known of the one before it still holds.
     */
    public function test_the_exception_says_so_too_when_the_deadline_passes_before_the_retry_starts(): void
    {
        $clock = new FakeClock;

        // Asked for its read timeout as the retry starts, by when the deadline has passed.
        $slow = new class($clock)
        {
            public function __construct(private readonly FakeClock $clock) {}

            /**
             * @param  array<array-key, mixed>  $arguments
             */
            public function __call(string $method, array $arguments): mixed
            {
                if (strtolower($method) === 'getoption') {
                    $this->clock->advance(5000);
                }

                return match (strtolower($method)) {
                    'getoption' => 2.0,
                    'isconnected' => false,
                    default => throw new RedisException("Expected no {$method}."),
                };
            }
        };
        $connection = new PhpRedisSentinelConnection(
            new LosingClient(new RedisException(self::NO_REPLY), sent: true),
            static fn (): object => $slow,
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 1000, clock: $clock),
            $this->logger,
        );

        $failure = $this->failureOf(static fn (PhpRedisSentinelConnection $c): mixed => $c->command('blpop', ['jobs', 1]), $connection);

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertTrue($failure->mayHaveRun);
        $this->assertSame(
            'Redis sentinel connection [unknown] gave up, blpop may have run: the recovery deadline was spent rebuilding the client',
            $failure->getMessage(),
        );
    }

    /**
     * It does not extend the budget: `retry_attempts` still bounds every retry.
     */
    public function test_command_retries_does_not_go_past_the_retry_budget(): void
    {
        $unanswered = static fn (): LosingClient => new LosingClient(new RedisException(self::NO_REPLY), sent: true);

        $failure = $this->failureOf(
            static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']),
            $this->connection([$unanswered(), $unanswered(), $last = new LosingClient(null)], ['command_retries' => 5], attempts: 1),
        );

        $this->assertInstanceOf(SentinelFailoverException::class, $failure);
        $this->assertStringContainsString('gave up after 1 retry', $failure->getMessage());
        $this->assertSame([], $last->sent());
    }

    /**
     * Only a failover-class failure is held back this way: any other is raised as it came, as ever.
     */
    public function test_a_failure_that_is_not_retried_anyway_is_raised_as_it_came(): void
    {
        $error = new RedisException('ERR value is not an integer or out of range');

        $this->assertSame($error, $this->failureOf(
            static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']),
            $this->connection([new LosingClient($error, errorReply: true)]),
        ));
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    private function failureOf(Closure $operation, PhpRedisSentinelConnection $connection): Throwable
    {
        try {
            $operation($connection);
        } catch (Throwable $exception) {
            return $exception;
        }

        $this->fail('Expected a failure.');
    }

    /**
     * A connection on the first client, whose rediscoveries hand out the others in turn.
     *
     * @param  non-empty-list<LosingClient>  $clients
     * @param  array<string, mixed>  $config
     */
    private function connection(array $clients, array $config = [], int $attempts = 3): PhpRedisSentinelConnection
    {
        $this->rediscoveries = 0;
        $client = array_shift($clients);

        return new PhpRedisSentinelConnection(
            $client,
            function () use (&$clients): LosingClient {
                $this->rediscoveries++;

                return array_shift($clients) ?? $this->fail('Expected no further rediscovery.');
            },
            $config,
            new SentinelRetryPolicy($this->logger, $attempts, 0, 0, clock: new FakeClock),
            $this->logger,
        );
    }
}
