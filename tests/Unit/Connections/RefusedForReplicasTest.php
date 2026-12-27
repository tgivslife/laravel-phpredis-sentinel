<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use ReflectionProperty;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * A write refused with NOREPLICAS, under `min-replicas-to-write`. A master that a failover has replaced refuses this
 * way until it is demoted, about 10 s later, so the sentinels are asked: if the master has moved, the write is retried
 * there as after any failover, and otherwise the refusal is raised at once.
 */
final class RefusedForReplicasTest extends TestCase
{
    private const string REFUSAL = 'NOREPLICAS Not enough good replicas to write.';

    private RecordingLogger $logger;

    /**
     * The client each question to the connector was about, its deadline and the database for a new client; a plain
     * rediscovery has no client.
     *
     * @var list<array{object|null, RecoveryDeadline|null, int|null}>
     */
    private array $asked = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string}>
     */
    public static function writes(): iterable
    {
        // the operation, the call that is refused
        yield 'a command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->set('k', 'v'), 'set'];
        yield 'a script' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->eval('return 1', 0), 'eval'];
        yield 'a script Laravel loads first' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->evalsha('return 1', 0), 'eval'];
        yield 'pipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline): void {
                $pipeline->set('k', 'v');
            }),
            'exec',
        ];
        yield 'transaction()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static function (object $multi): void {
                $multi->set('k', 'v');
            }),
            'set',
        ];
        yield 'a blocking pop' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->brpoplpush('from', 'to', 1), 'brpoplpush'];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $write
     */
    #[DataProvider('writes')]
    public function test_a_write_refused_by_a_master_that_has_moved_is_retried_on_the_new_one(Closure $write, string $refused): void
    {
        $client = new LosingClient(new RedisException(self::REFUSAL), $refused, errorReply: true);
        $replacement = new LosingClient(null);

        $this->assertNotFalse($write($this->connection($client, $replacement)));

        $this->assertCount(1, array_keys($replacement->sent(), $refused, true), 'sent again, once');
        $this->assertSame([$client], array_column($this->asked, 0), 'asked once: the retry has the client that was opened for the answer');
        $this->assertCount(1, $this->logger->warnings());
        $this->assertStringContainsString(self::REFUSAL, $this->logger->warnings()[0]);
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $write
     */
    #[DataProvider('writes')]
    public function test_a_write_refused_by_a_master_that_has_not_moved_is_raised_at_once(Closure $write, string $refused): void
    {
        $client = new LosingClient($failure = new RedisException(self::REFUSAL), $refused, errorReply: true);
        $connection = $this->connection($client, null);

        $this->assertSame($failure, $this->thrownBy(fn () => $write($connection)));
        $this->assertCount(1, $this->asked, 'asked once');
        $this->assertSame([], $this->logger->warnings());
        $this->assertSame($client, $connection->client());
        $this->assertFalse($this->isStale($connection));
    }

    /**
     * @return iterable<string, array{Throwable}>
     */
    public static function unanswered(): iterable
    {
        yield 'no sentinel answers' => [new SentinelDiscoveryException('Unable to resolve the Redis master.')];
        yield 'no node the sentinels name can be used' => [new SentinelDiscoveryException('role:slave', anySentinelAnswered: true)];
        yield 'the new master refuses the password' => [new RedisException('WRONGPASS invalid username-password pair')];
    }

    #[DataProvider('unanswered')]
    public function test_when_the_sentinels_cannot_tell_the_refusal_is_raised_as_it_came(Throwable $answer): void
    {
        $client = new LosingClient($failure = new RedisException(self::REFUSAL), 'set', errorReply: true);
        $connection = $this->connection($client, $answer);

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertCount(1, $this->asked);
        $this->assertSame([], $this->logger->warnings());
        $this->assertFalse($this->isStale($connection), 'the client works, for reads at least');
    }

    /**
     * Right after a failover the new master refuses too, until a replica has synced: that refusal is raised, not
     * retried until the budget runs out.
     */
    public function test_a_write_the_new_master_refuses_too_is_raised(): void
    {
        $client = new LosingClient(new RedisException(self::REFUSAL), 'set', errorReply: true);
        $replacement = new LosingClient($failure = new RedisException(self::REFUSAL), 'set', errorReply: true);
        $connection = $this->connection($client, $replacement);

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertCount(1, $this->logger->warnings());
        $this->assertSame($replacement, $connection->client(), 'on the new master for the next write');
        $this->assertFalse($this->isStale($connection));
    }

    public function test_with_no_retry_left_the_next_operation_runs_on_the_new_master(): void
    {
        $client = new LosingClient($failure = new RedisException(self::REFUSAL), 'set', errorReply: true);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement, attempts: 0);

        $thrown = $this->thrownBy(fn () => $connection->set('k', 'v'));

        $this->assertInstanceOf(SentinelFailoverException::class, $thrown);
        $this->assertStringContainsString(self::REFUSAL, $thrown->getMessage());
        $this->assertSame($failure, $thrown->getPrevious()?->getPrevious());

        $this->assertTrue($connection->set('k', 'v'));
        $this->assertSame(['set'], $replacement->sent());
    }

    /**
     * It is not sent again, as part of it has run, and ends like any other write that may have run. The connection does
     * not stay on the old master, which would answer the next reads.
     */
    public function test_a_pipeline_that_ran_in_part_before_the_refusal_is_raised_as_the_failover_and_the_next_operation_moves(): void
    {
        $client = new LosingClient($failure = new RedisException(self::REFUSAL), 'exec', errorReply: true, received: 4);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $thrown = $this->thrownBy(static fn () => $connection->pipeline(static function (object $pipeline): void {
            $pipeline->get('k');
            $pipeline->set('k', 'v');
        }));

        $this->assertInstanceOf(SentinelFailoverException::class, $thrown);
        $this->assertStringContainsString('pipeline may have run, so it was not sent again: '.self::REFUSAL, $thrown->getMessage());
        $this->assertSame($failure, $thrown->getPrevious()?->getPrevious());
        $this->assertSame([], $this->logger->warnings(), 'not retried');

        $connection->get('k');
        $this->assertSame(['get'], $replacement->sent());
    }

    public function test_the_new_masters_client_is_opened_on_the_database_the_connection_is_on(): void
    {
        foreach (['set' => ['k', 'v'], 'bzpopmin' => ['scores', 1]] as $method => $arguments) {
            $client = new LosingClient(new RedisException(self::REFUSAL), $method, errorReply: true, thrown: $method === 'set');
            $connection = $this->connection($client, new LosingClient(null));
            $this->asked = [];

            $connection->select(3);
            $connection->command($method, $arguments);

            $this->assertSame([3], array_column($this->asked, 2), $method);
        }
    }

    /**
     * By the time a later operation needs a new client, that one is old, and the master may have moved again.
     */
    public function test_a_client_of_the_new_master_left_by_an_operation_that_was_not_retried_is_not_used_later(): void
    {
        $clients = [
            $left = new LosingClient(null),
            new LosingClient(new RedisException('Connection lost'), 'get'),
            $last = new LosingClient(null),
        ];
        $connection = new PhpRedisSentinelConnection(
            new LosingClient(new RedisException(self::REFUSAL), 'set', errorReply: true),
            static function () use (&$clients): LosingClient {
                return array_shift($clients) ?? new LosingClient(null);
            },
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
        );

        $this->assertInstanceOf(
            SentinelFailoverException::class,
            $this->thrownBy(static fn () => PhpRedisSentinel::withoutRetries(static fn () => $connection->set('k', 'v'))),
        );

        $connection->get('k');

        $this->assertSame([], $left->sent());
        $this->assertSame($last, $connection->client());
    }

    public function test_another_refusal_does_not_ask_the_sentinels(): void
    {
        $client = new LosingClient($failure = new RedisException('OOM command not allowed when used memory > maxmemory.'), 'set', errorReply: true);

        $this->assertSame($failure, $this->thrownBy(fn () => $this->connection($client, new LosingClient(null))->set('k', 'v')));
        $this->assertSame([], $this->asked);
    }

    /**
     * Another connection's refusal, inside the callback, says nothing about this one's master.
     */
    public function test_a_refusal_of_another_connection_does_not_ask_the_sentinels(): void
    {
        $connection = $this->connection(new LosingClient(null), new LosingClient(null));
        $failure = new RedisException(self::REFUSAL);

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->pipeline(static fn () => throw $failure)));
        $this->assertSame([], $this->asked);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string}>
     */
    public static function openedByHand(): iterable
    {
        yield 'a transaction' => [static function (PhpRedisSentinelConnection $c): void {
            $c->multi();
            $c->set('k', 'v');
        }, 'set'];
        yield 'a pipeline' => [static function (PhpRedisSentinelConnection $c): void {
            $c->pipeline();
            $c->set('k', 'v');
            $c->exec();
        }, 'exec'];
        yield 'a WATCH' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->set('k', 'v');
        }, 'set'];
    }

    /**
     * What was opened by hand does not move with the master: the refusal is raised, and the next operation rebuilds.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $sequence
     */
    #[DataProvider('openedByHand')]
    public function test_a_refusal_inside_what_was_opened_by_hand_is_raised_and_the_next_operation_moves(Closure $sequence, string $refused): void
    {
        $client = new LosingClient($failure = new RedisException(self::REFUSAL), $refused, errorReply: true);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertSame($failure, $this->thrownBy(fn () => $sequence($connection)));
        $this->assertSame([], $this->logger->warnings(), 'not retried');
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertTrue($this->isStale($connection));

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame(['set'], $replacement->sent());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function hidingPops(): iterable
    {
        yield 'with a timeout' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('bzpopmin', ['scores', 1])];
        yield 'without one, waiting in slices' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('bzpopmin', ['scores', 0])];
    }

    /**
     * phpredis hides the refusal of most blocking pops behind an empty reply.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $pop
     */
    #[DataProvider('hidingPops')]
    public function test_a_refusal_hidden_behind_an_empty_reply_is_retried_if_the_master_has_moved(Closure $pop): void
    {
        $client = new LosingClient(new RedisException(self::REFUSAL), 'bzpopmin', errorReply: true, thrown: false);
        $replacement = new LosingClient(null);

        $this->assertTrue($pop($this->connection($client, $replacement)), "the new master's reply");
        $this->assertSame([$client], array_column($this->asked, 0), 'asked once: the retry has the client that was opened for the answer');
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $pop
     */
    #[DataProvider('hidingPops')]
    public function test_a_refusal_hidden_behind_an_empty_reply_stays_one_if_the_master_has_not_moved(Closure $pop): void
    {
        $client = new LosingClient(new RedisException(self::REFUSAL), 'bzpopmin', errorReply: true, thrown: false);

        $this->assertFalse($pop($this->connection($client, null)));
        $this->assertCount(1, $this->asked);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * Asking is part of the recovery, so its waits are cut to the deadline as a rediscovery's are, a pop's included.
     */
    public function test_the_question_is_asked_under_the_deadline(): void
    {
        foreach (['set' => ['k', 'v'], 'bzpopmin' => ['scores', 1]] as $method => $arguments) {
            $client = new LosingClient(new RedisException(self::REFUSAL), $method, errorReply: true, thrown: $method === 'set');
            $this->asked = [];

            $this->connection($client, new LosingClient(null), deadlineMs: 5000)->command($method, $arguments);

            $this->assertSame($method === 'set' ? 5000 : 6000, $this->asked[0][1]?->remainingMs(), $method);
        }
    }

    /**
     * A connection to a master that refuses its writes for want of replicas.
     *
     * @param  LosingClient|Throwable|null  $moved  The new master's client, why the sentinels cannot tell, or null when
     *                                              the master has not moved.
     */
    private function connection(LosingClient $client, LosingClient|Throwable|null $moved, int $attempts = 3, int $deadlineMs = 0): PhpRedisSentinelConnection
    {
        $connector = function (bool $refresh = false, ?RecoveryDeadline $deadline = null, ?object $current = null, ?int $selected = null) use ($moved): object {
            $this->asked[] = [$current, $deadline, $selected];

            if ($moved instanceof Throwable) {
                throw $moved;
            }

            return $moved ?? $current ?? $this->fail('A master that has not moved is not rediscovered.');
        };

        return new PhpRedisSentinelConnection(
            $client,
            $connector,
            [],
            new SentinelRetryPolicy($this->logger, $attempts, 0, $deadlineMs, clock: new FakeClock),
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

    private function isStale(PhpRedisSentinelConnection $connection): bool
    {
        return (new ReflectionProperty($connection, 'clientIsStale'))->getValue($connection) === true;
    }
}
