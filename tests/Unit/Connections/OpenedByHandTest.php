<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use ArrayObject;
use Closure;
use ErrorException;
use Illuminate\Events\Dispatcher;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Redis\Events\CommandFailed;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use ReflectionProperty;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * A transaction, pipeline or WATCH opened by hand does not survive the client, so a failure inside one is raised as
 * it came, not retried on a new client outside it; the next operation rebuilds the client, with no warning.
 * transaction() and pipeline() with a callback replay the whole callback instead.
 */
final class OpenedByHandTest extends TestCase
{
    /**
     * phpredis's message for a connection lost with a transaction or a WATCH open on it.
     */
    private const string LOST_WATCH = 'Connection lost and socket is in MULTI/watching mode';

    /**
     * phpredis's notice for a send cut off midway, as an error handler like Laravel's raises it.
     */
    private const string CUT_OFF_SEND = 'Redis::set(): Send of 7864352 bytes failed with errno=104 Connection reset by peer';

    private RecordingLogger $logger;

    /**
     * The refresh flag of every connector call.
     *
     * @var list<bool>
     */
    private array $refreshes = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    public function test_a_command_inside_a_transaction_opened_by_hand_is_raised_and_the_next_operation_rebuilds(): void
    {
        $client = new LosingClient($failure = new RedisException('Connection lost'), 'setex', passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $connection->multi();
        $connection->setex('one', 60, '1');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->setex('two', 60, '2')));
        $this->assertSame([], $this->refreshes, 'no rediscovery');
        $this->assertSame([], $this->logger->warnings());
        $this->assertTrue($this->isStale($connection));

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([true], $this->refreshes, 'rebuilt on the way in');
        $this->assertSame(['set'], $replacement->sent());
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_a_pipeline_opened_by_hand_whose_exec_fails_is_raised(): void
    {
        $client = new LosingClient($failure = new RedisException('Connection lost'), 'exec');
        $connection = $this->connection($client, new LosingClient(null));

        $connection->pipeline();
        $connection->set('one', '1');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->exec()));
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $this->logger->warnings());
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, bool}>
     */
    public static function watchStates(): iterable
    {
        yield 'watching' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->watch('k'), false];
        yield 'no WATCH' => [static fn (PhpRedisSentinelConnection $c): mixed => null, true];
        yield 'after UNWATCH' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->unwatch();
        }, true];
        yield 'after a transaction by hand' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->multi();
            $c->set('k', 'v');
            $c->exec();
        }, true];
        yield 'after a transaction discarded by hand' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->multi();
            $c->discard();
        }, true];
        yield 'after disconnect(), whose socket takes the WATCH with it' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->disconnect();
        }, true];
        yield 'after close() on the client itself' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->client()->close();
        }, true];
        yield 'after close() on the client itself and a command, which reconnected' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->client()->close();
            $c->set('k', 'v');
        }, true];
        yield 'after transaction() with a callback' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->transaction(static fn (object $multi): mixed => $multi->set('k', 'v'));
        }, true];
        yield 'after pipeline() with a callback, which sends no EXEC of a transaction' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->pipeline(static fn (object $pipe): mixed => $pipe->set('k', 'v'));
        }, false];
        yield 'after a pipeline by hand' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->pipeline();
            $c->set('k', 'v');
            $c->exec();
        }, false];
        yield 'after a WATCH queued in a pipeline by hand, which the server runs at EXEC' => [static function (PhpRedisSentinelConnection $c): void {
            $c->pipeline();
            $c->watch('k');
            $c->exec();
        }, false];
        yield 'after a WATCH queued in a transaction, which Redis refuses, and the transaction ended' => [static function (PhpRedisSentinelConnection $c): void {
            $c->multi();
            $c->watch('k');
            $c->exec();
        }, true];
        yield 'after a transaction by hand in a pipeline by hand, sent' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->pipeline();
            $c->multi();
            $c->set('k', 'v');
            $c->exec();
            $c->exec();
        }, true];
        yield 'after a transaction by hand in a pipeline by hand, not yet sent' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->pipeline();
            $c->multi();
            $c->set('k', 'v');
            $c->exec();
        }, false];
        yield 'after a WATCH queued after a transaction in a pipeline by hand, sent' => [static function (PhpRedisSentinelConnection $c): void {
            $c->pipeline();
            $c->multi();
            $c->set('k', 'v');
            $c->exec();
            $c->watch('k');
            $c->exec();
        }, false];
        yield 'after a pipeline by hand holding a transaction, dropped, and another sent' => [static function (PhpRedisSentinelConnection $c): void {
            $c->watch('k');
            $c->pipeline();
            $c->multi();
            $c->set('k', 'v');
            $c->exec();
            $c->discard();
            $c->pipeline();
            $c->set('k', 'v');
            $c->exec();
        }, false];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $before
     */
    #[DataProvider('watchStates')]
    public function test_a_command_is_retried_only_when_no_watch_is_in_force($before, bool $retried): void
    {
        $client = new LosingClient($failure = new RedisException('Connection lost'), 'get');
        $connection = $this->connection($client, new LosingClient(null));

        $before($connection);
        $thrown = $this->thrownBy(fn () => $connection->get('k'));

        if ($retried) {
            $this->assertNull($thrown);
            $this->assertSame([true], $this->refreshes);
            $this->assertCount(1, $this->logger->warnings());
        } else {
            $this->assertSame($failure, $thrown);
            $this->assertSame([], $this->refreshes);
            $this->assertSame([], $this->logger->warnings());
            $this->assertTrue($this->isStale($connection));
        }
    }

    /**
     * An EXEC ends a WATCH whatever its reply: one raised with the socket still up, from a script's error reply say,
     * leaves nothing watched.
     */
    public function test_an_exec_raised_on_an_open_socket_ends_the_watch(): void
    {
        $client = new LosingClient($failure = new RedisException('CUSTOM boom'), 'exec', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');
        $connection->multi();
        $connection->set('k', 'v');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->exec()));
        $this->assertTrue($client->connected);
        $this->assertFalse($this->isWatching($connection));
        $this->assertFalse($this->isStale($connection));
    }

    /**
     * A WATCH Redis refuses, one renamed away say, which phpredis answers with false, watches nothing: were it counted,
     * the failures of later commands would be raised instead of retried.
     */
    public function test_a_watch_redis_refuses_is_not_in_force(): void
    {
        $client = new LosingClient(new RedisException("ERR unknown command 'WATCH'"), 'watch', errorReply: true, thrown: false);
        $connection = $this->connection($client, new LosingClient(null));

        $this->assertFalse($connection->watch('k'));
        $this->assertSame(['watch'], $client->sent());
        $this->assertFalse($this->isWatching($connection));
        $this->assertFalse($this->isStale($connection));
    }

    public function test_a_watch_given_up_with_its_client_does_not_hold_back_the_next_clients_retries(): void
    {
        $client = new LosingClient(new RedisException('Connection lost'), 'get');
        $replacement = new LosingClient($failure = new RedisException('Connection lost'), 'get');
        $connection = $this->connection($client, $replacement);

        $connection->watch('k');
        $this->thrownBy(fn () => $connection->get('k'));

        // Rebuilt on the way in: the WATCH went with the old client, so the new one's own failure is retried.
        $this->assertNull($this->thrownBy(fn () => $connection->get('k')));
        $this->assertSame([true, true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
        $this->assertStringContainsString($failure->getMessage(), $this->logger->warnings()[0]);
    }

    /**
     * A stale client is rebuilt before the guard looks at it, so what it had open does not count.
     *
     * No path leaves a stale client watching today, since a watching client is given up on and never retried; the
     * rebuilt client forgets a WATCH all the same, as it has none.
     */
    public function test_a_stale_client_is_rebuilt_before_the_guard_looks_at_it(): void
    {
        $client = new LosingClient(null);
        $client->mode = Redis::MULTI;
        $replacement = new LosingClient(new RedisException('Connection lost'), 'get');
        $connection = $this->connection($client, $replacement);
        (new ReflectionProperty($connection, 'clientIsStale'))->setValue($connection, true);
        (new ReflectionProperty($connection, 'watching'))->setValue($connection, true);

        $this->assertSame(true, $connection->get('k'));
        $this->assertSame([true, true], $this->refreshes, 'the rebuild, then the retry');
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * phpredis knows of a WATCH sent on the client itself, which the connection does not see, and says so.
     *
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string}>
     */
    public static function lostWatches(): iterable
    {
        yield 'a command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->get('k'), 'get'];
        yield 'a MULTI opened by hand' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->multi(), 'multi'];
        yield 'transaction() opening its MULTI' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static fn (object $multi): mixed => $multi->set('k', 'v')),
            'multi',
        ];
        yield 'pipeline() with a callback' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static fn (object $pipe): mixed => $pipe->set('k', 'v')),
            'exec',
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('lostWatches')]
    public function test_a_watch_lost_with_the_connection_is_raised_not_retried($operation, string $failAt): void
    {
        $client = new LosingClient($failure = new RedisException(self::LOST_WATCH), $failAt);
        $connection = $this->connection($client, new LosingClient(null));

        $this->assertSame($failure, $this->thrownBy(fn () => $operation($connection)));
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $this->logger->warnings());
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * Inside transaction(), every failure after its MULTI opened carries the watching message, WATCH or not; the
     * whole transaction is replayed, whether its callback queues on the client or through the connection.
     */
    public function test_a_transaction_that_fails_after_its_multi_opened_is_replayed(): void
    {
        foreach (['exec' => false, 'set' => true] as $failAt => $throughTheConnection) {
            $this->refreshes = [];
            $logger = $this->logger = new RecordingLogger;
            $client = new LosingClient(new RedisException(self::LOST_WATCH), $failAt);
            $replacement = new LosingClient(null);
            $connection = $this->connection($client, $replacement);
            $runs = 0;

            $connection->transaction(function (object $multi) use ($connection, $throughTheConnection, &$runs): void {
                $runs++;
                $throughTheConnection ? $connection->set('k', 'v') : $multi->set('k', 'v');
            });

            $this->assertSame(2, $runs, "failing at {$failAt}");
            $this->assertSame([true], $this->refreshes);
            $this->assertCount(1, $logger->warnings());
            $this->assertSame(['multi', 'set', 'exec'], $replacement->sent());
        }
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, LosingClient}>
     */
    public static function replays(): iterable
    {
        yield 'transaction()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static fn (object $multi): mixed => $multi->set('k', 'v')),
            new LosingClient(new RedisException('Connection lost'), 'exec'),
        ];
        yield 'pipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static fn (object $pipe): mixed => $pipe->set('k', 'v')),
            new LosingClient(new RedisException('Connection lost'), 'exec'),
        ];
        yield "the queue's bulk push, a transaction inside a pipeline, failing at the pipeline's EXEC" => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(
                static fn (): mixed => $c->transaction(static fn (): mixed => $c->eval('return 1', 0)),
            ),
            new LosingClient(new RedisException('Connection lost'), 'exec', passes: 1),
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('replays')]
    public function test_a_callback_is_still_replayed_after_a_plain_lost_connection($operation, LosingClient $client): void
    {
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertNull($this->thrownBy(fn () => $operation($connection)));
        $this->assertTrue($client->failed);
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
        $this->assertContains('exec', $replacement->sent());
    }

    public function test_an_error_reply_inside_a_transaction_discards_it_on_the_open_socket(): void
    {
        $client = new LosingClient($failure = new RedisException("READONLY You can't write against a read only replica."), 'setex', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->multi();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->setex('k', 60, 'v')));
        $this->assertSame(['multi', 'setex', 'discard'], $client->sent());
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertTrue($client->connected);
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * The DISCARD cannot be sent on that socket, and phpredis's destructor would try again: the client is closed, so
     * the operation that drops it gets no error of the old client's.
     */
    public function test_a_send_cut_off_inside_a_transaction_opened_by_hand_is_raised_and_closes_the_client(): void
    {
        $client = new LosingClient($failure = new ErrorException(self::CUT_OFF_SEND), 'set', errorReply: true);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $connection->multi();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertSame(Redis::ATOMIC, $client->mode, 'nothing left open for the destructor');
        $this->assertFalse($client->connected);

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame(['set'], $replacement->sent());
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * A WATCH left on an open socket is ended: a persistent socket would carry it into the next connection.
     */
    public function test_an_error_reply_while_watching_ends_the_watch_on_the_open_socket(): void
    {
        $client = new LosingClient($failure = new RedisException("READONLY You can't write against a read only replica."), 'set', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertSame(['watch', 'set', 'unwatch'], $client->sent());
        $this->assertTrue($this->isStale($connection));
    }

    public function test_a_pipeline_given_up_on_while_watching_is_dropped_and_the_watch_ended(): void
    {
        $client = new LosingClient($failure = new RedisException("READONLY You can't write against a read only replica."), 'set', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');
        $connection->pipeline();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertSame(['watch', 'pipeline', 'set', 'discard', 'unwatch'], $client->sent());
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertTrue($this->isStale($connection));
    }

    public function test_nothing_is_sent_to_a_socket_that_is_gone(): void
    {
        $client = new LosingClient($failure = new RedisException('Connection lost'), 'get');
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->get('k')));
        $this->assertSame(['watch', 'get'], $client->sent(), 'no UNWATCH');
        $this->assertTrue($this->isStale($connection));
    }

    /**
     * A refusal that is not failover-class discards a transaction opened by hand before it is raised: the caller's
     * sequence ends there, as RedisStore::putMany()'s did before Laravel 13.44 with no cleanup, and left open, the
     * transaction would queue every later command on the client for good. The DISCARD ends a WATCH too. The client is
     * kept.
     */
    public function test_a_refusal_that_is_not_failover_class_discards_a_transaction_opened_by_hand(): void
    {
        $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'setex', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');
        $connection->multi();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->setex('k', 60, 'v')));
        $this->assertSame(['watch', 'multi', 'setex', 'discard'], $client->sent());
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertFalse($this->isWatching($connection), 'ended by the DISCARD');
        $this->assertFalse($this->isStale($connection));
        $this->assertSame([], $this->refreshes);

        $this->assertTrue($connection->set('next', '1'), 'answered, not queued');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, list<string>}>
     */
    public static function transactionsWithARefusedCommand(): iterable
    {
        yield 'opened by hand' => [static function (PhpRedisSentinelConnection $c): mixed {
            $c->multi();

            return $c->setex('k', 60, 'v');
        }, ['multi', 'setex', 'discard']];
        yield 'with a callback' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static fn (object $multi): mixed => $multi->setex('k', 60, 'v')),
            ['multi', 'setex', 'discard'],
        ];
    }

    /**
     * An ACL user may lack the permission for DISCARD too. The transaction then stays open on the server until its
     * socket is closed. phpredis goes on expecting the replies to what was queued, so the client is not used again.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $transaction
     * @param  list<string>  $sent
     */
    #[DataProvider('transactionsWithARefusedCommand')]
    public function test_a_refusal_whose_discard_is_refused_too_gives_up_on_the_client($transaction, array $sent): void
    {
        $client = new LosingClient(
            $failure = new RedisException("NOPERM User app has no permissions to run the 'setex' command"), 'setex', errorReply: true,
            discardRefusal: new RedisException("NOPERM User app has no permissions to run the 'discard' command"),
        );
        $connection = $this->connection($client, $replacement = new LosingClient(null));

        $this->assertSame($failure, $this->thrownBy(fn () => $transaction($connection)), 'not that of the DISCARD');
        $this->assertSame($sent, $client->sent());
        $this->assertFalse($client->connected);
        $this->assertSame([], $this->refreshes, 'not retried');

        $this->assertTrue($connection->set('next', '1'), 'answered, not queued');
        $this->assertSame([true], $this->refreshes, 'rebuilt on the way in');
        $this->assertSame(['set'], $replacement->sent());
        $this->assertSame($sent, $client->sent(), 'nothing more on the old client');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * phpredis throws nothing for an error reply starting `ERR`, here for a DISCARD the server has renamed: the caller's
     * own discard() answers false, with the transaction still open.
     */
    public function test_a_discard_by_hand_answered_with_false_gives_up_on_the_client(): void
    {
        $client = new LosingClient(null, discardRefusal: new RedisException("ERR unknown command 'DISCARD', with args beginning with: "));
        $connection = $this->connection($client, $replacement = new LosingClient(null));

        $connection->multi();
        $connection->setex('k', 60, 'v');

        $this->assertFalse($connection->discard());
        $this->assertFalse($client->connected);

        $this->assertTrue($connection->set('next', '1'), 'answered, not queued');
        $this->assertSame([true], $this->refreshes, 'rebuilt on the way in');
        $this->assertSame(['set'], $replacement->sent());
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * A refusal that is retried is rediscovered by the retry loop. When that fails, a second rebuild before the retry
     * would raise its failure, here one that is not failover-class, in place of the retry.
     */
    public function test_a_retried_refusal_whose_discard_is_refused_too_is_rediscovered_once(): void
    {
        $client = new LosingClient(
            new RedisException("READONLY You can't write against a read only replica."), 'setex', errorReply: true, replies: [true],
            discardRefusal: new RedisException("NOPERM User app has no permissions to run the 'discard' command"),
        );
        $connection = $this->connection($client, new LosingClient(null), rediscoveryFailures: [
            new RedisException('WRONGPASS invalid username-password pair or user is disabled.'),
        ]);

        $this->assertSame([true], $connection->transaction(static fn (object $multi): mixed => $multi->setex('k', 60, 'v')));
        $this->assertSame([true], $this->refreshes, 'once');
        $this->assertCount(1, $this->logger->warnings(), 'one retry');
    }

    /**
     * A WATCH opened by hand, with no transaction, is left in force by a refusal that is not failover-class: nothing
     * queues, and the caller may still end it.
     */
    public function test_a_refusal_that_is_not_failover_class_leaves_a_watch_opened_by_hand(): void
    {
        $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'set', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->watch('k');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->set('k', 'v')));
        $this->assertSame(['watch', 'set'], $client->sent());
        $this->assertNotContains('discard', $client->calls);
        $this->assertTrue($this->isWatching($connection));
        $this->assertFalse($this->isStale($connection));
    }

    /**
     * @return iterable<string, array{Throwable}>
     */
    public static function failuresOffTheServer(): iterable
    {
        yield "a listener's" => [new LogicException('A listener failed.')];
        yield "phpredis's warning about a call's arguments, of which it sends nothing" => [new ErrorException('Redis::acl(): ACL SETUSER requires at least one argument')];
    }

    /**
     * A failure that comes neither from Redis nor from the socket leaves the transaction to the caller: what Redis has
     * queued stands, and an EXEC could still succeed.
     */
    #[DataProvider('failuresOffTheServer')]
    public function test_a_failure_that_does_not_come_from_redis_leaves_the_transaction_open(Throwable $failure): void
    {
        $client = new LosingClient($failure, 'setex', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $connection->multi();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->setex('k', 60, 'v')));
        $this->assertSame(['multi', 'setex'], $client->sent());
        $this->assertSame(Redis::MULTI, $client->mode);
        $this->assertFalse($this->isStale($connection));
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): mixed, string}>
     */
    public static function callbackForms(): iterable
    {
        yield 'pipeline()' => [static fn (PhpRedisSentinelConnection $c, Closure $callback): mixed => $c->pipeline($callback), 'pipeline'];
        yield 'transaction()' => [static fn (PhpRedisSentinelConnection $c, Closure $callback): mixed => $c->transaction($callback), 'multi'];
    }

    /**
     * A callback that throws leaves nothing open: what it queued is discarded, and the next command runs at once.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): mixed  $operation
     */
    #[DataProvider('callbackForms')]
    public function test_a_callback_that_throws_leaves_nothing_open($operation, string $opens): void
    {
        $client = new LosingClient(null);
        $connection = $this->connection($client, new LosingClient(null));
        $failure = new LogicException('the callback failed');

        $this->assertSame($failure, $this->thrownBy(fn () => $operation($connection, static function (object $opened) use ($failure): never {
            $opened->set('k', 'v');

            throw $failure;
        })));
        $this->assertSame([$opens, 'set', 'discard'], $client->sent());
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertTrue($connection->get('k'), 'answered, not queued');
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): mixed, list<string>, Throwable}>
     */
    public static function callbacksFailingOnTheirOwn(): iterable
    {
        $forms = [
            'pipeline()' => [static fn (PhpRedisSentinelConnection $c, Closure $callback): mixed => $c->pipeline($callback), ['pipeline']],
            'transaction()' => [static fn (PhpRedisSentinelConnection $c, Closure $callback): mixed => $c->transaction($callback), ['multi']],
            'transaction() inside pipeline()' => [
                static fn (PhpRedisSentinelConnection $c, Closure $callback): mixed => $c->pipeline(static fn (): mixed => $c->transaction($callback)),
                ['pipeline', 'multi'],
            ],
        ];
        $failures = [
            'a missing array key' => new ErrorException('Undefined array key "socket"'),
            'an HTTP host that does not resolve' => new ErrorException('file_get_contents(): php_network_getaddresses: getaddrinfo for api.test failed: Name or service not known'),
            'another Redis that refuses' => new RedisException('Connection refused'),
        ];

        foreach ($forms as $form => [$operation, $opens]) {
            foreach ($failures as $name => $failure) {
                yield "{$form}, {$name}" => [$operation, $opens, $failure];
            }
        }
    }

    /**
     * An application's error can read like a failover. One the callback raised on its own, with nothing wrong on the
     * client, is raised as it came: retried, the callback would run again, side effects included, and the error would
     * come out as a failover that never happened.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): mixed  $operation
     * @param  list<string>  $opens
     */
    #[DataProvider('callbacksFailingOnTheirOwn')]
    public function test_a_callback_failing_on_its_own_is_raised_though_it_reads_like_a_failover($operation, array $opens, Throwable $failure): void
    {
        $client = new LosingClient(null);
        $connection = $this->connection($client, new LosingClient(null));
        $runs = 0;
        $callback = static function (object $opened) use ($failure, &$runs): never {
            $runs++;
            $opened->set('k', 'v');

            throw $failure;
        };

        $this->assertSame($failure, $this->thrownBy(fn () => $operation($connection, $callback)));
        $this->assertSame(1, $runs);
        $this->assertSame([...$opens, 'set', 'discard'], $client->sent());
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $this->logger->warnings());
        $this->assertFalse($this->isStale($connection), 'nothing failed on the client: kept');
        $this->assertTrue($connection->get('k'), 'answered, not queued');
    }

    /**
     * phpredis reports a send cut off midway as a notice, and leaves the client as it was: connected, in MULTI, with
     * no last error. Only the notice, which names phpredis's method, says the client failed. It is closed, or its
     * destructor would fail on the DISCARD it sends for the open transaction.
     */
    public function test_a_send_cut_off_inside_a_transaction_callback_is_replayed(): void
    {
        $client = new LosingClient(new ErrorException(self::CUT_OFF_SEND), 'set', errorReply: true);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $connection->transaction(static fn (object $multi): mixed => $multi->set('k', 'v'));

        $this->assertNull($client->getLastError());
        $this->assertSame(Redis::ATOMIC, $client->mode, 'nothing left open for the destructor');
        $this->assertFalse($client->connected);
        $this->assertSame(['multi', 'set', 'exec'], $replacement->sent());
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * An error reply to a command queued in transaction()'s callback leaves the MULTI open on a live socket: it is
     * discarded there before the transaction is replayed on the rediscovered master.
     */
    public function test_an_error_reply_inside_a_transaction_callback_is_discarded_before_the_replay(): void
    {
        $log = new ArrayObject;
        $client = new LosingClient(new RedisException("READONLY You can't write against a read only replica."), 'set', errorReply: true, log: $log);
        $replacement = new LosingClient(null, log: $log);
        $connection = $this->connection($client, $replacement);

        $connection->transaction(static fn (object $multi): mixed => $multi->set('k', 'v'));

        $this->assertSame(
            ['old multi', 'old set', 'old discard', 'new multi', 'new set', 'new exec'],
            array_map(static fn (array $call): string => ($call[0] === $client ? 'old ' : 'new ').$call[1], $log->getArrayCopy()),
        );
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * A socket lost at EXEC has ended the pipeline or transaction already, and after a read error phpredis would
     * reconnect to the old master to run a DISCARD: the retry rediscovers without another call on that client.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure): mixed  $operation
     */
    #[DataProvider('callbackForms')]
    public function test_nothing_is_sent_to_a_socket_lost_at_exec($operation, string $opens): void
    {
        $client = new LosingClient(new RedisException('read error on connection to 127.0.0.1:6390'), 'exec');
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertNull($this->thrownBy(fn () => $operation($connection, static fn (object $opened): mixed => $opened->set('k', 'v'))));
        $this->assertSame([$opens, 'set', 'exec'], $client->sent(), 'no DISCARD');
        $this->assertNotContains('close', $client->calls, 'a socket that failed has nothing left to read');
        $this->assertFalse($client->connected);
        $this->assertSame([$opens, 'set', 'exec'], $replacement->sent());
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * Laravel's queue bulk push: a transaction nested in a pipeline whose callback throws is discarded, and phpredis
     * drops the whole pipeline with it, so the failure reaches the caller with nothing sent. The outer pipeline then
     * finds its client out of pipeline mode and discards nothing more.
     */
    public function test_a_failed_transaction_nested_in_a_pipeline_drops_the_whole_pipeline(): void
    {
        $client = new LosingClient(null);
        $connection = $this->connection($client, new LosingClient(null));
        $failure = new LogicException('a job failed to serialize');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->pipeline(
            static fn (): mixed => $connection->transaction(static function (object $multi) use ($failure): never {
                $multi->set('k', 'v');

                throw $failure;
            }),
        )));
        $this->assertSame(['pipeline', 'multi', 'set', 'discard'], $client->sent(), 'one DISCARD, no EXEC');
        $this->assertSame(Redis::ATOMIC, $client->mode);
        $this->assertTrue($client->connected, 'nothing was sent, so nothing is left unread: kept');
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * A callback that catches a failed call through the connection and carries on gets a rebuilt client on its next
     * call. A failure then discards what transaction() opened, on the old client, which giving it up has ended
     * already, not a pipeline the callback opened by hand on the rebuilt one: that is left to the callback, as any
     * pipeline opened by hand is.
     */
    public function test_a_failed_callback_discards_what_was_opened_for_it_not_the_client_rebuilt_inside_it(): void
    {
        $client = new LosingClient(new RedisException("READONLY You can't write against a read only replica."), 'set', errorReply: true);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);
        $failure = new LogicException('the callback failed');

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->transaction(static function () use ($connection, $failure): never {
            try {
                $connection->set('k', 'v');
            } catch (RedisException) {
                // Carried on, on a client rebuilt by the next call.
            }

            $connection->pipeline();

            throw $failure;
        })));
        $this->assertSame([true], $this->refreshes, 'rebuilt inside the callback');
        $this->assertSame(['multi', 'set', 'discard'], $client->sent(), 'one DISCARD, from giving the old client up');
        $this->assertSame(['pipeline'], $replacement->sent(), 'nothing discarded on the rebuilt client');
        $this->assertSame(Redis::PIPELINE, $replacement->mode);
    }

    /**
     * A transaction sent inside a pipeline: queued by the callback, as Laravel's idempotentPipeline() sends it, or
     * opened through transaction() inside pipeline(), as Laravel's queue bulk push does.
     *
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function pipelinedTransactions(): iterable
    {
        yield 'queued in the callback' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->setex('k', 60, 'v');
            $pipeline->exec();
        })];
        yield 'transaction() inside pipeline()' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(
            static fn (): mixed => $c->transaction(static fn (object $multi): mixed => $multi->setex('k', 60, 'v')),
        )];
    }

    /**
     * Inside a pipeline, phpredis reads a transaction's replies expecting QUEUED for each command and stops at the
     * first refusal, leaving the rest on the socket, so every later command would read an earlier one's reply. A
     * refusal the loop does not retry is raised, and the client is closed: phpredis reconnects it on its next
     * command, to a socket with nothing left on it.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('pipelinedTransactions')]
    public function test_a_pipelined_transaction_refused_at_queue_time_is_raised_and_its_client_closed($operation): void
    {
        $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertSame($failure, $this->thrownBy(fn () => $operation($connection)));
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        $this->assertSame([], $this->refreshes, 'not retried');
        $this->assertSame([], $this->logger->warnings());

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([], $this->refreshes, 'the master is the same, and the client has no name to get back');
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec', 'set'], $client->sent(), 'reconnected');
        $this->assertSame([], $replacement->sent());
    }

    /**
     * phpredis throws nothing for an error reply starting `ERR`, other than `ERR AUTH`: the pipeline's exec() answers
     * false, with the same replies left on the socket.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('pipelinedTransactions')]
    public function test_a_pipelined_transaction_answered_with_false_closes_its_client($operation): void
    {
        $client = new LosingClient(new RedisException("ERR wrong number of arguments for 'setex' command"), 'exec', errorReply: true, passes: 1, thrown: false);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertFalse($operation($connection));
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        $this->assertSame([], $this->logger->warnings());

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([], $this->refreshes);
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec', 'set'], $client->sent(), 'reconnected');
        $this->assertSame([], $replacement->sent());
    }

    /**
     * A named client is rebuilt by the next operation all the same: phpredis reconnects it without CLIENT SETNAME.
     */
    public function test_a_named_client_closed_after_a_refused_pipeline_is_rebuilt_to_get_its_name_back(): void
    {
        $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement, named: true);

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->pipeline(static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->setex('k', 60, 'v');
            $pipeline->exec();
        })));
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        $this->assertSame([], $this->refreshes, 'not retried');

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([true], $this->refreshes, 'rebuilt on the way in');
        $this->assertSame(['set'], $replacement->sent());
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec'], $client->sent(), 'nothing more on the old client');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * A refusal the loop retries, READONLY from a stale master, replays the pipeline on the rediscovered master. The
     * old client is closed all the same: kept after a rediscovery that failed, it would read what was left on it.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('pipelinedTransactions')]
    public function test_a_pipelined_transaction_refused_by_a_replica_is_replayed_and_the_old_client_closed($operation): void
    {
        $client = new LosingClient(new RedisException("READONLY You can't write against a read only replica."), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $this->assertNull($this->thrownBy(fn () => $operation($connection)));
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec'], $replacement->sent());
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * A transaction outside a pipeline reads each QUEUED as it queues, so an EXEC refused at the end leaves nothing
     * unread: the client is kept.
     */
    public function test_a_refused_exec_outside_a_pipeline_keeps_its_client(): void
    {
        $client = new LosingClient($failure = new RedisException('EXECABORT Transaction discarded because of previous errors.'), 'exec', errorReply: true);
        $connection = $this->connection($client, new LosingClient(null));

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->transaction(static fn (object $multi): mixed => $multi->setex('k', 60, 'v'))));
        $this->assertTrue($client->connected, 'kept');
        $this->assertFalse($this->isStale($connection));
        $this->assertSame([], $this->refreshes);
    }

    /**
     * A pipeline opened by hand sends what it queued at the connection's exec(), where a transaction in it refused
     * leaves the same replies unread.
     */
    public function test_a_transaction_refused_in_a_pipeline_opened_by_hand_is_raised_and_its_client_closed(): void
    {
        $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $connection->pipeline();
        $connection->multi();
        $connection->setex('k', 60, 'v');
        $connection->exec();

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->exec()));
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        $this->assertSame([], $this->refreshes, 'not retried');
        $this->assertSame([], $this->logger->warnings());

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([], $this->refreshes);
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec', 'set'], $client->sent(), 'reconnected');
        $this->assertSame([], $replacement->sent());
    }

    public function test_a_transaction_answered_with_false_in_a_pipeline_opened_by_hand_closes_its_client(): void
    {
        $client = new LosingClient(new RedisException("ERR wrong number of arguments for 'setex' command"), 'exec', errorReply: true, passes: 1, thrown: false);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $connection->pipeline();
        $connection->multi();
        $connection->setex('k', 60, 'v');
        $connection->exec();

        $this->assertFalse($connection->exec());
        $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([], $this->refreshes);
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec', 'set'], $client->sent(), 'reconnected');
        $this->assertSame([], $replacement->sent());
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function pooling(): iterable
    {
        // phpredis's redis.pconnect.pooling_enabled
        yield 'pooling on' => ['1'];
        yield 'pooling off' => ['0'];
    }

    /**
     * A persistent client is closed whatever phpredis's pooling. With pooling turned off, every persistent client
     * with the same host and persistent ID uses one socket, and closing it crashes PHP on another's next command;
     * left open, its unread replies would outlive the connection, read by every later one with that persistent ID.
     */
    #[DataProvider('pooling')]
    public function test_a_persistent_client_is_closed_whatever_the_pooling(string $pooling): void
    {
        $previous = ini_set('redis.pconnect.pooling_enabled', $pooling);
        $this->assertNotFalse($previous);

        try {
            $client = new LosingClient($failure = new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, passes: 1);
            $connection = $this->connection($client, new LosingClient(null));

            $this->assertSame($failure, $this->thrownBy(fn () => $connection->pipeline(static function (object $pipeline): void {
                $pipeline->multi();
                $pipeline->setex('k', 60, 'v');
                $pipeline->exec();
            })));
            $this->assertFalse($client->connected, 'closed, with what phpredis left unread on it');
        } finally {
            ini_set('redis.pconnect.pooling_enabled', $previous);
        }
    }

    /**
     * @return iterable<string, array{LosingClient}>
     */
    public static function refusedHandles(): iterable
    {
        yield 'raised' => [new LosingClient(new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, passes: 1)];
        yield 'answered with false' => [new LosingClient(new RedisException("ERR wrong number of arguments for 'setex' command"), 'exec', errorReply: true, passes: 1, thrown: false)];
    }

    /**
     * A pipeline handed back open by pipeline() is sent on phpredis directly, so its EXEC never reaches the
     * connection: a refusal, raised or answered with false, is found at the connection's next operation, from
     * phpredis's last error, and the client closed before that operation reads anything.
     */
    #[DataProvider('refusedHandles')]
    public function test_a_pipeline_handed_back_open_and_refused_is_given_up_at_the_next_operation(LosingClient $client): void
    {
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);

        $pipeline = $connection->pipeline();
        $pipeline->multi();
        $pipeline->setex('k', 60, 'v');
        $pipeline->exec();
        $this->thrownBy(fn () => $pipeline->exec());

        $this->assertTrue($client->connected, 'the connection has not seen it yet');
        $before = count($client->calls);

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame(['close', 'set'], array_values(array_intersect(array_slice($client->calls, $before), ['close', 'set'])), 'closed first');
        $this->assertSame([], $this->refreshes);
        $this->assertSame([], $replacement->sent());
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * Laravel's command events are dispatched before the connection gives up on a pipeline its exec() sent, so a
     * listener that runs a command on the connection would read what was left unread. One that pipeline() handed back
     * is looked at by every operation first, the listener's included.
     */
    #[DataProvider('refusedHandles')]
    public function test_a_listener_to_a_refused_pipeline_handed_back_open_reads_from_a_closed_client(LosingClient $client): void
    {
        $connection = $this->connection($client, new LosingClient(null));
        $connection->setEventDispatcher($events = new Dispatcher);
        $events->listen([CommandExecuted::class, CommandFailed::class], static function (CommandExecuted|CommandFailed $event) use ($connection, $client): void {
            // The pipeline's own EXEC, not the transaction's, which is only queued.
            if ($event->command === 'exec' && $client->mode === Redis::ATOMIC) {
                $connection->get('k');
            }
        });

        $connection->pipeline();
        $connection->multi();
        $connection->setex('k', 60, 'v');
        $connection->exec();
        $before = count($client->calls);
        $this->thrownBy(fn () => $connection->exec());

        $this->assertSame(['close', 'get'], array_slice(array_values(array_intersect(array_slice($client->calls, $before), ['close', 'get'])), 0, 2), 'closed first');
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, bool}>
     */
    public static function answeredHandles(): iterable
    {
        // how the pipeline is sent, whether the connection's next operation still has it to look at
        yield 'on phpredis' => [static function (PhpRedisSentinelConnection $connection): mixed {
            $pipeline = $connection->pipeline();
            $pipeline->set('k', 'v');

            return $pipeline->exec();
        }, true];
        yield 'through the connection' => [static function (PhpRedisSentinelConnection $connection): mixed {
            $connection->pipeline();
            $connection->set('k', 'v');

            return $connection->exec();
        }, false];
    }

    /**
     * Only a refusal since the pipeline was handed back counts: phpredis's last error is cleared then. One sent
     * through the connection's exec() is looked at there, not again.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('answeredHandles')]
    public function test_a_pipeline_handed_back_open_and_answered_keeps_its_client($operation, bool $pending): void
    {
        // An error reply before the pipeline, answered with false: phpredis's last error until it is cleared.
        $client = new LosingClient(new RedisException('ERR value is not an integer or out of range'), 'incr', errorReply: true, thrown: false);
        $connection = $this->connection($client, new LosingClient(null));
        $this->assertFalse($connection->incr('k'));

        $this->assertSame([], $operation($connection));
        $this->assertSame($pending, (new ReflectionProperty($connection, 'handedOut'))->getValue($connection) !== null);

        $this->assertTrue($connection->set('next', '1'));
        $this->assertNotContains('close', $client->calls);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, list<string>}>
     */
    public static function sentInsideTheCallback(): iterable
    {
        yield 'by a nested pipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static fn (): mixed => $c->pipeline(static fn (object $pipeline): mixed => $pipeline->set('a', '1'))),
            ['pipeline', 'pipeline', 'set', 'exec'],
        ];
        yield 'dropped by a nested transaction() that failed' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline) use ($c): void {
                $pipeline->set('a', '1');

                try {
                    $c->transaction(static fn (): never => throw new LogicException('callback failed'));
                } catch (LogicException) {
                }
            }),
            ['pipeline', 'set', 'multi', 'discard'],
        ];
    }

    /**
     * A pipeline the callback has already sent or dropped is no longer one when pipeline() runs its EXEC, which then
     * answers false without reaching the server: nothing is left unread, and the client is kept.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     * @param  list<string>  $sent
     */
    #[DataProvider('sentInsideTheCallback')]
    public function test_a_pipeline_no_longer_open_when_its_exec_runs_keeps_its_client($operation, array $sent): void
    {
        $client = new LosingClient(null);
        $connection = $this->connection($client, new LosingClient(null), named: true);

        $this->assertFalse($operation($connection), "phpredis's answer");
        $this->assertSame($sent, $client->sent());
        $this->assertTrue($client->connected);
        $this->assertNotContains('close', $client->calls);
        $this->assertFalse($this->isStale($connection));
        $this->assertSame([], $this->refreshes);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, Throwable}>
     */
    public static function retriedWithAFailedRediscovery(): iterable
    {
        $failures = [
            'a sentinel answered' => new SentinelDiscoveryException('The node the sentinels named as master reports role:slave', anySentinelAnswered: true),
            'no sentinel answered' => new SentinelDiscoveryException('No sentinel answered'),
            'the named master refused the setup' => new RedisException('NOAUTH Authentication required.'),
        ];

        foreach (self::pipelinedTransactions() as $shape => [$operation]) {
            foreach ($failures as $failure => $exception) {
                yield "{$shape}, {$failure}" => [$operation, $exception];
            }
        }
    }

    /**
     * A refusal the loop retries leaves the client closed, not flagged: the loop rediscovers before the retry, and a
     * rediscovery that fails leaves the client in use, as after any other command, its socket reconnected with
     * nothing left on it. Flagged, it would be rebuilt again before the retry, where a second failure would end the
     * operation or spend the attempt.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('retriedWithAFailedRediscovery')]
    public function test_a_retried_refusal_whose_rediscovery_fails_is_retried_on_the_client_reconnected($operation, Throwable $rediscovery): void
    {
        $client = new LosingClient(new RedisException("READONLY You can't write against a read only replica."), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        // Named, so that a flag is not left out for want of a name to get back.
        $connection = $this->connection($client, $replacement, named: true, rediscoveryFailures: [$rediscovery, $rediscovery]);

        $this->assertNull($this->thrownBy(fn () => $operation($connection)));
        $this->assertSame([true], $this->refreshes, "one rediscovery, the loop's");
        $this->assertSame(['pipeline', 'multi', 'setex', 'exec', 'exec', 'pipeline', 'multi', 'setex', 'exec', 'exec'], $client->sent(), 'retried on it');
        $this->assertContains('close', $client->calls, 'closed before the retry, which reconnects it');
        $this->assertSame([], $replacement->sent());
        $this->assertFalse($this->isStale($connection));
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * A retried refusal that spends the budget is raised as the loop's give-up, and the loop flags the closed client
     * for the next operation to rebuild.
     */
    public function test_a_retried_refusal_that_spends_the_budget_leaves_its_client_closed_for_a_rebuild(): void
    {
        $client = new LosingClient($failure = new RedisException("READONLY You can't write against a read only replica."), 'exec', errorReply: true, passes: 1);
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement, attempts: 0);

        $thrown = $this->thrownBy(fn () => $connection->pipeline(static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->setex('k', 60, 'v');
            $pipeline->exec();
        }));
        $this->assertInstanceOf(SentinelFailoverException::class, $thrown);
        $this->assertSame($failure, $thrown->getPrevious());
        $this->assertFalse($client->connected, 'closed');
        $this->assertSame([], $this->refreshes);
        $this->assertTrue($this->isStale($connection));

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame([true], $this->refreshes, 'rebuilt on the way in');
        $this->assertSame(['set'], $replacement->sent());
    }

    /**
     * A connection whose connector records its refresh flags and hands back the replacement, once it has thrown each
     * of the given rediscovery failures in turn.
     *
     * @param  bool  $named  Whether its clients get a name, which a reconnect loses.
     * @param  list<Throwable>  $rediscoveryFailures
     * @param  int  $attempts  The retry budget.
     */
    private function connection(LosingClient $client, LosingClient $replacement, bool $named = false, array $rediscoveryFailures = [], int $attempts = 3): PhpRedisSentinelConnection
    {
        $connector = function (bool $refresh = false, ?RecoveryDeadline $deadline = null, ?LosingClient $current = null) use ($replacement, &$rediscoveryFailures): LosingClient {
            // Asked after a NOREPLICAS whether the master has moved: here it never has.
            if ($current !== null) {
                return $current;
            }

            $this->refreshes[] = $refresh;

            $failure = array_shift($rediscoveryFailures);

            if ($failure !== null) {
                throw $failure;
            }

            return $replacement;
        };

        return new PhpRedisSentinelConnection(
            $client,
            $connector,
            [],
            new SentinelRetryPolicy($this->logger, $attempts, 0, 0, clock: new FakeClock),
            $this->logger,
            $named,
        );
    }

    /**
     * What the operation threw, or null.
     *
     * Recorded rather than asserted inside a try, where the catch would take PHPUnit's own failure too.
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
        return (bool) (new ReflectionProperty($connection, 'clientIsStale'))->getValue($connection);
    }

    private function isWatching(PhpRedisSentinelConnection $connection): bool
    {
        return (bool) (new ReflectionProperty($connection, 'watching'))->getValue($connection);
    }
}
