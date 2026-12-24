<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;
use Throwable;

/**
 * A transaction the master refuses at queue time.
 *
 * Inside a pipeline, phpredis reads the transaction's replies expecting QUEUED for each command and stops at the
 * first refusal, leaving the rest on the socket, where every later command would read an earlier one's reply. The
 * connection gives that client up, so its next commands get their own replies. Opened by hand, the transaction is
 * discarded before the refusal is raised, so the client is not left queuing every later command.
 *
 * `min-replicas-to-write` above the replicas the master has makes it refuse every write with NOREPLICAS, a refusal
 * the package does not retry while the sentinels name the same master. A demoted master refuses with READONLY, which
 * it retries.
 */
final class TransactionRefusalTest extends IntegrationTestCase
{
    /**
     * A transaction sent inside a pipeline: queued by the callback, as Laravel's idempotentPipeline() sends it,
     * opened through transaction() inside pipeline(), as Laravel's queue bulk push does, queued in a pipeline opened
     * by hand, which the connection's exec() sends, or in the pipeline pipeline() hands back, sent on phpredis.
     *
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function pipelinedTransactions(): iterable
    {
        yield 'queued in the callback' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->setex('one', 60, '1');
            $pipeline->setex('two', 60, '2');
            $pipeline->exec();
        })];
        yield 'transaction() inside pipeline()' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(
            static fn (): mixed => $c->transaction(static function (object $multi): void {
                $multi->setex('one', 60, '1');
                $multi->setex('two', 60, '2');
            }),
        )];
        yield 'opened by hand' => [static function (PhpRedisSentinelConnection $c): mixed {
            $c->pipeline();
            $c->multi();
            $c->setex('one', 60, '1');
            $c->setex('two', 60, '2');
            $c->exec();

            return $c->exec();
        }];
        yield 'handed back by pipeline()' => [static function (PhpRedisSentinelConnection $c): mixed {
            $pipeline = $c->pipeline();
            $pipeline->multi();
            $pipeline->setex('one', 60, '1');
            $pipeline->setex('two', 60, '2');
            $pipeline->exec();

            return $pipeline->exec();
        }];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('pipelinedTransactions')]
    public function test_a_refused_pipelined_transaction_leaves_the_next_commands_their_own_replies($operation): void
    {
        $connection = $this->sentinelConnection();
        $this->assertTrue($connection->set('before', 'kept'));

        $thrown = $this->refusingWrites(fn (): ?Throwable => $this->thrownBy(fn () => $operation($connection)));

        $this->assertInstanceOf(RedisException::class, $thrown);
        $this->assertStringStartsWith('NOREPLICAS', $thrown->getMessage());
        $this->assertSame(0, Servers::node(Servers::MASTER)->exists('one', 'two'), 'nothing written');

        $this->assertTrue($connection->set('after', 'fresh'));
        $this->assertSame('kept', $connection->get('before'));
        $this->assertSame('fresh', $connection->get('after'));
        $this->assertNull($connection->get('missing'));
        $this->assertSame([], $this->logger->warnings(), 'not retried');
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure(object): void): mixed}>
     */
    public static function pipelineForms(): iterable
    {
        yield 'with a callback' => [static fn (PhpRedisSentinelConnection $c, Closure $queue): mixed => $c->pipeline($queue)];
        yield 'handed back by pipeline()' => [static function (PhpRedisSentinelConnection $c, Closure $queue): mixed {
            $pipeline = $c->pipeline();
            $queue($pipeline);

            return $pipeline->exec();
        }];
    }

    /**
     * phpredis throws nothing for an error reply starting `ERR`, here a command with too few arguments: the pipeline
     * answers false, with the same replies left on the socket.
     *
     * @param  Closure(PhpRedisSentinelConnection, Closure(object): void): mixed  $form
     */
    #[DataProvider('pipelineForms')]
    public function test_a_pipelined_transaction_answered_with_false_leaves_the_next_commands_their_own_replies($form): void
    {
        $connection = $this->sentinelConnection();
        $this->assertTrue($connection->set('before', 'kept'));

        $this->assertFalse($form($connection, static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->rawCommand('SETEX', 'one');
            $pipeline->setex('two', 60, '2');
            $pipeline->exec();
        }));
        $this->assertSame(0, Servers::node(Servers::MASTER)->exists('one', 'two'), 'nothing written');

        $this->assertTrue($connection->set('after', 'fresh'));
        $this->assertSame('kept', $connection->get('before'));
        $this->assertSame('fresh', $connection->get('after'));
        $this->assertNull($connection->get('missing'));
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{string|null}>
     */
    public static function names(): iterable
    {
        yield 'unnamed' => [null];
        yield 'named' => ['refusal'];
    }

    /**
     * phpredis reconnects the client closed after a refusal on its next command, sending AUTH and SELECT again but
     * not CLIENT SETNAME: a named client is rebuilt to get its name back, an unnamed one is kept.
     */
    #[DataProvider('names')]
    public function test_a_client_closed_after_a_refusal_is_rebuilt_only_to_get_its_name_back(?string $name): void
    {
        $connection = $this->sentinelConnection(['database' => 3] + ($name === null ? [] : ['name' => $name]));
        $client = $connection->client();
        $id = $client->client('ID');

        $thrown = $this->refusingWrites(fn (): ?Throwable => $this->thrownBy(fn () => $connection->pipeline(static function (object $pipeline): void {
            $pipeline->multi();
            $pipeline->setex('one', 60, '1');
            $pipeline->setex('two', 60, '2');
            $pipeline->exec();
        })));
        $this->assertInstanceOf(RedisException::class, $thrown);

        $this->assertTrue($connection->set('after', 'fresh'));
        $this->assertNotSame($id, $connection->client()->client('ID'), 'a new socket');
        $this->assertSame($name === null, $connection->client() === $client, 'rebuilt only when named');
        $master = Servers::node(Servers::MASTER);
        $master->select(3);
        $this->assertSame('fresh', $master->get('after'), 'the database kept');

        if ($name !== null) {
            $this->assertSame($name, $connection->client()->client('GETNAME'));
        }
    }

    /**
     * With phpredis's pooling turned off, every persistent client with the same host and persistent ID uses one
     * socket, which outlives the connection: what was left unread on it would be read by the next connection with
     * that persistent ID, as a later request in the same worker opens it. The client is closed all the same.
     */
    public function test_a_persistent_socket_with_pooling_off_is_left_nothing_unread(): void
    {
        $previous = ini_set('redis.pconnect.pooling_enabled', '0');
        $this->assertNotFalse($previous);

        try {
            $settings = ['persistent' => true, 'persistent_id' => uniqid('refusal-', true)];
            $connection = $this->sentinelConnection($settings);
            $this->assertTrue($connection->set('before', 'kept'));

            $thrown = $this->refusingWrites(fn (): ?Throwable => $this->thrownBy(fn () => $connection->pipeline(static fn (): mixed => $connection->transaction(static function (object $multi): void {
                $multi->setex('one', 60, '1');
                $multi->setex('two', 60, '2');
            }))));
            $this->assertInstanceOf(RedisException::class, $thrown);

            $this->assertTrue($connection->set('after', 'fresh'));
            $this->assertSame('kept', $connection->get('before'));
            $this->assertNull($connection->get('missing'));

            unset($connection);
            $later = $this->sentinelConnection($settings);

            $this->assertSame('kept', $later->get('before'));
            $this->assertNull($later->get('missing'));
            $this->assertSame('mine', $later->echo('mine'));
            $later->client()->close();
        } finally {
            // The clients are freed while pooling is still off: one freed later, by the garbage collector say, puts its
            // closed socket in the pool, and the next persistent connection crashes PHP on it.
            unset($connection, $later, $thrown);
            gc_collect_cycles();
            ini_set('redis.pconnect.pooling_enabled', (string) $previous);
        }
    }

    /**
     * Opened by hand, as RedisStore::putMany() opened it before Laravel 13.44, with no cleanup: the refusal ends the
     * caller's sequence, and the transaction left open would queue every later command on the client for good.
     */
    public function test_a_transaction_opened_by_hand_and_refused_is_discarded(): void
    {
        $connection = $this->sentinelConnection();
        $this->assertTrue($connection->set('before', 'kept'));
        $id = $connection->client()->client('ID');

        $thrown = $this->refusingWrites(fn (): ?Throwable => $this->thrownBy(static function () use ($connection): void {
            $connection->multi();
            $connection->setex('one', 60, '1');
            $connection->setex('two', 60, '2');
            $connection->exec();
        }));

        $this->assertInstanceOf(RedisException::class, $thrown);
        $this->assertStringStartsWith('NOREPLICAS', $thrown->getMessage());
        $this->assertSame(Redis::ATOMIC, $connection->client()->getMode());
        $this->assertDoesNotMatchRegularExpression('/flags=\S*x/', (string) Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'LIST', 'ID', (string) $id), 'not in MULTI on the server');

        $this->assertTrue($connection->set('after', 'fresh'), 'answered, not queued');
        $this->assertSame('kept', $connection->get('before'));
        $this->assertSame('fresh', $connection->get('after'));
        $this->assertSame(0, Servers::node(Servers::MASTER)->exists('one', 'two'), 'nothing written');
        $this->assertSame($id, $connection->client()->client('ID'), 'the client kept');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function transactionsWithARefusedCommand(): iterable
    {
        yield 'opened by hand' => [static function (PhpRedisSentinelConnection $c): mixed {
            $c->multi();
            $c->set('one', '1');

            return $c->incr('two');
        }];
        yield 'with a callback' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static function (object $multi): void {
            $multi->set('one', '1');
            $multi->incr('two');
        })];
    }

    /**
     * An ACL user may lack the permission for DISCARD too, which leaves the transaction open on the client. Closing
     * the client would not be enough: phpredis would wait, in the next transaction, for the reply to the SET queued in
     * this one, until the read timeout.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $transaction
     */
    #[DataProvider('transactionsWithARefusedCommand')]
    public function test_a_transaction_whose_discard_is_refused_too_leaves_the_next_commands_their_own_replies($transaction): void
    {
        $master = Servers::node(Servers::MASTER);

        try {
            $this->assertTrue($master->rawCommand('ACL', 'SETUSER', 'app', 'on', '>app-secret', '~*', '&*', '+@all', '-incr', '-discard'));
            $connection = $this->sentinelConnection(['username' => 'app', 'password' => 'app-secret', 'name' => 'refusal']);

            $thrown = $this->thrownBy(fn () => $transaction($connection));
            $this->assertInstanceOf(RedisException::class, $thrown);
            $this->assertStringContainsString("'incr'", $thrown->getMessage());

            $this->assertTrue($connection->set('after', 'fresh'), 'answered, not queued');
            $this->assertSame('fresh', $connection->get('after'));
            $this->assertSame(['fresh'], $connection->transaction(static fn (object $multi): mixed => $multi->get('after')));
            $this->assertSame('refusal', $connection->client()->client('GETNAME'));
            $this->assertSame(0, $master->exists('one', 'two'), 'nothing written');
            $this->assertSame([], $this->logger->warnings());
        } finally {
            $master->rawCommand('ACL', 'DELUSER', 'app');
        }
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function failedRediscoveries(): iterable
    {
        // how the rediscovery fails, what the give-up names as its last failure
        yield 'no sentinel answers' => ['no sentinel answers', 'Unable to resolve the Redis master'];
        yield 'the new master refuses the rebuild' => ['the new master refuses the rebuild', 'NOAUTH'];
    }

    /**
     * READONLY, from a demoted master that a stale cached address still reaches, is a refusal the package retries.
     * When the rediscovery before each retry fails, the retries run on the client the first refusal closed, which
     * phpredis reconnects: each reads its own replies, refused in turn, until the budget runs out. Left open, the
     * client gave the first retry the first attempt's replies, and the transaction was reported done.
     *
     * The rediscovery fails with no sentinel answering, or with the new master refusing the rebuild's SELECT
     * (`requirepass` set there, `database` configured), a failure that is not failover-class: a second rebuild before
     * the retry would have raised it in place of the give-up.
     *
     * Only `command_retries` allows the retries: the demoted master answers the MULTI, with the same OK as a SET that
     * ran, so the pipeline may have run in part.
     */
    #[DataProvider('failedRediscoveries')]
    public function test_a_pipelined_transaction_refused_by_a_demoted_master_is_retried_on_its_own_replies(string $rediscovery, string $cause): void
    {
        $settings = ['retry_attempts' => 2, 'retry_delay' => 0, 'command_retries' => 2, 'database' => 0];

        // Caches 6390 as the service's master for this process; a cache hit runs no role check.
        $this->sentinelConnection($settings);
        $master = $this->failOverAndWaitForTheDemotion();

        $connection = $this->sentinelConnection($settings);
        $client = $connection->client();
        $this->assertSame(Servers::MASTER, $client->getPort(), 'on the stale cached address, its socket open');

        $newMaster = null;

        if ($rediscovery === 'no sentinel answers') {
            Servers::stop(...Servers::SENTINELS);
        } else {
            $newMaster = Servers::node($master);
            $newMaster->config('SET', 'requirepass', 'not-configured');
        }

        try {
            $thrown = $this->thrownBy(fn () => $connection->pipeline(static fn (): mixed => $connection->transaction(static function (object $multi): void {
                $multi->setex('one', 60, '1');
                $multi->setex('two', 60, '2');
            })));
        } finally {
            $newMaster?->config('SET', 'requirepass', '');
        }

        $this->assertInstanceOf(SentinelFailoverException::class, $thrown, "given up, not answered with the first attempt's replies");
        $this->assertStringContainsString('READONLY', $thrown->getMessage());
        $this->assertStringContainsString("last rediscovery failed: {$cause}", $thrown->getMessage());
        $this->assertCount(2, $this->logger->warnings(), 'one per retry');
        $this->assertSame('mine', $client->echo('mine'), 'its own reply');
    }

    /**
     * Run the operation while the master refuses every write, and restore it after.
     *
     * @template TResult
     *
     * @param  Closure(): TResult  $operation
     * @return TResult
     */
    private function refusingWrites(Closure $operation): mixed
    {
        $master = Servers::node(Servers::MASTER);
        $master->config('SET', 'min-replicas-to-write', '3');

        try {
            return $operation();
        } finally {
            $master->config('SET', 'min-replicas-to-write', '0');
        }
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
