<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A connection stays on the database chosen with select() when its client is replaced, as phpredis's own reconnect
 * keeps it on a plain Laravel connection.
 */
final class SelectedDatabaseTest extends IntegrationTestCase
{
    public function test_flushdb_after_a_dropped_connection_empties_the_selected_database(): void
    {
        $connection = $this->sentinelConnection(['database' => 2]);
        $connection->set('k', 'configured');
        $connection->select(3);
        $connection->set('k', 'selected');

        $id = $connection->client()->client('ID');
        $this->assertSame(1, Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'KILL', 'ID', (string) $id));

        $this->assertTrue($connection->flushdb());
        $this->assertCount(1, $this->logger->warnings(), 'retried on a new client');
        $this->assertSame(['configured', false], $this->valuesIn(Servers::MASTER));
    }

    #[Group('failover')]
    public function test_the_selected_database_is_kept_on_the_new_master(): void
    {
        $followed = $this->sentinelConnection(['database' => 2, 'sentinel_check_interval' => 1000]);
        $retried = $this->sentinelConnection(['database' => 2]);
        $followed->set('k', 'configured');
        $followed->select(3);
        $retried->select(3);
        $followed->set('k', 'selected');
        $this->assertOnBothReplicas($followed);

        $master = $this->failOverAndWaitForTheDemotion();

        $this->assertSame('selected', $followed->get('k'));
        $this->assertCount(1, $this->logger->infos(), 'moved by the check');
        $this->assertTrue($retried->set('k', 'written'));
        $this->assertSame($master, $retried->client()->getPort());
        $this->assertSame(['configured', 'written'], $this->valuesIn($master));
    }

    /**
     * @return iterable<string, array{string|null}>
     */
    public static function names(): iterable
    {
        yield 'unnamed' => [null];
        yield 'named' => ['worker'];
    }

    /**
     * The refusal leaves replies unread, so the client is closed. phpredis reconnects an unnamed one, on the database
     * it was on; a named one is rebuilt.
     */
    #[DataProvider('names')]
    public function test_a_database_selected_in_a_refused_pipeline_is_kept(?string $name): void
    {
        $connection = $this->sentinelConnection(['database' => 2] + ($name === null ? [] : ['name' => $name]));

        try {
            $connection->pipeline(static function (Redis $pipeline): void {
                $pipeline->select(3);
                $pipeline->multi();
                $pipeline->rawCommand('NOSUCHCOMMAND');
                $pipeline->exec();
            });
        } catch (RedisException) {
            // phpredis raises some refusals, and answers false for others.
        }

        $this->assertTrue($connection->set('k', 'written'));
        $this->assertSame([false, 'written'], $this->valuesIn(Servers::MASTER));
    }

    /**
     * The first attempt has selected the database before it is refused, and the retry runs the whole callback again.
     */
    public function test_a_pipeline_that_selects_a_database_is_replayed_from_the_one_it_began_on(): void
    {
        $connection = $this->sentinelConnection(['database' => 2, 'command_retries' => 1]);
        $this->demoteTheMasterByHand();

        $this->writeInBothDatabases($connection);

        $this->assertCount(1, $this->logger->warnings());
        $this->assertSame(['before', 'after'], $this->valuesIn(Servers::REPLICAS[0]));
        $connection->set('k', 'next');
        $this->assertSame(['before', 'next'], $this->valuesIn(Servers::REPLICAS[0]));
    }

    public function test_a_database_selected_in_a_pipeline_that_is_not_replayed_is_kept(): void
    {
        $connection = $this->sentinelConnection(['database' => 2]);
        $this->demoteTheMasterByHand();

        try {
            $this->writeInBothDatabases($connection);
            $this->fail('Expected the pipeline to be raised, as it has run in part.');
        } catch (SentinelFailoverException) {
            $this->assertSame([false, false], $this->valuesIn(Servers::REPLICAS[0]));
        }

        $this->assertTrue($connection->set('k', 'next'));
        $this->assertSame([false, 'next'], $this->valuesIn(Servers::REPLICAS[0]));
    }

    /**
     * Redis has 16 databases unless it is told otherwise. On a pooled socket, the client would go on in the database
     * another connection had selected.
     */
    #[DataProvider('sockets')]
    public function test_a_database_that_redis_does_not_have_is_refused(bool $persistent): void
    {
        $settings = ['persistent' => $persistent, 'persistent_id' => 'refused-database'];
        $this->sentinelConnection(['database' => 3] + $settings)->set('k', 'written');

        $this->expectExceptionObject(new SentinelConfigurationException(
            'The node [127.0.0.1:'.Servers::MASTER.'] refused database 16: ERR DB index is out of range'
        ));

        $this->sentinelConnection(['database' => 16] + $settings);
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function sockets(): iterable
    {
        yield 'a new socket' => [false];
        yield 'a pooled socket' => [true];
    }

    /**
     * Write in the configured database, select another, and write there in a transaction, all in one pipeline.
     */
    private function writeInBothDatabases(PhpRedisSentinelConnection $connection): void
    {
        $connection->pipeline(static function (Redis $pipeline): void {
            $pipeline->set('k', 'before');
            $pipeline->select(3);
            $pipeline->multi();
            $pipeline->set('k', 'after');
            $pipeline->exec();
        });
    }

    /**
     * Make a replica the master, for every sentinel too, and the master its replica. Unlike after a failover, the
     * clients of the old master stay connected, and their writes are refused.
     */
    private function demoteTheMasterByHand(): void
    {
        $master = (string) Servers::REPLICAS[0];
        $this->assertTrue(Servers::node(Servers::REPLICAS[0])->rawCommand('REPLICAOF', 'NO', 'ONE'));

        foreach (Servers::SENTINELS as $port) {
            $sentinel = Servers::node($port);
            $this->assertTrue($sentinel->rawCommand('SENTINEL', 'REMOVE', Servers::SERVICE));
            $this->assertTrue($sentinel->rawCommand('SENTINEL', 'MONITOR', Servers::SERVICE, Servers::HOST, $master, '2'));
        }

        $this->assertTrue(Servers::node(Servers::MASTER)->rawCommand('REPLICAOF', Servers::HOST, $master));
    }

    /**
     * The key's value in the configured database and in the selected one, read on a connection of its own.
     *
     * @return array{mixed, mixed}
     */
    private function valuesIn(int $port): array
    {
        $node = Servers::node($port);
        $node->select(2);
        $configured = $node->get('k');
        $node->select(3);

        return [$configured, $node->get('k')];
    }
}
