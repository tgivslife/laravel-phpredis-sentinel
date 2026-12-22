<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * A database chosen with select(), rather than configured, is asked for with every client that replaces the one it was
 * chosen on. On the configured one, the next write would go to the wrong database, and answer true.
 */
final class SelectedDatabaseTest extends TestCase
{
    /**
     * The database each new client was asked for on, in order.
     *
     * @var list<int|null>
     */
    private array $asked = [];

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed}>
     */
    public static function selections(): iterable
    {
        yield 'on the connection' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->command('select', [3])];
        yield 'on phpredis itself' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->client()->select(3)];
        yield 'on the connection, which is then closed' => [static function (PhpRedisSentinelConnection $c): void {
            $c->command('select', [3]);
            $c->disconnect();
        }];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $select
     */
    #[DataProvider('selections')]
    public function test_a_retry_asks_for_a_client_on_the_selected_database(Closure $select): void
    {
        $connection = $this->connection(new LosingClient(new RedisException('Connection lost'), 'flushdb'));
        $select($connection);

        $connection->flushdb();

        $this->assertSame([3], $this->asked);
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $select
     */
    #[DataProvider('selections')]
    public function test_a_client_rebuilt_later_is_asked_for_on_the_selected_database(Closure $select): void
    {
        $connection = $this->connection(new LosingClient(new RedisException('Connection lost'), 'get'), attempts: 0);
        $select($connection);

        try {
            $connection->get('k');
            $this->fail('Expected the budget to run out.');
        } catch (SentinelFailoverException) {
            $this->assertSame([], $this->asked);
        }

        $connection->flushdb();

        $this->assertSame([3], $this->asked);
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $select
     */
    #[DataProvider('selections')]
    public function test_a_client_of_a_new_master_is_asked_for_on_the_selected_database(Closure $select): void
    {
        $connection = $this->connection(new LosingClient(null), follow: true);
        $select($connection);
        $this->asked = [];

        $connection->flushdb();

        $this->assertSame([3], $this->asked);
    }

    /**
     * A connection whose clients are recorded with the database they are asked for on.
     */
    private function connection(LosingClient $client, int $attempts = 3, bool $follow = false): PhpRedisSentinelConnection
    {
        $logger = new RecordingLogger;

        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = true, ?RecoveryDeadline $deadline = null, ?Redis $current = null, ?int $database = null): LosingClient {
                $this->asked[] = $database;

                return new LosingClient(null);
            },
            [],
            new SentinelRetryPolicy($logger, $attempts, 0, 0, clock: new FakeClock),
            $logger,
            follow: ! $follow ? null : function (LosingClient $client, ?int $database): LosingClient {
                $this->asked[] = $database;

                return $client;
            },
        );
    }
}
