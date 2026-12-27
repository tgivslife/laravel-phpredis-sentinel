<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * A connection that is told that the master has moved, before any command has failed: when it asks, and what it does
 * with the old client.
 */
final class FollowMasterTest extends TestCase
{
    private const string LOST_WATCH = 'Connection lost and socket is in MULTI/watching mode';

    private RecordingLogger $logger;

    /**
     * The client each question was about, in order.
     *
     * @var list<LosingClient>
     */
    private array $asked = [];

    /**
     * The new master's client, once the master has moved.
     */
    private ?LosingClient $moved = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, list<string>}>
     */
    public static function operations(): iterable
    {
        // the operation, what it sends
        yield 'a command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->set('k', 'v'), ['set']];
        yield 'a blocking pop' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->blpop('queue', 1), ['blpop']];
        yield 'a scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->scan(null), ['scan']];
        yield 'pipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(static function (object $pipeline): void {
                $pipeline->incr('runs');
            }),
            ['pipeline', 'incr', 'exec'],
        ];
        yield 'transaction()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction(static function (object $multi): void {
                $multi->incr('runs');
            }),
            ['multi', 'incr', 'exec'],
        ];
        yield 'a subscription' => [
            static function (PhpRedisSentinelConnection $c): void {
                $c->subscribe('news', static fn () => null);
            },
            ['subscribe'],
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     * @param  list<string>  $sent
     */
    #[DataProvider('operations')]
    public function test_the_next_operation_runs_on_the_new_master(Closure $operation, array $sent): void
    {
        $connection = $this->connection($old = new LosingClient(null));
        $this->moved = $new = new LosingClient(null);

        $operation($connection);

        $this->assertSame($new, $connection->client());
        $this->assertSame($sent, $new->sent());
        $this->assertSame(['rawcommand', 'ping'], $old->sent(), 'only the leaving');
        $this->assertSame(['setoption', 'rawcommand', 'ping'], array_slice($old->calls, -3), 'under a read timeout of its own');
        $this->assertSame([$old], $this->asked);
        $this->assertSame([], $this->logger->warnings(), 'nothing failed');
        $this->assertSame(
            ['Redis sentinel connection [unknown]: the master has moved, continuing on 10.0.0.9:6379'],
            $this->logger->infos(),
        );
    }

    public function test_while_the_master_has_not_moved_the_connection_asks_before_each_operation_and_stays(): void
    {
        $connection = $this->connection($client = new LosingClient(null));

        $connection->set('k', 'v');
        $connection->get('k');

        $this->assertSame([$client, $client], $this->asked);
        $this->assertSame(['set', 'get'], $client->sent());
        $this->assertSame([], $this->logger->infos());
    }

    /**
     * @return iterable<string, list<Closure(PhpRedisSentinelConnection): mixed>>
     */
    public static function openedByHand(): iterable
    {
        // what opens it, what ends it
        yield 'a transaction' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->multi(),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->exec(),
        ];
        yield 'a pipeline' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline(),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->exec(),
        ];
        yield 'a WATCH' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->watch('k'),
            static fn (PhpRedisSentinelConnection $c): mixed => $c->unwatch(),
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $open
     * @param  Closure(PhpRedisSentinelConnection): mixed  $end
     */
    #[DataProvider('openedByHand')]
    public function test_what_was_opened_by_hand_ends_on_the_client_it_was_opened_on(Closure $open, Closure $end): void
    {
        $connection = $this->connection($old = new LosingClient(null));
        $open($connection);
        $this->moved = $new = new LosingClient(null);

        $connection->set('k', 'v');
        $end($connection);

        $this->assertSame([$old], $this->asked, 'only before it was opened');
        $this->assertSame([], $new->sent());

        $connection->set('next', '1');
        $this->assertSame(['set'], $new->sent());
    }

    /**
     * A health check has the retries off, but a master that has moved is not a failure it should report, or miss.
     */
    public function test_with_the_retries_disabled_the_connection_follows_too(): void
    {
        $connection = $this->connection($old = new LosingClient(null));
        $this->moved = $new = new LosingClient(null);

        PhpRedisSentinel::withoutRetries(static fn () => $connection->ping());

        $this->assertSame([$old], $this->asked);
        $this->assertSame(['ping'], $new->sent());
    }

    /**
     * The rebuild rediscovers the master itself.
     */
    public function test_a_client_that_is_to_be_rebuilt_is_not_asked_about(): void
    {
        $rebuilt = new LosingClient(null);
        $connection = $this->connection(new LosingClient(new RedisException('Connection refused')), $rebuilt, attempts: 0);

        try {
            $connection->get('k');
            $this->fail('Expected the budget to run out.');
        } catch (SentinelFailoverException) {
            $this->asked = [];
        }

        $connection->get('k');

        $this->assertSame([], $this->asked);
        $this->assertSame(['get'], $rebuilt->sent());
    }

    /**
     * Sent on phpredis itself, it is not seen until the old client's socket is closed. What follows it would run on the
     * new master, which watches nothing.
     */
    public function test_a_watch_the_connection_did_not_see_is_raised_as_lost(): void
    {
        $connection = $this->connection(new LosingClient($lost = new RedisException(self::LOST_WATCH), 'ping'));
        $this->moved = $new = new LosingClient(null);

        try {
            $connection->transaction(static fn (object $multi): mixed => $multi->set('k', 'v'));
            $this->fail('Expected the lost WATCH to be raised.');
        } catch (RedisException $exception) {
            $this->assertSame($lost, $exception);
        }

        $this->assertSame([], $new->sent());
        $this->assertSame([], $this->logger->warnings(), 'not retried');

        $connection->set('next', '1');
        $this->assertSame(['set'], $new->sent(), 'and the next operation runs on the new master');
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function leavings(): iterable
    {
        yield 'it cannot be reached any more' => ['rawcommand'];
        yield 'it has closed the socket, as it was asked to' => ['ping'];
    }

    #[DataProvider('leavings')]
    public function test_an_old_master_that_does_not_answer_is_left_all_the_same(string $failsAt): void
    {
        $connection = $this->connection($old = new LosingClient(new RedisException('Connection lost'), $failsAt));
        $this->moved = $new = new LosingClient(null);

        $this->assertTrue($connection->set('k', 'v'));
        $this->assertTrue($old->failed);
        $this->assertSame(['set'], $new->sent());
    }

    /**
     * A cursor is a position in one server's hash table.
     */
    public function test_a_scan_under_way_starts_over_on_the_new_master(): void
    {
        $connection = $this->connection(new LosingClient(null));
        $this->moved = new LosingClient(null);

        $connection->scan('1234');

        $this->assertCount(1, $this->logger->warnings());
        $this->assertStringContainsString('scan restarted from the start cursor', $this->logger->warnings()[0]);
    }

    /**
     * A connection on the given client that asks before an operation whether the master has moved.
     *
     * @param  LosingClient|null  $rebuilt  The client a rediscovery hands out.
     */
    private function connection(LosingClient $client, ?LosingClient $rebuilt = null, int $attempts = 3): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            static fn (): LosingClient => $rebuilt ?? new LosingClient(null),
            [],
            new SentinelRetryPolicy($this->logger, $attempts, 0, 0, clock: new FakeClock),
            $this->logger,
            follow: function (LosingClient $client): LosingClient {
                $this->asked[] = $client;

                return $this->moved ?? $client;
            },
        );
    }
}
