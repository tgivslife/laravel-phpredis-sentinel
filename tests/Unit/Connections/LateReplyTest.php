<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use ErrorException;
use Illuminate\Events\Dispatcher;
use Illuminate\Redis\Events\CommandFailed;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * phpredis gives up on a reply that does not come in time, or stops halfway, and for some commands leaves the socket
 * open: the next command would read what is still to come as its own reply. The connection closes such a client, so
 * every command gets its own reply, on whichever client the connection goes on with.
 */
final class LateReplyTest extends TestCase
{
    /**
     * phpredis's message for a reply that did not come, or stopped inside a value.
     */
    private const string NO_REPLY = 'socket error on read socket';

    /**
     * phpredis's message for an array that stopped between its members, in a reply whose type it does not know
     * beforehand, such as EVAL's. Not failover-class.
     */
    private const string CUT_ARRAY = "protocol error, couldn't parse MULTI-BULK response\n";

    private RecordingLogger $logger;

    /**
     * How often the connector was asked for a client.
     */
    private int $rediscoveries = 0;

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, mixed}>
     */
    public static function commands(): iterable
    {
        yield 'EVAL' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->eval('return 1', 0), true];
        yield 'a raw command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->executeRaw(['PING']), true];
        yield 'a scan page' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->zscan('z', null), [null, []]];
        yield 'GET, its value cut short' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->get('k'), true];
    }

    /**
     * The connection names its clients, and the close loses the name; the one rediscovery is the retry's all the same.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $command
     */
    #[DataProvider('commands')]
    public function test_a_retry_on_the_same_client_and_the_next_command_get_their_own_replies($command, mixed $reply): void
    {
        $client = $this->lateClient(self::NO_REPLY);
        $connection = $this->connection($client, named: true);

        $this->assertSame($reply, $command($connection));
        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame($client, $connection->client(), 'the rediscovery failed');
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The other way round, a command cut off halfway by a server that stopped reading: on the same socket, the server
     * would take the retry for the rest of the value.
     */
    public function test_a_command_sent_halfway_is_retried_on_a_new_socket(): void
    {
        $client = new LosingClient(
            new ErrorException('Redis::set(): Send of 30920632 bytes failed with errno=11 Resource temporarily unavailable'),
            errorReply: true,
        );
        $connection = $this->connection($client, named: true);

        $this->assertTrue($connection->set('big', 'v'));
        $this->assertSame($client, $connection->client(), 'the rediscovery failed');
        $this->assertSame(['set', 'close', 'set'], array_values(array_intersect($client->calls, ['set', 'close'])));
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The next operation finds no sentinel answering, and goes on with the old client.
     */
    public function test_after_giving_up_the_next_command_gets_its_own_reply(): void
    {
        $client = $this->lateClient(self::NO_REPLY);
        $connection = $this->connection($client, attempts: 0);

        $this->assertInstanceOf(SentinelFailoverException::class, $this->thrownBy(fn () => $connection->eval('return 1', 0)));
        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame($client, $connection->client());
    }

    /**
     * @return iterable<string, array{bool, int}>
     */
    public static function names(): iterable
    {
        // whether the connection names its clients, the rediscoveries the next command makes: a reconnect loses the name
        yield 'named' => [true, 1];
        yield 'unnamed' => [false, 0];
    }

    #[DataProvider('names')]
    public function test_a_cut_reply_that_is_not_retried_is_raised_as_it_came_and_the_next_command_gets_its_own(bool $named, int $rediscoveries): void
    {
        $client = $this->lateClient(self::CUT_ARRAY);
        $connection = $this->connection($client, named: $named);

        $this->assertSame(self::CUT_ARRAY, $this->thrownBy(fn () => $connection->eval('return {1, 2}', 0))?->getMessage());
        $this->assertSame(0, $this->rediscoveries);

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame($rediscoveries, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * Laravel dispatches the event before the failure reaches the retry loop.
     */
    public function test_a_command_a_listener_to_the_failure_runs_gets_its_own_reply(): void
    {
        $connection = $this->connection($this->lateClient(self::NO_REPLY));
        $connection->setEventDispatcher($events = new Dispatcher);
        $replies = [];
        $events->listen(CommandFailed::class, static function () use ($connection, &$replies): void {
            $replies[] = $connection->incr('failures');
        });

        $this->assertTrue($connection->eval('return 1', 0));
        $this->assertSame([true], $replies);
    }

    /**
     * Closing the socket ends the WATCH: an UNWATCH would read the late reply.
     */
    public function test_a_client_watching_by_hand_is_closed_and_sent_nothing_more(): void
    {
        $client = $this->lateClient(self::NO_REPLY, 'eval');
        $replacement = new LosingClient(null);
        $connection = $this->connection($client, $replacement);
        $connection->watch('k');

        $this->assertSame(self::NO_REPLY, $this->thrownBy(fn () => $connection->eval('return 1', 0))?->getMessage());
        $this->assertSame(['watch', 'eval'], $client->sent());
        $this->assertFalse($client->connected);

        $this->assertTrue($connection->set('next', '1'));
        $this->assertSame(['set'], $replacement->sent());
    }

    /**
     * An error reply is a whole reply, with nothing left to read.
     */
    public function test_a_client_that_answered_with_an_error_is_not_closed(): void
    {
        $client = new LosingClient(new RedisException("READONLY You can't write against a read only replica."), errorReply: true);
        $connection = $this->connection($client);

        $this->assertTrue($connection->eval('return 1', 0), 'retried');
        $this->assertNotContains('close', $client->calls);
    }

    /**
     * A client that gives up on the reply to its first network call, or to the first call to the given method.
     */
    private function lateClient(string $message, ?string $failAt = null): LosingClient
    {
        return new LosingClient(new RedisException($message), $failAt, late: true);
    }

    /**
     * A connection on the given client, whose rediscoveries hand out the replacement; without one, no sentinel answers.
     */
    private function connection(LosingClient $client, ?LosingClient $replacement = null, int $attempts = 3, bool $named = false): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = false) use ($replacement): LosingClient {
                $this->rediscoveries++;

                return $replacement ?? throw new SentinelDiscoveryException('No sentinel answered');
            },
            [],
            new SentinelRetryPolicy($this->logger, $attempts, 0, 0, clock: new FakeClock),
            $this->logger,
            $named,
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
