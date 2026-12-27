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

    /**
     * PHP's notice for a send the server stopped reading halfway.
     */
    private const string CUT_OFF_SEND = 'Redis::set(): Send of 30920632 bytes failed with errno=11 Resource temporarily unavailable';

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
     * @return iterable<string, array{bool}>
     */
    public static function cutOffSends(): iterable
    {
        // whether PHP reports it, which over TLS it does not: phpredis then answers false
        yield 'plain' => [true];
        yield 'over TLS' => [false];
    }

    /**
     * The other way round, a command cut off halfway by a server that stopped reading: on the same socket, the server
     * would take the retry for the rest of the value.
     */
    #[DataProvider('cutOffSends')]
    public function test_a_command_sent_halfway_is_retried_on_a_new_socket(bool $reported): void
    {
        $client = $this->cutOffClient(reported: $reported);
        $connection = $this->connection($client, named: true);

        $this->assertTrue($connection->set('big', 'v'));
        $this->assertSame($client, $connection->client(), 'the rediscovery failed');
        $this->assertSame(['set', 'close', 'set'], array_values(array_intersect($client->calls, ['set', 'close'])));
        $this->assertSame(1, $this->rediscoveries);
        $this->assertCount(1, $this->logger->warnings());
    }

    public function test_a_pipeline_sent_halfway_over_tls_is_retried_on_a_new_socket(): void
    {
        $client = $this->cutOffClient('exec');
        $connection = $this->connection($client);

        $this->assertSame([true], $connection->pipeline(static fn ($pipeline) => $pipeline->set('big', 'v')));
        $this->assertSame(['exec', 'close', 'exec'], array_values(array_intersect($client->calls, ['exec', 'close'])));
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * The callback's commands go to phpredis directly, so the first sign is the next send, which OpenSSL refuses.
     */
    public function test_a_transaction_with_a_command_sent_halfway_over_tls_is_replayed_on_a_new_socket(): void
    {
        $client = $this->cutOffClient('set');
        $connection = $this->connection($client);

        $this->assertSame([true], $connection->transaction(static fn ($transaction) => $transaction->set('big', 'v')));
        $this->assertSame(['set', 'close', 'set'], array_values(array_intersect($client->calls, ['set', 'close'])));
        $this->assertCount(1, $this->logger->warnings());
    }

    public function test_a_command_sent_halfway_over_tls_in_a_transaction_opened_by_hand_is_raised_with_nothing_sent_after_it(): void
    {
        $client = $this->cutOffClient('set');
        $connection = $this->connection($client);
        $connection->multi();

        $exception = $this->thrownBy(fn () => $connection->set('big', 'v'));

        $this->assertInstanceOf(RedisException::class, $exception);
        $this->assertStringStartsWith('Redis::set(): connection lost', $exception->getMessage());
        $this->assertSame(['multi', 'set'], $client->sent());
        $this->assertFalse($client->connected);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{float, float, list<string>}>
     */
    public static function repliesOfFalse(): iterable
    {
        // how long the reply takes, the read timeout, and what is sent
        yield 'in time' => [0.0, 2.0, ['set']];
        yield 'slower than the read timeout, after a slow send or a reconnect' => [0.02, 0.01, ['set', 'ping']];
        yield 'with no limit to the read' => [0.0, -1.0, ['set']];
    }

    /**
     * @param  list<string>  $sent
     */
    #[DataProvider('repliesOfFalse')]
    public function test_a_reply_of_false_is_handed_back_and_the_command_not_run_again(float $takes, float $readTimeout, array $sent): void
    {
        $client = new LosingClient(new RedisException('ERR refused'), errorReply: true, thrown: false, takes: $takes, readTimeout: $readTimeout);

        $this->assertFalse($this->connection($client)->set('k', 'v', 'EX', 60, 'NX'));
        $this->assertSame($sent, $client->sent());
        $this->assertNotContains('close', $client->calls);
        $this->assertSame([], $this->logger->warnings());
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
     * @return iterable<string, array{bool, bool, int}>
     */
    public static function names(): iterable
    {
        // whether the connection names its clients, whether phpredis closes the socket itself, as 6.4 does, and the
        // rediscoveries the next command makes: a reconnect loses the name
        yield 'named' => [true, false, 1];
        yield 'unnamed' => [false, false, 0];
        yield 'named, closed by phpredis' => [true, true, 1];
        yield 'unnamed, closed by phpredis' => [false, true, 0];
    }

    #[DataProvider('names')]
    public function test_a_cut_reply_that_is_not_retried_is_raised_as_it_came_and_the_next_command_gets_its_own(bool $named, bool $closed, int $rediscoveries): void
    {
        $client = $closed ? new LosingClient(new RedisException(self::CUT_ARRAY)) : $this->lateClient(self::CUT_ARRAY);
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
     * A client whose first network call, or first call to the given method, is cut off midway after the read timeout.
     */
    private function cutOffClient(?string $failAt = null, bool $reported = false): LosingClient
    {
        return new LosingClient(
            new ErrorException(self::CUT_OFF_SEND),
            $failAt,
            errorReply: true,
            thrown: $reported,
            replies: [true],
            takes: 0.02,
            readTimeout: 0.01,
        );
    }

    /**
     * A connection on the given client, whose rediscoveries hand out the replacement; without one, no sentinel answers.
     * It may send again what may have run, as a command whose reply comes late may have.
     */
    private function connection(LosingClient $client, ?LosingClient $replacement = null, int $attempts = 3, bool $named = false): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = false) use ($replacement): LosingClient {
                $this->rediscoveries++;

                return $replacement ?? throw new SentinelDiscoveryException('No sentinel answered');
            },
            ['command_retries' => $attempts],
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
