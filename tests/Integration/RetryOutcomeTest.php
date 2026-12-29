<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use Illuminate\Queue\RedisQueue;
use PHPUnit\Framework\Attributes\DataProvider;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Whether an attempt that failed may have run, held here against what the master ran: every attempt that reaches it
 * adds one to a counter. A write that may have run is raised, unless `command_retries` says to send it again, and each
 * retry's warning says which it was.
 *
 * A write cut off midway is in MidWriteResetTest, HungMasterWriteTest and TlsTest, and a refusal in
 * ControlledFailoverTest.
 */
final class RetryOutcomeTest extends IntegrationTestCase
{
    /**
     * Counts itself, and the first time keeps the master busy for longer than the read timeout, so its reply is lost.
     */
    private const string SLOW_THE_FIRST_TIME = Servers::BUSY.<<<'LUA'
        if redis.call('incr', KEYS[1]) == 1 then
            busy(0.8)
        end
        return 'done'
        LUA;

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, string): mixed, string}>
     */
    public static function operationsWithALostReply(): iterable
    {
        // the operation, what it is called in the warning
        yield 'a command' => [static fn (PhpRedisSentinelConnection $c, string $script): mixed => $c->eval($script, 1, 'runs'), 'eval'];
        yield 'a pipeline' => [
            static fn (PhpRedisSentinelConnection $c, string $script): mixed => $c->pipeline(static fn (Redis $p) => $p->eval($script, ['runs'], 1)),
            'pipeline',
        ];
        yield 'a transaction, whose EXEC runs it' => [
            static fn (PhpRedisSentinelConnection $c, string $script): mixed => $c->transaction(static fn (Redis $t) => $t->eval($script, ['runs'], 1)),
            'transaction',
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, string): mixed  $operation
     */
    #[DataProvider('operationsWithALostReply')]
    public function test_an_operation_whose_reply_is_lost_may_have_run_and_is_raised(Closure $operation, string $name): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.4]);

        try {
            $operation($connection, self::SLOW_THE_FIRST_TIME);
            $this->fail('Expected the operation to be raised.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString("{$name} may have run, so it was not sent again: ", $exception->getMessage());
            $this->assertTrue($exception->mayHaveRun);
        }

        $this->waitForTheMasterToAnswer();
        $this->assertSame('1', $connection->get('runs'), 'ran once');
        $this->assertSame([], $this->logger->warnings(), 'nothing was retried, the read after it included');
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, string): mixed  $operation
     */
    #[DataProvider('operationsWithALostReply')]
    public function test_with_command_retries_an_operation_whose_reply_is_lost_runs_again(Closure $operation, string $name): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.4, 'command_retries' => 1]);

        $operation($connection, self::SLOW_THE_FIRST_TIME);

        $this->assertSame('2', Servers::node(Servers::MASTER)->get('runs'), 'ran twice');
        $this->assertOneWarningSays("{$name} may have run");
    }

    /**
     * The master has answered, so the script has run, whatever its error says.
     */
    public function test_an_error_a_script_words_like_a_lost_connection_is_raised_and_the_script_runs_once(): void
    {
        $connection = $this->sentinelConnection(['command_retries' => 1]);

        try {
            $connection->eval("redis.call('incr', KEYS[1]) return redis.error_reply('UPSTREAM socket closed')", 1, 'runs');
            $this->fail("Expected the script's error to be raised.");
        } catch (RedisException $exception) {
            $this->assertSame('UPSTREAM socket closed', $exception->getMessage());
        }

        $this->assertSame('1', $connection->get('runs'), 'ran once');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * A job pushed while the master is too busy to answer: it is queued once the master gets to it, and once only.
     */
    public function test_a_job_pushed_to_a_master_too_busy_to_answer_is_raised_and_queued_once(): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.4]);
        $queue = new RedisQueue($this->application()->make('redis'));
        $queue->setContainer($this->application());
        $this->assertTrue($connection->ping());

        // The first push of a process loads Laravel's classes for it, which can take until the master answers again.
        $queue->push('Handler@handle');
        $this->assertSame(1, $queue->size());

        $this->keepTheMasterBusy();

        try {
            $queue->push('Handler@handle');
            $this->fail('Expected the push to be raised.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('eval may have run, so it was not sent again: ', $exception->getMessage());
        }

        $this->waitForTheMasterToAnswer();
        Servers::waitUntil(static fn (): bool => $queue->size() > 1, 2, 'the master to get to the push');
        $this->assertSame(2, $queue->size(), 'the one before, and this one once');
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, mixed, string}>
     */
    public static function operationsThatDoNoHarmTwice(): iterable
    {
        // the operation, its reply, what it is called in the warning
        yield 'a read' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->zrevrangebyscore('scores', '+inf', '-inf'), ['member'], 'zrevrangebyscore'];
        yield 'a page of a scan' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->zscan('scores', null), [0, ['member' => 1.0]], 'zscan'];
        yield 'a pop that blocks' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->blpop('jobs', 1), ['jobs', 'job'], 'blpop'];
        yield 'a pipeline that can run twice' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->idempotentPipeline(static function (Redis $pipeline): void {
                $pipeline->setex('k', 10, 'v');
                $pipeline->get('k');
            }, atomic: true),
            [true, 'v'],
            'pipeline',
        ];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('operationsThatDoNoHarmTwice')]
    public function test_an_operation_that_does_no_harm_twice_is_sent_again_whatever_became_of_it(Closure $operation, mixed $reply, string $name): void
    {
        // Long enough for a pop to fail too, whose read timeout comes on top of its own.
        $connection = $this->sentinelConnection(['read_timeout' => 0.4, 'retry_delay' => 1000]);
        $connection->zadd('scores', 1, 'member');

        $this->keepTheMasterBusy(seconds: 2.0);
        $sent = hrtime(true);
        $pusher = $this->inBackground("\$redis->rpush('jobs', 'job', 'job');");

        $this->assertEquals($reply, $operation($connection));
        $this->assertGreaterThan(1.0, (hrtime(true) - $sent) / 1e9);
        $this->assertBackgroundSucceeded($pusher);
        $this->assertOneWarningSays("{$name} may have run");
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, Closure): mixed, string}>
     */
    public static function operationsOnAClosedSocket(): iterable
    {
        // the operation, given what closes its socket; what it is called in the warning
        yield 'a command' => [static function (PhpRedisSentinelConnection $c, Closure $close): mixed {
            $close();

            return $c->incr('runs');
        }, 'incr'];
        yield 'a pipeline' => [static function (PhpRedisSentinelConnection $c, Closure $close): mixed {
            $close();

            return $c->pipeline(static fn (Redis $p) => $p->incr('runs'));
        }, 'pipeline'];
        yield 'a transaction, before it opens' => [static function (PhpRedisSentinelConnection $c, Closure $close): mixed {
            $close();

            return $c->transaction(static fn (Redis $t) => $t->incr('runs'));
        }, 'transaction'];
        yield 'a transaction, before its EXEC' => [static fn (PhpRedisSentinelConnection $c, Closure $close): mixed => $c->transaction(
            static function (Redis $t) use ($close): void {
                $t->incr('runs');
                $close();
            },
        ), 'transaction'];
    }

    /**
     * @param  Closure(PhpRedisSentinelConnection, Closure): mixed  $operation
     */
    #[DataProvider('operationsOnAClosedSocket')]
    public function test_an_operation_on_a_socket_that_was_closed_did_not_run_and_runs_once(Closure $operation, string $name): void
    {
        $connection = $this->sentinelConnection();
        $id = $connection->client()->client('id');
        $closed = false;

        $operation($connection, function () use ($id, &$closed): void {
            if (! $closed) {
                $closed = Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'KILL', 'ID', (string) $id) === 1;
                $this->assertTrue($closed);
            }
        });

        $this->assertSame('1', Servers::node(Servers::MASTER)->get('runs'), 'ran once');
        $this->assertOneWarningSays("{$name} did not run");
    }

    /**
     * Keep the master from answering anyone, as a slow script or KEYS on a large database does.
     */
    private function keepTheMasterBusy(float $seconds = 0.9): void
    {
        $other = Servers::node(Servers::MASTER);
        $other->setOption(Redis::OPT_READ_TIMEOUT, 0.1);

        try {
            $other->eval(Servers::BUSY.'busy(tonumber(ARGV[1]))', [(string) $seconds], 0);
        } catch (RedisException) {
            return;
        }

        $this->fail('Expected the script to outlast the read timeout.');
    }

    private function waitForTheMasterToAnswer(): void
    {
        Servers::waitUntil(static function (): bool {
            try {
                return Servers::node(Servers::MASTER)->ping() === true;
            } catch (RedisException) {
                return false;
            }
        }, 5, 'the master to answer again');
    }

    private function assertOneWarningSays(string $outcome): void
    {
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
        $this->assertStringContainsString("ms elapsed), {$outcome}, rediscovering master: ", $this->logger->warnings()[0]);
    }
}
