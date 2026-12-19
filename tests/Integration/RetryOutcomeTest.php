<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use Redis;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Each retry's warning says whether the attempt that failed may have run, held here against what the master ran: every
 * attempt that reaches it adds one to a counter.
 *
 * A write cut off midway is in MidWriteResetTest, HungMasterWriteTest and TlsTest, and a refusal in
 * ControlledFailoverTest.
 */
final class RetryOutcomeTest extends IntegrationTestCase
{
    /**
     * Counts itself, and the first time keeps the master busy for longer than the read timeout, so its reply is lost.
     * By os.clock(), as Redis's TIME stands still while a script runs.
     */
    private const string SLOW_THE_FIRST_TIME = <<<'LUA'
        if redis.call('incr', KEYS[1]) == 1 then
            local start = os.clock()
            while os.clock() - start < 0.8 do end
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
    public function test_an_operation_whose_reply_is_lost_may_have_run_and_runs_again(Closure $operation, string $name): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.4]);

        $operation($connection, self::SLOW_THE_FIRST_TIME);

        $this->assertSame('2', Servers::node(Servers::MASTER)->get('runs'), 'ran twice');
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

    private function assertOneWarningSays(string $outcome): void
    {
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
        $this->assertStringContainsString("ms elapsed), {$outcome}, rediscovering master: ", $this->logger->warnings()[0]);
    }
}
