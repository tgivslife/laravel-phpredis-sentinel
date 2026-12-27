<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use ErrorException;
use Redis;
use Symfony\Component\Process\Process;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A connection reset in the middle of a write, on Linux: the master's `proto-max-bulk-len`, lowered to 1 MB, makes it
 * reject an 8 MB SET and close the connection while phpredis is still sending. phpredis then raises no exception: it
 * returns `false`, and PHP reports "Send of N bytes failed with errno=104 Connection reset by peer", as a notice until
 * PHP 8.5 and as a warning from 8.6 on.
 *
 * Only an error handler that turns either into an exception, as Laravel's does, lets the package see the failure.
 */
final class MidWriteResetTest extends IntegrationTestCase
{
    /**
     * Large enough that the reset comes mid-send. Measured over 30 runs each: at most about a sixth of an 8 MB SET got
     * through first, but all but 34 KB of a 2 MB one, which would then fail on the read instead.
     */
    private const int VALUE_BYTES = 8 * 1024 * 1024;

    public function test_under_laravels_error_handler_a_write_reset_mid_send_is_retried_and_lands(): void
    {
        $this->withTheBulkLimitLowered(function (): void {
            $connection = $this->sentinelConnection();

            // Lifts the limit once the master has rejected the first attempt, within the retry delay (500 ms).
            // Started after the connection opens, so opening adds nothing to the error count it waits on.
            $lifter = $this->liftTheLimitOnceAWriteIsRejected();

            $this->assertTrue($connection->set('big', str_repeat('x', self::VALUE_BYTES)));

            $this->assertBackgroundSucceeded($lifter);
            $this->assertSame(self::VALUE_BYTES, Servers::node(Servers::MASTER)->strlen('big'));
            $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
            $this->assertStringContainsString('errno=104 Connection reset by peer', $this->logger->warnings()[0]);
            $this->assertStringContainsString(', set did not run, ', $this->logger->warnings()[0]);
        });
    }

    /**
     * The server runs what it has got of a pipeline, so a command before the one that was cut off runs again with the
     * retry, if `command_retries` allows one. The warning says so.
     */
    public function test_a_pipeline_reset_mid_send_has_run_in_part_and_is_sent_again_whole(): void
    {
        $this->withTheBulkLimitLowered(function (): void {
            $connection = $this->sentinelConnection(['command_retries' => 1]);
            $lifter = $this->liftTheLimitOnceAWriteIsRejected();

            $replies = $connection->pipeline(static function (Redis $pipeline): void {
                $pipeline->incr('runs');
                $pipeline->set('big', str_repeat('x', self::VALUE_BYTES));
            });

            $this->assertSame([2, true], $replies, 'the first command ran twice');
            $this->assertBackgroundSucceeded($lifter);
            $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
            $this->assertStringContainsString('errno=104 Connection reset by peer', $this->logger->warnings()[0]);
            $this->assertStringContainsString(', pipeline may have run, ', $this->logger->warnings()[0]);
        });
    }

    /**
     * phpredis still holds the transaction open then, on a socket that is gone, and its destructor would send a DISCARD
     * there: an error out of nowhere once the replay drops the client.
     */
    public function test_a_transaction_reset_mid_send_is_replayed_and_leaves_no_error_behind(): void
    {
        $this->withTheBulkLimitLowered(function (): void {
            $connection = $this->sentinelConnection();
            $lifter = $this->liftTheLimitOnceAWriteIsRejected();
            $runs = 0;

            $replies = $connection->transaction(static function (Redis $transaction) use (&$runs): void {
                $runs++;
                $transaction->incr('runs');
                $transaction->set('big', str_repeat('x', self::VALUE_BYTES));
            });

            $this->assertSame([1, true], $replies, 'nothing of the first attempt ran');
            $this->assertSame(2, $runs);
            $this->assertBackgroundSucceeded($lifter);
            $this->assertSame(self::VALUE_BYTES, Servers::node(Servers::MASTER)->strlen('big'));
            $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
            $this->assertStringContainsString('errno=104 Connection reset by peer', $this->logger->warnings()[0]);
            $this->assertStringContainsString(', transaction did not run, ', $this->logger->warnings()[0]);
        });
    }

    /**
     * Opened by hand it is raised, not replayed, and the client dropped by the next operation, which would get the
     * destructor's error.
     */
    public function test_a_transaction_opened_by_hand_and_reset_mid_send_leaves_no_error_to_the_next_operation(): void
    {
        $this->withTheBulkLimitLowered(function (): void {
            $connection = $this->sentinelConnection();
            $connection->multi();

            try {
                $connection->set('big', str_repeat('x', self::VALUE_BYTES));
                $this->fail('Expected the write to be reset.');
            } catch (ErrorException $exception) {
                $this->assertStringContainsString('errno=104 Connection reset by peer', $exception->getMessage());
            }

            // It holds the client, in its trace.
            unset($exception);

            $this->assertTrue($connection->set('after', '1'));
            $this->assertSame('1', $connection->get('after'));
            $this->assertSame([], $this->logger->warnings());
        });
    }

    /**
     * The limit the package cannot cover: under an error handler that only records the report, the write returns
     * `false`, nothing is retried, and the value is lost without an exception.
     */
    public function test_without_laravels_error_handler_the_write_is_lost_without_an_exception(): void
    {
        $this->withTheBulkLimitLowered(function (): void {
            $connection = $this->sentinelConnection();
            $reports = [];

            set_error_handler(function (int $level, string $message) use (&$reports): bool {
                $reports[] = [$level, $message];

                return true;
            });

            try {
                $written = $connection->set('big', str_repeat('x', self::VALUE_BYTES));
            } finally {
                restore_error_handler();
            }

            $this->assertFalse($written);
            $this->assertCount(1, $reports);
            $this->assertSame(PHP_VERSION_ID >= 80600 ? E_WARNING : E_NOTICE, $reports[0][0]);
            $this->assertStringContainsString('errno=104 Connection reset by peer', $reports[0][1]);
            $this->assertSame([], $this->logger->warnings(), 'nothing retried');
            $this->assertSame(0, Servers::node(Servers::MASTER)->exists('big'), 'the write is lost');
        });
    }

    /**
     * Run the test with the master's bulk limit at 1 MB, and put back the value it had afterwards.
     */
    private function withTheBulkLimitLowered(Closure $test): void
    {
        $master = Servers::node(Servers::MASTER);
        $limit = $master->config('GET', 'proto-max-bulk-len');
        $this->assertIsArray($limit);
        $this->assertTrue($master->config('SET', 'proto-max-bulk-len', '1mb'));

        try {
            $test();
        } finally {
            Servers::node(Servers::MASTER)->config('SET', 'proto-max-bulk-len', (string) $limit['proto-max-bulk-len']);
        }
    }

    /**
     * A process that waits until the master has rejected a write, then lifts the limit.
     *
     * The rejection shows as the master's error replies going up. They count for the server's lifetime, over tests,
     * so the baseline is read here, before the write: the child could start after it and miss the rejection.
     */
    private function liftTheLimitOnceAWriteIsRejected(): Process
    {
        $stats = Servers::node(Servers::MASTER)->info('stats');
        $this->assertIsArray($stats);

        return $this->inBackground(sprintf(<<<'PHP'
            $rejected = fn (): bool => $redis->info('stats')['total_error_replies'] > %d;
            $until = microtime(true) + 10;
            while (! $rejected() && microtime(true) < $until) {
                usleep(10_000);
            }
            $redis->config('SET', 'proto-max-bulk-len', '512mb');
            if (! $rejected()) {
                fwrite(STDERR, 'no write was rejected within 10 s');
                exit(1);
            }
            PHP, (int) $stats['total_error_replies']));
    }
}
