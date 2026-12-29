<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Recovery;

use ErrorException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Recovery\MayHaveRunException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * The failover budget as pure logic - no sockets, no clients.
 *
 * Everything the connector and the connection agree on lives here: what counts as "the master moved", how
 * long the loop may spend deciding, and what comes out the other end when it gives up.
 */
final class SentinelRetryPolicyTest extends TestCase
{
    private FakeClock $clock;

    private RecordingLogger $logger;

    protected function setUp(): void
    {
        parent::setUp();

        $this->clock = new FakeClock;
        $this->logger = new RecordingLogger;
    }

    private function policy(int $attempts = 3, int $delayMs = 0, int $deadlineMs = 0): SentinelRetryPolicy
    {
        return new SentinelRetryPolicy($this->logger, $attempts, $delayMs, $deadlineMs, clock: $this->clock);
    }

    public function test_it_retries_a_failover_class_failure_until_the_operation_succeeds(): void
    {
        $calls = 0;
        $retries = 0;

        $result = $this->policy()->run(
            function () use (&$calls): string {
                if (++$calls < 3) {
                    throw new RedisException("READONLY You can't write against a read only replica.");
                }

                return 'PONG';
            },
            function () use (&$retries): void {
                $retries++;
            },
            'test',
        );

        $this->assertSame('PONG', $result);
        $this->assertSame(2, $retries, 'rediscovery must run once between each pair of attempts');
        $this->assertCount(2, $this->logger->warnings(), 'every retry logs a warning');
    }

    /**
     * One warning per retry: a rediscovery that failed is named at the end of the next one, after the attempt's own
     * error, and one that succeeded leaves the next without it.
     */
    public function test_a_failed_rediscovery_is_named_in_the_next_warning_and_a_successful_one_clears_it(): void
    {
        $calls = 0;
        $rediscoveries = ['Connection refused', null, 'no master yet'];

        $this->policy()->run(
            function () use (&$calls): string {
                if (++$calls <= 3) {
                    throw new RedisException('Redis server 10.0.0.1:6380 went away');
                }

                return 'PONG';
            },
            function () use (&$rediscoveries): ?string {
                return array_shift($rediscoveries);
            },
            'test',
        );

        $this->assertSame([
            'Redis sentinel test: retryable failure (attempt 1/3, 0ms elapsed), rediscovering master: Redis server 10.0.0.1:6380 went away',
            'Redis sentinel test: retryable failure (attempt 2/3, 0ms elapsed), rediscovering master: Redis server 10.0.0.1:6380 went away; last rediscovery failed: Connection refused',
            'Redis sentinel test: retryable failure (attempt 3/3, 0ms elapsed), rediscovering master: Redis server 10.0.0.1:6380 went away',
        ], $this->logger->warnings(), 'the third rediscovery failed too, but the attempt after it succeeded');
    }

    /**
     * The caller knows whether the attempt may have run, and is asked at every retry. Opening a connection has nothing
     * to say.
     */
    public function test_each_warning_says_what_the_caller_knows_of_the_attempt(): void
    {
        $outcomes = ['set may have run', 'set did not run'];

        $this->policy()->run(
            function () use (&$outcomes): string {
                return $outcomes === [] ? 'OK' : throw new RedisException('Connection lost');
            },
            fn (): ?string => null,
            'test',
            outcome: function () use (&$outcomes): string {
                return (string) array_shift($outcomes);
            },
        );

        $this->assertSame([
            'Redis sentinel test: retryable failure (attempt 1/3, 0ms elapsed), set may have run, rediscovering master: Connection lost',
            'Redis sentinel test: retryable failure (attempt 2/3, 0ms elapsed), set did not run, rediscovering master: Connection lost',
        ], $this->logger->warnings());
    }

    /**
     * Its message reads like a failover, with the failure's own in it, and there is budget left.
     */
    public function test_an_operation_that_may_have_run_and_must_not_be_sent_again_ends_the_loop_at_once(): void
    {
        $attempts = 0;
        $lost = new RedisException('Connection lost');

        try {
            $this->policy()->run(
                function () use (&$attempts, $lost): never {
                    $attempts++;

                    throw new MayHaveRunException('incr', $lost);
                },
                fn (): never => $this->fail('Expected no rediscovery.'),
                'test',
            );
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(
                'Redis sentinel test gave up after 0 retries and 0ms: incr may have run, so it was not sent again: Connection lost',
                $exception->getMessage(),
            );
            $this->assertTrue($exception->mayHaveRun);
            $this->assertSame($lost, $exception->getPrevious());
        }

        $this->assertSame([1, []], [$attempts, $this->logger->warnings()]);
    }

    public function test_a_give_up_names_the_last_rediscovery_failure(): void
    {
        try {
            $this->policy(attempts: 1)->run(
                fn () => throw new RedisException('Redis server 10.0.0.1:6380 went away'),
                fn (): string => 'No sentinel answered',
                'test',
            );
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(
                'Redis sentinel test gave up after 1 retry and 0ms: Redis server 10.0.0.1:6380 went away; last rediscovery failed: No sentinel answered',
                $exception->getMessage(),
            );
        }
    }

    /**
     * A blocking attempt long enough to have been working starts a new incident: its warning is an attempt 1 again,
     * without the previous incident's rediscovery failure.
     */
    public function test_a_new_blocking_incident_starts_without_the_previous_rediscovery_failure(): void
    {
        $calls = 0;

        try {
            $this->policy(attempts: 1)->forBlockingOperations()->run(
                function () use (&$calls): never {
                    if (++$calls === 2) {
                        $this->clock->advance(2000);
                    }

                    throw new RedisException('Redis server 10.0.0.1:6380 went away');
                },
                fn (): string => 'Connection refused',
                'test',
            );
            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException) {
            // The third attempt fails fast, after the second incident's one retry.
        }

        $this->assertCount(2, $this->logger->warnings());
        $this->assertStringEndsWith('(attempt 1/1, 0ms elapsed), rediscovering master: Redis server 10.0.0.1:6380 went away', $this->logger->warnings()[1]);
    }

    public function test_it_recognises_every_shape_a_failover_produces(): void
    {
        $policy = $this->policy();

        $messages = [
            'demoted master' => "READONLY You can't write against a read only replica.",
            'dead master' => 'Connection refused',
            'just-promoted replica' => 'LOADING Redis is loading the dataset in memory',
            'replica whose master link is down' => "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'",
            'torn-down socket' => 'Connection reset by peer',
            'half-closed socket' => 'Broken pipe',
            'gone' => 'Redis server went away',
            // In the framework's own list but historically absent from ours; the connection bypasses the
            // vendor's handling, so missing it here would be an outright regression rather than a gap.
            'vendor parity' => 'Error while reading line from the server',
            'matched without regard to case' => 'Connection Refused by peer',
            // phpredis's own, though each begins like an error reply.
            'reconnect that failed at its AUTH' => 'AUTH failed while reconnecting',
            'reconnect that failed at its SELECT' => 'SELECT failed while reconnecting',
            // The C library words the errors of a connect: glibc (Debian) and musl (Alpine) differ (phpredis 6.3).
            'unanswered connect on glibc' => 'Connection timed out',
            'unanswered connect on musl' => 'Operation timed out',
            'unreachable host on glibc' => 'No route to host',
            'unreachable host on musl' => 'Host is unreachable',
            'address without a route on glibc' => 'Network is unreachable',
            'address without a route on musl' => 'Network unreachable',
            'IPv6 address without IPv6, or no local port left, on glibc' => 'Cannot assign requested address',
            'IPv6 address without IPv6, or no local port left, on musl' => 'Address not available',
            // Windows words a refused and an unanswered connect its own way (phpredis 6.3, Windows 11).
            'refused connect on Windows' => 'No connection could be made because the target machine actively refused it',
            'unanswered connect on Windows' => 'A connection attempt failed because the connected party did not properly '
                .'respond after a period of time, or established connection failed because connected host has failed to respond',
        ];

        foreach ($messages as $label => $message) {
            $this->assertTrue($policy->isRetryable(new RedisException($message)), $label);
        }
    }

    public function test_a_send_failure_raised_as_a_php_notice_is_retryable(): void
    {
        // phpredis 6.3 on Linux, a reset mid-write, and a server that hangs and stops reading: a notice that Laravel's
        // error handler turns into ErrorException.
        $policy = $this->policy();

        $this->assertTrue($policy->isRetryable(
            new ErrorException('Redis::set(): Send of 52223225 bytes failed with errno=104 Connection reset by peer'),
        ));
        $this->assertTrue($policy->isRetryable(
            new ErrorException('Redis::set(): Send of 30920632 bytes failed with errno=11 Resource temporarily unavailable'),
        ));
        // Over TLS PHP does not report the second one; the next send fails instead.
        $this->assertTrue($policy->isRetryable(
            new ErrorException("Redis::exec(): SSL operation failed with code 1. OpenSSL Error messages:\nerror:0A00010F:SSL routines::bad length"),
        ));
        $this->assertFalse($policy->isRetryable(new RedisException('ERR Protocol error: invalid bulk length')));
        $this->assertFalse($policy->isRetryable(new ErrorException('Undefined array key "host"')));
    }

    public function test_a_tls_handshake_that_times_out_is_retryable_and_one_the_server_closes_is_not(): void
    {
        // PHP's own warnings while phpredis connects, which Laravel's error handler turns into ErrorException.
        $policy = $this->policy();

        $this->assertTrue($policy->isRetryable(new ErrorException('Redis::connect(): SSL: Handshake timed out')));
        // Names no cause: a server that refuses the TLS setup reads the same, and a retry would not change that.
        $this->assertFalse($policy->isRetryable(new ErrorException('Redis::connect(): Failed to enable crypto')));
    }

    public function test_application_errors_are_not_retryable(): void
    {
        $policy = $this->policy();

        foreach ([
            'WRONGTYPE Operation against a key holding the wrong kind of value',
            'OOM command not allowed when used memory > maxmemory.',
            'NOAUTH Authentication required.',
        ] as $message) {
            $this->assertFalse($policy->isRetryable(new RedisException($message)), $message);
        }
    }

    public function test_an_error_reply_that_only_contains_a_transport_word_is_not_retryable(): void
    {
        $policy = $this->policy();

        foreach ([
            'NOPERM User readonly has no permissions to run the \'set\' command',
            // A script's own.
            'UPSTREAM socket failed',
            'QUOTA_2 the account is readonly',
            // An administrator's, not that of a demoted master.
            'UNBLOCKED client unblocked via CLIENT UNBLOCK',
        ] as $message) {
            $this->assertFalse($policy->isRetryable(new RedisException($message)), $message);
        }
    }

    public function test_noreplicas_is_deliberately_not_retryable(): void
    {
        // No good replica lasts a whole resync, longer than any budget: retrying would only delay the failure.
        $this->assertFalse(
            $this->policy()->isRetryable(new RedisException('NOREPLICAS Not enough good replicas to write.')),
        );
    }

    public function test_a_discovery_failure_is_retryable_only_while_sentinels_are_answering(): void
    {
        $policy = $this->policy();

        $this->assertTrue(
            $policy->isRetryable(new SentinelDiscoveryException('no master yet', anySentinelAnswered: true)),
            'sentinels answering but naming no master is an election in flight',
        );

        $this->assertFalse(
            $policy->isRetryable(new SentinelDiscoveryException('fleet unreachable', anySentinelAnswered: false)),
            'an unreachable fleet does not become reachable by waiting',
        );
    }

    public function test_a_spent_budget_is_never_retried_again(): void
    {
        // Guards against two policies nesting: the give-up message quotes the original, retryable, error.
        $this->assertFalse($this->policy()->isRetryable(
            new SentinelFailoverException('gave up after 3 retries: Connection refused'),
        ));
    }

    public function test_the_deadline_ends_the_loop_even_with_attempts_to_spare(): void
    {
        $calls = 0;

        try {
            $this->policy(50, 0, 150)->run(
                function () use (&$calls): void {
                    $calls++;
                    $this->clock->advance(80);

                    throw new RedisException('Connection refused');
                },
                static fn () => null,
                'test',
            );

            $this->fail('Expected the deadline to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(2, $calls, 'the second attempt ends at 160ms, past the 150ms deadline');
            $this->assertStringContainsString('gave up', $exception->getMessage());
        }
    }

    /**
     * The deadline decides whether work may start, never whether finished work counts: a result that arrives after
     * it, on the first attempt or on a retry, is returned, since its effect on the server has happened anyway.
     */
    public function test_a_result_that_arrives_after_the_deadline_is_returned(): void
    {
        $this->assertSame('OK', $this->policy(3, 0, 100)->run(
            function (): string {
                $this->clock->advance(150);

                return 'OK';
            },
            static fn () => null,
            'test',
        ));

        $calls = 0;

        $this->assertSame('OK', $this->policy(3, 0, 100)->run(
            function () use (&$calls): string {
                if (++$calls === 1) {
                    throw new RedisException('Connection refused');
                }

                $this->clock->advance(150);

                return 'OK';
            },
            static fn () => null,
            'test',
        ));
        $this->assertSame(2, $calls);
    }

    public function test_the_retry_delay_is_waited_on_the_clock(): void
    {
        $startedAt = $this->clock->now();
        $calls = 0;

        $this->policy(3, 100, 0)->run(
            function () use (&$calls): string {
                if (++$calls < 3) {
                    throw new RedisException('Connection refused');
                }

                return 'PONG';
            },
            static fn () => null,
            'test',
        );

        $this->assertSame($startedAt + 200_000_000, $this->clock->now(), 'two retries, one delay before each');
    }

    /**
     * The delay is checked against the deadline before sleeping, but a sleep only promises a minimum: one that ends
     * past the deadline starts neither the rediscovery nor another attempt.
     */
    public function test_a_retry_sleep_that_overshoots_the_deadline_starts_no_rediscovery(): void
    {
        $clock = new FakeClock(sleepOvershootMs: 60);
        $operations = 0;
        $rediscoveries = 0;

        try {
            (new SentinelRetryPolicy($this->logger, 3, 50, 100, clock: $clock))->run(
                function () use (&$operations): void {
                    $operations++;

                    throw new RedisException('Connection refused');
                },
                function () use (&$rediscoveries): void {
                    $rediscoveries++;
                },
                'test',
            );

            $this->fail('Expected the overshooting sleep to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(0, $rediscoveries, 'no rediscovery may start once the sleep has spent the budget');
            $this->assertSame(1, $operations, 'no attempt may start either');
            $this->assertStringContainsString('gave up after 1 retry and 110ms', $exception->getMessage());
        }
    }

    /**
     * A sleep that ends past the deadline starts no rediscovery, so the last one's failure still stands, and says more
     * than the operation's own: here that no sentinel answered.
     */
    public function test_a_give_up_after_a_sleep_that_overshoots_names_the_rediscovery_before_it(): void
    {
        $clock = new FakeClock(sleepOvershootMs: 30);
        $rediscoveries = 0;

        try {
            // Each delay takes 80 ms: the first ends inside the deadline, the second past it.
            (new SentinelRetryPolicy($this->logger, 3, 50, 150, clock: $clock))->run(
                fn () => throw new RedisException('Connection refused'),
                function () use (&$rediscoveries): string {
                    $rediscoveries++;

                    return 'No sentinel answered';
                },
                'test',
            );

            $this->fail('Expected the overshooting sleep to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(1, $rediscoveries);
            $this->assertSame(
                'Redis sentinel test gave up after 2 retries and 160ms: Connection refused; last rediscovery failed: No sentinel answered',
                $exception->getMessage(),
            );
        }
    }

    /**
     * An overshoot that still ends inside the deadline takes nothing away: the rediscovery and the attempt get what
     * is left, even when that is less than another delay.
     */
    public function test_a_retry_sleep_that_overshoots_within_the_deadline_still_rediscovers(): void
    {
        $clock = new FakeClock(sleepOvershootMs: 20);
        $operations = 0;
        $rediscoveries = 0;

        $result = (new SentinelRetryPolicy($this->logger, 3, 50, 100, clock: $clock))->run(
            function () use (&$operations): string {
                if (++$operations === 1) {
                    throw new RedisException('Connection refused');
                }

                return 'ok';
            },
            function () use (&$rediscoveries): void {
                $rediscoveries++;
            },
            'test',
        );

        // 70 ms in, 30 ms left: less than the 50 ms delay, but enough for the attempt the delay was waited for.
        $this->assertSame('ok', $result);
        $this->assertSame(1, $rediscoveries);
        $this->assertSame(2, $operations);
    }

    /**
     * A blocking command's wait is not recovery: a failover 4.5 s into a healthy 5 s wait still gets its retries,
     * where counting the wait would leave the 5 s budget spent before recovery began.
     */
    public function test_a_failure_during_an_expected_wait_does_not_spend_the_recovery_budget(): void
    {
        $operations = 0;
        $rediscoveries = 0;

        $result = $this->policy(3, 500, 5000)->run(
            function () use (&$operations): string {
                if (++$operations === 1) {
                    $this->clock->advance(4500);

                    throw new RedisException('read error on connection to 10.0.0.9:6380');
                }

                return 'popped';
            },
            function () use (&$rediscoveries): void {
                $rediscoveries++;
            },
            'test',
            expectedWaitMs: 5000,
        );

        $this->assertSame('popped', $result);
        $this->assertSame(1, $rediscoveries);
    }

    /**
     * Each attempt's deadline is extended by its expected wait; the rediscovery and the attempts after it keep only
     * what the attempt actually took, here nothing, since the clock did not move.
     */
    public function test_each_attempt_gets_the_deadline_extended_by_its_expected_wait(): void
    {
        $remaining = [];
        $calls = 0;

        $this->policy(3, 0, 5000)->run(
            function (?RecoveryDeadline $deadline) use (&$remaining, &$calls): string {
                $remaining[] = $deadline?->remainingMs();

                if (++$calls === 1) {
                    throw new RedisException('Connection lost');
                }

                return 'popped';
            },
            function (?RecoveryDeadline $deadline) use (&$remaining): void {
                $remaining[] = $deadline?->remainingMs();
            },
            'test',
            expectedWaitMs: 2000,
        );

        $this->assertSame([7000, 5000, 7000], $remaining, 'attempt, rediscovery, next attempt');
    }

    /**
     * Credit is for time actually spent waiting. An outage where every attempt fails on a 2 s connect and every
     * rediscovery takes 2 s never waits, so a blocking command gives up as soon as the budget allows, not one
     * expected wait later per attempt.
     */
    public function test_an_attempt_that_fails_without_waiting_gets_no_more_credit_than_it_spent(): void
    {
        $operations = 0;

        try {
            $this->policy(3, 500, 5000)->run(
                function () use (&$operations): void {
                    $operations++;
                    $this->clock->advance(2000);

                    throw new RedisException('Connection refused');
                },
                fn () => $this->clock->advance(2000),
                'test',
                expectedWaitMs: 5000,
            );

            $this->fail('Expected the outage to spend the budget.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(2, $operations);
            $this->assertStringContainsString('gave up after 2 retries and 9000ms', $exception->getMessage());
        }
    }

    /**
     * Rediscovery runs on its own clocks, and the deadline used to be checked only before it: a rediscovery that
     * outlived the budget was followed by another attempt anyway.
     * It now ends the loop, with the attempt it was preparing never started.
     */
    public function test_a_rediscovery_that_outlives_the_deadline_ends_the_loop_without_another_attempt(): void
    {
        $operations = 0;

        try {
            $this->policy(50, 0, 50)->run(
                function () use (&$operations): void {
                    $operations++;

                    throw new RedisException('Connection refused');
                },
                fn () => $this->clock->advance(60),
                'test',
            );

            $this->fail('Expected the spent rediscovery to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(1, $operations, 'no attempt may start on a spent budget');
            $this->assertStringContainsString('gave up after 1 retry', $exception->getMessage());
        }
    }

    /**
     * The operation and the rediscovery receive the same absolute deadline, so each phase measures what is left
     * when it starts; an unbounded budget, or a blocking one, hands them null.
     */
    public function test_the_deadline_reaches_the_operation_and_the_rediscovery_as_one_instant(): void
    {
        $seen = [];
        $calls = 0;

        $this->policy(1, 0, 1000)->run(
            function (?RecoveryDeadline $deadline) use (&$seen, &$calls): string {
                $seen[] = $deadline;

                if (++$calls === 1) {
                    throw new RedisException('Connection refused');
                }

                return 'PONG';
            },
            function (?RecoveryDeadline $deadline) use (&$seen): void {
                $seen[] = $deadline;
            },
            'test',
        );

        $this->assertCount(3, $seen);
        $this->assertInstanceOf(RecoveryDeadline::class, $seen[0]);
        $this->assertSame($seen[0], $seen[1]);
        $this->assertSame($seen[0], $seen[2]);
        $this->assertSame(1000, $seen[0]->remainingMs(), 'the clock has not moved since the run began');

        foreach ([$this->policy(1, 0, 0), $this->policy(1, 0, 1000)->forBlockingOperations()] as $unbounded) {
            $unbounded->run(
                function (?RecoveryDeadline $deadline): string {
                    $this->assertNull($deadline);

                    return 'PONG';
                },
                static fn () => null,
                'test',
            );
        }
    }

    public function test_exhaustion_throws_a_redis_exception_carrying_the_original(): void
    {
        $original = new RedisException('Connection lost');

        try {
            $this->policy(2)->run(
                static fn () => throw $original,
                static fn () => null,
                'connection [cache]',
            );

            $this->fail('Expected the budget to exhaust.');
        } catch (SentinelFailoverException $exception) {
            // A RedisException subclass, so `catch (RedisException)` around Redis work still catches it.
            $this->assertInstanceOf(RedisException::class, $exception);
            $this->assertSame($original, $exception->getPrevious());
            $this->assertStringContainsString('connection [cache]', $exception->getMessage());
            $this->assertStringContainsString('gave up after 2 retries', $exception->getMessage());
        }
    }

    public function test_non_redis_failures_propagate_untouched(): void
    {
        $this->expectExceptionObject(new RuntimeException('not a redis problem'));

        $this->policy()->run(
            static fn () => throw new RuntimeException('not a redis problem'),
            static fn () => null,
            'test',
        );
    }

    /**
     * @param  array<string, mixed>  $config
     */
    #[DataProvider('unusableRetrySettings')]
    public function test_a_retry_setting_that_is_not_a_whole_number_of_0_or_more_is_refused(array $config, string $message): void
    {
        $this->expectExceptionObject(new SentinelConfigurationException($message));

        SentinelRetryPolicy::fromConfig($config, $this->logger);
    }

    /**
     * @return array<string, array{array<string, mixed>, string}>
     */
    public static function unusableRetrySettings(): array
    {
        return [
            'not a scalar' => [['retry_attempts' => [3]], 'retry_attempts must be a whole number, 0 or more, array given.'],
            'negative, which used to become 0' => [['retry_attempts' => -1], 'retry_attempts must be a whole number, 0 or more, -1 given.'],
            'seconds where milliseconds are meant' => [['retry_delay' => 0.5], 'retry_delay must be a whole number of milliseconds, 0 or more, 0.5 given.'],
            'a fraction as a string' => [['retry_deadline' => '1.5'], "retry_deadline must be a whole number of milliseconds, 0 or more, '1.5' given."],
            'not a number' => [['retry_delay' => 'abc'], "retry_delay must be a whole number of milliseconds, 0 or more, 'abc' given."],
            'empty, as a blank env()' => [['retry_deadline' => ''], "retry_deadline must be a whole number of milliseconds, 0 or more, '' given."],
            'boolean' => [['retry_attempts' => true], 'retry_attempts must be a whole number, 0 or more, true given.'],
        ];
    }

    public function test_retry_settings_read_from_env_strings_keep_their_values(): void
    {
        $policy = SentinelRetryPolicy::fromConfig(
            ['retry_attempts' => '0', 'retry_delay' => '250', 'retry_deadline' => '0'],
            $this->logger,
            $this->clock,
        );
        $calls = 0;

        try {
            $policy->run(
                function () use (&$calls): never {
                    $calls++;

                    throw new RedisException('Connection refused');
                },
                static fn () => null,
                'test',
            );

            $this->fail('Expected no retry.');
        } catch (SentinelFailoverException) {
            $this->assertSame(1, $calls, "retry_attempts '0' is no retry, not the default 3");
        }
    }

    public function test_a_configuration_error_is_not_retried_whatever_its_message(): void
    {
        // The message quotes the offending value, and this host holds the `socket` fragment.
        $error = new SentinelConfigurationException('Invalid port [abc] in sentinel_hosts entry [socket.internal:abc].');
        $calls = 0;

        $this->assertTrue($this->policy()->isRetryable(new RedisException($error->getMessage())), 'the message alone would be retried');
        $this->assertFalse($this->policy()->isRetryable($error));

        try {
            $this->policy()->run(
                function () use ($error, &$calls): never {
                    $calls++;

                    throw $error;
                },
                static fn () => null,
                'test',
            );

            $this->fail('Expected the configuration error to propagate.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($error, $exception);
            $this->assertSame(1, $calls, 'a configuration error must not be retried');
            $this->assertSame([], $this->logger->warnings());
        }
    }

    public function test_a_subscription_older_than_the_deadline_still_gets_its_retries(): void
    {
        // A subscriber's elapsed time is healthy blocking: a deadline on it leaves no retries for its first failover.
        $attempts = 0;

        $result = $this->policy(3, 0, 1000)->forBlockingOperations()->run(
            function () use (&$attempts): string {
                $attempts++;

                if ($attempts === 1) {
                    $this->clock->advance(1050); // a subscription that outlived the deadline doing its job

                    throw new RedisException('Connection lost');
                }

                return 'resubscribed';
            },
            static fn () => null,
            'connection [broadcast]',
        );

        $this->assertSame('resubscribed', $result);
        $this->assertSame(2, $attempts);
        $this->assertCount(1, $this->logger->warnings(), 'the blocking copy keeps the logger');
    }

    public function test_a_blocking_budget_does_not_accumulate_across_separate_incidents(): void
    {
        // A subscriber's run() lasts the whole process: one retry allowed, yet two separate incidents survived.
        $incidents = 0;

        $result = $this->policy(1, 0, 1000)->forBlockingOperations()->run(
            function () use (&$incidents): string {
                $incidents++;

                if ($incidents > 2) {
                    return 'clean unsubscribe';
                }

                $this->clock->advance(1050); // established, worked, then a failover ended it

                throw new RedisException('Connection lost');
            },
            static fn () => null,
            'connection [broadcast]',
        );

        $this->assertSame('clean unsubscribe', $result);
        $this->assertSame(3, $incidents, 'a re-subscription that lasted proves the previous incident is over');
    }

    public function test_a_subscription_that_never_establishes_still_gives_up(): void
    {
        // The reset is earned by doing work. Failing immediately, over and over, must not loop forever.
        $attempts = 0;

        try {
            $this->policy(2, 0, 1000)->forBlockingOperations()->run(
                function () use (&$attempts): void {
                    $attempts++;

                    throw new RedisException('Connection refused');
                },
                static fn () => null,
                'connection [broadcast]',
            );

            $this->fail('Expected an unestablishable subscription to give up.');
        } catch (SentinelFailoverException) {
            $this->assertSame(3, $attempts, 'the initial attempt plus its two retries, then done');
        }
    }

    public function test_an_ordinary_command_is_not_granted_blocking_semantics(): void
    {
        // A command that runs this long and then fails is what the deadline stops, not work earning a fresh budget.
        $attempts = 0;

        try {
            $this->policy(3, 0, 1000)->run(
                function () use (&$attempts): void {
                    $attempts++;
                    $this->clock->advance(1050);

                    throw new RedisException('Connection lost');
                },
                static fn () => null,
                'connection [cache]',
            );

            $this->fail('Expected the deadline to end the loop.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(1, $attempts);
            $this->assertStringContainsString('gave up after 0 retries', $exception->getMessage());
        }
    }

    public function test_without_retries_the_first_failure_is_final(): void
    {
        // Process-wide, since connecting is retried before any Connection exists to configure.
        $calls = 0;

        try {
            // Not an arrow function: it copies $calls, so the count stays 0 and the test fails for the wrong reason.
            PhpRedisSentinel::withoutRetries(function () use (&$calls): void {
                $this->policy()->run(
                    function () use (&$calls): void {
                        $calls++;

                        throw new RedisException('Connection refused');
                    },
                    static fn () => null,
                    'probe',
                );
            });

            $this->fail('Expected the first failure to be final.');
        } catch (SentinelFailoverException) {
            $this->assertSame(1, $calls);
        }
    }

    public function test_the_retries_are_back_on_after_the_callback(): void
    {
        // A leaked flag would silently disable failover recovery for the rest of the process.
        try {
            PhpRedisSentinel::withoutRetries(static fn () => throw new RuntimeException('probe blew up'));
        } catch (RuntimeException) {
            // Expected.
        }

        $calls = 0;

        $this->policy()->run(
            function () use (&$calls): string {
                if (++$calls === 1) {
                    throw new RedisException('Connection refused');
                }

                return 'PONG';
            },
            static fn () => null,
            'connection [cache]',
        );

        $this->assertSame(2, $calls, 'retries must be back on once the probe returns');
    }

    public function test_an_inner_callback_does_not_bring_the_retries_back_for_the_outer_one(): void
    {
        PhpRedisSentinel::withoutRetries(function (): void {
            PhpRedisSentinel::withoutRetries(static fn () => null);

            $calls = 0;

            try {
                $this->policy()->run(
                    function () use (&$calls): void {
                        $calls++;

                        throw new RedisException('Connection refused');
                    },
                    static fn () => null,
                    'probe',
                );

                $this->fail('The inner scope returning must not re-enable retries.');
            } catch (SentinelFailoverException) {
                $this->assertSame(1, $calls);
            }
        });
    }
}
