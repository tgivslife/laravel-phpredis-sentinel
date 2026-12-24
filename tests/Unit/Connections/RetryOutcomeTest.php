<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use ErrorException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * A retry runs the operation again, so its warning says whether the failed attempt may have run already. phpredis can
 * word both the same, so the connection goes by what was sent. Each case was measured on a real server, which counted
 * what it ran.
 *
 * The connections here may send again what may have run: CommandRetriesTest is about the ones that may not.
 */
final class RetryOutcomeTest extends TestCase
{
    private const string LOST = 'Connection lost';

    private const string NO_REPLY = 'read error on connection to 10.0.0.1:6379';

    private const string CUT_OFF = 'Send of 7340928 bytes failed with errno=104 Connection reset by peer';

    /**
     * Over TLS, a send cut off midway by a reset. A reset that comes while phpredis waits for the reply is not raised
     * as this, but as a RedisException.
     */
    private const string CUT_OFF_TLS = "SSL operation failed with code 5. OpenSSL Error messages:\nerror:80000068:system library::Connection reset by peer";

    private const string DEMOTED = "READONLY You can't write against a read only replica.";

    private RecordingLogger $logger;

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{LosingClient, string}>
     */
    public static function failedCommands(): iterable
    {
        // the client that fails, what the warning says
        yield 'the socket was closed already' => [new LosingClient(new RedisException(self::LOST)), 'incr did not run'];
        yield 'the socket closed before the reply, which reads the same' => [new LosingClient(new RedisException(self::LOST), sent: true), 'incr may have run'];
        yield 'no reply in time' => [new LosingClient(new RedisException(self::NO_REPLY), late: true), 'incr may have run'];
        yield 'cut off midway' => [new LosingClient(new ErrorException('Redis::incr(): '.self::CUT_OFF), errorReply: true), 'incr did not run'];
        yield 'cut off midway over TLS' => [new LosingClient(new ErrorException('Redis::incr(): '.self::CUT_OFF_TLS), errorReply: true), 'incr did not run'];
        yield 'cut off midway over TLS, answered with false' => [
            new LosingClient(new ErrorException(self::CUT_OFF), errorReply: true, thrown: false, takes: 0.02, readTimeout: 0.01),
            'incr did not run',
        ];
        yield 'phpredis reconnected, and its AUTH failed' => [new LosingClient(new RedisException('AUTH failed while reconnecting'), sent: true), 'incr did not run'];
        yield 'a script error without a code, which reads like a failover' => [
            new LosingClient(new RedisException('the socket is gone'), errorReply: true),
            'incr may have run',
        ];

        foreach ([
            self::DEMOTED,
            'LOADING Redis is loading the dataset in memory',
            "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
            'NOREPLICAS Not enough good replicas to write.',
            'UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)',
        ] as $refusal) {
            yield 'refused: '.strtok($refusal, ' ') => [new LosingClient(new RedisException($refusal), errorReply: true), 'incr did not run'];
        }
    }

    #[DataProvider('failedCommands')]
    public function test_a_command_did_not_run_unless_all_of_it_was_sent_and_not_refused(LosingClient $client, string $outcome): void
    {
        $this->connection($client)->command('incr', ['runs']);

        $this->assertSame([$outcome], $this->outcomes());
    }

    /**
     * @return iterable<string, array{LosingClient, string}>
     */
    public static function failedPipelines(): iterable
    {
        // the client that fails, what the warning says
        yield 'the socket was closed already' => [new LosingClient(new RedisException(self::LOST), 'exec'), 'pipeline did not run'];
        yield 'phpredis could not open it' => [new LosingClient(new RedisException(self::LOST), 'pipeline'), 'pipeline did not run'];
        yield 'phpredis reconnected, and its SELECT failed' => [
            new LosingClient(new RedisException('SELECT failed while reconnecting'), 'exec', sent: true),
            'pipeline did not run',
        ];
        yield 'no reply in time' => [new LosingClient(new RedisException('Connection closed'), 'exec', sent: true), 'pipeline may have run'];
        yield 'cut off midway, after its first commands' => [
            new LosingClient(new ErrorException('Redis::exec(): '.self::CUT_OFF), 'exec', errorReply: true),
            'pipeline may have run',
        ];
        yield 'refused by a master demoted after its first command' => [
            new LosingClient(new RedisException(self::DEMOTED), 'exec', errorReply: true, received: 4),
            'pipeline may have run',
        ];
        yield 'refused whole' => [
            new LosingClient(new RedisException(self::DEMOTED, previous: new RedisException(self::DEMOTED)), 'exec', errorReply: true),
            'pipeline did not run',
        ];
    }

    #[DataProvider('failedPipelines')]
    public function test_a_pipeline_may_have_run_in_part_once_any_of_it_was_sent_unless_all_of_it_was_refused(LosingClient $client, string $outcome): void
    {
        $this->connection($client)->pipeline(static function (object $pipeline): void {
            $pipeline->incr('runs');
            $pipeline->set('big', 'value');
        });

        $this->assertSame([$outcome], $this->outcomes());
    }

    /**
     * @return iterable<string, array{LosingClient, string}>
     */
    public static function failedTransactions(): iterable
    {
        // the client that fails, what the warning says
        yield 'the socket was closed already' => [new LosingClient(new RedisException(self::LOST), 'multi'), 'transaction did not run'];
        yield 'no reply in time to a command it queues' => [new LosingClient(new RedisException(self::NO_REPLY), 'incr', sent: true), 'transaction did not run'];
        yield 'a command refused instead of queued' => [new LosingClient(new RedisException(self::DEMOTED), 'incr', errorReply: true), 'transaction did not run'];
        yield 'a command cut off midway' => [
            new LosingClient(new ErrorException('Redis::incr(): '.self::CUT_OFF), 'incr', errorReply: true),
            'transaction did not run',
        ];
        yield 'the socket closed before the EXEC' => [
            new LosingClient(new RedisException('Connection lost and socket is in MULTI/watching mode'), 'exec'),
            'transaction did not run',
        ];
        yield 'the EXEC cut off midway' => [
            new LosingClient(new ErrorException('Redis::exec(): '.self::CUT_OFF), 'exec', errorReply: true),
            'transaction did not run',
        ];
        yield 'the socket closed before the reply to the EXEC, which reads the same' => [
            new LosingClient(new RedisException('Connection lost and socket is in MULTI/watching mode'), 'exec', sent: true),
            'transaction may have run',
        ];
        yield 'no reply in time to the EXEC' => [new LosingClient(new RedisException(self::NO_REPLY), 'exec', sent: true), 'transaction may have run'];
        yield 'a script in it refused, among commands that ran' => [
            new LosingClient(new RedisException(self::DEMOTED.' script: 2bab3b, on @user_script:1.'), 'exec', errorReply: true),
            'transaction may have run',
        ];
    }

    #[DataProvider('failedTransactions')]
    public function test_a_transaction_did_not_run_unless_its_exec_was_sent(LosingClient $client, string $outcome): void
    {
        $this->connection($client)->transaction(static function (object $transaction): void {
            $transaction->incr('runs');
        });

        $this->assertSame([$outcome], $this->outcomes());
    }

    /**
     * phpredis ignores a MULTI inside a MULTI, so the EXEC of a nested transaction() runs the outer one's commands too.
     */
    public function test_a_transaction_may_have_run_once_a_nested_one_has_sent_the_exec(): void
    {
        $connection = $this->connection(new LosingClient(new RedisException(self::LOST), 'set'));
        $nested = false;

        $connection->transaction(static function (object $transaction) use ($connection, &$nested): void {
            $transaction->incr('runs');

            if (! $nested) {
                $nested = true;
                $connection->transaction(static function (object $transaction): void {
                    $transaction->incr('runs');
                });
            }

            $transaction->set('k', 'v');
        });

        $this->assertSame(['transaction may have run'], $this->outcomes());
    }

    /**
     * Each attempt is judged on its own: the commands before it, or the EXEC an earlier attempt or an earlier
     * transaction sent, say nothing about one that did not get as far.
     */
    public function test_each_attempt_is_judged_by_what_it_sent_itself(): void
    {
        $connection = $this->connection(new LosingClient(new RedisException(self::LOST), 'incr', passes: 1));
        $connection->command('incr', ['runs']);
        $connection->command('incr', ['runs']);
        $this->assertSame(['incr did not run'], $this->outcomes());

        $connection = $this->connection(new LosingClient(new RedisException(self::LOST), 'exec', passes: 1));
        $connection->transaction(static fn (object $transaction): mixed => $transaction->incr('runs'));
        $connection->transaction(static fn (object $transaction): mixed => $transaction->incr('runs'));
        $this->assertSame(['transaction did not run'], $this->outcomes());

        $connection = $this->connection(new LosingClient(new RedisException(self::NO_REPLY), 'exec', sent: true), [
            new LosingClient(new RedisException(self::NO_REPLY), 'incr', sent: true),
            new LosingClient(new RedisException(self::NO_REPLY), 'incr', passes: 1, sent: true),
        ]);
        $increment = static function (object $transaction): void {
            $transaction->incr('runs');
        };

        $connection->transaction($increment);
        $this->assertSame(['transaction may have run', 'transaction did not run'], $this->outcomes());

        $connection->transaction($increment);
        $this->assertSame(['transaction did not run'], $this->outcomes());
    }

    /**
     * A client that a spent budget left for dead is rebuilt on the way into the next operation. If that fails, nothing
     * was sent, whatever the operation before it had sent.
     */
    public function test_an_operation_whose_client_could_not_be_rebuilt_did_not_run(): void
    {
        $increment = static function (object $transaction): void {
            $transaction->incr('runs');
        };

        foreach ([
            'incr' => static fn (PhpRedisSentinelConnection $c): mixed => $c->command('incr', ['runs']),
            'pipeline' => static fn (PhpRedisSentinelConnection $c): mixed => $c->pipeline($increment),
            'transaction' => static fn (PhpRedisSentinelConnection $c): mixed => $c->transaction($increment),
        ] as $name => $operation) {
            $connection = $this->connection(new LosingClient(new RedisException(self::NO_REPLY), 'exec', sent: true), [
                new LosingClient(new RedisException(self::NO_REPLY), 'exec', sent: true),
                new RedisException('Connection refused'),
            ], attempts: 1);

            try {
                $connection->transaction($increment);
                $this->fail('Expected the budget to exhaust.');
            } catch (SentinelFailoverException) {
                $this->assertSame(['transaction may have run'], $this->outcomes());
            }

            $operation($connection);

            $this->assertSame(["{$name} did not run"], $this->outcomes());
        }
    }

    /**
     * A client with a name whose pipeline was refused is closed, and rebuilt before the retry if the rediscovery
     * failed. If that fails too, the second attempt has sent nothing, unlike the first.
     */
    public function test_an_attempt_left_without_a_client_did_not_run_though_the_one_before_it_may_have(): void
    {
        $refused = new LosingClient(new RedisException('NOREPLICAS Not enough good replicas to write.'), 'exec', errorReply: true, received: 4);
        $connection = $this->connection($refused, [
            new LosingClient(null), // Answers whether the master has moved.
            new RedisException('Connection refused'),
            new RedisException('Connection refused'),
        ], named: true);

        $connection->pipeline(static fn (object $pipeline): mixed => $pipeline->incr('runs'));

        $this->assertSame(['pipeline may have run', 'pipeline did not run'], $this->outcomes());
    }

    /**
     * phpredis leaves a pop's refusal behind an empty reply.
     */
    public function test_a_blocking_pop_that_was_refused_did_not_run_and_one_left_without_a_reply_may_have(): void
    {
        $refused = new LosingClient(new RedisException(self::DEMOTED), 'blpop', errorReply: true, thrown: false);
        $this->connection($refused)->command('blpop', ['jobs', 1]);
        $this->assertSame(['blpop did not run'], $this->outcomes());

        // Without a timeout of its own, it runs in slices.
        $refused = new LosingClient(new RedisException(self::DEMOTED), 'brpoplpush', errorReply: true);
        $this->connection($refused)->command('brpoplpush', ['jobs', 'taken', 0]);
        $this->assertSame(['brpoplpush did not run'], $this->outcomes());

        $this->connection(new LosingClient(new RedisException(self::NO_REPLY), 'blpop', sent: true))->command('blpop', ['jobs', 1]);
        $this->assertSame(['blpop may have run'], $this->outcomes());
    }

    /**
     * The name is the command's, in lower case however it was called, so the lines can be counted by it.
     */
    public function test_the_warning_names_the_command(): void
    {
        $this->connection(new LosingClient(new RedisException(self::LOST)))->command('hSet', ['h', 'k', 'v']);
        $this->assertSame(['hset did not run'], $this->outcomes());

        foreach ([
            'scan' => static fn (PhpRedisSentinelConnection $c): mixed => $c->scan(null),
            'zscan' => static fn (PhpRedisSentinelConnection $c): mixed => $c->zscan('k', null),
            'hscan' => static fn (PhpRedisSentinelConnection $c): mixed => $c->hscan('k', null),
            'sscan' => static fn (PhpRedisSentinelConnection $c): mixed => $c->sscan('k', null),
        ] as $name => $scan) {
            $scan($this->connection(new LosingClient(new RedisException(self::NO_REPLY), sent: true)));
            $this->assertSame(["{$name} may have run"], $this->outcomes());
        }
    }

    /**
     * Subscribing again repeats nothing, so the warning of a subscription says neither.
     */
    public function test_a_subscriptions_warning_says_neither(): void
    {
        $this->connection(new LosingClient(new RedisException(self::NO_REPLY), 'subscribe', sent: true))
            ->subscribe('news', static function (): void {});

        $this->assertSame(
            ['Redis sentinel connection [unknown]: retryable failure (attempt 1/3, 0ms elapsed), rediscovering master: '.self::NO_REPLY],
            $this->logger->takeWarnings(),
        );
    }

    /**
     * What each warning since the last call says of the attempt.
     *
     * @return list<string>
     */
    private function outcomes(): array
    {
        return array_map(
            fn (string $warning): string => preg_match('/ms elapsed\), (.+?), rediscovering master: /', $warning, $matches) === 1
                ? $matches[1]
                : $this->fail("Says nothing of the attempt: {$warning}"),
            $this->logger->takeWarnings(),
        );
    }

    /**
     * A connection on the given client.
     *
     * @param  list<LosingClient|RedisException>  $next  What its rediscoveries hand out or fail with, in turn; after
     *                                                   them, a client that never fails.
     */
    private function connection(LosingClient $client, array $next = [], int $attempts = 3, bool $named = false): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            static function (bool $refresh = false, ?RecoveryDeadline $deadline = null) use (&$next): LosingClient {
                $client = array_shift($next) ?? new LosingClient(null);

                return $client instanceof LosingClient ? $client : throw $client;
            },
            ['command_retries' => $attempts],
            new SentinelRetryPolicy($this->logger, $attempts, 0, 0, clock: new FakeClock),
            $this->logger,
            $named,
        );
    }
}
