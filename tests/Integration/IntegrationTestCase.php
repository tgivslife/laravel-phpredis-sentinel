<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use Illuminate\Redis\RedisManager;
use Psr\Log\LoggerInterface;
use Redis;
use RuntimeException;
use Symfony\Component\Process\Process;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Child;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;
use Tgi\LaravelPhpRedisSentinel\Tests\TestCase;
use Throwable;

/**
 * A test against the servers of docker/compose.yaml, run in the Linux test container (`composer test:integration`).
 *
 * Every test starts from the canonical state, with no data: servers a previous test left in another state are reset
 * first, and keys it left are flushed.
 * Servers that cannot be reached or reset fail the test instead of skipping it, since a skipped suite would pass
 * CI having shown nothing; phpunit.xml.dist also fails the run on any skipped or incomplete test.
 *
 * Classes built around SENTINEL FAILOVER are in the `failover` group, which CI runs on a runner of its own, the rest
 * on another: `composer test:integration -- --group=failover` or `--exclude-group=failover` runs either half.
 * RepeatedFailoversTest is the exception, left to the rest so the two halves take about as long.
 */
abstract class IntegrationTestCase extends TestCase
{
    /**
     * Seconds to wait for a held client to reach the new master: the demotion, or an election that may fail once, then
     * the retry.
     */
    protected const float RECOVERY_SECONDS = 40;

    /**
     * Settings under which an operation goes on until the sentinels have elected a new master, about 6 seconds after a
     * crash. Now and then each of them votes for itself: they vote again 20 seconds after the first time, twice the
     * `failover-timeout` in docker/compose.yaml, and the new master is there after about 27.
     */
    protected const array OUTLASTS_AN_ELECTION = ['retry_attempts' => 150, 'retry_delay' => 250, 'retry_deadline' => 35_000];

    protected const string SENTINEL_HOSTS = '127.0.0.1:26390,127.0.0.1:26391,127.0.0.1:26392';

    /**
     * The container's logger: the package's warnings, one per retry among them.
     */
    protected RecordingLogger $logger;

    /** @var list<Child> */
    private array $children = [];

    /**
     * The Unix time the test began at; null outside the test container.
     */
    private ?int $startedAt = null;

    protected function setUp(): void
    {
        parent::setUp();

        // The servers' namespace is where the announced addresses and failure modes are the real ones: through Docker
        // Desktop's port forwarder, for one, a connection to a stopped server is accepted and then dropped.
        if (getenv('INTEGRATION_CONTAINER') !== '1') {
            $this->fail('The integration tests run in the test container: composer test:integration.');
        }

        $this->startedAt = time();
        $this->ensureCanonicalServers();

        // The resolver caches each service's master for the process, and what its last check of it found. After a test
        // that failed over, the reset makes the cached node a replica again, and a cache hit runs no role check.
        PhpRedisSentinel::flushState();

        $this->logger = new RecordingLogger;
        $this->application()->instance(LoggerInterface::class, $this->logger);
    }

    protected function tearDown(): void
    {
        foreach ($this->children as $child) {
            $child->kill();
        }

        parent::tearDown();
    }

    /**
     * Print what the sentinels logged during a test that failed, since the next test may reset them. A test that has
     * reset them itself, as some for TLS do, has lost it by then.
     */
    protected function onNotSuccessfulTest(Throwable $t): never
    {
        if ($this->startedAt !== null) {
            try {
                $logs = Servers::sentinelLogs($this->startedAt);
            } catch (RuntimeException $exception) {
                $logs = $exception->getMessage();
            }

            fwrite(STDERR, sprintf("\nWhat the sentinels logged during %s::%s():\n%s\n", static::class, $this->name(), $logs));
        }

        parent::onNotSuccessfulTest($t);
    }

    /**
     * A Sentinel connection opened by Laravel's manager with the package's provider, listing all three sentinels.
     *
     * It does not ask them whether the master has moved, as it would every second by default, unless the settings say
     * so: a test about the retries needs a command to meet the failover. MasterCheckTest is about the asking.
     *
     * Typed as what it is: the manager returns the base Connection, whose `@mixin Redis` would resolve scan() to
     * phpredis's own signature instead of Laravel's.
     *
     * @param  array<string, mixed>  $settings  The connection's block, over the default sentinels and service.
     * @param  array<string, mixed>  $options  The global options.
     */
    protected function sentinelConnection(array $settings = [], array $options = []): PhpRedisSentinelConnection
    {
        $app = $this->application();

        $app['config']->set('database.redis', [
            'client' => 'phpredis',
            'options' => $options,
            'default' => $settings + [
                'sentinel_hosts' => self::SENTINEL_HOSTS,
                'sentinel_service' => Servers::SERVICE,
                'sentinel_check_interval' => 0,
            ],
        ]);
        $app->forgetInstance('redis');

        $redis = $app->make('redis');
        $this->assertInstanceOf(RedisManager::class, $redis);

        $connection = $redis->connection('default');
        $this->assertInstanceOf(PhpRedisSentinelConnection::class, $connection);

        return $connection;
    }

    /**
     * Whether phpredis refuses every command on a client after a send that failed, until it is rebuilt: 6.3 reconnects.
     */
    protected static function phpredisGivesUpAfterAFailedSend(): bool
    {
        return version_compare((string) phpversion('redis'), '6.4.0', '>=');
    }

    /**
     * Wait, up to a second, until both replicas acknowledge what the connection wrote, so a failover loses none of it.
     */
    protected function assertOnBothReplicas(PhpRedisSentinelConnection $connection): void
    {
        $this->assertSame(2, $connection->client()->wait(2, 1000), 'on both replicas before the failover');
    }

    /**
     * Fail over, and wait until the old master reports itself a replica, which it does once it has dropped its
     * clients; returns the new master's port.
     */
    protected function failOverAndWaitForTheDemotion(): int
    {
        $old = Servers::namedMaster();
        $master = Servers::failover();
        Servers::waitUntil(fn (): bool => Servers::role($old) === 'slave', self::RECOVERY_SECONDS, 'the old master to be demoted');

        return $master;
    }

    /**
     * Run PHP code in another process, with `$redis` connected to the master: a publisher or a pusher, say, that waits
     * for the state it needs and then acts. Code that fails should say why on stderr before a non-zero exit.
     */
    protected function inBackground(string $code): Process
    {
        $process = new Process([PHP_BINARY, '-r', sprintf(
            '$redis = new Redis; $redis->connect(%s, %d); %s',
            var_export(Servers::HOST, true),
            Servers::MASTER,
            $code,
        )]);
        $process->setTimeout(20)->start();

        return $process;
    }

    /**
     * Wait for a process from inBackground() to end, and fail with what it wrote unless it exited with 0.
     */
    protected function assertBackgroundSucceeded(Process $process): void
    {
        $process->wait();

        $this->assertSame(0, $process->getExitCode(), trim($process->getErrorOutput().$process->getOutput()));
    }

    /**
     * Run part of the test in a forked child, killed when the test ends if it is still running.
     *
     * @param  Closure(Closure(string): void): mixed  $body
     */
    protected function fork(Closure $body): Child
    {
        return $this->children[] = Child::run($body);
    }

    /**
     * Empty the servers when their topology is canonical, reset them otherwise, and fail if a reset does not bring them
     * to the canonical state.
     */
    protected function ensureCanonicalServers(): void
    {
        if (Servers::differences() === [] && Servers::flush()) {
            return;
        }

        try {
            Servers::reset();
        } catch (RuntimeException $exception) {
            $this->fail($exception->getMessage());
        }

        $differences = Servers::differences();

        if ($differences !== []) {
            $this->fail("The servers are not in their canonical state after a reset:\n- ".implode("\n- ", $differences));
        }
    }
}
