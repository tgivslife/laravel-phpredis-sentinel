<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Support;

use Redis;
use RedisSentinel;
use RuntimeException;
use Symfony\Component\Process\Process;
use Throwable;

/**
 * The servers of docker/compose.yaml, as the integration tests reach them: from the servers' network namespace.
 *
 * Canonical state: 6390 master, 6391 and 6392 its replicas with their links up, three sentinels that name 6390 and
 * see both replicas and each other, all of the version in REDIS_VERSION, and no data. differences() checks the
 * versions and the topology; flush() empties the data.
 *
 * Nothing checks the rest: CONFIG SET on a node, ACL users, loaded scripts (FLUSHALL keeps them) and SENTINEL SET all
 * outlive a test. A test that changes any of them puts back what it changed, or calls reset(), when it ends.
 */
final class Servers
{
    public const string HOST = '127.0.0.1';

    public const string SERVICE = 'mymaster';

    public const int MASTER = 6390;

    /** @var list<int> */
    public const array REPLICAS = [6391, 6392];

    /** @var list<int> */
    public const array SENTINELS = [26390, 26391, 26392];

    /**
     * Defines busy(seconds) for a Lua script: while it runs, the server answers nobody.
     *
     * By the CPU time in INFO, as TIME stands still while a script runs, and Redis 7.2 has no os.clock().
     */
    public const string BUSY = <<<'LUA'
        local function busy(seconds)
            local function used()
                local cpu = redis.call('info', 'cpu')

                return cpu:match('used_cpu_sys:([%d.]+)') + cpu:match('used_cpu_user:([%d.]+)')
            end

            local start = used()
            while used() - start < seconds do end
        end

        LUA;

    /**
     * Every service but `network`: recreating it would leave a running test container in a dead namespace.
     */
    private const array SERVICES = ['redis-1', 'redis-2', 'redis-3', 'sentinel-1', 'sentinel-2', 'sentinel-3'];

    /**
     * The servers of the `tls` profile, without `certs`, which only generates their certificates.
     */
    private const array TLS_SERVICES = ['redis-tls-1', 'redis-tls-2', 'sentinel-tls-1', 'sentinel-tls-2', 'sentinel-tls-3'];

    /**
     * The servers' services, by port.
     */
    private const array PORT_SERVICES = [
        6390 => 'redis-1', 6391 => 'redis-2', 6392 => 'redis-3',
        26390 => 'sentinel-1', 26391 => 'sentinel-2', 26392 => 'sentinel-3',
        6490 => 'redis-tls-1', 6491 => 'redis-tls-2',
        26490 => 'sentinel-tls-1', 26491 => 'sentinel-tls-2', 26492 => 'sentinel-tls-3',
    ];

    private const float TIMEOUT = 0.5;

    /**
     * A client of the sentinel on the given port, with half a second to connect and to read.
     */
    public static function sentinel(int $port): RedisSentinel
    {
        return new RedisSentinel(['host' => self::HOST, 'port' => $port, 'connectTimeout' => self::TIMEOUT, 'readTimeout' => self::TIMEOUT]);
    }

    /**
     * A client connected to the data node on the given port, with half a second to connect and to read.
     */
    public static function node(int $port): Redis
    {
        $node = new Redis;
        $node->connect(self::HOST, $port, self::TIMEOUT, null, 0, self::TIMEOUT);

        return $node;
    }

    /**
     * The Redis version that the server on the given port runs, a data node or a sentinel.
     */
    public static function version(int $port): string
    {
        $server = self::node($port)->info('server');

        return is_array($server) ? (string) $server['redis_version'] : 'unknown';
    }

    /**
     * How the servers' versions and topology differ from the canonical ones; empty when they do not. Data is not
     * checked.
     *
     * @return list<string>
     */
    public static function differences(): array
    {
        $differences = [];
        $expected = (string) getenv('REDIS_VERSION');

        foreach ([...self::SENTINELS, self::MASTER, ...self::REPLICAS] as $port) {
            try {
                $version = self::version($port);
            } catch (Throwable) {
                continue;
            }

            // `7.4` stands for any 7.4.x, and `8` for any 8.x.
            if (! str_starts_with("{$version}.", "{$expected}.")) {
                $differences[] = "server {$port}: Redis {$version} instead of {$expected}";
            }
        }

        foreach (self::SENTINELS as $port) {
            try {
                $master = self::sentinel($port)->master(self::SERVICE);
            } catch (Throwable $exception) {
                $differences[] = "sentinel {$port}: {$exception->getMessage()}";

                continue;
            }

            $seen = is_array($master)
                ? "{$master['ip']}:{$master['port']} {$master['flags']}, {$master['num-slaves']} replicas, {$master['num-other-sentinels']} other sentinels"
                : 'no master';

            if ($seen !== self::HOST.':'.self::MASTER.' master, 2 replicas, 2 other sentinels') {
                $differences[] = "sentinel {$port}: {$seen}";
            }
        }

        foreach ([self::MASTER, ...self::REPLICAS] as $port) {
            try {
                $node = self::node($port);
                $replication = $node->info('replication');
                $node->close();
            } catch (Throwable $exception) {
                $differences[] = "node {$port}: {$exception->getMessage()}";

                continue;
            }

            $seen = match (true) {
                ! is_array($replication) => 'no replication info',
                $replication['role'] === 'master' => "master of {$replication['connected_slaves']}",
                default => 'replica of '.($replication['master_port'] ?? '?').', link '.($replication['master_link_status'] ?? '?'),
            };

            if ($seen !== ($port === self::MASTER ? 'master of 2' : 'replica of '.self::MASTER.', link up')) {
                $differences[] = "node {$port}: {$seen}";
            }
        }

        return $differences;
    }

    /**
     * Empty the master, and so its replicas: whether both applied it within a second, a test may read a replica.
     */
    public static function flush(): bool
    {
        try {
            $master = self::node(self::MASTER);
            $master->flushAll();
            $acknowledged = $master->wait(count(self::REPLICAS), 1000);
            $master->close();
        } catch (Throwable) {
            return false;
        }

        return $acknowledged === count(self::REPLICAS);
    }

    /**
     * The port the first answering sentinel names as the master's; 0 when none answers.
     */
    public static function namedMaster(): int
    {
        foreach (self::SENTINELS as $port) {
            try {
                $address = self::sentinel($port)->getMasterAddrByName(self::SERVICE);
            } catch (Throwable) {
                continue;
            }

            if (is_array($address)) {
                return (int) $address[1];
            }
        }

        return 0;
    }

    /**
     * Fail over with SENTINEL FAILOVER, and wait until every sentinel names the new master; returns its port.
     *
     * The sentinels refuse while a replica is still syncing (NOGOODSLAVE) or a failover is under way (INPROG), so the
     * request is repeated until one is accepted, or the named master has changed.
     *
     * @throws RuntimeException When no failover is accepted, or completed, within 30 seconds.
     */
    public static function failover(): int
    {
        $old = self::namedMaster();

        // A master already renamed counts as accepted: a request whose reply was lost may have started this failover,
        // and asking again once it completes would start a second one.
        self::waitUntil(static function () use ($old): bool {
            $named = self::namedMaster();

            if ($named !== 0 && $named !== $old) {
                return true;
            }

            try {
                return self::sentinel(self::SENTINELS[0])->failover(self::SERVICE) === true;
            } catch (Throwable) {
                return false;
            }
        }, 30, 'a sentinel to accept SENTINEL FAILOVER');

        self::waitUntil(static function () use ($old): bool {
            $named = [];

            foreach (self::SENTINELS as $port) {
                try {
                    $address = self::sentinel($port)->getMasterAddrByName(self::SERVICE);
                } catch (Throwable) {
                    return false;
                }

                $named[] = is_array($address) ? (int) $address[1] : 0;
            }

            return count(array_unique($named)) === 1 && ! in_array($named[0], [0, $old], true);
        }, 30, "every sentinel to name a master other than {$old}");

        return self::namedMaster();
    }

    /**
     * Whether another failover can start: the named master has both replicas online, and every sentinel sees it and
     * both replicas healthy. Until then SENTINEL FAILOVER may answer NOGOODSLAVE.
     *
     * Every sentinel must also have seen both replicas report that role. One that last saw the old master as a master
     * would otherwise demote it as soon as the next failover promotes it, which aborts that failover.
     */
    public static function readyForFailover(): bool
    {
        try {
            $replication = self::node(self::namedMaster())->info('replication');

            if (! is_array($replication) || $replication['role'] !== 'master' || substr_count(implode(' ', $replication), 'state=online') !== 2) {
                return false;
            }

            foreach (self::SENTINELS as $port) {
                $sentinel = self::sentinel($port);
                $master = $sentinel->master(self::SERVICE);
                $replicas = $sentinel->slaves(self::SERVICE);

                if (! is_array($master) || $master['flags'] !== 'master' || ! is_array($replicas)) {
                    return false;
                }

                if (array_column($replicas, 'flags') !== ['slave', 'slave'] || array_column($replicas, 'role-reported') !== ['slave', 'slave']) {
                    return false;
                }
            }
        } catch (Throwable) {
            return false;
        }

        return true;
    }

    /**
     * The role the data node on the given port reports for itself: `master`, `slave`, or `unreachable`.
     */
    public static function role(int $port): string
    {
        try {
            $replication = self::node($port)->info('replication');
        } catch (Throwable) {
            return 'unreachable';
        }

        return is_array($replication) ? (string) $replication['role'] : 'unreachable';
    }

    /**
     * How many clients the data node on the given port has subscribed to the channel.
     */
    public static function subscribers(int $port, string $channel): int
    {
        $counts = self::node($port)->pubsub('numsub', [$channel]);

        return is_array($counts) ? (int) ($counts[$channel] ?? 0) : 0;
    }

    /**
     * How many clients the data node on the given port has blocked in a blocking command.
     */
    public static function blockedClients(int $port): int
    {
        $clients = self::node($port)->info('clients');

        return is_array($clients) ? (int) $clients['blocked_clients'] : 0;
    }

    /**
     * The name of every client the server on the given port has, a data node or a sentinel, empty for one without a
     * name. The client that asks is among them.
     *
     * @return list<string>
     */
    public static function clientNames(int $port): array
    {
        $clients = self::node($port)->client('list');

        return is_array($clients) ? array_column($clients, 'name') : [];
    }

    /**
     * Poll a condition every 50 ms until it holds.
     *
     * @param  callable(): bool  $condition
     *
     * @throws RuntimeException When it does not hold within the given seconds.
     */
    public static function waitUntil(callable $condition, float $seconds, string $what): void
    {
        $until = hrtime(true) + (int) ($seconds * 1e9);

        while (! $condition()) {
            if (hrtime(true) > $until) {
                throw new RuntimeException(sprintf('Timed out after %.1f s waiting for %s.', $seconds, $what));
            }

            usleep(50_000);
        }
    }

    /**
     * Recreate the six servers, which puts them in the canonical state with no data, and wait until they are healthy.
     *
     * @throws RuntimeException When Docker fails or the servers are not healthy within 60 seconds.
     */
    public static function reset(): void
    {
        // Naming the six is not enough: Compose recreates a dependency whose configuration hash differs, as it can
        // between the Compose that created `network` and the one in the test container. --no-deps leaves it alone.
        self::compose('Resetting the servers', 120, 'up', '--detach', '--no-deps', '--force-recreate', '--wait', '--wait-timeout', '60', ...self::SERVICES);
    }

    /**
     * Start the TLS-only servers of the `tls` profile unless they are running, and wait until they are healthy. The
     * first start also generates the certificates; later ones leave running servers as they are.
     *
     * Compose recreates a TLS server whose namespace holder was recreated since (by `composer servers:reset`), which
     * would otherwise run in a dead namespace; --no-deps keeps it from recreating `network` itself, as reset() does.
     *
     * @throws RuntimeException When Docker fails or the servers are not healthy within 90 seconds.
     */
    public static function startTls(): void
    {
        self::compose(
            'Starting the TLS servers',
            150,
            '--profile', 'tls', 'up', '--detach', '--no-deps', '--wait', '--wait-timeout', '90',
            'certs', ...self::TLS_SERVICES,
        );
    }

    /**
     * Recreate the TLS-only servers, with 6490 as the master again, and wait until they are healthy. Nothing checks
     * their state before a test, so one that stops, pauses or fails them over calls this when it ends.
     *
     * Without `certs`: new certificates would not be the ones the running test has read.
     *
     * @throws RuntimeException When Docker fails or the servers are not healthy within 90 seconds.
     */
    public static function resetTls(): void
    {
        self::compose(
            'Resetting the TLS servers',
            150,
            '--profile', 'tls', 'up', '--detach', '--no-deps', '--force-recreate', '--wait', '--wait-timeout', '90',
            ...self::TLS_SERVICES,
        );
    }

    /**
     * Kill the data node on the given port, as a crash would (SIGKILL): its clients' sockets close and its port refuses
     * connections. Its container stays stopped until the next reset.
     *
     * @throws RuntimeException When Docker fails.
     */
    public static function kill(int $port): void
    {
        self::compose("Killing the node on {$port}", 30, 'kill', self::PORT_SERVICES[$port]);
    }

    /**
     * Stop the servers on the given ports: inside the namespace their ports then refuse connections at once.
     *
     * @throws RuntimeException When Docker fails.
     */
    public static function stop(int $port, int ...$ports): void
    {
        self::onServers('stop', 60, [$port, ...$ports]);
    }

    /**
     * Pause the servers on the given ports: their ports still accept connections, which then get no answer, so a
     * client waits out its read timeout, as with a hung server, and fails with a read error: `read error on connection`
     * or `socket error on read socket`, both measured. Not a network that drops packets: that never accepts the
     * connection, so the wait is the connect timeout, with another error.
     *
     * @throws RuntimeException When Docker fails.
     */
    public static function pause(int $port, int ...$ports): void
    {
        self::onServers('pause', 30, [$port, ...$ports]);
    }

    /**
     * Let the paused servers on the given ports answer again.
     *
     * @throws RuntimeException When Docker fails.
     */
    public static function unpause(int $port, int ...$ports): void
    {
        self::onServers('unpause', 30, [$port, ...$ports]);
    }

    /**
     * What the sentinels have logged since the given Unix time, those of the `tls` profile included if they run.
     *
     * A reset recreates the sentinels, and what they logged before it is gone.
     *
     * @throws RuntimeException When Docker fails.
     */
    public static function sentinelLogs(int $since): string
    {
        return self::compose(
            "Reading the sentinels' logs",
            30,
            '--profile', 'tls', 'logs', '--no-color', '--since', (string) $since,
            ...array_values(array_filter(self::PORT_SERVICES, static fn (string $service): bool => str_starts_with($service, 'sentinel-'))),
        );
    }

    /**
     * Run a docker compose command on the servers on the given ports, named as services.
     *
     * At least one, by the callers' signatures: with none, Compose would act on every service, `network` included,
     * which reset() leaves alone, so a stopped one would stay stopped.
     *
     * @param  non-empty-list<int>  $ports
     *
     * @throws RuntimeException When Docker fails.
     */
    private static function onServers(string $command, int $seconds, array $ports): void
    {
        self::compose(
            ucfirst($command).' '.implode(', ', $ports),
            $seconds,
            '--profile', 'tls', $command,
            ...array_map(static fn (int $port): string => self::PORT_SERVICES[$port], $ports),
        );
    }

    /**
     * Run docker compose on the servers' file, and return what it wrote to its output.
     *
     * @throws RuntimeException When it fails or takes longer than the given seconds.
     */
    private static function compose(string $what, int $seconds, string ...$arguments): string
    {
        $process = new Process(['docker', 'compose', '--file', dirname(__DIR__, 2).'/docker/compose.yaml', ...$arguments]);
        $process->setTimeout($seconds)->run();

        if (! $process->isSuccessful()) {
            throw new RuntimeException("{$what} failed: ".trim($process->getErrorOutput() ?: $process->getOutput()));
        }

        return $process->getOutput();
    }
}
