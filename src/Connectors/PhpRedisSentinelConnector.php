<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connectors;

use Closure;
use Generator;
use Illuminate\Redis\Connectors\PhpRedisConnector;
use Psr\Log\LoggerInterface;
use Redis;
use RedisException;
use RedisSentinel;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Discovery\MasterCheck;
use Tgi\LaravelPhpRedisSentinel\Discovery\SentinelClientFactory;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MonotonicClock;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Recovery\SystemClock;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\PhpRedisVersion;
use Throwable;
use WeakMap;

/**
 * Opens a phpredis connection to whichever node the sentinels currently name as master.
 *
 * Discovery asks each configured sentinel in turn, until one names a node that can be used. An ordinary client is
 * built for it, so auth, database, prefix and client options behave as on a standalone connection. The master address
 * is cached per process, so the connections of one request pay for one sentinel round trip.
 *
 * Opening the connection runs in the retry budget too: php-fpm reconnects on every request, so a request during
 * an election fails while connecting. A fleet where no sentinel answers fails at once, naming every host tried, as
 * do configuration errors and errors that are not failover-class.
 *
 * A connection held open asks again every `sentinel_check_interval`, a second by default and never with 0, whether the
 * master has moved: see {@see MasterCheck}.
 *
 * @internal
 */
final class PhpRedisSentinelConnector extends PhpRedisConnector
{
    /**
     * Configuration keys consumed by discovery, removed before a data-node client is built.
     *
     * `url` is normally gone already (RedisManager parses it into host and port first); it is listed so the
     * connector stays correct when driven directly.
     *
     * @var list<string>
     */
    private const array SENTINEL_CONFIG_KEYS = [
        'url',
        ...ConnectionSettings::SENTINEL_SETTINGS,
        'retry_attempts',
        'retry_delay',
        'retry_deadline',
    ];

    /**
     * Settings removed from the config Laravel's createClient() receives, because the connector sends their commands
     * itself: password (AUTH), database (SELECT) and name (CLIENT SETNAME).
     *
     * @var array<string, true>
     */
    private const array SETUP_COMMAND_KEYS = ['password' => true, 'database' => true, 'name' => true];

    /**
     * Per-process master address cache: masterCacheKey() => [host, port].
     *
     * Holds only a node whose client was built and, on a rediscovery, verified as master, and drops one whose client
     * failed, so a stale entry costs one failed attempt before the retry rediscovers.
     * No cross-process cache by design.
     *
     * @var array<string, array{0: string, 1: int}>
     */
    private static array $resolvedMasters = [];

    /**
     * Per-process checks of the master, one for each masterCacheKey() and the settings that pace it, so that the
     * connections of a process share one.
     *
     * @var array<string, MasterCheck>
     */
    private static array $masterChecks = [];

    private readonly SentinelClientFactory $sentinelClients;

    /**
     * @var Closure(string, int, array<string, mixed>): RedisSentinel
     */
    private readonly Closure $sentinels;

    /**
     * @var Closure(array<array-key, mixed>): Redis
     */
    private readonly Closure $clients;

    /**
     * The address each client was opened on, as the sentinels named it. phpredis would reconnect a closed client to
     * answer getHost().
     *
     * @var WeakMap<Redis, array{0: string, 1: int}>
     */
    private readonly WeakMap $nodes;

    /**
     * Clients come from SentinelClientFactory::make() and Laravel's createClient() unless a test passes its own.
     *
     * @param  LoggerInterface  $logger  Receives the retry warnings, a failed rediscovery named in the next one,
     *                                   and the scan-restart warning.
     * @param  (Closure(string, int, array<string, mixed>): RedisSentinel)|null  $sentinels  One sentinel's client.
     * @param  (Closure(array<array-key, mixed>): Redis)|null  $clients  A data-node client.
     * @param  MonotonicClock  $clock  Measures and paces the retry budget.
     */
    public function __construct(
        private readonly LoggerInterface $logger,
        ?Closure $sentinels = null,
        ?Closure $clients = null,
        private readonly MonotonicClock $clock = new SystemClock,
    ) {
        $this->sentinelClients = new SentinelClientFactory;
        $this->sentinels = $sentinels ?? $this->sentinelClients->make(...);
        $this->clients = $clients ?? $this->createClient(...);
        $this->nodes = new WeakMap;
    }

    /**
     * Connect to the current master.
     *
     * The connection gets a client factory that rediscovers the master; only the first attempt of each connect()
     * passes `false`, which lets it use the cached address. Laravel's closure pins the address it started with,
     * the old master after a failover. Given the client in use, the factory hands it back if its node is still the
     * master, so that the connection can tell whether the master has moved.
     *
     * @param  array<string, mixed>  $config  A `database.redis.*` connection entry.
     * @param  array<string, mixed>  $options  The `database.redis.options` array.
     *
     * @throws SentinelConfigurationException When the configuration is unusable.
     * @throws SentinelDiscoveryException When no sentinel answers.
     * @throws SentinelFailoverException When the retry budget is spent, or at the first failover while retries are suppressed.
     * @throws RedisException When the master refuses setup for a reason that is not a failover, such as a wrong password.
     * @throws RuntimeException When phpredis is missing or older than the package supports.
     */
    #[\Override]
    public function connect(array $config, array $options): PhpRedisSentinelConnection
    {
        PhpRedisVersion::refuseOlder(phpversion('redis'));

        $formattedOptions = $config['options'] ?? [];
        unset($config['options']);

        if (! is_array($formattedOptions)) {
            throw new SentinelConfigurationException(sprintf('options must be an array, %s given.', get_debug_type($formattedOptions)));
        }

        self::refuseAddressIn("the connection's options", $formattedOptions);
        self::refuseAddressIn('the global Redis options', $options);
        ConnectionSettings::refuseSentinelKeysIn("the connection's options", $formattedOptions);
        ConnectionSettings::refuseSentinelKeysIn('the global Redis options', $options);
        ConnectionSettings::refuseUnknownSentinelKeys($config);
        self::refuseCommandRetries($config);

        if (isset($config['prefix'])) {
            $formattedOptions['prefix'] = $config['prefix'];
        }

        $service = ConnectionSettings::string($config, 'sentinel_service', 'mymaster');
        $hosts = $this->sentinelClients->parseHosts(ConnectionSettings::hostList($config));
        $sentinelTimeout = ConnectionSettings::sentinelTimeout($config);
        $checkInterval = ConnectionSettings::wholeNumber($config, 'sentinel_check_interval', 1000, 'milliseconds');
        $cacheKey = self::masterCacheKey($service, $hosts, $config);

        // Read once, from the merge the client is built from, so a bad value fails here and not at a failover.
        $merged = array_merge($config, $options, $formattedOptions);
        $timeout = ConnectionSettings::dataNodeTimeout($merged, 'timeout');
        $readTimeout = ConnectionSettings::dataNodeTimeout($merged, 'read_timeout');

        // phpredis would reconnect a socket closed while idle to the same address, after a graceful failover the
        // demoted master; without its reconnects the close fails the next command, and the retry rediscovers.
        // Overrides any configured value: Laravel's stock config sets 3, which cannot be told from a chosen 3.
        $clientConfig = ['max_retries' => 0, 'timeout' => $timeout, 'read_timeout' => $readTimeout]
            + array_merge(self::withoutDiscoveryKeys($config), $options, $formattedOptions);

        $policy = SentinelRetryPolicy::fromConfig($config, $this->logger, $this->clock);

        $check = $checkInterval === 0 ? null : self::$masterChecks["{$cacheKey}|{$checkInterval}|{$sentinelTimeout}"]
            ??= new MasterCheck($hosts, $checkInterval, $sentinelTimeout, $this->clock);

        $connector = function (bool $refresh = true, ?RecoveryDeadline $deadline = null, ?Redis $current = null) use (
            $config, $clientConfig, $service, $hosts, $sentinelTimeout, $cacheKey, $timeout, $readTimeout, $policy, $check,
        ): Redis {
            $failures = [];

            foreach ($this->namedMasters($config, $service, $hosts, $sentinelTimeout, $cacheKey, $refresh, $deadline) as [$host, $port]) {
                if ($current !== null && ($this->nodes[$current] ?? null) === [$host, $port]) {
                    return $current;
                }

                try {
                    // Sentinels that name different nodes disagree, so a second node is checked on a first attempt too.
                    $client = $this->openClient(
                        $host, $port, $clientConfig, $timeout, $readTimeout, $deadline, checkRole: $refresh || $failures !== [],
                    );
                } catch (Throwable $exception) {
                    // A cache hit skips the role check, so an address whose client failed must not be served again.
                    if ((self::$resolvedMasters[$cacheKey] ?? null) === [$host, $port]) {
                        unset(self::$resolvedMasters[$cacheKey]);
                    }

                    if (! $policy->isRetryable($exception)) {
                        throw $exception;
                    }

                    $failures["{$host}:{$port}"] = $exception;

                    continue;
                }

                self::$resolvedMasters[$cacheKey] = $this->nodes[$client] = [$host, $port];
                $check?->foundOn([$host, $port]);

                return $client;
            }

            throw self::noUsableMaster($service, $failures);
        };

        $ask = fn (string $host, int $port, RecoveryDeadline $deadline): ?array => $this->masterNamedBy(
            $host, $port, $config, $service, $sentinelTimeout, $deadline,
        );

        $open = function (string $host, int $port, RecoveryDeadline $deadline) use ($clientConfig, $cacheKey, $timeout, $readTimeout): Redis {
            $client = $this->openClient($host, $port, $clientConfig, $timeout, $readTimeout, $deadline, checkRole: true);

            self::$resolvedMasters[$cacheKey] = $this->nodes[$client] = [$host, $port];

            return $client;
        };

        // The first attempt may use the cached address; every retry rediscovers, so a stale entry costs one attempt.
        $refresh = false;

        $client = $policy->run(
            function (?RecoveryDeadline $deadline) use ($connector, &$refresh): Redis {
                return $connector($refresh, $deadline);
            },
            // The rediscovery happens in the next attempt, whose own failure says why it failed.
            function () use (&$refresh): ?string {
                $refresh = true;

                return null;
            },
            'connect',
        );

        // Read as sendSetupCommands() reads it, from the merge every client is built from.
        return new PhpRedisSentinelConnection(
            $client, $connector, self::withoutDiscoveryKeys($config), $policy, $this->logger, ! empty($merged['name']),
            $check === null ? null : fn (Redis $client): Redis => $check->follow($client, $this->nodes[$client] ?? null, $ask, $open),
        );
    }

    /**
     * The configuration without the keys only discovery reads.
     *
     * @param  array<string, mixed>  $config
     * @return array<string, mixed>
     */
    private static function withoutDiscoveryKeys(array $config): array
    {
        return array_diff_key($config, array_flip(self::SENTINEL_CONFIG_KEYS));
    }

    /**
     * Refuse an address in an options array: both are merged over the discovered master, as Laravel lets options
     * override the connection.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array sets `host` or `port`, even to null.
     */
    private static function refuseAddressIn(string $place, array $options): void
    {
        foreach (['host', 'port'] as $key) {
            if (array_key_exists($key, $options)) {
                throw new SentinelConfigurationException(
                    "{$key} must not be set in {$place}: it would replace the master the sentinels name."
                );
            }
        }
    }

    /**
     * Refuse a `command_retries` that asks for something: on a standalone connection Laravel's command() loop reads
     * it, but a Sentinel connection retries through the package's own loop, so it would have no effect.
     *
     * Null and 0 are Laravel's default and ask for nothing, so they pass: a config that builds Sentinel and
     * standalone connections from one shared array carries them. A numeric string counts by its value, as `env()` returns one.
     * Inside `options` the key is not read here: only a Cluster connection reads it there.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is anything but null or a numeric 0.
     */
    private static function refuseCommandRetries(array $config): void
    {
        $value = $config['command_retries'] ?? null;

        if ($value === null || (is_numeric($value) && (float) $value === 0.0)) {
            return;
        }

        throw new SentinelConfigurationException(sprintf(
            'command_retries has no effect on a Sentinel connection, %s given: the package retries failovers itself,'
            .' so set retry_attempts instead, or leave command_retries at 0.',
            is_scalar($value) ? var_export($value, true) : get_debug_type($value),
        ));
    }

    /**
     * Sentinel manages a master and its replicas, never a Redis Cluster.
     *
     * Only a guard: the manager never calls it, since the topology connector hands every Cluster to Laravel's own
     * connector. Kept because the method is inherited, and would otherwise build a Cluster when this connector is
     * driven directly.
     *
     * @param  array<array-key, mixed>  $config
     * @param  array<array-key, mixed>  $clusterOptions
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException Always.
     */
    #[\Override]
    public function connectToCluster(array $config, array $clusterOptions, array $options): never
    {
        throw new SentinelConfigurationException(
            'A Sentinel connection cannot be a Redis Cluster: define the cluster under `clusters`, without sentinel_hosts.'
        );
    }

    /**
     * A client of the node, set up, and verified as the master if asked to.
     *
     * Setup runs under timeouts cut to the deadline; the configured read timeout returns afterward.
     *
     * @param  array<array-key, mixed>  $config  The configuration of the client, without the node's address.
     * @param  float  $timeout  The configured connect timeout.
     * @param  float  $readTimeout  The configured read timeout.
     *
     * @throws Throwable When the node cannot be reached, refuses the setup or is not the master.
     */
    private function openClient(
        string $host,
        int $port,
        array $config,
        float $timeout,
        float $readTimeout,
        ?RecoveryDeadline $deadline,
        bool $checkRole,
    ): Redis {
        $client = ($this->clients)($this->clampClientTimeouts(
            ['host' => $host, 'port' => $port] + array_diff_key($config, self::SETUP_COMMAND_KEYS), $timeout, $readTimeout, $deadline,
        ));

        try {
            $this->sendSetupCommands($client, $config, $readTimeout, $deadline, "{$host}:{$port}");

            if ($checkRole) {
                $this->stage($client, $readTimeout, $deadline, "the role check of [{$host}:{$port}]", function () use ($client, $host, $port): void {
                    $this->assertMaster($client, $host, $port);
                });
            }
        } finally {
            if ($deadline !== null) {
                $client->setOption(Redis::OPT_READ_TIMEOUT, $readTimeout);
            }
        }

        return $client;
    }

    /**
     * AUTH, SELECT and CLIENT SETNAME, with rules copied from Laravel's PhpRedisConnector::createClient().
     *
     * Replies are ignored, as in Laravel. The commands follow the local options rather than running among them,
     * which changes nothing: their arguments are never serialized, compressed or prefixed.
     *
     * @param  array<array-key, mixed>  $config
     * @param  float  $readTimeout  The configured read timeout, which each stage's read is cut from.
     *
     * @throws SentinelDiscoveryException Retryable: the deadline was spent before a stage started.
     * @throws SentinelConfigurationException When a credential or the database is not a scalar.
     */
    private function sendSetupCommands(Redis $client, array $config, float $readTimeout, ?RecoveryDeadline $deadline, string $node): void
    {
        if (! empty($config['password'])) {
            $credentials = self::credentials($config);

            $this->stage($client, $readTimeout, $deadline, "AUTH on [{$node}]", static function () use ($client, $credentials): void {
                $client->auth($credentials);
            });
        }

        if (isset($config['database'])) {
            $database = ConnectionSettings::int($config, 'database', 0);

            $this->stage($client, $readTimeout, $deadline, "SELECT on [{$node}]", static function () use ($client, $database): void {
                $client->select($database);
            });
        }

        if (! empty($config['name'])) {
            $name = $config['name'];

            $this->stage($client, $readTimeout, $deadline, "CLIENT SETNAME on [{$node}]", static function () use ($client, $name): void {
                $client->client('SETNAME', $name);
            });
        }
    }

    /**
     * One setup round trip: refused once the deadline is spent, otherwise its read waits at most what is left.
     *
     * @param  float  $readTimeout  The configured read timeout, cut to what the deadline has left.
     * @param  Closure(): void  $run
     *
     * @throws SentinelDiscoveryException Retryable, so the retry policy decides; on a spent budget it gives up.
     */
    private function stage(Redis $client, float $readTimeout, ?RecoveryDeadline $deadline, string $name, Closure $run): void
    {
        if ($deadline !== null) {
            if ($deadline->spent()) {
                throw new SentinelDiscoveryException(
                    "The recovery deadline was spent before {$name}",
                    anySentinelAnswered: true,
                );
            }

            $client->setOption(Redis::OPT_READ_TIMEOUT, $deadline->clamp($readTimeout));
        }

        $run();
    }

    /**
     * The AUTH argument: [username, password], or the password alone; phpredis reads an array one as [user, pass].
     *
     * Scalars are cast to strings exactly as phpredis would convert them, so the bytes sent are unchanged.
     *
     * @param  array<array-key, mixed>  $config
     * @return string|array<array-key, string>
     *
     * @throws SentinelConfigurationException When a credential is not a scalar.
     */
    private static function credentials(array $config): string|array
    {
        $username = $config['username'] ?? null;
        $password = $config['password'] ?? null;

        if ($username !== null && $username !== '' && is_string($password)) {
            return [ConnectionSettings::stringValue($username, 'username'), $password];
        }

        if (is_array($password)) {
            return array_map(static fn (mixed $part): string => ConnectionSettings::stringValue($part, 'password'), $password);
        }

        return ConnectionSettings::stringValue($password, 'password');
    }

    /**
     * Reject a rediscovered node that is not the master yet.
     *
     * Only on rediscovery, and once sentinels disagree, so the happy path costs nothing: sentinels switch before the
     * old master finishes demoting, and a replica answers reads, so the mistake would otherwise stay hidden until the
     * next write.
     *
     * @throws SentinelDiscoveryException Retryable: the promotion has not landed yet.
     */
    private function assertMaster(Redis $client, string $host, int $port): void
    {
        $node = "{$host}:{$port}";

        try {
            $info = $client->info('replication');
        } catch (RedisException $exception) {
            throw new SentinelDiscoveryException(
                "Could not verify the role of the discovered Redis master [{$node}]: {$exception->getMessage()}",
                anySentinelAnswered: true,
            );
        }

        $role = is_array($info) ? ($info['role'] ?? null) : null;

        if ($role !== 'master') {
            throw new SentinelDiscoveryException(
                "The node the sentinels named as master [{$node}] reports role:".(is_string($role) ? $role : 'unknown')
                .' - the promotion has not landed yet.',
                anySentinelAnswered: true,
            );
        }
    }

    /**
     * The master addresses the sentinels name, each once, asking the configured hosts in order.
     *
     * The next sentinel is asked only when the caller wants another address, and it stops at the first node it can
     * use, so most often one is asked. A sentinel that was cut off during a failover goes on naming the old master,
     * and the next one may know better.
     *
     * Unreachable and unaware sentinels are skipped; when none names a master, the exception names every host tried
     * and records whether any answered, which separates an election from an outage.
     * Under a deadline each probe waits at most what is left, and once nothing is left the rest are named as not tried.
     * Only reads the cache: the caller writes it once the node's client is built and, on a rediscovery, verified.
     * A cached address comes alone, since it is a retry that rediscovers.
     *
     * @param  array<string, mixed>  $config
     * @param  list<array{0: string, 1: int}>  $hosts  The sentinels, parsed.
     * @param  float  $sentinelTimeout  Each probe's connect and read timeout, as configured.
     * @return Generator<int, array{0: string, 1: int}>
     *
     * @throws SentinelDiscoveryException When no sentinel names a usable master.
     * @throws SentinelConfigurationException When no sentinel host is configured, or a setting is malformed.
     */
    private function namedMasters(
        array $config,
        string $service,
        array $hosts,
        float $sentinelTimeout,
        string $cacheKey,
        bool $refresh,
        ?RecoveryDeadline $deadline,
    ): Generator {
        if (! $refresh && isset(self::$resolvedMasters[$cacheKey])) {
            yield self::$resolvedMasters[$cacheKey];

            return;
        }

        if ($hosts === []) {
            throw new SentinelConfigurationException('No Redis sentinel hosts configured: set sentinel_hosts.');
        }

        $named = [];
        $failures = [];
        $answered = false;
        $wentAway = 0;

        foreach ($hosts as [$host, $port]) {
            if ($deadline?->spent()) {
                $failures[] = "{$host}:{$port} (not tried: the recovery deadline was spent)";

                continue;
            }

            try {
                $address = ($this->sentinels)($host, $port, $this->clampSentinelTimeout($config, $sentinelTimeout, $deadline))
                    ->getMasterAddrByName($service);
            } catch (RedisException $exception) {
                $failures[] = "{$host}:{$port} ({$exception->getMessage()})";
                $wentAway += str_contains($exception->getMessage(), 'went away') ? 1 : 0;

                continue;
            }

            $answered = true;

            // A late answer may name a good master, but a client built from it could only overrun the deadline.
            if ($deadline?->spent()) {
                $failures[] = "{$host}:{$port} (answered after the recovery deadline was spent)";

                continue;
            }

            $master = self::usableAddress($address);

            if ($master === null) {
                $failures[] = "{$host}:{$port} (no usable master known for service [{$service}])";

                continue;
            }

            if (! in_array($master, $named, true)) {
                $named[] = $master;

                yield $master;
            }
        }

        if ($named === []) {
            throw new SentinelDiscoveryException(sprintf(
                'Unable to resolve the Redis master for service [%s] from any configured sentinel: %s%s',
                $service,
                implode('; ', $failures),
                self::tlsHint($config, $wentAway === count($hosts)),
            ), anySentinelAnswered: $answered);
        }
    }

    /**
     * The master one sentinel names, or null when it names none or does not answer.
     *
     * @param  array<string, mixed>  $config
     * @return array{0: string, 1: int}|null
     */
    private function masterNamedBy(
        string $host,
        int $port,
        array $config,
        string $service,
        float $sentinelTimeout,
        RecoveryDeadline $deadline,
    ): ?array {
        try {
            return self::usableAddress(($this->sentinels)($host, $port, $this->clampSentinelTimeout($config, $sentinelTimeout, $deadline))
                ->getMasterAddrByName($service));
        } catch (Throwable) {
            return null;
        }
    }

    /**
     * What an attempt fails with when no node the sentinels name can be used: the node's own failure when they name
     * one, otherwise an exception that names each node with its failure.
     *
     * @param  array<string, Throwable>  $failures  Each node's failure, by its address.
     */
    private static function noUsableMaster(string $service, array $failures): Throwable
    {
        if (count($failures) === 1) {
            return array_values($failures)[0];
        }

        return new SentinelDiscoveryException(sprintf(
            'No Redis master the sentinels name for service [%s] can be used: %s',
            $service,
            implode('; ', array_map(
                static fn (string $node, Throwable $failure): string => "{$node} ({$failure->getMessage()})",
                array_keys($failures),
                $failures,
            )),
        ), anySentinelAnswered: true);
    }

    /**
     * The hint a discovery failure ends with when every sentinel went away and sentinel TLS is configured; otherwise
     * empty. RedisSentinel reports a failed TLS handshake as "went away", as it does a sentinel that is down.
     *
     * @param  array<string, mixed>  $config
     */
    private static function tlsHint(array $config, bool $everySentinelWentAway): string
    {
        return $everySentinelWentAway && self::usesSentinelTls($config)
            ? '; with sentinel TLS configured, a failed handshake reads the same way: check that sentinel_context'
                .' trusts the sentinels\' certificates and matches the name they are for'
            : '';
    }

    /**
     * Whether the sentinels are reached over TLS: a scheme or SSL options for them, either of which turns it on.
     *
     * @param  array<string, mixed>  $config
     */
    private static function usesSentinelTls(array $config): bool
    {
        return ConnectionSettings::string($config, 'sentinel_scheme', '') !== '' || isset($config['sentinel_context']);
    }

    /**
     * The master cache key: the service, the sentinel endpoints and a hash of how the sentinels are reached, their
     * credentials and TLS settings.
     *
     * A cache hit asks no sentinel, so connections that differ only in those must not share an entry: one with a wrong
     * password or CA, or no TLS at all, would work until its first rediscovery, during a failover. Only a hash of them
     * goes into the key, never the values. The context is hashed as configured, so two forms of the same options cost
     * one discovery more.
     *
     * @param  list<array{0: string, 1: int}>  $hosts  The sentinels, parsed.
     * @param  array<string, mixed>  $config
     *
     * @throws SentinelConfigurationException When a credential or the scheme is not a scalar, or the username holds
     *                                        whitespace.
     */
    private static function masterCacheKey(string $service, array $hosts, array $config): string
    {
        $access = hash('sha256', serialize([
            ConnectionSettings::sentinelUsername($config),
            ConnectionSettings::string($config, 'sentinel_password', ''),
            ConnectionSettings::string($config, 'sentinel_scheme', ''),
            $config['sentinel_context'] ?? null,
        ]));

        return $service
            .'|'.implode(',', array_map(static fn (array $host): string => "{$host[0]}:{$host[1]}", $hosts))
            .'|'.$access;
    }

    /**
     * A sentinel's answer as [host, port], or null when it names no usable master.
     *
     * An empty host or an illegal port would only fail later, inside the client, so it counts as no master known.
     *
     * @return array{0: string, 1: int}|null
     */
    private static function usableAddress(mixed $address): ?array
    {
        if (! is_array($address) || ! isset($address[0], $address[1])
            || ! is_scalar($address[0]) || ! is_numeric($address[1])) {
            return null;
        }

        $host = (string) $address[0];
        $port = (int) $address[1];

        return $host === '' || $port < 1 || $port > 65535 ? null : [$host, $port];
    }

    /**
     * The configuration a sentinel client is built from, its probe timeout cut to what the deadline has left.
     *
     * @param  array<string, mixed>  $config
     * @return array<string, mixed>
     */
    private function clampSentinelTimeout(array $config, float $sentinelTimeout, ?RecoveryDeadline $deadline): array
    {
        $config['sentinel_timeout'] = $deadline?->clamp($sentinelTimeout) ?? $sentinelTimeout;

        return $config;
    }

    /**
     * The data node's connect and read timeouts cut to what the deadline has left.
     *
     * @param  array<array-key, mixed>  $config
     * @return array<array-key, mixed>
     */
    private function clampClientTimeouts(array $config, float $timeout, float $readTimeout, ?RecoveryDeadline $deadline): array
    {
        if ($deadline !== null) {
            $config['timeout'] = $deadline->clamp($timeout);
            $config['read_timeout'] = $deadline->clamp($readTimeout);
        }

        return $config;
    }
}
