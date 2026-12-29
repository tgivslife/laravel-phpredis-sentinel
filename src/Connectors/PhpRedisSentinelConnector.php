<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connectors;

use Closure;
use Illuminate\Redis\Connectors\PhpRedisConnector;
use Psr\Log\LoggerInterface;
use Redis;
use RedisException;
use RedisSentinel;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Discovery\MasterCheck;
use Tgi\LaravelPhpRedisSentinel\Discovery\MasterResolver;
use Tgi\LaravelPhpRedisSentinel\Discovery\SentinelClientFactory;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MonotonicClock;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryLogger;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Recovery\SystemClock;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\PhpRedisVersion;
use Tgi\LaravelPhpRedisSentinel\Support\SentinelConfiguration;
use Throwable;
use WeakMap;

/**
 * Opens a phpredis connection to whichever node the sentinels currently name as master.
 *
 * The reasons behind each step are in docs/how-it-works.md.
 *
 * @internal
 */
class PhpRedisSentinelConnector extends PhpRedisConnector
{
    /**
     * Configuration keys consumed by discovery, removed before a data-node client is built.
     *
     * RedisManager has normally parsed `url` already; it is here for a caller that drives the connector directly.
     *
     * @var list<string>
     */
    protected const array SENTINEL_CONFIG_KEYS = [
        'url',
        ...ConnectionSettings::SENTINEL_SETTINGS,
        ...ConnectionSettings::RETRY_SETTINGS,
    ];

    /**
     * Settings removed from the config Laravel's createClient() receives, because the connector sends their commands
     * itself: password (AUTH), database (SELECT) and name (CLIENT SETNAME).
     *
     * @var array<string, true>
     */
    protected const array SETUP_COMMAND_KEYS = ['password' => true, 'database' => true, 'name' => true];

    protected readonly RecoveryLogger $logger;

    protected readonly SentinelClientFactory $sentinelClients;

    protected readonly MasterResolver $resolver;

    /**
     * @var Closure(array<array-key, mixed>): Redis
     */
    protected readonly Closure $clients;

    /**
     * The address each client was opened on, as the sentinels named it. phpredis would reconnect a closed client to
     * answer getHost().
     *
     * @var WeakMap<Redis, array{0: string, 1: int}>
     */
    protected readonly WeakMap $nodes;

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
        LoggerInterface $logger,
        ?Closure $sentinels = null,
        ?Closure $clients = null,
        protected readonly MonotonicClock $clock = new SystemClock,
    ) {
        $this->logger = new RecoveryLogger($logger);
        $this->sentinelClients = new SentinelClientFactory;
        $this->resolver = new MasterResolver($sentinels ?? $this->sentinelClients->make(...), $clock);
        $this->clients = $clients ?? $this->createClient(...);
        $this->nodes = new WeakMap;
    }

    /**
     * Connect to the current master.
     *
     * The connection gets a client factory that rediscovers the master, as Laravel's pins the address it started with.
     *
     * @param  array<string, mixed>  $config  A `database.redis.*` connection entry.
     * @param  array<string, mixed>  $options  The `database.redis.options` array.
     *
     * @throws SentinelConfigurationException When the configuration is unusable.
     * @throws SentinelDiscoveryException When no sentinel answers.
     * @throws SentinelFailoverException When the retry budget is spent, or at the first failover with retries disabled.
     * @throws RedisException When the master refuses the setup for another reason, such as a wrong password.
     * @throws RuntimeException When phpredis is missing or older than the package supports.
     */
    #[\Override]
    public function connect(array $config, array $options): PhpRedisSentinelConnection
    {
        PhpRedisVersion::ensureSupported(phpversion('redis'));

        $settings = $this->readSettings($config, $options);
        $policy = SentinelRetryPolicy::fromConfig($config, $this->logger, $this->clock);
        $check = $this->resolver->check($settings);

        $connector = fn (
            bool $refresh = true, ?RecoveryDeadline $deadline = null, ?Redis $current = null, ?int $selected = null,
        ): Redis => $this->connectToMaster($settings, $policy, $check, $refresh, $deadline, $current, $selected);

        return new PhpRedisSentinelConnection(
            $this->firstClient($connector, $policy),
            $connector,
            static::withoutDiscoveryKeys($settings->config),
            $policy,
            $this->logger,
            named: ! empty($settings->clientConfig['name']),
            follow: $check === null ? null : $this->follower($settings, $check),
            subscriptionTimeout: $settings->subscriptionTimeout,
        );
    }

    /**
     * Read and check the settings, all of them before anything is contacted.
     *
     * @param  array<string, mixed>  $config
     * @param  array<string, mixed>  $options
     *
     * @throws SentinelConfigurationException When one is unusable, or set where it is not read.
     */
    protected function readSettings(array $config, array $options): SentinelConfiguration
    {
        $formattedOptions = $config['options'] ?? [];
        unset($config['options']);

        if (! is_array($formattedOptions)) {
            throw new SentinelConfigurationException(sprintf('options must be an array, %s given.', get_debug_type($formattedOptions)));
        }

        static::ensureNoAddressIn("the connection's options", $formattedOptions);
        static::ensureNoAddressIn('the global Redis options', $options);
        ConnectionSettings::ensureNoSentinelKeysIn("the connection's options", $formattedOptions);
        ConnectionSettings::ensureNoSentinelKeysIn('the global Redis options', $options);
        ConnectionSettings::ensureNoRetryKeysIn("the connection's options", $formattedOptions);
        ConnectionSettings::ensureNoRetryKeysIn('the global Redis options', $options);
        ConnectionSettings::ensureSentinelKeysAreKnown($config);
        ConnectionSettings::ensureRetryKeysAreKnown($config);
        // Read by the connection, when a write may have run; checked here, so that a bad value fails before that.
        ConnectionSettings::commandRetries($config);

        if (isset($config['prefix'])) {
            $formattedOptions['prefix'] = $config['prefix'];
        }

        $service = ConnectionSettings::sentinelService($config);
        $hosts = $this->sentinelClients->parseHosts(ConnectionSettings::hostList($config));
        $sentinelTimeout = ConnectionSettings::sentinelTimeout($config);
        $checkInterval = ConnectionSettings::wholeNumber($config, 'sentinel_check_interval', 1000, 'milliseconds');
        $subscriptionTimeout = ConnectionSettings::subscriptionTimeout($config);
        $cacheKey = MasterResolver::cacheKey($service, $hosts, $config);

        $clientConfig = array_merge(
            static::withoutUnsetValues(static::withoutDiscoveryKeys($config)),
            static::withoutUnsetValues($options),
            static::withoutUnsetValues($formattedOptions),
        );
        $timeout = ConnectionSettings::dataNodeTimeout($clientConfig, 'timeout');
        $readTimeout = ConnectionSettings::dataNodeTimeout($clientConfig, 'read_timeout');
        // Read again when a client is opened; checked here, so that a bad value fails before anything is contacted.
        static::credentials($clientConfig);
        ConnectionSettings::database($clientConfig);
        ConnectionSettings::scheme($clientConfig, 'scheme');

        // Whatever is configured: phpredis's own reconnects go to the same address, after a failover the old master's.
        $clientConfig = ['max_retries' => 0, 'timeout' => $timeout, 'read_timeout' => $readTimeout] + $clientConfig;

        return new SentinelConfiguration(
            $config, $service, $hosts, $sentinelTimeout, $checkInterval, $cacheKey, $clientConfig, $timeout, $readTimeout,
            $subscriptionTimeout,
        );
    }

    /**
     * The client a connection starts with, opened through the retry loop.
     *
     * The first attempt may use the cached address; every retry rediscovers, so a stale entry costs one attempt.
     *
     * @param  Closure(bool=, ?RecoveryDeadline=, ?Redis=, ?int=): Redis  $connector
     */
    protected function firstClient(Closure $connector, SentinelRetryPolicy $policy): Redis
    {
        $refresh = false;

        return $policy->run(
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
    }

    /**
     * What the connection asks now and then whether the master has moved: it hands back the client in use, or one of
     * the new master, on the database it is given.
     *
     * @return Closure(Redis, ?int=): Redis
     */
    protected function follower(SentinelConfiguration $settings, MasterCheck $check): Closure
    {
        $ask = function (string $host, int $port, RecoveryDeadline $deadline) use ($settings): ?array {
            try {
                return $this->resolver->namedBy($settings, $host, $port, $deadline);
            } catch (Throwable) {
                return null;
            }
        };

        return fn (Redis $client, ?int $selected = null): Redis => $check->follow(
            $client,
            $this->nodes[$client] ?? null,
            $ask,
            fn (string $host, int $port, RecoveryDeadline $deadline): Redis => $this->openClient(
                $settings, $host, $port, $deadline, checkRole: true, selected: $selected,
            ),
        );
    }

    /**
     * A client of the master, the first node the sentinels name that can be used; or the client in use, if that node is
     * the one it is on.
     *
     * @param  bool  $refresh  Whether to ask the sentinels even when the address is cached, and check the node's role.
     * @param  Redis|null  $current  The client in use, if it may be handed back.
     * @param  int|null  $selected  The database the client it replaces was on; null for the configured one.
     *
     * @throws Throwable When no node can be used; a failure that is not failover-class at once.
     */
    protected function connectToMaster(
        SentinelConfiguration $settings,
        SentinelRetryPolicy $policy,
        ?MasterCheck $check,
        bool $refresh,
        ?RecoveryDeadline $deadline,
        ?Redis $current,
        ?int $selected,
    ): Redis {
        $failures = [];

        foreach ($this->resolver->candidates($settings, $refresh, $deadline) as [$host, $port]) {
            if ($current !== null && ($this->nodes[$current] ?? null) === [$host, $port]) {
                return $current;
            }

            try {
                // Sentinels that name different nodes disagree, so a second node is checked on a first attempt too.
                $client = $this->openClient(
                    $settings, $host, $port, $deadline, checkRole: $refresh || $failures !== [], selected: $selected,
                );
            } catch (Throwable $exception) {
                $this->resolver->forget($settings, $host, $port);

                if (! $policy->isRetryable($exception)) {
                    throw $exception;
                }

                $failures[] = ["{$host}:{$port}", $exception];

                continue;
            }

            $check?->foundOn([$host, $port]);

            return $client;
        }

        throw MasterResolver::unusable($settings->service, $failures);
    }

    /**
     * The configuration without the keys only discovery reads.
     *
     * @param  array<string, mixed>  $config
     * @return array<string, mixed>
     */
    protected static function withoutDiscoveryKeys(array $config): array
    {
        return array_diff_key($config, array_flip(static::SENTINEL_CONFIG_KEYS));
    }

    /**
     * The settings without a `scheme` or a `database` that has no value, as an env() that is not set gives.
     *
     * Merged over the connection, one in the options would turn its TLS off, so that the password goes out unencrypted,
     * or leave it on database 0. An empty scheme has no value either; an empty database is refused later.
     *
     * @param  array<array-key, mixed>  $settings
     * @return array<array-key, mixed>
     */
    protected static function withoutUnsetValues(array $settings): array
    {
        if (in_array($settings['scheme'] ?? null, [null, '', false], true)) {
            unset($settings['scheme']);
        }

        if (! isset($settings['database'])) {
            unset($settings['database']);
        }

        return $settings;
    }

    /**
     * Ensure an options array holds no address: both arrays are merged over the discovered master, as Laravel lets
     * options override the connection.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array sets `host` or `port`, even to null.
     */
    protected static function ensureNoAddressIn(string $place, array $options): void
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
     * Refuse a Redis Cluster, which Sentinel never manages.
     *
     * Only a guard for a caller that drives this connector directly: the topology connector never calls it.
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
     * A client of the node, set up, verified as the master if asked to, and the one cached from then on.
     *
     * Setup runs under timeouts cut to the deadline; the configured read timeout returns afterward.
     *
     * @param  int|null  $selected  The database the client it replaces was on; null for the configured one.
     *
     * @throws Throwable When the node cannot be reached, refuses the setup or is not the master.
     */
    protected function openClient(
        SentinelConfiguration $settings,
        string $host,
        int $port,
        ?RecoveryDeadline $deadline,
        bool $checkRole,
        ?int $selected = null,
    ): Redis {
        // With a scheme set, Laravel looks for one in the host too, and would take the start of an IPv6 address for it.
        $address = isset($settings->clientConfig['scheme']) && str_contains($host, ':') ? "[{$host}]" : $host;

        $client = ($this->clients)($this->clampClientTimeouts(
            ['host' => $address, 'port' => $port] + array_diff_key($settings->clientConfig, static::SETUP_COMMAND_KEYS), $settings, $deadline,
        ));

        try {
            $this->sendSetupCommands($client, $settings, $deadline, "{$host}:{$port}", $selected);

            if ($checkRole) {
                $this->stage($client, $settings->readTimeout, $deadline, "the role check of [{$host}:{$port}]", function () use ($client, $host, $port): void {
                    $this->assertMaster($client, $host, $port);
                });
            }
        } finally {
            if ($deadline !== null) {
                $client->setOption(Redis::OPT_READ_TIMEOUT, $settings->readTimeout);
            }
        }

        $this->nodes[$client] = [$host, $port];
        $this->resolver->remember($settings, $host, $port);

        return $client;
    }

    /**
     * Send AUTH, SELECT and CLIENT SETNAME, by the rules of Laravel's PhpRedisConnector::createClient().
     *
     * @param  int|null  $selected  The database to select instead of the configured one.
     *
     * @throws SentinelDiscoveryException Retryable: the deadline was spent before a stage started, or the node refused
     *                                    the database the connection was on.
     * @throws SentinelConfigurationException When a credential is not a scalar, or the node refused the configured
     *                                        database.
     */
    protected function sendSetupCommands(Redis $client, SentinelConfiguration $settings, ?RecoveryDeadline $deadline, string $node, ?int $selected): void
    {
        $config = $settings->clientConfig;
        $readTimeout = $settings->readTimeout;

        $credentials = static::credentials($config);

        if ($credentials !== null) {
            $this->stage($client, $readTimeout, $deadline, "AUTH on [{$node}]", static function () use ($client, $credentials): void {
                $client->auth($credentials);
            });
        }

        $configured = ConnectionSettings::database($config);

        if ($configured !== null || $selected > 0) {
            $database = $selected ?? $configured;

            $this->stage($client, $readTimeout, $deadline, "SELECT on [{$node}]", static function () use ($client, $database, $selected, $node): void {
                if ($client->select($database) !== false) {
                    return;
                }

                // Laravel ignores it. The client would stay on database 0, or on the one a pooled socket was left on,
                // and the next write would go there.
                throw $selected === null
                    ? new SentinelConfigurationException("The node [{$node}] refused database {$database}: {$client->getLastError()}")
                    : new SentinelDiscoveryException(
                        "The node [{$node}] refused database {$database}, which the connection was on: {$client->getLastError()}",
                        anySentinelAnswered: true,
                    );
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
    protected function stage(Redis $client, float $readTimeout, ?RecoveryDeadline $deadline, string $name, Closure $run): void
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
     * Null without a password, by Laravel's rule, for which '0' is none either.
     *
     * Scalars are cast to strings exactly as phpredis would convert them, so the bytes sent are unchanged.
     *
     * @param  array<array-key, mixed>  $config
     * @return string|array<array-key, string>|null
     *
     * @throws SentinelConfigurationException When a credential is not a scalar.
     */
    protected static function credentials(array $config): string|array|null
    {
        $username = $config['username'] ?? null;
        $password = $config['password'] ?? null;

        if (empty($password)) {
            return null;
        }

        if ($username !== null && $username !== '' && is_string($password)) {
            return [ConnectionSettings::stringValue($username, 'username'), $password];
        }

        if (is_array($password)) {
            return array_map(static fn (mixed $part): string => ConnectionSettings::stringValue($part, 'password'), $password);
        }

        return ConnectionSettings::stringValue($password, 'password');
    }

    /**
     * Reject a rediscovered node that is not the master yet, which would otherwise show only at the next write.
     *
     * @throws SentinelDiscoveryException Retryable: the promotion has not landed yet.
     */
    protected function assertMaster(Redis $client, string $host, int $port): void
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
     * The data node's connect and read timeouts cut to what the deadline has left.
     *
     * @param  array<array-key, mixed>  $config
     * @return array<array-key, mixed>
     */
    protected function clampClientTimeouts(array $config, SentinelConfiguration $settings, ?RecoveryDeadline $deadline): array
    {
        if ($deadline !== null) {
            $config['timeout'] = $deadline->clamp($settings->timeout);
            $config['read_timeout'] = $deadline->clamp($settings->readTimeout);
        }

        return $config;
    }
}
