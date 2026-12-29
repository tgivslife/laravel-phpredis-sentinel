<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Discovery;

use Closure;
use Generator;
use RedisException;
use RedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Recovery\MonotonicClock;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\SentinelConfiguration;
use Throwable;

/**
 * Finds the master by asking the sentinels, and keeps its address for the process.
 *
 * Whoever opens a client of a node they name tells it whether that worked, with remember() or forget().
 *
 * @internal
 */
class MasterResolver
{
    /**
     * The part of `sentinel_timeout` each sentinel gets at first: a fifth.
     */
    protected const int FIRST_TRY = 5;

    /**
     * Per-process master address cache: cacheKey() => [host, port].
     *
     * A stale entry costs one failed attempt, before the retry rediscovers.
     *
     * @var array<string, array{0: string, 1: int}>
     */
    protected static array $masters = [];

    /**
     * Per-process checks of the master, one for each cacheKey() and the settings that pace it, so that the connections
     * of a process share one.
     *
     * @var array<string, MasterCheck>
     */
    protected static array $checks = [];

    /**
     * Per-process order the sentinels are asked in, one for each cacheKey().
     *
     * @var array<string, SentinelOrder>
     */
    protected static array $orders = [];

    /**
     * @param  Closure(string, int, array<string, mixed>): RedisSentinel  $sentinels  One sentinel's client.
     * @param  MonotonicClock  $clock  Paces the checks of the master.
     */
    public function __construct(
        protected readonly Closure $sentinels,
        protected readonly MonotonicClock $clock,
    ) {}

    /**
     * The master cache key: the service, the sentinel endpoints and a hash of their credentials and TLS settings.
     *
     * Without that hash, a wrong password would go unnoticed until the first rediscovery, during a failover.
     *
     * @param  list<array{0: string, 1: int}>  $hosts  The sentinels, parsed.
     * @param  array<string, mixed>  $config
     *
     * @throws SentinelConfigurationException When a credential or the scheme is not a scalar, the username holds
     *                                        whitespace, or the context is not an array that can be serialized.
     */
    public static function cacheKey(string $service, array $hosts, array $config): string
    {
        $access = hash('sha256', serialize([
            ConnectionSettings::sentinelUsername($config),
            ConnectionSettings::string($config, 'sentinel_password', ''),
            ConnectionSettings::string($config, 'sentinel_scheme', ''),
            static::serializedContext($config),
        ]));

        return $service
            .'|'.implode(',', array_map(static fn (array $host): string => "{$host[0]}:{$host[1]}", $hosts))
            .'|'.$access;
    }

    /**
     * `sentinel_context` as text, for the cache key. PHP's own error, for a closure in it, would not name the setting.
     *
     * @param  array<string, mixed>  $config
     *
     * @throws SentinelConfigurationException When the context is not an array, or cannot be serialized.
     */
    protected static function serializedContext(array $config): string
    {
        $context = ConnectionSettings::sentinelContext($config);

        try {
            return serialize($context);
        } catch (Throwable $exception) {
            throw new SentinelConfigurationException(
                "sentinel_context must hold only values that can be serialized: {$exception->getMessage()}", previous: $exception,
            );
        }
    }

    /**
     * The nodes to try as the master: the cached one alone, or those the sentinels name, each once.
     *
     * The next sentinel is asked only when the caller wants another node. Each gets a part of the timeout at first,
     * and all of it only if half or more did not answer: under php-fpm, one that hangs holds up every request.
     *
     * @param  bool  $refresh  Whether to ask the sentinels even when the address is cached.
     * @return Generator<int, array{0: string, 1: int}>
     *
     * @throws SentinelDiscoveryException When no sentinel names a usable master.
     * @throws SentinelConfigurationException When no sentinel host is configured, or a setting is malformed.
     */
    public function candidates(SentinelConfiguration $settings, bool $refresh, ?RecoveryDeadline $deadline): Generator
    {
        if (! $refresh && isset(static::$masters[$settings->cacheKey])) {
            yield static::$masters[$settings->cacheKey];

            return;
        }

        if ($settings->hosts === []) {
            throw new SentinelConfigurationException('No Redis sentinel hosts configured: set sentinel_hosts.');
        }

        $order = static::order($settings);
        $named = [];
        $failures = [];

        foreach ([$settings->sentinelTimeout / static::FIRST_TRY, $settings->sentinelTimeout] as $timeout) {
            $failures = [];
            $silent = 0;

            foreach ($order->sentinels() as [$host, $port]) {
                try {
                    $master = $this->ask($settings, $host, $port, $timeout, $deadline);
                } catch (RedisException $exception) {
                    $failures[] = ["{$host}:{$port}", $exception];

                    // The resolver's own exception is about a sentinel that answered, or that was not asked.
                    if (! $exception instanceof SentinelDiscoveryException) {
                        $silent++;
                        $order->putLast($host, $port);
                    }

                    continue;
                }

                if (! in_array($master, $named, true)) {
                    $named[] = $master;

                    yield $master;
                }
            }

            // The few that answered may be wrong, so the others get all of the timeout too.
            if ($silent * 2 < count($settings->hosts) || $deadline?->spent()) {
                break;
            }
        }

        if ($named === []) {
            throw static::unresolved($settings, $failures);
        }
    }

    /**
     * The master one sentinel names, or null when it names none that can be used. Its probe timeout is cut to what the
     * deadline has left.
     *
     * @param  float|null  $timeout  How long to wait for it, in seconds; null for `sentinel_timeout`.
     * @return array{0: string, 1: int}|null
     *
     * @throws RedisException When it does not answer.
     */
    public function namedBy(SentinelConfiguration $settings, string $host, int $port, ?RecoveryDeadline $deadline, ?float $timeout = null): ?array
    {
        $timeout ??= $settings->sentinelTimeout;
        $config = $settings->config;
        $config['sentinel_timeout'] = $deadline?->clamp($timeout) ?? $timeout;

        return static::usableAddress(($this->sentinels)($host, $port, $config)->getMasterAddrByName($settings->service));
    }

    /**
     * Cache the node a client was opened on.
     */
    public function remember(SentinelConfiguration $settings, string $host, int $port): void
    {
        static::$masters[$settings->cacheKey] = [$host, $port];
    }

    /**
     * Drop a node whose client failed from the cache, if it is the one cached: a cache hit skips the role check, so its
     * address must not be served again.
     */
    public function forget(SentinelConfiguration $settings, string $host, int $port): void
    {
        if ((static::$masters[$settings->cacheKey] ?? null) === [$host, $port]) {
            unset(static::$masters[$settings->cacheKey]);
        }
    }

    /**
     * The process's check of the master for these settings, or null when it is turned off.
     */
    public function check(SentinelConfiguration $settings): ?MasterCheck
    {
        if ($settings->checkInterval === 0) {
            return null;
        }

        return static::$checks["{$settings->cacheKey}|{$settings->checkInterval}|{$settings->sentinelTimeout}"]
            ??= new MasterCheck(static::order($settings), $settings->checkInterval, $settings->sentinelTimeout, $this->clock);
    }

    /**
     * Flush the masters, the checks and the order of the sentinels kept for the process.
     */
    public static function flushState(): void
    {
        static::$masters = [];
        static::$checks = [];
        static::$orders = [];
    }

    /**
     * What an attempt fails with when no node the sentinels name can be used: an exception that names each node with
     * its failure, or the only node's own failure if that names it.
     *
     * phpredis does not say where a connect failed, and the address is in no setting.
     *
     * @param  list<array{0: string, 1: Throwable}>  $failures  Each node's address and failure.
     */
    public static function unusable(string $service, array $failures): Throwable
    {
        if (count($failures) === 1 && str_contains($failures[0][1]->getMessage(), $failures[0][0])) {
            return $failures[0][1];
        }

        return new SentinelDiscoveryException(sprintf(
            'No Redis master the sentinels name for service [%s] can be used: %s',
            $service,
            static::listFailures($failures),
        ), anySentinelAnswered: true);
    }

    /**
     * The process's order of the sentinels for these settings.
     */
    protected static function order(SentinelConfiguration $settings): SentinelOrder
    {
        return static::$orders[$settings->cacheKey] ??= new SentinelOrder($settings->hosts);
    }

    /**
     * The master one sentinel names, asked only while there is time left to use the answer.
     *
     * @param  float  $timeout  How long to wait for it, in seconds.
     * @return array{0: string, 1: int}
     *
     * @throws RedisException When it does not answer; a SentinelDiscoveryException when it names no usable master, or
     *                        the deadline was spent before or while it was asked.
     */
    protected function ask(SentinelConfiguration $settings, string $host, int $port, float $timeout, ?RecoveryDeadline $deadline): array
    {
        if ($deadline?->spent()) {
            throw new SentinelDiscoveryException('not tried: the recovery deadline was spent');
        }

        $master = $this->namedBy($settings, $host, $port, $deadline, $timeout);

        // A late answer may name a good master, but a client built from it could only overrun the deadline.
        if ($deadline?->spent()) {
            throw new SentinelDiscoveryException('answered after the recovery deadline was spent', anySentinelAnswered: true);
        }

        return $master ?? throw new SentinelDiscoveryException(
            "no usable master known for service [{$settings->service}]",
            anySentinelAnswered: true,
        );
    }

    /**
     * What a discovery fails with when no sentinel names a usable master.
     *
     * @param  list<array{0: string, 1: RedisException}>  $failures  Each sentinel's address and failure.
     */
    protected static function unresolved(SentinelConfiguration $settings, array $failures): SentinelDiscoveryException
    {
        $exceptions = array_column($failures, 1);
        $answered = array_filter($exceptions, static fn (RedisException $exception): bool => $exception instanceof SentinelDiscoveryException && $exception->anySentinelAnswered);
        $wentAway = array_filter($exceptions, static fn (RedisException $exception): bool => str_contains($exception->getMessage(), 'went away'));

        return new SentinelDiscoveryException(sprintf(
            'Unable to resolve the Redis master for service [%s] from any configured sentinel: %s%s',
            $settings->service,
            static::listFailures($failures),
            static::tlsHint($settings->config, everySentinelWentAway: count($wentAway) === count($failures)),
        ), anySentinelAnswered: $answered !== []);
    }

    /**
     * @param  list<array{0: string, 1: Throwable}>  $failures  Each server's address and failure.
     */
    protected static function listFailures(array $failures): string
    {
        return implode('; ', array_map(
            static fn (array $failure): string => "{$failure[0]} ({$failure[1]->getMessage()})",
            $failures,
        ));
    }

    /**
     * The hint a discovery failure ends with when every sentinel went away and sentinel TLS is configured; otherwise
     * empty. RedisSentinel reports a failed TLS handshake as "went away", as it does a sentinel that is down.
     *
     * @param  array<string, mixed>  $config
     */
    protected static function tlsHint(array $config, bool $everySentinelWentAway): string
    {
        return $everySentinelWentAway && static::usesSentinelTls($config)
            ? '; with sentinel TLS configured, a failed handshake reads the same way: check that sentinel_context'
                .' trusts the sentinels\' certificates and matches the name they are for'
            : '';
    }

    /**
     * Whether the sentinels are reached over TLS: a scheme or SSL options for them, either of which turns it on.
     *
     * @param  array<string, mixed>  $config
     */
    protected static function usesSentinelTls(array $config): bool
    {
        return ConnectionSettings::string($config, 'sentinel_scheme', '') !== '' || isset($config['sentinel_context']);
    }

    /**
     * A sentinel's answer as [host, port], or null when it names no usable master.
     *
     * An empty host or an illegal port would only fail later, inside the client, so it counts as no master known.
     *
     * @return array{0: string, 1: int}|null
     */
    protected static function usableAddress(mixed $address): ?array
    {
        if (! is_array($address) || ! isset($address[0], $address[1])
            || ! is_scalar($address[0]) || ! is_numeric($address[1])) {
            return null;
        }

        $host = (string) $address[0];
        $port = (int) $address[1];

        return $host === '' || $port < 1 || $port > 65535 ? null : [$host, $port];
    }
}
