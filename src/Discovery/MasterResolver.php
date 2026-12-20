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
 * It only knows what the sentinels say. Whether a node they name can be used shows when a client of it is opened, so
 * whoever opens one tells it, with remember() or forget().
 *
 * @internal
 */
class MasterResolver
{
    /**
     * Per-process master address cache: cacheKey() => [host, port].
     *
     * Holds only a node whose client was built and, on a rediscovery, verified as master, and drops one whose client
     * failed, so a stale entry costs one failed attempt before the retry rediscovers.
     * No cross-process cache by design.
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
     * @param  Closure(string, int, array<string, mixed>): RedisSentinel  $sentinels  One sentinel's client.
     * @param  MonotonicClock  $clock  Paces the checks of the master.
     */
    public function __construct(
        protected readonly Closure $sentinels,
        protected readonly MonotonicClock $clock,
    ) {}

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
    public static function cacheKey(string $service, array $hosts, array $config): string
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
     * The nodes to try as the master: those the sentinels name, each once, asking the configured hosts in order.
     *
     * The next sentinel is asked only when the caller wants another address, and it stops at the first node it can
     * use, so most often one is asked. A sentinel that was cut off during a failover goes on naming the old master,
     * and the next one may know better.
     *
     * Unreachable and unaware sentinels are skipped; when none names a master, the exception names every host tried
     * and records whether any answered, which separates an election from an outage.
     * Under a deadline each probe waits at most what is left, and once nothing is left the rest are named as not tried.
     * A cached address comes alone, since it is a retry that rediscovers.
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

        $named = [];
        $failures = [];

        foreach ($settings->hosts as [$host, $port]) {
            try {
                $master = $this->ask($settings, $host, $port, $deadline);
            } catch (RedisException $exception) {
                $failures[] = ["{$host}:{$port}", $exception];

                continue;
            }

            if (! in_array($master, $named, true)) {
                $named[] = $master;

                yield $master;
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
     * @return array{0: string, 1: int}|null
     *
     * @throws RedisException When it does not answer.
     */
    public function namedBy(SentinelConfiguration $settings, string $host, int $port, ?RecoveryDeadline $deadline): ?array
    {
        $config = $settings->config;
        $config['sentinel_timeout'] = $deadline?->clamp($settings->sentinelTimeout) ?? $settings->sentinelTimeout;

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
            ??= new MasterCheck($settings->hosts, $settings->checkInterval, $settings->sentinelTimeout, $this->clock);
    }

    /**
     * Flush the masters and the checks kept for the process.
     */
    public static function flushState(): void
    {
        static::$masters = [];
        static::$checks = [];
    }

    /**
     * What an attempt fails with when no node the sentinels name can be used: the node's own failure when they name
     * one, otherwise an exception that names each node with its failure.
     *
     * @param  list<array{0: string, 1: Throwable}>  $failures  Each node's address and failure.
     */
    public static function unusable(string $service, array $failures): Throwable
    {
        if (count($failures) === 1) {
            return $failures[0][1];
        }

        return new SentinelDiscoveryException(sprintf(
            'No Redis master the sentinels name for service [%s] can be used: %s',
            $service,
            static::listFailures($failures),
        ), anySentinelAnswered: true);
    }

    /**
     * The master one sentinel names, asked only while there is time left to use the answer.
     *
     * @return array{0: string, 1: int}
     *
     * @throws RedisException When it does not answer; a SentinelDiscoveryException when it names no usable master, or
     *                        the deadline was spent before or while it was asked.
     */
    protected function ask(SentinelConfiguration $settings, string $host, int $port, ?RecoveryDeadline $deadline): array
    {
        if ($deadline?->spent()) {
            throw new SentinelDiscoveryException('not tried: the recovery deadline was spent');
        }

        $master = $this->namedBy($settings, $host, $port, $deadline);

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
