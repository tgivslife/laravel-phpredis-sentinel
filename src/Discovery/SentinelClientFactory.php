<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Discovery;

use RedisSentinel;
use RuntimeException;
use SensitiveParameter;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;
use Tgi\LaravelPhpRedisSentinel\Support\HostListParser;
use Tgi\LaravelPhpRedisSentinel\Support\PhpRedisVersion;

/**
 * Builds RedisSentinel clients from a `database.redis.*` connection configuration.
 *
 * For the connector, and for applications that inspect the sentinels with the same settings.
 *
 * @api
 */
class SentinelClientFactory
{
    /**
     * The port a host entry gets when it does not name one.
     */
    protected const int DEFAULT_SENTINEL_PORT = 26379;

    /**
     * A client for a single sentinel. It connects lazily, on its first command.
     *
     * @param  array<string, mixed>  $config
     *
     * @throws SentinelConfigurationException When a sentinel setting is unusable; see options().
     * @throws RuntimeException When phpredis is missing or older than the package supports.
     */
    public function make(string $host, int $port, array $config): RedisSentinel
    {
        PhpRedisVersion::ensureSupported(phpversion('redis'));

        return new RedisSentinel($this->options($host, $port, $config));
    }

    /**
     * Parse the comma-separated sentinel host list into [host, port] pairs, each once.
     *
     * @param  string|array<array-key, scalar|null>  $hosts
     * @return list<array{0: string, 1: int}>
     *
     * @throws SentinelConfigurationException When an entry is malformed, looks like a URL or names an illegal port.
     */
    public function parseHosts(#[SensitiveParameter] string|array $hosts): array
    {
        return (new HostListParser('sentinel_hosts', static::DEFAULT_SENTINEL_PORT))->parseHosts($hosts);
    }

    /**
     * The RedisSentinel constructor options for one sentinel host.
     *
     * Authenticates with a username and password, or with the password alone, as Redis 6.2 and later take them.
     *
     * @param  array<string, mixed>  $config
     * @return array{
     *     host: string,
     *     port: int,
     *     connectTimeout: float,
     *     readTimeout: float,
     *     auth?: string|array{0: string, 1: string},
     *     ssl?: array<array-key, mixed>,
     * }
     *
     * @throws SentinelConfigurationException When only one half of the sentinel credentials is configured, a
     *                                        setting is not a scalar, the username holds whitespace, the timeout
     *                                        is not a positive number, the scheme is not a transport PHP supports,
     *                                        or the context is not an array.
     */
    public function options(string $host, int $port, array $config): array
    {
        $timeout = ConnectionSettings::sentinelTimeout($config);

        $options = [
            'host' => static::withScheme($host, ConnectionSettings::string($config, 'sentinel_scheme', '')),
            'port' => $port,
            'connectTimeout' => $timeout,
            'readTimeout' => $timeout,
        ];

        $context = static::sslContext($config);

        if ($context !== null) {
            $options['ssl'] = $context;
        }

        $username = ConnectionSettings::sentinelUsername($config);
        $password = ConnectionSettings::string($config, 'sentinel_password', '');

        if ($username !== '' && $password === '') {
            throw new SentinelConfigurationException(
                'sentinel_username is set without sentinel_password - set both, or neither.'
            );
        }

        if ($username !== '') {
            $options['auth'] = [$username, $password];
        } elseif ($password !== '') {
            $options['auth'] = $password;
        }

        return $options;
    }

    /**
     * The host with the scheme before it, an IPv6 address in brackets; unchanged without a scheme.
     *
     * With a scheme PHP does not support, RedisSentinel would fail as if the sentinel were down.
     *
     * @throws SentinelConfigurationException When the scheme is not a transport PHP supports.
     */
    protected static function withScheme(string $host, string $scheme): string
    {
        if ($scheme === '') {
            return $host;
        }

        if (! in_array($scheme, stream_get_transports(), true)) {
            throw new SentinelConfigurationException(sprintf(
                'sentinel_scheme [%s] is not a transport PHP supports; it supports %s.',
                $scheme,
                implode(', ', stream_get_transports()),
            ));
        }

        return $scheme.'://'.(str_contains($host, ':') ? "[{$host}]" : $host);
    }

    /**
     * `sentinel_context` as RedisSentinel's `ssl` option takes it, flat, normalised as Laravel normalises a cluster's
     * `context`: the options under an `ssl` or a `stream` key, or the options themselves; null when unset.
     *
     * @param  array<string, mixed>  $config
     * @return array<array-key, mixed>|null
     *
     * @throws SentinelConfigurationException When the context is not an array.
     */
    protected static function sslContext(array $config): ?array
    {
        $context = $config['sentinel_context'] ?? null;

        if ($context === null) {
            return null;
        }

        if (! is_array($context)) {
            throw new SentinelConfigurationException(sprintf('sentinel_context must be an array, %s given.', get_debug_type($context)));
        }

        foreach (['ssl', 'stream'] as $key) {
            if (isset($context[$key]) && is_array($context[$key])) {
                return $context[$key];
            }
        }

        return $context;
    }
}
