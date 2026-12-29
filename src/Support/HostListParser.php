<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Support;

use SensitiveParameter;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;

/**
 * Parses a comma-separated host list (`host`, `host:port`, `[v6]`, `[v6]:port`) into [host, port] pairs.
 *
 * Built with the name of the setting it parses, which its errors name, and that list's default port.
 * No container, facades or network: it runs while a connection is being opened.
 *
 * @internal
 */
readonly class HostListParser
{
    public function __construct(
        protected string $source,
        protected int $defaultPort,
    ) {}

    /**
     * Parse the comma-separated host list into [host, port] pairs, each once.
     *
     * @param  string|array<array-key, scalar|null>  $hosts
     * @return list<array{0: string, 1: int}>
     *
     * @throws SentinelConfigurationException When an entry is malformed or looks like a URL.
     */
    public function parseHosts(#[SensitiveParameter] string|array $hosts): array
    {
        $segments = is_array($hosts) ? $hosts : explode(',', $hosts);

        // Before any entry is parsed: a comma splits a password over two of them, and the errors below repeat an entry.
        if (preg_match('~://|[@?=]~', implode(',', $segments)) === 1) {
            throw new SentinelConfigurationException(
                "{$this->source} takes only host or host:port, without a scheme, credentials or options: for TLS set"
                .' sentinel_scheme to tls, and for credentials sentinel_username and sentinel_password.'
                .' The entry is not repeated here, as it may hold a password.'
            );
        }

        $parsed = [];

        foreach ($segments as $segment) {
            $segment = trim((string) $segment);

            if ($segment === '') {
                continue;
            }

            $host = $this->parseHost($segment);

            // A majority of the sentinels decides which node is the master: one listed twice would have two votes.
            if (! in_array($host, $parsed, true)) {
                $parsed[] = $host;
            }
        }

        return $parsed;
    }

    /**
     * Split one `host`, `host:port`, `[v6]` or `[v6]:port` entry.
     *
     * A port after an IPv6 address needs brackets (RFC 3986). They are stripped, since phpredis adds them back.
     *
     * @return array{0: string, 1: int}
     *
     * @throws SentinelConfigurationException When the host is empty, the entry is malformed or the port is illegal.
     */
    protected function parseHost(string $segment): array
    {
        // No host holds either: it would only fail when connecting, as if the server were down.
        if (preg_match('/[\s,]/', $segment) === 1) {
            throw new SentinelConfigurationException(
                "Malformed host [{$segment}] in {$this->source} - it must not hold whitespace or a comma:"
                .' separate the hosts with commas in a string, or give each an entry of its own in an array.'
            );
        }

        if (str_starts_with($segment, '[')) {
            $close = strpos($segment, ']');

            if ($close === false) {
                throw new SentinelConfigurationException(
                    "Malformed host [{$segment}] in {$this->source} - a bracketed IPv6 literal needs its closing bracket."
                );
            }

            $host = $this->nonEmptyHost(substr($segment, 1, $close - 1), $segment);

            if (str_contains($host, ':') && ! static::isIpv6Address($host)) {
                throw new SentinelConfigurationException(
                    "Malformed host [{$segment}] in {$this->source} - brackets hold an IPv6 address; the port goes after them, as in [fd00::1]:{$this->defaultPort}."
                );
            }

            $rest = substr($segment, $close + 1);

            if ($rest !== '' && ! str_starts_with($rest, ':')) {
                throw new SentinelConfigurationException(
                    "Malformed host [{$segment}] in {$this->source} - a bracketed IPv6 literal can only be followed by :port."
                );
            }

            return [$host, $this->parsePort(substr($rest, 1), $segment)];
        }

        $colon = strrpos($segment, ':');

        if ($colon === false) {
            return [$segment, $this->defaultPort];
        }

        if ($colon !== strpos($segment, ':')) {
            if (! static::isIpv6Address($segment)) {
                throw new SentinelConfigurationException(
                    "Malformed host [{$segment}] in {$this->source} - only an IPv6 address holds several colons,"
                    ." and with a port it needs brackets, as in [fd00::1]:{$this->defaultPort}."
                );
            }

            return [$segment, $this->defaultPort];
        }

        return [$this->nonEmptyHost(substr($segment, 0, $colon), $segment), $this->parsePort(substr($segment, $colon + 1), $segment)];
    }

    /**
     * Whether a host is an IPv6 address, with or without a zone ID (`fe80::1%eth0`).
     *
     * PHP's validation refuses a zone ID, so only the address before it is validated; the zone ID itself must not be
     * empty or hold a colon, or `fe80::1%eth0:26380`, a port without its brackets, would pass as one.
     */
    protected static function isIpv6Address(string $host): bool
    {
        [$address, $zone] = explode('%', $host, 2) + [1 => null];

        return filter_var($address, FILTER_VALIDATE_IP, FILTER_FLAG_IPV6) !== false
            && ($zone === null || ($zone !== '' && ! str_contains($zone, ':')));
    }

    /**
     * The host half of an entry, refused when empty, as in `[]` or `:26379`.
     *
     * @throws SentinelConfigurationException When the host is empty.
     */
    protected function nonEmptyHost(string $host, string $segment): string
    {
        if ($host === '') {
            throw new SentinelConfigurationException("Empty host in {$this->source} entry [{$segment}].");
        }

        return $host;
    }

    /**
     * Validate the port half of a host entry.
     *
     * A typo must not fall back to the default port, which would turn it into an unreachable host much later.
     *
     * @throws SentinelConfigurationException When a port is present but is not a legal TCP port.
     */
    protected function parsePort(string $port, string $segment): int
    {
        if ($port === '') {
            return $this->defaultPort;
        }

        if (! ctype_digit($port) || (int) $port < 1 || (int) $port > 65535) {
            throw new SentinelConfigurationException("Invalid port [{$port}] in {$this->source} entry [{$segment}].");
        }

        return (int) $port;
    }
}
