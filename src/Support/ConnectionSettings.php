<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Support;

use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;

/**
 * Reads a Sentinel connection's settings: the one place their types and defaults are checked. It also defines which
 * `sentinel_` keys are the package's, and refuses one wherever the package does not read it. A `retry_` key that is no
 * setting is refused only on a Sentinel connection.
 *
 * A scalar is cast as PHP casts it, unless the reader states a stricter rule; anything else is refused, naming the setting.
 * Socket waits are seconds and may be fractional, as phpredis takes them; the recovery budget and the check interval
 * are whole milliseconds, as phpredis's `retry_interval` and Sentinel's own timing settings are.
 *
 * @internal
 */
final class ConnectionSettings
{
    /**
     * The sentinel probe's connect and read timeout, in seconds, when `sentinel_timeout` is not set.
     */
    private const float DEFAULT_SENTINEL_TIMEOUT = 0.5;

    /**
     * The data node's connect and read timeouts, in seconds, when they are not set.
     */
    private const float DEFAULT_DATA_NODE_TIMEOUT = 2.0;

    /**
     * The Sentinel settings, read on a Sentinel connection itself with the exact case.
     *
     * @var list<string>
     */
    public const array SENTINEL_SETTINGS = [
        'sentinel_hosts',
        'sentinel_service',
        'sentinel_username',
        'sentinel_password',
        'sentinel_timeout',
        'sentinel_check_interval',
        'sentinel_scheme',
        'sentinel_context',
    ];

    /**
     * The settings of the recovery budget, read on a Sentinel connection itself with the exact case.
     *
     * Without a `sentinel_` prefix, so that a block shared with a standalone connection may carry them.
     *
     * @var list<string>
     */
    public const array RETRY_SETTINGS = ['retry_attempts', 'retry_delay', 'retry_deadline'];

    /**
     * The `sentinel_timeout` setting, a sentinel probe's connect and read timeout, or its 0.5 s default when not set.
     *
     * Only a positive number is accepted: phpredis reads 0 as `default_socket_timeout`, 60 s by default, so a
     * sentinel that accepts the connection and never answers would stall discovery that long.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a positive number.
     */
    public static function sentinelTimeout(array $config): float
    {
        return self::positiveSeconds($config, 'sentinel_timeout', self::DEFAULT_SENTINEL_TIMEOUT);
    }

    /**
     * A data-node timeout, `timeout` or `read_timeout`, or its 2.0 s default when it is not set.
     *
     * Only a positive number is accepted: phpredis gives 0 and negative values meanings of its own,
     * `default_socket_timeout` or no limit, and without a recovery deadline nothing else would bound the wait.
     *
     * @param  array<array-key, mixed>  $config  The configuration the client is built from.
     *
     * @throws SentinelConfigurationException When the setting is not a positive number.
     */
    public static function dataNodeTimeout(array $config, string $key): float
    {
        return self::positiveSeconds($config, $key, self::DEFAULT_DATA_NODE_TIMEOUT);
    }

    /**
     * The `sentinel_username` setting, '' when it is not set.
     *
     * Redis refuses a username with whitespace or a null character (`ACL SETUSER`), so such a one can never
     * authenticate; a stray space from an env file is refused here rather than failing every sentinel.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a scalar, or holds whitespace.
     */
    public static function sentinelUsername(array $config): string
    {
        $username = self::string($config, 'sentinel_username', '');

        if (preg_match('/[\s\x00]/', $username) === 1) {
            throw new SentinelConfigurationException(sprintf(
                'sentinel_username must not contain whitespace, which no Redis username can, %s given.',
                var_export($username, true),
            ));
        }

        return $username;
    }

    /**
     * The `command_retries` setting, Laravel's own: how many times a write that may have run is sent again, 0 when it
     * is not set.
     *
     * It does not bound the other retries, which `retry_attempts` does. Inside `options` it is not read, as on a
     * standalone connection: only a Cluster connection reads it there.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a whole number of 0 or more.
     */
    public static function commandRetries(array $config): int
    {
        return self::wholeNumber($config, 'command_retries', 0);
    }

    /**
     * A count or a number of milliseconds, 0 or more, or the default when it is not set.
     *
     * A fraction is refused rather than cut: `retry_delay => 0.5`, meant as seconds, would otherwise be 0 ms.
     *
     * @param  array<array-key, mixed>  $config
     * @param  string  $unit  What the number counts, for the message, such as `milliseconds`; '' for a plain count.
     *
     * @throws SentinelConfigurationException When the setting is not a whole number of 0 or more.
     */
    public static function wholeNumber(array $config, string $key, int $default, string $unit = ''): int
    {
        $value = $config[$key] ?? $default;
        $number = is_int($value) ? $value : (is_float($value) || is_string($value) ? filter_var($value, FILTER_VALIDATE_INT) : false);

        if ($number === false || $number < 0) {
            throw new SentinelConfigurationException(sprintf(
                '%s must be a whole number%s, 0 or more, %s given.',
                $key,
                $unit === '' ? '' : " of {$unit}",
                self::describe($value),
            ));
        }

        return $number;
    }

    /**
     * The sentinel host list, as a string or a list of scalars.
     *
     * @param  array<array-key, mixed>  $config
     * @return string|array<array-key, scalar|null>
     *
     * @throws SentinelConfigurationException When the setting is neither.
     */
    public static function hostList(array $config): string|array
    {
        $hosts = $config['sentinel_hosts'] ?? '';

        if (is_string($hosts)) {
            return $hosts;
        }

        if (! is_array($hosts)) {
            throw new SentinelConfigurationException(sprintf('sentinel_hosts must be a string or a list, %s given.', get_debug_type($hosts)));
        }

        $list = [];

        foreach ($hosts as $key => $host) {
            if (! is_scalar($host) && $host !== null) {
                throw new SentinelConfigurationException(sprintf('sentinel_hosts entries must be strings, %s given.', get_debug_type($host)));
            }

            $list[$key] = $host;
        }

        return $list;
    }

    /**
     * A string setting, or the default when it is not set.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a scalar.
     */
    public static function string(array $config, string $key, string $default): string
    {
        return self::stringValue($config[$key] ?? $default, $key);
    }

    /**
     * A value read as a string setting, for values that do not sit under a key of their own, such as each part
     * of a `password` given as a list.
     *
     * @param  string  $key  The setting the value belongs to, for the message.
     *
     * @throws SentinelConfigurationException When the value is not a scalar.
     */
    public static function stringValue(mixed $value, string $key): string
    {
        if (! is_scalar($value)) {
            throw new SentinelConfigurationException(sprintf('%s must be a string, %s given.', $key, get_debug_type($value)));
        }

        return (string) $value;
    }

    /**
     * An integer setting, or the default when it is not set.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a scalar.
     */
    public static function int(array $config, string $key, int $default): int
    {
        $value = $config[$key] ?? $default;

        if (! is_scalar($value)) {
            throw new SentinelConfigurationException(sprintf('%s must be a number, %s given.', $key, get_debug_type($value)));
        }

        return (int) $value;
    }

    /**
     * Whether a configuration key belongs to the Sentinel settings' namespace, a known setting or a misspelled one.
     *
     * @phpstan-assert-if-true string $key
     */
    public static function isSentinelKey(int|string $key): bool
    {
        return is_string($key) && str_starts_with(strtolower($key), 'sentinel_');
    }

    /**
     * Refuse a Sentinel setting in an options array, where the package never reads it, so it would be ignored.
     *
     * Matched on the `sentinel_` prefix in any case, not on the known keys, so a misspelled one is caught too.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array holds a key starting with `sentinel_`.
     */
    public static function refuseSentinelKeysIn(string $place, array $options): void
    {
        $key = self::firstSentinelKey($options);

        if ($key !== null) {
            throw new SentinelConfigurationException(
                "{$key} must not be set in {$place}: the package reads Sentinel settings only on the Sentinel connection itself."
            );
        }
    }

    /**
     * Refuse a retry setting in an options array of a Sentinel connection, where it would be ignored, spelled right
     * or not.
     *
     * Not `retry_interval`, which is Laravel's: it reads that one from the options too.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array holds another key starting with `retry_`.
     */
    public static function refuseRetryKeysIn(string $place, array $options): void
    {
        $key = self::firstUnknownKey($options, 'retry_', ['retry_interval']);

        if ($key !== null) {
            throw new SentinelConfigurationException(
                "{$key} must not be set in {$place}: the package reads the retry settings only on the Sentinel connection itself."
            );
        }
    }

    /**
     * The first key of an array that starts with `sentinel_`, in any case, or null when there is none.
     *
     * @param  array<array-key, mixed>  $settings
     */
    public static function firstSentinelKey(array $settings): ?string
    {
        foreach (array_keys($settings) as $key) {
            if (self::isSentinelKey($key)) {
                return $key;
            }
        }

        return null;
    }

    /**
     * Refuse a `sentinel_` key on a Sentinel connection that is not one of its settings, such as a misspelled
     * `sentinel_password`, which would otherwise leave every sentinel probe anonymous without a word.
     *
     * Compared with the exact case, since the settings are read that way: `Sentinel_Password` is refused too.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the connection holds a `sentinel_` key that is not a setting.
     */
    public static function refuseUnknownSentinelKeys(array $config): void
    {
        self::refuseUnknownKeys($config, 'sentinel_', self::SENTINEL_SETTINGS, 'a Sentinel setting');
    }

    /**
     * Refuse a `retry_` key on a Sentinel connection that is not a retry setting, such as a misspelled
     * `retry_attempts => 0`, which would otherwise go on retrying without a word.
     *
     * Laravel's own `retry_interval`, which it passes to phpredis, is one too. Compared with the exact case, as the
     * Sentinel settings are.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the connection holds a `retry_` key that is not a setting.
     */
    public static function refuseUnknownRetryKeys(array $config): void
    {
        self::refuseUnknownKeys($config, 'retry_', [...self::RETRY_SETTINGS, 'retry_interval'], 'a retry setting');
    }

    /**
     * Refuse the first key that starts with the prefix, in any case, and is not one of the settings.
     *
     * @param  array<array-key, mixed>  $config
     * @param  non-empty-list<string>  $settings
     * @param  string  $kind  What the key would have to be, for the message.
     *
     * @throws SentinelConfigurationException When there is such a key.
     */
    private static function refuseUnknownKeys(array $config, string $prefix, array $settings, string $kind): void
    {
        $key = self::firstUnknownKey($config, $prefix, $settings);

        if ($key !== null) {
            throw new SentinelConfigurationException(sprintf(
                '%s is not %s; the settings are %s and %s.',
                $key,
                $kind,
                implode(', ', array_slice($settings, 0, -1)),
                $settings[array_key_last($settings)],
            ));
        }
    }

    /**
     * The first key that starts with the prefix, in any case, and is not one of the known ones, or null.
     *
     * @param  array<array-key, mixed>  $config
     * @param  list<string>  $known
     */
    private static function firstUnknownKey(array $config, string $prefix, array $known): ?string
    {
        foreach (array_keys($config) as $key) {
            if (is_string($key) && str_starts_with(strtolower($key), $prefix) && ! in_array($key, $known, true)) {
                return $key;
            }
        }

        return null;
    }

    /**
     * A timeout in seconds that must be positive and finite, or the default when it is not set.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a positive number.
     */
    private static function positiveSeconds(array $config, string $key, float $default): float
    {
        $value = $config[$key] ?? $default;
        $seconds = is_numeric($value) ? (float) $value : null;

        if ($seconds === null || ! is_finite($seconds) || $seconds <= 0) {
            // -1 is the usual phpredis setting for a subscriber; subscriptions here lift the read timeout themselves.
            throw new SentinelConfigurationException(sprintf(
                '%s must be a positive number of seconds, %s given%s',
                $key,
                self::describe($value),
                $key === 'read_timeout' && $seconds !== null && $seconds < 0
                    ? '; subscribe() and psubscribe() already wait without a limit.'
                    : '.',
            ));
        }

        return $seconds;
    }

    /**
     * A refused value for the message: as PHP code when it is a scalar, otherwise only its type.
     */
    private static function describe(mixed $value): string
    {
        return is_scalar($value) ? var_export($value, true) : get_debug_type($value);
    }
}
