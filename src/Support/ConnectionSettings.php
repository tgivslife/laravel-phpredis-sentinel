<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Support;

use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;

/**
 * Reads a Sentinel connection's settings, the one place where their types, names and defaults are checked.
 *
 * Socket waits are seconds, as phpredis takes them; the retry settings and the check interval are whole milliseconds.
 *
 * @internal
 */
class ConnectionSettings
{
    /**
     * The sentinel probe's connect and read timeout, in seconds, when `sentinel_timeout` is not set.
     */
    protected const float DEFAULT_SENTINEL_TIMEOUT = 0.5;

    /**
     * The data node's connect and read timeouts, in seconds, when they are not set.
     */
    protected const float DEFAULT_DATA_NODE_TIMEOUT = 2.0;

    /**
     * How long a subscription waits for a message before it checks the master, in seconds, when
     * `sentinel_subscription_timeout` is not set.
     */
    public const float DEFAULT_SUBSCRIPTION_TIMEOUT = 60.0;

    /**
     * The longest wait a setting can ask for, in its own unit. phpredis refuses a timeout of more seconds than that,
     * and as many still fit an integer in nanoseconds, which the clock counts in.
     */
    public const int LONGEST_WAIT = 2_147_483_647;

    /**
     * The highest database phpredis can select. With a higher one it sends nothing, and leaves no error.
     */
    protected const int HIGHEST_DATABASE = 2_147_483_647;

    /**
     * The Sentinel settings, read on a Sentinel connection itself with the exact case.
     *
     * @var non-empty-list<string>
     */
    public const array SENTINEL_SETTINGS = [
        'sentinel_hosts',
        'sentinel_service',
        'sentinel_username',
        'sentinel_password',
        'sentinel_timeout',
        'sentinel_check_interval',
        'sentinel_subscription_timeout',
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
        return static::positiveSeconds($config, 'sentinel_timeout', static::DEFAULT_SENTINEL_TIMEOUT);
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
        return static::positiveSeconds($config, $key, static::DEFAULT_DATA_NODE_TIMEOUT);
    }

    /**
     * The `sentinel_subscription_timeout` setting, or its 60 s default when it is not set.
     *
     * Only a positive number is accepted: without a limit, a subscription would never notice a master that is gone.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a positive number.
     */
    public static function subscriptionTimeout(array $config): float
    {
        return static::positiveSeconds($config, 'sentinel_subscription_timeout', static::DEFAULT_SUBSCRIPTION_TIMEOUT);
    }

    /**
     * The `sentinel_service` setting, the name the sentinels know the master by, or `mymaster` when it is not set.
     *
     * An empty one, as a blank env() gives, is refused: no sentinel knows it, and the retries would run out first.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a scalar, or empty.
     */
    public static function sentinelService(array $config): string
    {
        $service = static::string($config, 'sentinel_service', 'mymaster');

        if ($service === '') {
            throw new SentinelConfigurationException(
                'sentinel_service must not be empty: set it to the name the sentinels know the master by.'
            );
        }

        return $service;
    }

    /**
     * A scheme, the data nodes' `scheme` or `sentinel_scheme`, '' when it is not set.
     *
     * With one PHP does not support, every connect would fail as if the server were down.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a scalar, or not a transport PHP supports.
     */
    public static function scheme(array $config, string $key): string
    {
        $scheme = static::string($config, $key, '');

        if ($scheme !== '' && ! in_array($scheme, stream_get_transports(), true)) {
            throw new SentinelConfigurationException(sprintf(
                '%s [%s] is not a transport PHP supports; it supports %s.',
                $key,
                $scheme,
                implode(', ', stream_get_transports()),
            ));
        }

        return $scheme;
    }

    /**
     * The `sentinel_context` setting, null when it is not set.
     *
     * @param  array<array-key, mixed>  $config
     * @return array<array-key, mixed>|null
     *
     * @throws SentinelConfigurationException When the setting is not an array.
     */
    public static function sentinelContext(array $config): ?array
    {
        $context = $config['sentinel_context'] ?? null;

        if ($context !== null && ! is_array($context)) {
            throw new SentinelConfigurationException(sprintf('sentinel_context must be an array, %s given.', get_debug_type($context)));
        }

        return $context;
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
        $username = static::string($config, 'sentinel_username', '');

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
     * Not read inside `options`, as on Laravel's standalone connections.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the setting is not a whole number of 0 or more.
     */
    public static function commandRetries(array $config): int
    {
        return static::wholeNumber($config, 'command_retries', 0);
    }

    /**
     * The `database` setting, Laravel's own, or null when it is not set, which selects none.
     *
     * Laravel casts any value to a number, so that 'abc' would be database 0, where the queue often is.
     *
     * @param  array<array-key, mixed>  $config  The configuration the client is built from.
     *
     * @throws SentinelConfigurationException When the setting is not a whole number of 0 or more, or is one phpredis
     *                                        cannot select.
     */
    public static function database(array $config): ?int
    {
        if (! isset($config['database'])) {
            return null;
        }

        $database = static::wholeNumber($config, 'database', 0);

        if ($database > static::HIGHEST_DATABASE) {
            throw new SentinelConfigurationException(sprintf(
                'database must be at most %d, %s given.',
                static::HIGHEST_DATABASE,
                static::describe($config['database']),
            ));
        }

        return $database;
    }

    /**
     * A count or a number of milliseconds, 0 or more, or the default when it is not set.
     *
     * A fraction is refused rather than cut: `retry_delay => 0.5`, meant as seconds, would otherwise be 0 ms.
     *
     * @param  array<array-key, mixed>  $config
     * @param  string  $unit  What the number counts, for the message, such as `milliseconds`; '' for a plain count.
     *
     * @throws SentinelConfigurationException When the setting is not a whole number of 0 or more, or too long a wait.
     */
    public static function wholeNumber(array $config, string $key, int $default, string $unit = ''): int
    {
        $value = $config[$key] ?? $default;
        $number = match (true) {
            is_int($value) => $value,
            // Not NAN: PHP 8.5 warns when it is turned into a string, and Laravel raises that, naming no setting.
            is_string($value), is_float($value) && ! is_nan($value) => filter_var($value, FILTER_VALIDATE_INT),
            default => false,
        };

        if ($number === false || $number < 0) {
            throw new SentinelConfigurationException(sprintf(
                '%s must be a whole number%s, 0 or more, %s given.',
                $key,
                $unit === '' ? '' : " of {$unit}",
                static::describe($value),
            ));
        }

        if ($unit !== '') {
            static::ensureNotTooLong($key, $number, $unit, $value);
        }

        return $number;
    }

    /**
     * The sentinel host list, as a string or a list of strings, where null stands for an env() that is not set.
     *
     * @param  array<array-key, mixed>  $config
     * @return string|array<array-key, string|null>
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
            if (! is_string($host) && $host !== null) {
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
        return static::stringValue($config[$key] ?? $default, $key);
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
     * Whether a configuration key belongs to the Sentinel settings' namespace, a known setting or a misspelled one.
     *
     * @phpstan-assert-if-true string $key
     */
    public static function isSentinelKey(int|string $key): bool
    {
        return is_string($key) && str_starts_with(strtolower($key), 'sentinel_');
    }

    /**
     * Ensure an options array holds no Sentinel setting: the package never reads it there, so it would be ignored.
     *
     * Matched on the `sentinel_` prefix in any case, not on the known keys, so a misspelled one is caught too.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array holds a key starting with `sentinel_`.
     */
    public static function ensureNoSentinelKeysIn(string $place, array $options): void
    {
        $key = static::firstSentinelKey($options);

        if ($key !== null) {
            throw new SentinelConfigurationException(
                "{$key} must not be set in {$place}: the package reads Sentinel settings only on the Sentinel connection itself."
            );
        }
    }

    /**
     * Ensure an options array of a Sentinel connection holds no retry setting, spelled right or not: it would be
     * ignored there.
     *
     * Except `retry_interval`, which is Laravel's: it reads that one from the options too.
     *
     * @param  string  $place  Which options array, for the message.
     * @param  array<array-key, mixed>  $options
     *
     * @throws SentinelConfigurationException When the array holds another key starting with `retry_`.
     */
    public static function ensureNoRetryKeysIn(string $place, array $options): void
    {
        $key = static::firstUnknownKey($options, 'retry_', ['retry_interval']);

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
            if (static::isSentinelKey($key)) {
                return $key;
            }
        }

        return null;
    }

    /**
     * Ensure every `sentinel_` key on a Sentinel connection is one of its settings: a misspelled `sentinel_password`
     * would otherwise leave every sentinel probe anonymous without a word.
     *
     * Compared with the exact case, since the settings are read that way: `Sentinel_Password` is refused too.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the connection holds a `sentinel_` key that is not a setting.
     */
    public static function ensureSentinelKeysAreKnown(array $config): void
    {
        static::ensureKeysAreKnown($config, 'sentinel_', static::SENTINEL_SETTINGS, 'a Sentinel setting');
    }

    /**
     * Ensure every `retry_` key on a Sentinel connection is a retry setting: a misspelled `retry_attempts => 0` would
     * otherwise go on retrying without a word. Laravel's own `retry_interval` is one too.
     *
     * @param  array<array-key, mixed>  $config
     *
     * @throws SentinelConfigurationException When the connection holds a `retry_` key that is not a setting.
     */
    public static function ensureRetryKeysAreKnown(array $config): void
    {
        static::ensureKeysAreKnown($config, 'retry_', [...static::RETRY_SETTINGS, 'retry_interval'], 'a retry setting');
    }

    /**
     * Ensure every key that starts with the prefix, in any case, is one of the settings.
     *
     * @param  array<array-key, mixed>  $config
     * @param  non-empty-list<string>  $settings
     * @param  string  $kind  What the key would have to be, for the message.
     *
     * @throws SentinelConfigurationException When there is another such key.
     */
    protected static function ensureKeysAreKnown(array $config, string $prefix, array $settings, string $kind): void
    {
        $key = static::firstUnknownKey($config, $prefix, $settings);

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
    protected static function firstUnknownKey(array $config, string $prefix, array $known): ?string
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
     * @throws SentinelConfigurationException When the setting is not a positive number, or too long a wait.
     */
    protected static function positiveSeconds(array $config, string $key, float $default): float
    {
        $value = $config[$key] ?? $default;
        $seconds = is_numeric($value) ? (float) $value : null;

        if ($seconds === null || ! is_finite($seconds) || $seconds <= 0) {
            // -1 is the usual phpredis setting for a subscriber; subscriptions here have a timeout of their own.
            throw new SentinelConfigurationException(sprintf(
                '%s must be a positive number of seconds, %s given%s',
                $key,
                static::describe($value),
                $key === 'read_timeout' && $seconds !== null && $seconds < 0
                    ? '; subscribe() and psubscribe() already go on when no message comes.'
                    : '.',
            ));
        }

        static::ensureNotTooLong($key, $seconds, 'seconds', $value);

        return $seconds;
    }

    /**
     * Ensure a setting asks for no longer a wait than can be measured, as PHP_INT_MAX for "no limit" does.
     *
     * @param  mixed  $given  The setting as it was given, for the message.
     *
     * @throws SentinelConfigurationException When it does.
     */
    protected static function ensureNotTooLong(string $key, int|float $wait, string $unit, mixed $given): void
    {
        if ($wait > static::LONGEST_WAIT) {
            throw new SentinelConfigurationException(sprintf(
                '%s must be at most %d %s, %s given%s',
                $key,
                static::LONGEST_WAIT,
                $unit,
                static::describe($given),
                match ($key) {
                    'retry_deadline' => '; 0 removes the limit.',
                    'sentinel_check_interval' => '; 0 turns the check off.',
                    default => '.',
                },
            ));
        }
    }

    /**
     * A refused value for the message: as PHP code when it is a scalar, otherwise only its type.
     */
    protected static function describe(mixed $value): string
    {
        return is_scalar($value) ? var_export($value, true) : get_debug_type($value);
    }
}
