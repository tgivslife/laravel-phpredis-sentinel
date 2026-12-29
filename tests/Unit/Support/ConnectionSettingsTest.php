<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Support;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use stdClass;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;

/**
 * The readers every class reads a connection's settings with. Each caller's own tests cover the settings it reads.
 */
final class ConnectionSettingsTest extends TestCase
{
    public function test_an_unset_setting_reads_as_its_default(): void
    {
        $this->assertSame('mymaster', ConnectionSettings::sentinelService([]));
        $this->assertNull(ConnectionSettings::database([]));
        $this->assertNull(ConnectionSettings::database(['database' => null]));
        $this->assertSame(500, ConnectionSettings::wholeNumber(['retry_delay' => null], 'retry_delay', 500));
        $this->assertSame(2.0, ConnectionSettings::dataNodeTimeout(['read_timeout' => null], 'read_timeout'));
        $this->assertSame('', ConnectionSettings::sentinelUsername([]));
        $this->assertSame('', ConnectionSettings::hostList([]));
    }

    public function test_the_sentinel_timeout_defaults_to_half_a_second(): void
    {
        $this->assertSame(0.5, ConnectionSettings::sentinelTimeout([]));
        $this->assertSame(0.25, ConnectionSettings::sentinelTimeout(['sentinel_timeout' => '0.25']));
    }

    public function test_the_subscription_timeout_defaults_to_a_minute(): void
    {
        $this->assertSame(60.0, ConnectionSettings::subscriptionTimeout([]));
        $this->assertSame(15.0, ConnectionSettings::subscriptionTimeout(['sentinel_subscription_timeout' => '15']));
    }

    public function test_scalars_are_cast_as_php_casts_them(): void
    {
        $this->assertSame('3', ConnectionSettings::sentinelService(['sentinel_service' => 3]));
        $this->assertSame('1', ConnectionSettings::stringValue(true, 'password'));
    }

    public function test_a_whole_number_may_come_as_a_string_or_a_whole_float(): void
    {
        // env() returns a string, and a config file may compute a float.
        $this->assertSame(250, ConnectionSettings::wholeNumber(['retry_delay' => '250'], 'retry_delay', 500));
        $this->assertSame(250, ConnectionSettings::wholeNumber(['retry_delay' => 250.0], 'retry_delay', 500));
        $this->assertSame(0, ConnectionSettings::wholeNumber(['retry_delay' => 0], 'retry_delay', 500));
        $this->assertSame(250, ConnectionSettings::wholeNumber(['retry_delay' => "250 \n"], 'retry_delay', 500), 'whitespace around a number is ignored');
    }

    public function test_a_whole_number_with_a_leading_zero_is_refused(): void
    {
        // FILTER_VALIDATE_INT refuses it, and a count or a number of milliseconds has no use for one.
        $this->expectExceptionObject(new SentinelConfigurationException(
            "retry_delay must be a whole number of milliseconds, 0 or more, '0500' given."
        ));

        ConnectionSettings::wholeNumber(['retry_delay' => '0500'], 'retry_delay', 500, 'milliseconds');
    }

    public function test_the_longest_wait_is_accepted_and_a_count_has_no_maximum(): void
    {
        $longest = 2_147_483_647;

        $this->assertSame($longest, ConnectionSettings::wholeNumber(['retry_deadline' => $longest], 'retry_deadline', 5000, 'milliseconds'));
        $this->assertSame((float) $longest, ConnectionSettings::dataNodeTimeout(['read_timeout' => $longest], 'read_timeout'));
        $this->assertSame(PHP_INT_MAX, ConnectionSettings::wholeNumber(['retry_attempts' => PHP_INT_MAX], 'retry_attempts', 3));
    }

    public function test_the_highest_database_phpredis_can_select_is_accepted(): void
    {
        // With a higher one, its select() returns false, sends nothing and leaves no error.
        $this->assertSame(2_147_483_647, ConnectionSettings::database(['database' => '2147483647']));

        $this->expectExceptionObject(new SentinelConfigurationException("database must be at most 2147483647, '2147483648' given."));

        ConnectionSettings::database(['database' => '2147483648']);
    }

    public function test_the_host_list_keeps_a_string_or_a_list_of_strings_as_given(): void
    {
        $this->assertSame('s1, s2:26380', ConnectionSettings::hostList(['sentinel_hosts' => 's1, s2:26380']));
        $this->assertSame(['s1', 's2:26380', null], ConnectionSettings::hostList(['sentinel_hosts' => ['s1', 's2:26380', null]]));
    }

    /**
     * @return array<string, array{Closure(): mixed, string}>
     */
    public static function malformedValues(): array
    {
        return [
            'string' => [static fn (): string => ConnectionSettings::sentinelService(['sentinel_service' => []]), 'sentinel_service must be a string, array given.'],
            'string value' => [static fn (): string => ConnectionSettings::stringValue(null, 'password'), 'password must be a string, null given.'],
            'database' => [static fn (): ?int => ConnectionSettings::database(['database' => [2]]), 'database must be a whole number, 0 or more, array given.'],
            'whole number' => [static fn (): int => ConnectionSettings::wholeNumber(['retry_delay' => [500]], 'retry_delay', 500, 'milliseconds'), 'retry_delay must be a whole number of milliseconds, 0 or more, array given.'],
            'whole number, not a number' => [static fn (): int => ConnectionSettings::wholeNumber(['retry_delay' => NAN], 'retry_delay', 500, 'milliseconds'), 'retry_delay must be a whole number of milliseconds, 0 or more, NAN given.'],
            'data-node timeout' => [static fn (): float => ConnectionSettings::dataNodeTimeout(['read_timeout' => new stdClass], 'read_timeout'), 'read_timeout must be a positive number of seconds, stdClass given.'],
            'sentinel timeout' => [static fn (): float => ConnectionSettings::sentinelTimeout(['sentinel_timeout' => [1]]), 'sentinel_timeout must be a positive number of seconds, array given.'],
            'subscription timeout' => [static fn (): float => ConnectionSettings::subscriptionTimeout(['sentinel_subscription_timeout' => [60]]), 'sentinel_subscription_timeout must be a positive number of seconds, array given.'],
            'sentinel username' => [static fn (): string => ConnectionSettings::sentinelUsername(['sentinel_username' => ['ops']]), 'sentinel_username must be a string, array given.'],
            'host list' => [static fn (): string|array => ConnectionSettings::hostList(['sentinel_hosts' => 5]), 'sentinel_hosts must be a string or a list, int given.'],
            'host list entry' => [static fn (): string|array => ConnectionSettings::hostList(['sentinel_hosts' => [['s1']]]), 'sentinel_hosts entries must be strings, array given.'],
            'host list entry, a port alone' => [static fn (): string|array => ConnectionSettings::hostList(['sentinel_hosts' => ['s1', 26380]]), 'sentinel_hosts entries must be strings, int given.'],
            'host list entry, a boolean' => [static fn (): string|array => ConnectionSettings::hostList(['sentinel_hosts' => [false]]), 'sentinel_hosts entries must be strings, bool given.'],
        ];
    }

    /**
     * @param  Closure(): mixed  $read
     */
    #[DataProvider('malformedValues')]
    public function test_a_malformed_value_is_refused_naming_its_setting(Closure $read, string $message): void
    {
        $this->expectExceptionObject(new SentinelConfigurationException($message));

        $read();
    }

    public function test_a_sentinel_key_is_any_key_with_the_prefix_in_any_case(): void
    {
        $this->assertTrue(ConnectionSettings::isSentinelKey('sentinel_hosts'));
        $this->assertTrue(ConnectionSettings::isSentinelKey('sentinel_host'), 'a misspelled one too');
        $this->assertTrue(ConnectionSettings::isSentinelKey('SENTINEL_HOSTS'));
        $this->assertFalse(ConnectionSettings::isSentinelKey('retry_attempts'), 'the retry settings carry no prefix');
        $this->assertFalse(ConnectionSettings::isSentinelKey('sentinel'));
        $this->assertFalse(ConnectionSettings::isSentinelKey(0));
    }

    public function test_the_first_sentinel_key_of_an_array_is_found(): void
    {
        $this->assertSame('Sentinel_Service', ConnectionSettings::firstSentinelKey(['host' => 'h', 'Sentinel_Service' => 's', 'sentinel_hosts' => 'x']));
        $this->assertNull(ConnectionSettings::firstSentinelKey(['host' => 'h', 'retry_attempts' => 3, 0 => 'sentinel_hosts']));
    }

    public function test_an_options_array_without_a_sentinel_key_passes(): void
    {
        ConnectionSettings::ensureNoSentinelKeysIn('the global Redis options', ['prefix' => 'app:', 'retry_attempts' => 3, 0 => 'x']);

        $this->addToAssertionCount(1);
    }

    public function test_a_sentinel_key_in_an_options_array_is_refused_naming_the_place(): void
    {
        $this->expectExceptionObject(new SentinelConfigurationException(
            "sentinel_timeout must not be set in the connection's options: the package reads Sentinel settings only on the Sentinel connection itself."
        ));

        ConnectionSettings::ensureNoSentinelKeysIn("the connection's options", ['sentinel_timeout' => 0.5]);
    }

    public function test_the_sentinel_settings_pass_and_any_other_sentinel_key_is_refused(): void
    {
        ConnectionSettings::ensureSentinelKeysAreKnown(array_fill_keys(ConnectionSettings::SENTINEL_SETTINGS, 'x') + ['host' => '127.0.0.1']);

        $this->expectExceptionObject(new SentinelConfigurationException(
            'sentinel_hots is not a Sentinel setting; the settings are sentinel_hosts, sentinel_service, sentinel_username,'
            .' sentinel_password, sentinel_timeout, sentinel_check_interval, sentinel_subscription_timeout, sentinel_scheme'
            .' and sentinel_context.'
        ));

        ConnectionSettings::ensureSentinelKeysAreKnown(['sentinel_hots' => 's1']);
    }

    public function test_the_retry_settings_and_laravels_retry_interval_pass_and_any_other_retry_key_is_refused(): void
    {
        ConnectionSettings::ensureRetryKeysAreKnown(
            array_fill_keys(ConnectionSettings::RETRY_SETTINGS, 1) + ['retry_interval' => 100, 'command_retries' => 1, 'max_retries' => 3, 0 => 'retry_x'],
        );

        $this->expectExceptionObject(new SentinelConfigurationException(
            'retry_atempts is not a retry setting; the settings are retry_attempts, retry_delay, retry_deadline and retry_interval.'
        ));

        ConnectionSettings::ensureRetryKeysAreKnown(['retry_atempts' => 0]);
    }
}
