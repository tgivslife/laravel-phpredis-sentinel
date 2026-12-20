<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit;

use PHPUnit\Framework\TestCase;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;

/**
 * The public switch for the retries on its own; the retry policy under it is covered by SentinelRetryPolicyTest.
 */
final class PhpRedisSentinelTest extends TestCase
{
    public function test_retries_are_disabled_only_inside_the_callback(): void
    {
        $this->assertFalse(PhpRedisSentinel::retriesDisabled());

        $inside = PhpRedisSentinel::withoutRetries(static fn (): bool => PhpRedisSentinel::retriesDisabled());

        $this->assertTrue($inside);
        $this->assertFalse(PhpRedisSentinel::retriesDisabled());
    }

    public function test_the_callback_result_is_returned(): void
    {
        $this->assertSame('PONG', PhpRedisSentinel::withoutRetries(static fn (): string => 'PONG'));
    }

    public function test_an_exception_does_not_leave_retries_disabled(): void
    {
        try {
            PhpRedisSentinel::withoutRetries(static fn () => throw new RuntimeException('check blew up'));
        } catch (RuntimeException) {
            // Expected.
        }

        $this->assertFalse(PhpRedisSentinel::retriesDisabled());
    }

    public function test_an_inner_scope_returning_leaves_retries_disabled_in_the_outer_scope(): void
    {
        $afterInner = PhpRedisSentinel::withoutRetries(static function (): bool {
            PhpRedisSentinel::withoutRetries(static fn () => null);

            return PhpRedisSentinel::retriesDisabled();
        });

        $this->assertTrue($afterInner);
        $this->assertFalse(PhpRedisSentinel::retriesDisabled());
    }
}
