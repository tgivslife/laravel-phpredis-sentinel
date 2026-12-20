<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel;

/**
 * What an application can switch at runtime.
 *
 * @api
 */
class PhpRedisSentinel
{
    /**
     * Whether the failover retries are disabled, process-wide.
     */
    protected static bool $retriesDisabled = false;

    /**
     * Run a callback without the package's failover retries, connecting included, and return its result.
     *
     * For a health check, which reports Redis's state instead of repairing it. Applies to the whole process.
     *
     * @template TResult
     *
     * @param  callable(): TResult  $callback
     * @return TResult
     */
    public static function withoutRetries(callable $callback): mixed
    {
        $previous = static::$retriesDisabled;

        static::$retriesDisabled = true;

        try {
            return $callback();
        } finally {
            static::$retriesDisabled = $previous;
        }
    }

    /**
     * Whether the retries are disabled right now, so that a test can check that its code runs without them.
     */
    public static function retriesDisabled(): bool
    {
        return static::$retriesDisabled;
    }
}
