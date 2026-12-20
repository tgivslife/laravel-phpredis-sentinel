<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel;

/**
 * What an application can switch at runtime.
 *
 * @api
 */
final class PhpRedisSentinel
{
    /**
     * Whether the failover retries are disabled, process-wide.
     */
    private static bool $retriesDisabled = false;

    private function __construct() {}

    /**
     * Run a callback without the package's failover retries, connecting included, and return its result, so that a
     * health check reports Redis's state instead of repairing it. Nor does a connection held open ask the sentinels
     * whether the master has moved.
     *
     * Process-wide, since connecting is retried before any connection object exists, and restored afterward, even on
     * an exception. phpredis' own socket retries are unaffected.
     *
     * @template TResult
     *
     * @param  callable(): TResult  $callback
     * @return TResult
     */
    public static function withoutRetries(callable $callback): mixed
    {
        $previous = self::$retriesDisabled;

        self::$retriesDisabled = true;

        try {
            return $callback();
        } finally {
            self::$retriesDisabled = $previous;
        }
    }

    /**
     * Whether the retries are disabled right now, anywhere in the process.
     *
     * Lets a caller's tests check that it really runs without them: otherwise a check with retries and one without
     * differ only in how long they take to fail.
     */
    public static function retriesDisabled(): bool
    {
        return self::$retriesDisabled;
    }
}
