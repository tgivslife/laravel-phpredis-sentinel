<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Support;

/**
 * A Sentinel connection's configuration, read and checked once, so that a bad value fails when the connection is made
 * and not at a failover.
 *
 * @internal
 */
readonly class SentinelConfiguration
{
    /**
     * @param  array<string, mixed>  $config  The connection's entry without its options: what the sentinels' clients
     *                                        are built from.
     * @param  string  $service  The name the sentinels know the master by.
     * @param  list<array{0: string, 1: int}>  $hosts  The sentinels, in the order they are asked.
     * @param  float  $sentinelTimeout  Each probe's connect and read timeout, in seconds.
     * @param  int  $checkInterval  How often a held connection asks whether the master has moved, in milliseconds; 0
     *                              for never.
     * @param  string  $cacheKey  The key of the master's address in the per-process cache.
     * @param  array<array-key, mixed>  $clientConfig  What a client of the master is built from, without its address.
     * @param  float  $timeout  The master's connect timeout, in seconds.
     * @param  float  $readTimeout  The master's read timeout, in seconds.
     * @param  float  $subscriptionTimeout  How long a subscription waits for a message before it checks the master, in
     *                                      seconds.
     */
    public function __construct(
        public array $config,
        public string $service,
        public array $hosts,
        public float $sentinelTimeout,
        public int $checkInterval,
        public string $cacheKey,
        public array $clientConfig,
        public float $timeout,
        public float $readTimeout,
        public float $subscriptionTimeout,
    ) {}
}
