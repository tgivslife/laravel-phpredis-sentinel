<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel;

use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Container\Container;
use Illuminate\Redis\RedisManager;
use Illuminate\Support\ServiceProvider;
use Psr\Log\LoggerInterface;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisSentinelConnector;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisTopologyConnector;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Support\ConnectionSettings;

/**
 * Puts the topology connector behind Laravel's `phpredis` client, lazily: nothing is read or opened until the Redis
 * manager is first resolved, and connections open only when used.
 *
 * An `extend('phpredis', ...)` registered later, by the application or another package, replaces this one.
 *
 * @api
 */
class PhpRedisSentinelServiceProvider extends ServiceProvider
{
    /**
     * Register the package services.
     */
    #[\Override]
    public function register(): void
    {
        // An extender, not a resolving callback: it runs before the manager is cached, so a refusal holds on every resolution;
        // it never matches phpredis's own Redis class; and it applies at once to a resolved manager.
        $this->app->extend('redis', static function (RedisManager $redis, Container $app): RedisManager {
            static::configure($redis, $app);

            return $redis;
        });
    }

    /**
     * Ensure no other client is to ignore Sentinel settings, then register the topology connector.
     *
     * @throws SentinelConfigurationException When another client is configured with a `sentinel_` key.
     */
    protected static function configure(RedisManager $redis, Container $app): void
    {
        static::ensureNoSentinelKeysForAnotherClient($app->make(Repository::class));

        // The manager binds the creator to itself; it uses only the captured $app, never $this.
        $redis->extend('phpredis', fn (): PhpRedisTopologyConnector => new PhpRedisTopologyConnector(
            new PhpRedisSentinelConnector($app->make(LoggerInterface::class)),
        ));
    }

    /**
     * Ensure there is no `sentinel_` key anywhere in `database.redis` when the client is not `phpredis`: the package's
     * connector never runs then, and Predis would open a standalone connection to the block's host and port without
     * a word.
     *
     * Unlike the `phpredis` path, which Laravel never tells the connection's name, the messages name the place, and
     * the client wherever changing it is part of the fix, so one attempt is enough to set both right.
     * Read the way Laravel reads it: a missing `client` means `phpredis`, a null one does not.
     *
     * @throws SentinelConfigurationException When a `sentinel_` key is set under another client.
     */
    protected static function ensureNoSentinelKeysForAnotherClient(Repository $config): void
    {
        $redis = $config->get('database.redis', []);

        if (! is_array($redis)) {
            return;
        }

        $client = array_key_exists('client', $redis) ? $redis['client'] : 'phpredis';

        if ($client === 'phpredis') {
            return;
        }

        $client = is_string($client) ? $client : get_debug_type($client);
        $wrongClient = ", but database.redis.client is {$client}: set it to phpredis";

        foreach (array_filter($redis, is_array(...)) as $name => $entry) {
            match ($name) {
                'client' => null,
                'options' => static::ensureNoSentinelKeys('the global Redis options have ', $entry, "{$wrongClient}, and move the key onto the Sentinel connection itself."),
                'clusters' => static::ensureNoSentinelKeysInClusters($entry),
                default => static::ensureNoSentinelKeysInConnection($name, $entry, $wrongClient),
            };
        }
    }

    /**
     * @param  array<array-key, mixed>  $connection  A `database.redis.*` entry.
     * @param  string  $wrongClient  Names the client, and the one to set, for the message.
     *
     * @throws SentinelConfigurationException When the connection or its options carry a `sentinel_` key.
     */
    protected static function ensureNoSentinelKeysInConnection(int|string $name, array $connection, string $wrongClient): void
    {
        static::ensureNoSentinelKeys("connection [{$name}] has ", $connection, "{$wrongClient}.");

        if (is_array($connection['options'] ?? null)) {
            static::ensureNoSentinelKeys("connection [{$name}] has ", $connection['options'], " in its options{$wrongClient}, and move the key onto the connection itself.");
        }
    }

    /**
     * @param  array<array-key, mixed>  $clusters  The `database.redis.clusters` array: each cluster's nodes and its
     *                                             own options, and the options shared by all.
     *
     * @throws SentinelConfigurationException When a node or an options array carries a `sentinel_` key.
     */
    protected static function ensureNoSentinelKeysInClusters(array $clusters): void
    {
        foreach (array_filter($clusters, is_array(...)) as $name => $cluster) {
            // Whatever the client, a Cluster is never a Sentinel connection: changing the client would not help.
            [$place, $arrays] = $name === 'options'
                ? ['the options shared by the Redis Clusters have ', [$cluster]]
                : ["Redis Cluster [{$name}] has ", array_filter($cluster, is_array(...))];

            foreach ($arrays as $settings) {
                static::ensureNoSentinelKeys($place, $settings, ', but a Cluster is never a Sentinel connection.');
            }
        }
    }

    /**
     * Ensure an array holds no `sentinel_` key; the first one completes the message: `{before}{key}{after}`.
     *
     * @param  array<array-key, mixed>  $settings
     *
     * @throws SentinelConfigurationException When the array holds a key starting with `sentinel_`.
     */
    protected static function ensureNoSentinelKeys(string $before, array $settings, string $after): void
    {
        $key = ConnectionSettings::firstSentinelKey($settings);

        if ($key !== null) {
            throw new SentinelConfigurationException($before.$key.$after);
        }
    }
}
