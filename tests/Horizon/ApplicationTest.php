<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Horizon;

use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\HorizonApplication;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * How an application that installs the package is wired: Laravel discovers the package, and the connections its
 * configuration names are the package's, and so is `horizon`, which Horizon makes itself from the queue's.
 */
final class ApplicationTest extends HorizonTestCase
{
    public function test_the_queues_the_caches_and_horizons_connections_are_the_packages_on_the_master(): void
    {
        $connections = $this->connections();

        $this->assertSame([
            'queue' => ['class' => PhpRedisSentinelConnection::class, 'port' => Servers::MASTER, 'database' => 0, 'prefix' => 'app:'],
            'cache' => ['class' => PhpRedisSentinelConnection::class, 'port' => Servers::MASTER, 'database' => 1, 'prefix' => 'app:'],
            'horizon' => ['class' => PhpRedisSentinelConnection::class, 'port' => Servers::MASTER, 'database' => 0, 'prefix' => 'horizon:'],
        ], $connections);
    }

    public function test_horizons_copy_of_the_queues_connection_keeps_every_setting_and_gets_horizons_prefix(): void
    {
        $this->horizon = HorizonApplication::with(['HORIZON_PREFIX' => 'metadata:']);

        $redis = $this->horizon->run('return config(\'database.redis\');');
        $this->assertIsArray($redis);
        $this->assertSame(self::SENTINEL_HOSTS, $redis['queue']['sentinel_hosts']);
        $this->assertSame($redis['queue'] + ['options' => ['prefix' => 'metadata:']], $redis['horizon']);

        $this->assertSame(['app:', 'app:', 'metadata:'], array_column($this->connections(), 'prefix'));
    }

    /**
     * Each of the application's connections, opened as Laravel opens it: its class, and its client's node, database and
     * prefix.
     *
     * @return array<string, array<string, mixed>>
     */
    private function connections(): array
    {
        $connections = $this->horizon->run(<<<'PHP'
            foreach (['queue', 'cache', 'horizon'] as $name) {
                $connection = app('redis')->connection($name);
                $client = $connection->client();
                $connections[$name] = [
                    'class' => $connection::class,
                    'port' => $client->getPort(),
                    'database' => $client->getDbNum(),
                    'prefix' => $client->getOption(Redis::OPT_PREFIX),
                ];
            }
            return $connections;
            PHP);
        $this->assertIsArray($connections);

        return $connections;
    }
}
