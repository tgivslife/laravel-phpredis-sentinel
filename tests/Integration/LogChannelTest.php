<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Illuminate\Contracts\Queue\Factory;
use Illuminate\Log\Events\MessageLogged;
use Illuminate\Support\Facades\Event;
use Psr\Log\LoggerInterface;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A connection recovers, or gives up, whatever becomes of the warning about it, on Laravel's own log channels.
 */
final class LogChannelTest extends IntegrationTestCase
{
    public function test_a_log_on_a_full_disk_does_not_stop_the_recovery(): void
    {
        $connection = $this->connectionLoggingTo(['driver' => 'single', 'path' => '/dev/full']);
        $connection->set('k', 'v');
        $this->dropClients();

        $this->assertSame('v', $connection->get('k'));
        $this->assertSame('v', $connection->get('k'));
    }

    /**
     * Its push fails on the dropped connection too, and is retried without a warning, which would call it again.
     */
    public function test_a_listener_of_the_log_can_queue_a_job_on_the_connection_that_was_dropped(): void
    {
        $this->application()['config']->set('queue.connections.redis', [
            'driver' => 'redis', 'connection' => 'default', 'queue' => 'default', 'retry_after' => 90,
        ]);
        $connection = $this->connectionLoggingTo(['driver' => 'single', 'path' => '/dev/null']);
        $connection->set('k', 'v');

        $calls = 0;
        Event::listen(MessageLogged::class, function () use (&$calls): void {
            // Without the limit, a loop would end the test run rather than fail the test.
            if (++$calls < 10) {
                $this->application()->make(Factory::class)->connection('redis')->pushRaw('{}');
            }
        });
        $this->dropClients();

        $this->assertSame('v', $connection->get('k'));
        $this->assertSame([1, 1], [$calls, $connection->llen('queues:default')]);
    }

    /**
     * With the master down, a connection is not open until a retry succeeds, so the listener's own command opens
     * another one.
     */
    public function test_a_listener_of_the_log_can_use_a_connection_that_cannot_be_opened(): void
    {
        $this->connectionLoggingTo(['driver' => 'single', 'path' => '/dev/null'], ['retry_attempts' => 1]);
        $redis = $this->application()->make('redis');
        $redis->purge('default');

        $calls = 0;
        Event::listen(MessageLogged::class, static function () use (&$calls, $redis): void {
            // Without the limit, a loop would end the test run rather than fail the test.
            if (++$calls < 10) {
                $redis->connection('default');
            }
        });
        Servers::kill(Servers::MASTER);

        try {
            $redis->connection('default');
            $this->fail('Expected the connection to give up.');
        } catch (SentinelFailoverException) {
            $this->assertSame(1, $calls);
        }
    }

    /**
     * @param  array<string, string>  $channel
     * @param  array<string, mixed>  $settings
     */
    private function connectionLoggingTo(array $channel, array $settings = []): PhpRedisSentinelConnection
    {
        $app = $this->application();
        $app['config']->set('logging.channels.test', $channel);
        $app['config']->set('logging.default', 'test');
        $app->instance(LoggerInterface::class, $app->make('log'));

        return $this->sentinelConnection($settings);
    }

    private function dropClients(): void
    {
        $this->assertNotFalse(Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'KILL', 'TYPE', 'normal', 'SKIPME', 'yes'));
    }
}
