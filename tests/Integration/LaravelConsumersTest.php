<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use Illuminate\Cache\RateLimiter;
use Illuminate\Cache\RedisTaggedCache;
use Illuminate\Cache\Repository;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Contracts\Session\Session;
use Illuminate\Queue\Jobs\RedisJob;
use Illuminate\Queue\RedisQueue;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use Redis;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Laravel's cache, rate limiter, session and queue on a Sentinel connection, across SENTINEL FAILOVER.
 *
 * They reach Redis only through the connection, so each is checked the way it is used: the cache, the rate limiter and
 * the queue held across the failover, as a long-running process holds them; the session, and the cache's writes on
 * several keys, by a later request in the same long-lived worker, such as Octane's, which opens a new connection on
 * the master the process cached (under php-fpm the cache lasts one request). A worker's blocking pop runs in a forked
 * child.
 */
#[Group('failover')]
final class LaravelConsumersTest extends IntegrationTestCase
{
    /**
     * The job the queue tests push. Nothing runs it: the tests pop it and read its payload.
     */
    private const string JOB = 'Handler@handle';

    /**
     * @param  Application  $app
     */
    #[\Override]
    protected function defineEnvironment($app): void
    {
        $app['config']->set('cache.prefix', 'cache:');
        $app['config']->set('cache.stores.redis', ['driver' => 'redis', 'connection' => 'default', 'lock_connection' => 'default']);
        $app['config']->set('session.connection', 'default');
        $app['config']->set('queue.connections.redis', [
            'driver' => 'redis',
            'connection' => 'default',
            'queue' => 'default',
            'retry_after' => 90,
            'block_for' => null,
        ]);
    }

    /**
     * Two caches, each on a connection of its own, as two processes would hold them: one reads first after the
     * failover, the other writes several entries, through a MULTI that RedisStore opens by hand before Laravel 13.44,
     * and from 13.44 queues in idempotentPipeline().
     */
    public function test_the_cache_held_across_a_failover_keeps_its_entries_and_locks(): void
    {
        $reading = $this->request();
        $cache = $this->cache();
        $writing = $this->request();
        $writingCache = $this->cache();

        $this->assertTrue($cache->put('before', 'kept', 60));
        $this->assertSame(1, $cache->increment('counter'));
        $lock = $cache->lock('report', 60);
        $this->assertTrue($lock->get());
        $this->assertTrue($writingCache->has('before'), 'held: open on the old master');
        $this->assertOnBothReplicas($reading);

        $master = $this->failOverAndWaitForTheDemotion();

        $this->assertSame('kept', $cache->get('before'));
        $this->assertTrue($writingCache->putMany(['one' => 'first', 'two' => 'second'], 60));
        $this->assertCount(2, $this->logger->warnings(), 'one for each connection');

        $this->assertSame(['one' => 'first', 'two' => 'second'], $cache->many(['one', 'two']));
        $this->assertTrue($cache->add('added', 'first', 60));
        $this->assertFalse($cache->add('added', 'second', 60));
        $this->assertSame(2, $cache->increment('counter'));
        $this->assertFalse($cache->lock('report', 60)->get(), 'still held');
        $this->assertTrue($lock->release());
        $this->assertTrue($cache->forget('before'));

        $this->assertSame([$master, $master], [$reading->client()->getPort(), $writing->client()->getPort()]);
        $this->assertCount(2, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
    }

    /**
     * The cache's calls on several keys, each held across the failover on a connection of its own: putMany() with no
     * TTL, deleteMultiple() and a tagged cache's many(). From Laravel 13.43 and 13.44 they send their commands in one
     * pipeline, through getManyViaPipeline() and idempotentPipeline(); before then, one key at a time.
     */
    public function test_the_caches_calls_on_several_keys_held_across_a_failover_are_retried_on_the_new_master(): void
    {
        $writing = $this->request();
        $writingCache = $this->cache();
        $deleting = $this->request();
        $deletingCache = $this->cache();
        $reading = $this->request();
        $readingCache = $this->cache();

        $this->assertTrue($readingCache->tags(['report'])->put('one', 'first', 60));
        $this->assertTrue($readingCache->tags(['report'])->put('two', 'second', 60));
        $this->assertTrue($deletingCache->putMany(['old' => 'x', 'older' => 'y'], 60));
        $this->assertFalse($writingCache->has('three'), 'held: open on the old master');
        $this->assertOnBothReplicas($reading);

        $master = $this->failOverAndWaitForTheDemotion();

        $this->assertTrue($writingCache->putMany(['three' => 'third', 'four' => 'fourth']));
        $this->assertTrue($deletingCache->deleteMultiple(['old', 'older']));
        // Before 13.43 a tagged cache's many() reads its keys untagged, and finds nothing.
        $tagged = method_exists(RedisTaggedCache::class, 'many') ? ['one' => 'first', 'two' => 'second'] : ['one' => null, 'two' => null];
        $this->assertSame($tagged, $readingCache->tags(['report'])->many(['one', 'two']));

        $ports = [$writing->client()->getPort(), $deleting->client()->getPort(), $reading->client()->getPort()];
        $this->assertSame([$master, $master, $master], $ports);
        $this->assertCount(3, $this->logger->warnings(), 'one for each connection');

        $this->assertSame(
            ['three' => 'third', 'four' => 'fourth', 'old' => null, 'older' => null],
            $readingCache->many(['three', 'four', 'old', 'older']),
        );
        $this->assertSame(-1, Servers::node($master)->ttl('cache:three'), 'written with no TTL');
    }

    /**
     * @return iterable<string, array{Closure(Repository): bool, array<string, string|null>}>
     */
    public static function writesOnSeveralKeys(): iterable
    {
        // the write, then what the cache holds for its keys
        yield 'putMany() with no TTL' => [
            static fn (Repository $cache): bool => $cache->putMany(['one' => 'first', 'two' => 'second']),
            ['one' => 'first', 'two' => 'second'],
        ];
        yield 'deleteMultiple()' => [
            static fn (Repository $cache): bool => $cache->deleteMultiple(['one', 'two']),
            ['one' => null, 'two' => null],
        ];
    }

    /**
     * A later request in the same long-lived worker opens on the master this process cached, now a replica, where a
     * write on several keys gets READONLY: retried on the new master, whether it is sent in one pipeline, as from
     * Laravel 13.44, or one key at a time.
     *
     * @param  Closure(Repository): bool  $write
     * @param  array<string, string|null>  $held
     */
    #[DataProvider('writesOnSeveralKeys')]
    public function test_a_write_on_several_keys_on_a_stale_cached_master_is_retried_on_the_new_master(Closure $write, array $held): void
    {
        // Caches 6390 as the service's master for this process.
        $earlier = $this->request();
        $this->assertTrue($this->cache()->putMany(['one' => 'old', 'two' => 'old'], 60));
        $this->assertOnBothReplicas($earlier);

        $master = $this->failOverAndWaitForTheDemotion();

        $later = $this->request();
        $this->assertSame(Servers::MASTER, $later->client()->getPort(), 'on the stale cached address');
        $cache = $this->cache();

        $this->assertTrue($write($cache));
        $this->assertSame($master, $later->client()->getPort());
        $this->assertCount(1, $this->logger->warnings(), 'retried');
        $this->assertStringContainsString('READONLY', $this->logger->warnings()[0]);
        $this->assertSame($held, $cache->many(['one', 'two']));
    }

    /**
     * The rate limiter keeps its counter unserialized, turning a configured serializer off around its calls: the
     * counter must stay a plain integer across the failover, and the serializer be back on the client afterwards.
     */
    public function test_the_rate_limiter_held_across_a_failover_keeps_counting_with_a_serializer(): void
    {
        $connection = $this->request(['serializer' => Redis::SERIALIZER_PHP]);
        $limiter = new RateLimiter($this->cache());

        $this->assertSame(1, $limiter->hit('login'));
        $this->assertSame(2, $limiter->hit('login'));
        $this->assertOnBothReplicas($connection);

        $master = $this->failOverAndWaitForTheDemotion();

        $this->assertSame('2', $limiter->attempts('login'));
        $this->assertSame(3, $limiter->hit('login'));
        $this->assertSame('3', Servers::node($master)->get('cache:login'), 'a plain integer');
        $this->assertSame(Redis::SERIALIZER_PHP, $connection->client()->getOption(Redis::OPT_SERIALIZER));

        $this->assertSame($master, $connection->client()->getPort());
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
    }

    public function test_a_session_saved_before_a_failover_is_read_and_written_by_a_later_request_in_the_same_worker(): void
    {
        $connection = $this->request();
        $session = $this->redisSession();
        $session->put('user', 42);
        $session->save();
        $this->assertOnBothReplicas($connection);

        $master = $this->failOverAndWaitForTheDemotion();

        // The next request opens its connection on the master this process cached, now a replica, with no role check.
        $connection = $this->request();
        $this->assertSame(Servers::MASTER, $connection->client()->getPort(), 'on the stale cached address');
        $next = $this->redisSession($session->getId());
        $this->assertSame(42, $next->get('user'), 'read from the demoted node');
        $next->put('visits', 2);
        $next->save();

        $this->assertSame($master, $connection->client()->getPort());
        $this->assertCount(1, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
        $this->assertStringContainsString('READONLY', $this->logger->warnings()[0]);

        $this->request();
        $last = $this->redisSession($session->getId());
        $this->assertSame([42, 2], [$last->get('user'), $last->get('visits')]);
    }

    /**
     * Two queues, each on a connection of its own: one pops first after the failover, the other pushes in bulk, a
     * transaction inside a pipeline.
     */
    public function test_the_queue_held_across_a_failover_keeps_its_jobs(): void
    {
        $popping = $this->request();
        $queue = $this->queue();
        $pushing = $this->request();
        $bulkQueue = $this->queue();

        $queue->push(self::JOB, ['job' => 'immediate']);
        $queue->later(1, self::JOB, ['job' => 'delayed']);
        $this->assertSame(2, $bulkQueue->size(), 'held: open on the old master');
        $this->assertOnBothReplicas($popping);

        $master = $this->failOverAndWaitForTheDemotion();

        $bulkQueue->bulk([self::JOB, self::JOB], ['job' => 'bulk'], 'bulk');

        // The delayed job is due by now: the first pop moves it to the queue, behind the other.
        $immediate = $this->pop($queue);
        $this->assertCount(2, $this->logger->warnings(), 'one for each connection');
        $this->assertSame(['immediate', 1], [$immediate->payload()['data']['job'], $immediate->attempts()]);
        $immediate->release();

        $delayed = $this->pop($queue);
        $this->assertSame('delayed', $delayed->payload()['data']['job']);
        $delayed->delete();

        $released = $this->pop($queue);
        $this->assertSame(['immediate', 2], [$released->payload()['data']['job'], $released->attempts()]);
        $released->delete();

        $this->assertSame([0, 0, 0], [$queue->pendingSize(), $queue->delayedSize(), $queue->reservedSize()]);
        $this->assertSame(2, $queue->pendingSize('bulk'), 'pushed once');

        $this->assertSame([$master, $master], [$popping->client()->getPort(), $pushing->client()->getPort()]);
        $this->assertCount(2, $this->logger->warnings(), implode("\n", $this->logger->warnings()));
    }

    /**
     * A worker waiting with `block_for` for a job's notification: its blocking pop moves to the new master, and gets
     * the job pushed there.
     */
    public function test_a_worker_waiting_for_a_job_across_a_failover_gets_it_from_the_new_master(): void
    {
        $child = $this->fork(function (Closure $progress): array {
            $connection = $this->request(settings: ['read_timeout' => 1.0]);
            $this->application()['config']->set('queue.connections.redis.block_for', 30);
            $progress('waiting');
            $job = $this->queue()->pop();

            return [
                'job' => $job?->payload()['data']['job'],
                'port' => $connection->client()->getPort(),
                'warnings' => $this->logger->warnings(),
            ];
        });
        Servers::waitUntil(fn (): bool => Servers::blockedClients(Servers::MASTER) > 0, 5, 'the worker to block on the master');

        $master = Servers::failover();
        Servers::waitUntil(fn (): bool => Servers::blockedClients($master) > 0, self::RECOVERY_SECONDS, 'the worker to block on the new master');
        $this->request();
        $this->queue()->push(self::JOB, ['job' => 'after']);
        $result = $child->result(5);

        $this->assertSame('after', $result['job']);
        $this->assertSame($master, $result['port']);
        $this->assertCount(1, $result['warnings'], implode("\n", $result['warnings']));
    }

    /**
     * What a new request or process does first: open the Sentinel connection, and forget the cache, session and queue
     * managers, which hold the Redis manager they were built with.
     *
     * @param  array<string, mixed>  $options  The global Redis options.
     * @param  array<string, mixed>  $settings  The connection's block.
     */
    private function request(array $options = [], array $settings = []): PhpRedisSentinelConnection
    {
        $connection = $this->sentinelConnection($settings, $options);

        foreach (['cache', 'cache.store', 'session', 'session.store', 'queue', 'queue.connection'] as $service) {
            $this->application()->forgetInstance($service);
        }

        return $connection;
    }

    private function cache(): Repository
    {
        $cache = $this->application()['cache']->store('redis');
        $this->assertInstanceOf(Repository::class, $cache);

        return $cache;
    }

    /**
     * The redis session driver's session, started: a new one, or the one with the given ID.
     */
    private function redisSession(?string $id = null): Session
    {
        $session = $this->application()['session']->driver('redis');
        $this->assertInstanceOf(Session::class, $session);

        if ($id !== null) {
            $session->setId($id);
        }

        $session->start();

        return $session;
    }

    private function queue(): RedisQueue
    {
        $queue = $this->application()['queue']->connection('redis');
        $this->assertInstanceOf(RedisQueue::class, $queue);

        return $queue;
    }

    private function pop(RedisQueue $queue): RedisJob
    {
        $job = $queue->pop();
        $this->assertInstanceOf(RedisJob::class, $job);

        return $job;
    }
}
