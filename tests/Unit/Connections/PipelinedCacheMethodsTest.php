<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use Composer\InstalledVersions;
use Illuminate\Redis\Connections\PhpRedisConnection;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use ReflectionMethod;
use ReflectionParameter;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * getManyViaPipeline() and idempotentPipeline(), which Laravel 13.43 and 13.44 added for RedisStore's multi-key
 * methods: the connection's own run through its pipeline(), so the package's loop recovers them, not Laravel's retry.
 */
final class PipelinedCacheMethodsTest extends TestCase
{
    private RecordingLogger $logger;

    /**
     * The refresh flag of every connector call.
     *
     * @var list<bool>
     */
    private array $refreshes = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    public function test_get_many_via_pipeline_sends_a_get_per_key_in_one_pipeline(): void
    {
        $client = new LosingClient(null, replies: ['1', false]);

        $this->assertSame(['1', false], $this->connection($client, new LosingClient(null))->getManyViaPipeline(['a', 'b']));
        $this->assertSame(['pipeline', 'get', 'get', 'exec'], $client->sent());
    }

    public function test_an_idempotent_pipeline_answers_the_pipelines_replies(): void
    {
        $client = new LosingClient(null, replies: [true, true]);

        $this->assertSame([true, true], $this->connection($client, new LosingClient(null))->idempotentPipeline(static function (object $pipeline): void {
            $pipeline->set('a', '1');
            $pipeline->set('b', '2');
        }));
        $this->assertSame(['pipeline', 'set', 'set', 'exec'], $client->sent());
    }

    /**
     * Atomic, the commands are wrapped in MULTI and EXEC inside the pipeline, and only the EXEC reply, the last,
     * holds their results.
     */
    public function test_an_atomic_idempotent_pipeline_answers_the_exec_reply(): void
    {
        $client = new LosingClient(null, replies: [true, true, true, [true, true]]);

        $this->assertSame([true, true], $this->connection($client, new LosingClient(null))->idempotentPipeline(static function (object $pipeline): void {
            $pipeline->setex('a', 60, '1');
            $pipeline->setex('b', 60, '2');
        }, atomic: true));
        $this->assertSame(['pipeline', 'multi', 'setex', 'setex', 'exec', 'exec'], $client->sent());
    }

    /**
     * As under Laravel's, a pipeline that answers false, phpredis's answer to an error reply starting `ERR`, answers
     * false atomic too, which RedisStore's putMany() reports as a write that failed.
     */
    public function test_an_atomic_idempotent_pipeline_answered_with_false_answers_false(): void
    {
        $client = new LosingClient(new RedisException('ERR wrong number of arguments'), 'exec', errorReply: true, passes: 1, thrown: false);

        $this->assertFalse($this->connection($client, new LosingClient(null))->idempotentPipeline(static function (object $pipeline): void {
            $pipeline->setex('a', 60, '1');
        }, atomic: true));
        $this->assertSame([], $this->refreshes, 'not retried');
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, list<string>}>
     */
    public static function pipelines(): iterable
    {
        yield 'getManyViaPipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->getManyViaPipeline(['a', 'b']),
            ['pipeline', 'get', 'get', 'exec'],
        ];
        yield 'idempotentPipeline()' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->idempotentPipeline(static fn (object $pipeline): mixed => $pipeline->del('a')),
            ['pipeline', 'del', 'exec'],
        ];
        yield 'idempotentPipeline(), atomic' => [
            static fn (PhpRedisSentinelConnection $c): mixed => $c->idempotentPipeline(static fn (object $pipeline): mixed => $pipeline->setex('a', 60, '1'), atomic: true),
            ['pipeline', 'multi', 'setex', 'exec', 'exec'],
        ];
    }

    /**
     * A lost connection at EXEC is retried by the package's loop, with its warning and a forced rediscovery, and the
     * whole pipeline is sent again on the new client.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     * @param  list<string>  $sent
     */
    #[DataProvider('pipelines')]
    public function test_a_connection_lost_at_exec_is_retried_whole_by_the_packages_loop($operation, array $sent): void
    {
        $client = new LosingClient(new RedisException('Connection lost'), 'exec', passes: count(array_keys($sent, 'exec', true)) - 1);
        $replacement = new LosingClient(null);

        $operation($this->connection($client, $replacement));

        $this->assertSame($sent, $client->sent());
        $this->assertSame($sent, $replacement->sent());
        $this->assertSame([true], $this->refreshes);
        $this->assertCount(1, $this->logger->warnings());
    }

    /**
     * @return iterable<string, array{string, list<array{string, string, bool, mixed}>, string}>
     */
    public static function laravelsMethods(): iterable
    {
        // the method, Laravel's parameters (name, type, whether optional, default), the release that added it
        yield 'getManyViaPipeline()' => ['getManyViaPipeline', [['keys', 'array', false, null]], '13.43.0'];
        yield 'idempotentPipeline()' => ['idempotentPipeline', [['callback', 'callable', false, null], ['atomic', 'bool', true, false]], '13.44.0'];
    }

    /**
     * An override takes Laravel's parameters, then any a later release adds, ignored: with Laravel's signature alone,
     * a release that adds one would stop the package from loading. So a change to Laravel's parameters, or a return
     * type added, fails here instead, for review. Before the release that added a method, Laravel has none.
     *
     * @param  list<array{string, string, bool, mixed}>  $parameters
     */
    #[DataProvider('laravelsMethods')]
    public function test_an_override_takes_laravels_parameters_and_ignores_any_added_later(string $method, array $parameters, string $since): void
    {
        $ours = (new ReflectionMethod(PhpRedisSentinelConnection::class, $method))->getParameters();
        $rest = array_pop($ours);

        $this->assertSame($parameters, self::describe($ours));
        $this->assertNotNull($rest);
        $this->assertSame(['rest', 'mixed', true], [$rest->getName(), (string) $rest->getType(), $rest->isVariadic()]);
        $this->assertNull((new ReflectionMethod(PhpRedisSentinelConnection::class, $method))->getReturnType());

        $installed = ltrim((string) InstalledVersions::getPrettyVersion('laravel/framework'), 'v');

        if (! method_exists(PhpRedisConnection::class, $method)) {
            $this->assertTrue(version_compare($installed, $since, '<'), "Laravel {$installed} has no {$method}(), which {$since} added");

            return;
        }

        $laravels = new ReflectionMethod(PhpRedisConnection::class, $method);

        $this->assertSame($parameters, self::describe($laravels->getParameters()), "Laravel {$installed} changed {$method}()'s parameters: review the override");
        $this->assertNull($laravels->getReturnType(), "Laravel {$installed} gave {$method}() a return type, which the override must declare too");
    }

    /**
     * Each parameter's name, type, whether it is optional, and its default.
     *
     * @param  array<int, ReflectionParameter>  $parameters
     * @return list<array{string, string, bool, mixed}>
     */
    private static function describe(array $parameters): array
    {
        return array_values(array_map(static fn (ReflectionParameter $parameter): array => [
            $parameter->getName(),
            (string) $parameter->getType(),
            $parameter->isOptional(),
            $parameter->isDefaultValueAvailable() ? $parameter->getDefaultValue() : null,
        ], $parameters));
    }

    /**
     * A connection whose connector records its refresh flags and hands back the replacement.
     */
    private function connection(LosingClient $client, LosingClient $replacement): PhpRedisSentinelConnection
    {
        $connector = function (bool $refresh = false) use ($replacement): LosingClient {
            $this->refreshes[] = $refresh;

            return $replacement;
        };

        return new PhpRedisSentinelConnection(
            $client,
            $connector,
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
        );
    }
}
