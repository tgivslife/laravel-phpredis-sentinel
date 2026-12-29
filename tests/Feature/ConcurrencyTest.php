<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Feature;

use Closure;
use Illuminate\Process\FakeProcessResult;
use Illuminate\Process\PendingProcess;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Concurrency;
use Illuminate\Support\Facades\Exceptions;
use Illuminate\Support\Facades\Process;
use PHPUnit\Framework\Attributes\DataProvider;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\TestCase;
use Throwable;

/**
 * An exception raised in a child process of Concurrency::run(). Laravel makes a new one for the caller, from those of
 * its constructor's parameters that it can read as properties, and from its message if the class has no constructor.
 */
final class ConcurrencyTest extends TestCase
{
    /**
     * @return iterable<string, array{Closure(): never, Throwable}>
     */
    public static function exceptions(): iterable
    {
        // the task, what the caller is to get
        yield 'a failover, of a write that may have run' => [
            static fn (): never => throw new SentinelFailoverException('gave up', 7, new RedisException('Connection lost'), mayHaveRun: true),
            new SentinelFailoverException('gave up', 7, mayHaveRun: true),
        ];
        yield 'a failover, of a write that did not run' => [
            static fn (): never => throw new SentinelFailoverException('gave up'),
            new SentinelFailoverException('gave up'),
        ];
        yield 'no master, though a sentinel answered' => [
            static fn (): never => throw new SentinelDiscoveryException('no master yet', anySentinelAnswered: true),
            new SentinelDiscoveryException('no master yet', anySentinelAnswered: true),
        ];
        yield 'no sentinel' => [
            static fn (): never => throw new SentinelDiscoveryException('no sentinel answered'),
            new SentinelDiscoveryException('no sentinel answered'),
        ];
        yield 'a setting' => [
            static fn (): never => throw new SentinelConfigurationException('No Redis sentinel hosts configured'),
            new SentinelConfigurationException('No Redis sentinel hosts configured'),
        ];
    }

    /**
     * @param  Closure(): never  $task
     */
    #[DataProvider('exceptions')]
    public function test_an_exception_of_a_concurrent_task_reaches_the_caller_whole(Closure $task, Throwable $expected): void
    {
        Exceptions::fake();
        Process::fake(self::runInThisProcess(...));

        try {
            Concurrency::driver('process')->run([$task]);
        } catch (Throwable $exception) {
            $this->assertSame(self::described($expected), self::described($exception));

            return;
        }

        $this->fail('Expected the exception of the task.');
    }

    /**
     * What Laravel starts for a task: a command that finds it, and the key to sign its result with, in the environment.
     */
    private static function runInThisProcess(PendingProcess $process): FakeProcessResult
    {
        $variables = array_intersect_key($process->environment, ['LARAVEL_CONCURRENCY_HMAC_KEY' => true, 'LARAVEL_INVOKABLE_CLOSURE' => true]);
        $_SERVER = $variables + $_SERVER;

        try {
            Artisan::call('invoke-serialized-closure');
        } finally {
            $_SERVER = array_diff_key($_SERVER, $variables);
        }

        return Process::result(Artisan::output());
    }

    /**
     * @return array{class-string, string, int|string, bool|null}
     */
    private static function described(Throwable $exception): array
    {
        return [$exception::class, $exception->getMessage(), $exception->getCode(), match (true) {
            $exception instanceof SentinelFailoverException => $exception->mayHaveRun,
            $exception instanceof SentinelDiscoveryException => $exception->anySentinelAnswered,
            default => null,
        }];
    }
}
