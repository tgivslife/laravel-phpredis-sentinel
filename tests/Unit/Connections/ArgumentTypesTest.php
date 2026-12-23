<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Illuminate\Redis\Connections\PhpRedisConnection;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use TypeError;

/**
 * An argument of another scalar type than phpredis declares is converted, as it is on Laravel's own connection: an
 * integer key, say, or a TTL read from a form. Laravel, Horizon and applications all pass such arguments.
 */
final class ArgumentTypesTest extends TestCase
{
    /**
     * @return iterable<string, array{string, list<mixed>, list<mixed>}>
     */
    public static function arguments(): iterable
    {
        // the command, the arguments given, what phpredis receives
        yield 'an integer key' => ['get', [123], ['123']];
        yield 'a string TTL' => ['expire', ['k', '60'], ['k', 60, null]];
        yield 'a string amount' => ['incrby', ['k', '5'], ['k', 5]];
        yield 'an integer field' => ['hget', ['h', 7], ['h', '7']];
        yield "integer scores, as in Horizon's trimming of its jobs" => ['zremrangebyscore', ['z', 0, 5], ['z', '0', '5']];
        yield 'a string number of keys' => ['eval', ['return 1', '1', 'k'], ['return 1', ['k'], 1]];
        yield 'a script for evalsha(), sent whole' => ['evalsha', ['return 1', '1', 'k', 'v'], ['return 1', ['k', 'v'], 1]];
        yield 'an integer key to a blocking pop' => ['blpop', [5, 1], ['5', 1]];
    }

    /**
     * @param  list<mixed>  $arguments
     * @param  list<mixed>  $received
     */
    #[DataProvider('arguments')]
    public function test_phpredis_receives_an_argument_converted_to_the_type_it_declares(string $command, array $arguments, array $received): void
    {
        $this->package($client = self::client())->{$command}(...$arguments);

        $this->assertSame($received, $client->received);
    }

    public function test_an_argument_php_cannot_convert_is_refused_as_on_laravels_connection(): void
    {
        foreach ([new PhpRedisConnection(self::client()), $this->package(self::client())] as $connection) {
            try {
                $connection->expire('k', 'a minute');
                $this->fail('Expected the TTL to be refused.');
            } catch (TypeError $error) {
                $this->assertStringContainsString('must be of type int, string given', $error->getMessage());
            }
        }
    }

    private function package(Redis $client): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection($client, null, [], new SentinelRetryPolicy($logger = new RecordingLogger), $logger);
    }

    /**
     * A client with phpredis's own signatures, which answers every command and keeps the arguments of the last.
     */
    private static function client(): Redis
    {
        return new class extends Redis
        {
            /** @var list<mixed> */
            public array $received = [];

            public function get(string $key): mixed
            {
                return $this->answer($key);
            }

            public function expire(string $key, int $timeout, ?string $mode = null): bool
            {
                return $this->answer($key, $timeout, $mode) === 1;
            }

            public function incrBy(string $key, int $value): int
            {
                return $this->answer($key, $value);
            }

            public function hGet(string $key, string $member): mixed
            {
                return $this->answer($key, $member);
            }

            public function zRemRangeByScore(string $key, string $start, string $end): int
            {
                return $this->answer($key, $start, $end);
            }

            public function eval(string $script, array $args = [], int $num_keys = 0): mixed
            {
                return $this->answer($script, $args, $num_keys);
            }

            public function blPop(string|array $key_or_keys, string|float|int $timeout_or_key, mixed ...$extra_args): array
            {
                $this->answer($key_or_keys, $timeout_or_key, ...$extra_args);

                return ['5', 'element'];
            }

            private function answer(mixed ...$received): int
            {
                $this->received = array_values($received);

                return 1;
            }
        };
    }
}
