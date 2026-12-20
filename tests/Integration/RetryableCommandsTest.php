<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Redis;
use ReflectionClassConstant;
use ReflectionMethod;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * The commands that are sent again though they may have run, held against what the server says each command does. A
 * write among them would run twice, and a read missing from them would fail where it could have been repeated.
 */
final class RetryableCommandsTest extends IntegrationTestCase
{
    /**
     * Writes that Laravel sends again too: the second time, they change nothing more.
     */
    private const array LARAVELS_WRITES = ['del', 'hmset', 'mset'];

    /**
     * Neither a read nor a write to Redis: they ask about the server, or concern the connection alone.
     */
    private const array NEITHER = [
        'command', 'echo', 'info', 'lastsave', 'multi', 'object', 'ping', 'pubsub', 'role', 'select', 'time', 'unwatch', 'watch', 'xinfo',
    ];

    /**
     * phpredis's own methods, over GET and HGET.
     */
    private const array OVER_A_READ = ['getwithmeta', 'hgetwithmeta'];

    public function test_they_are_phpredis_methods_and_the_server_flags_them_as_reads(): void
    {
        $flags = $this->commandFlags();
        $methods = $this->phpredisMethods();
        $retryable = $this->retryableCommands();

        $this->assertSame([], array_diff($retryable, $methods), 'no method of phpredis');
        $this->assertSame(array_unique($retryable), $retryable);

        $others = array_filter($retryable, static fn (string $command): bool => ! in_array('readonly', $flags[$command] ?? [], true));
        // The commands of vector sets came with Redis 8, and the servers here are older.
        $others = array_filter($others, static fn (string $command): bool => isset($flags[$command]) || ! str_starts_with($command, 'v'));

        $this->assertEqualsCanonicalizing([...self::LARAVELS_WRITES, ...self::NEITHER, ...self::OVER_A_READ], array_values($others));
    }

    public function test_every_command_of_phpredis_that_the_server_flags_as_a_read_is_among_them(): void
    {
        $reads = array_keys(array_filter($this->commandFlags(), static fn (array $flags): bool => in_array('readonly', $flags, true)));

        $this->assertSame([], array_values(array_diff(array_intersect($this->phpredisMethods(), $reads), $this->retryableCommands())));
    }

    /**
     * @return list<string>
     */
    private function retryableCommands(): array
    {
        $commands = (new ReflectionClassConstant(PhpRedisSentinelConnection::class, 'RETRYABLE_COMMANDS'))->getValue();
        $this->assertIsList($commands);

        return array_map(static fn (mixed $command): string => is_string($command) ? $command : '', $commands);
    }

    /**
     * @return list<string>
     */
    private function phpredisMethods(): array
    {
        return array_map(
            static fn (ReflectionMethod $method): string => strtolower($method->getName()),
            (new \ReflectionClass(Redis::class))->getMethods(),
        );
    }

    /**
     * What the server says each of its commands does, by the command's name.
     *
     * @return array<string, list<string>>
     */
    private function commandFlags(): array
    {
        $server = Servers::node(Servers::MASTER);
        // Without it, phpredis answers each flag with true.
        $server->setOption(Redis::OPT_REPLY_LITERAL, true);

        $flags = [];

        foreach ($server->rawCommand('COMMAND') as [$name, , $commandFlags]) {
            $flags[strtolower($name)] = $commandFlags;
        }

        return $flags;
    }
}
