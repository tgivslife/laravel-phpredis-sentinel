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

    /**
     * Commands that block, but are no pops: they wait for replicas, or take their wait as an option.
     */
    private const array NO_POPS = ['wait', 'waitaof', 'xread', 'xreadgroup'];

    /**
     * The commands that older servers among those tested don't have, by the Redis version they came with.
     */
    private const array CAME_WITH = [
        '7.4' => ['hexpiretime', 'hpexpiretime', 'hpttl', 'httl'],
        '8.0' => ['vcard', 'vdim', 'vemb', 'vgetattr', 'vinfo', 'vismember', 'vlinks', 'vrandmember', 'vsim'],
        '8.4' => ['digest', 'vrange'],
        '8.10' => ['sdiffcard', 'sunioncard'],
        '8.12' => ['bitrangeintarray'],
    ];

    /**
     * The commands that older phpredis versions have no method for, by the version they came with.
     */
    private const array PHPREDIS_HAS_SINCE = [
        '6.4.0' => ['bitrangeintarray', 'digest', 'sdiffcard', 'sunioncard'],
    ];

    public function test_they_are_phpredis_methods_and_the_server_flags_them_as_reads(): void
    {
        $flags = $this->commandFlags();
        $methods = $this->phpredisMethods();
        $retryable = $this->retryableCommands();

        $missing = array_diff($retryable, $methods);

        foreach (self::PHPREDIS_HAS_SINCE as $version => $commands) {
            if (version_compare((string) phpversion('redis'), $version, '<')) {
                $missing = array_diff($missing, $commands);
            }
        }

        $this->assertSame([], $missing, 'no method of phpredis');
        $this->assertSame(array_unique($retryable), $retryable);

        $others = array_filter($retryable, static fn (string $command): bool => ! in_array('readonly', $flags[$command] ?? [], true));

        // A server can't say what a command does that came after it.
        foreach (self::CAME_WITH as $version => $commands) {
            if (version_compare(Servers::version(Servers::MASTER), $version, '<')) {
                $others = array_diff($others, $commands);
            }
        }

        $this->assertEqualsCanonicalizing([...self::LARAVELS_WRITES, ...self::NEITHER, ...self::OVER_A_READ], array_values($others));
    }

    public function test_every_command_of_phpredis_that_the_server_flags_as_a_read_is_among_them(): void
    {
        $reads = array_keys(array_filter($this->commandFlags(), static fn (array $flags): bool => in_array('readonly', $flags, true)));

        $this->assertSame([], array_values(array_diff(array_intersect($this->phpredisMethods(), $reads), $this->retryableCommands())));
    }

    /**
     * One missing from them would be cut off at the read timeout, and not sent again.
     */
    public function test_every_command_of_phpredis_that_the_server_flags_as_blocking_is_run_as_a_blocking_pop(): void
    {
        $blocking = array_keys(array_filter($this->commandFlags(), static fn (array $flags): bool => in_array('blocking', $flags, true)));
        $pops = (new ReflectionClassConstant(PhpRedisSentinelConnection::class, 'BLOCKING_TIMEOUTS'))->getValue();
        $this->assertIsArray($pops);

        $this->assertSame([], array_values(array_diff(array_intersect($this->phpredisMethods(), $blocking), array_keys($pops), self::NO_POPS)));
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
