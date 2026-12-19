<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connections;

use Closure;
use ErrorException;
use Illuminate\Events\Dispatcher;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Events\CommandExecuted;
use Illuminate\Redis\Events\CommandFailed;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Recovery\SentinelRetryPolicy;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\LosingClient;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;
use Throwable;

/**
 * Laravel's command events: dispatched for every attempt as Laravel dispatches them, and a listener's own error is
 * raised, never taken for the command's.
 */
final class CommandEventsTest extends TestCase
{
    private RecordingLogger $logger;

    /**
     * How often the connector was asked for a client.
     */
    private int $rediscoveries = 0;

    protected function setUp(): void
    {
        parent::setUp();

        $this->logger = new RecordingLogger;
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection): mixed, string, Throwable}>
     */
    public static function failingListeners(): iterable
    {
        $commands = [
            'a command' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->incr('k'), 'incr'],
            'a blocking pop' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->blpop('q', 1), 'blpop'],
            'a blocking pop without a timeout' => [static fn (PhpRedisSentinelConnection $c): mixed => $c->blpop('q', 0), 'blpop'],
        ];
        $failures = [
            'worded like a failover' => new ErrorException('Undefined array key "socket"'),
            "another server's failure" => new RedisException('Connection refused'),
            'worded like nothing of the kind' => new LogicException('A listener failed.'),
        ];

        foreach ($commands as $command => [$operation, $sent]) {
            foreach ($failures as $name => $failure) {
                yield "{$command}, {$name}" => [$operation, $sent, $failure];
            }
        }
    }

    /**
     * The server has run the command by then: a retry would run it again.
     *
     * @param  Closure(PhpRedisSentinelConnection): mixed  $operation
     */
    #[DataProvider('failingListeners')]
    public function test_a_failing_listener_is_raised_and_the_command_it_heard_of_runs_once($operation, string $sent, Throwable $failure): void
    {
        $client = new LosingClient(null);
        $connection = $this->connection($client, new LosingClient(null));
        $this->listen($connection, CommandExecuted::class, static fn (): never => throw $failure);

        $this->assertSame($failure, $this->thrownBy(fn () => $operation($connection)));
        $this->assertSame([$sent], $client->sent());
        $this->assertNotContains('close', $client->calls);
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * As under Laravel, where the listener's error replaces the command's.
     */
    public function test_a_listener_failing_on_a_failed_command_is_raised_as_it_came(): void
    {
        $connection = $this->connection(new LosingClient(new RedisException('Connection lost')), new LosingClient(null));
        $failure = new ErrorException('Undefined array key "socket"');
        $this->listen($connection, CommandFailed::class, static fn (): never => throw $failure);

        $this->assertSame($failure, $this->thrownBy(fn () => $connection->incr('k')));
        $this->assertSame(0, $this->rediscoveries);
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_a_lost_connection_is_retried_and_each_attempt_has_its_event(): void
    {
        $connection = $this->connection(new LosingClient($failure = new RedisException('Connection lost')), new LosingClient(null));
        $events = [];
        $this->listen($connection, [CommandExecuted::class, CommandFailed::class], static function (CommandExecuted|CommandFailed $event) use (&$events): void {
            $events[] = $event;
        });

        $this->assertTrue($connection->incr('k'));
        $this->assertSame(1, $this->rediscoveries);
        $this->assertSame([CommandFailed::class, CommandExecuted::class], array_map(get_class(...), $events));
        $this->assertSame($failure, $events[0] instanceof CommandFailed ? $events[0]->exception : null);
    }

    /**
     * @return iterable<string, array{Closure(): LosingClient}>
     */
    public static function outcomes(): iterable
    {
        yield 'answered' => [static fn (): LosingClient => new LosingClient(null)];
        yield 'refused' => [static fn (): LosingClient => new LosingClient(new RedisException('WRONGTYPE Operation against a key'), errorReply: true)];
    }

    /**
     * @param  Closure(): LosingClient  $client
     */
    #[DataProvider('outcomes')]
    public function test_an_event_carries_what_laravels_does($client): void
    {
        $heard = [];

        foreach ([new PhpRedisConnection($client()), $this->connection($client(), new LosingClient(null))] as $connection) {
            $connection->setName('cache');
            $this->listen($connection, [CommandExecuted::class, CommandFailed::class], function (CommandExecuted|CommandFailed $event) use ($connection, &$heard): void {
                $this->assertSame($connection, $event->connection);

                $values = get_object_vars($event);
                unset($values['connection']);

                if (isset($values['exception'])) {
                    $values['exception'] = $values['exception']->getMessage();
                }

                if (isset($values['time'])) {
                    $this->assertIsFloat($values['time']);
                    $values['time'] = 'measured';
                }

                $heard[] = [$event::class, $values];
            });

            $this->thrownBy(fn () => $connection->command('incrBy', ['k', 2]));
        }

        $this->assertCount(2, $heard);
        $this->assertSame($heard[0], $heard[1]);
    }

    private function connection(LosingClient $client, LosingClient $replacement): PhpRedisSentinelConnection
    {
        return new PhpRedisSentinelConnection(
            $client,
            function (bool $refresh = false) use ($replacement): LosingClient {
                $this->rediscoveries++;

                return $replacement;
            },
            [],
            new SentinelRetryPolicy($this->logger, 3, 0, 0, clock: new FakeClock),
            $this->logger,
        );
    }

    /**
     * @param  class-string|list<class-string>  $events
     */
    private function listen(PhpRedisConnection $connection, array|string $events, Closure $listener): void
    {
        $connection->setEventDispatcher($dispatcher = new Dispatcher);
        $dispatcher->listen($events, $listener);
    }

    /**
     * What the operation threw, or null.
     */
    private function thrownBy(Closure $operation): ?Throwable
    {
        try {
            $operation();
        } catch (Throwable $exception) {
            return $exception;
        }

        return null;
    }
}
