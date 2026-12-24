<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Recovery;

use Error;
use Illuminate\Events\Dispatcher;
use Illuminate\Log\Events\MessageLogged;
use Illuminate\Log\Logger;
use Monolog\Handler\TestHandler;
use Monolog\Logger as Monolog;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryLogger;
use Throwable;

/**
 * What the package logs, through Laravel's logger with a listener, which runs once the record has been written.
 */
final class RecoveryLoggerTest extends TestCase
{
    private TestHandler $written;

    private Dispatcher $events;

    private Logger $log;

    private RecoveryLogger $logger;

    protected function setUp(): void
    {
        parent::setUp();

        $this->written = new TestHandler;
        $this->events = new Dispatcher;
        $this->log = new Logger(new Monolog('test', [$this->written]), $this->events);
        $this->logger = new RecoveryLogger($this->log);
    }

    public function test_a_record_is_passed_on_as_it_is(): void
    {
        $this->logger->warning('retrying', ['attempt' => 1]);
        $this->logger->info('moved');

        $this->assertSame(
            [['Warning', 'retrying', ['attempt' => 1]], ['Info', 'moved', []]],
            array_map(static fn ($record): array => [$record->level->name, $record->message, $record->context], $this->written->getRecords()),
        );
    }

    /**
     * @return iterable<string, array{Throwable}>
     */
    public static function failures(): iterable
    {
        yield 'an exception' => [new RuntimeException('No space left on device')];
        yield 'an error' => [new Error('Call to undefined method')];
    }

    #[DataProvider('failures')]
    public function test_what_the_log_raises_is_dropped_and_the_next_record_is_written(Throwable $failure): void
    {
        $this->events->listen(MessageLogged::class, static fn () => throw $failure);

        $this->logger->warning('first');
        $this->logger->warning('second');

        $this->assertSame(['first', 'second'], $this->messages());
    }

    /**
     * A listener that uses the connection that is failing, which logs that failure in turn.
     */
    public function test_nothing_is_logged_while_a_record_is_being_written(): void
    {
        $calls = 0;
        $this->events->listen(MessageLogged::class, function () use (&$calls): void {
            // Without the limit, a loop would end the test run rather than fail the test.
            if (++$calls < 10) {
                $this->logger->warning('from the listener');
            }
        });

        $this->logger->warning('first');
        $this->logger->warning('second');

        $this->assertSame(['first', 'second'], $this->messages());
    }

    /**
     * A listener that opens a connection which cannot be opened: Laravel gives every one it opens a connector, and so
     * a logger, of its own.
     */
    public function test_nothing_is_logged_through_another_logger_meanwhile(): void
    {
        $calls = 0;
        $this->events->listen(MessageLogged::class, function () use (&$calls): void {
            // Without the limit, a loop would end the test run rather than fail the test.
            if (++$calls < 10) {
                (new RecoveryLogger($this->log))->warning('from the listener');
            }
        });

        $this->logger->warning('first');
        $this->logger->warning('second');

        $this->assertSame(['first', 'second'], $this->messages());
    }

    /**
     * @return list<string>
     */
    private function messages(): array
    {
        return array_map(static fn ($record): string => $record->message, array_values($this->written->getRecords()));
    }
}
