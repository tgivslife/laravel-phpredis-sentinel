<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Horizon;

use PHPUnit\Framework\Attributes\DataProvider;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\HorizonApplication;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Workers with nothing to do: they wait on the connections they have, take the next job at once, and stop when told.
 *
 * With the queue's `block_for`, a worker waits in a blocking pop; without, it asks every three seconds.
 */
final class BlockingReadsTest extends HorizonTestCase
{
    /**
     * @return iterable<string, array{int|null}>
     */
    public static function waits(): iterable
    {
        yield 'no blocking' => [null];
        yield 'blocking for longer than the read timeout and the retry deadline' => [6];
    }

    #[DataProvider('waits')]
    public function test_idle_workers_keep_their_connections_take_a_job_at_once_and_stop_when_told(?int $blockFor): void
    {
        $this->horizon = HorizonApplication::with($blockFor === null ? [] : ['QUEUE_BLOCK_FOR' => (string) $blockFor]);
        $this->horizon->start();
        $this->waitForStatus('completed', $this->dispatch(['first']));

        $clients = $this->clients();
        $polls = $this->polls($blockFor);

        Servers::waitUntil(fn (): bool => $this->polls($blockFor) >= $polls + 2 * HorizonApplication::WORKERS, 30, 'the workers to poll an empty queue');
        $this->assertSame([], array_diff($clients, $this->clients()), 'no connection was opened anew');

        if ($blockFor !== null) {
            $this->waitUntilTheWorkersBlock();
        }

        $dispatched = hrtime(true);
        $this->waitForStatus('completed', $this->dispatch(['second']));
        $seconds = (hrtime(true) - $dispatched) / 1e9;
        $this->assertLessThan($blockFor === null ? 4.0 : 1.0, $seconds, 'the next job runs at once, or at the next poll');

        if ($blockFor !== null) {
            $this->waitUntilTheWorkersBlock();
        }

        $told = hrtime(true);
        $this->horizon->terminate();
        $this->assertSame(0, $this->horizon->waitForTheEnd(20));

        // As on Laravel's own connection: a worker finishes its pop and then its sleep of three seconds, which the
        // signal cuts short unless it came during the pop, and the supervisor and the master each look once a second.
        $limit = $blockFor === null ? 4.0 : $blockFor + 3 + 4.0;
        $this->assertLessThan($limit, (hrtime(true) - $told) / 1e9, 'a worker ends once its pop returns');

        $this->assertSame(['first', 'second'], $this->horizon->ran());
        $this->assertSame([], $this->horizon->logged());
    }

    private function waitUntilTheWorkersBlock(): void
    {
        Servers::waitUntil(
            fn (): bool => Servers::blockedClients(Servers::MASTER) === HorizonApplication::WORKERS,
            5,
            'both workers to wait in a blocking pop',
        );
    }

    /**
     * The IDs of the application's connections to the master, which are all named after the queue's or the cache's.
     *
     * @return list<string>
     */
    private function clients(): array
    {
        $clients = $this->master->client('list');
        $this->assertIsArray($clients);

        return array_column(array_filter($clients, static fn (array $client): bool => in_array($client['name'], ['queue', 'cache'], true)), 'id');
    }

    /**
     * How many times the workers have looked for a job: in a blocking pop, or without one, with three scripts, which
     * move the delayed jobs that are due, then the reserved ones past their time, and take a job.
     */
    private function polls(?int $blockFor): int
    {
        [$command, $calls] = $blockFor === null ? ['cmdstat_eval', 3] : ['cmdstat_blpop', 1];
        $statistics = $this->master->info('commandstats');
        $this->assertIsArray($statistics);

        return intdiv((int) (sscanf($statistics[$command] ?? '', 'calls=%d')[0] ?? 0), $calls);
    }
}
