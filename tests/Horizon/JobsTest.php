<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Horizon;

/**
 * Horizon on healthy servers: it runs every job as often as it should, records what became of it, and logs nothing of
 * its own.
 */
final class JobsTest extends HorizonTestCase
{
    public function test_every_job_runs_once_and_is_recorded_as_completed(): void
    {
        $this->horizon->start();
        $ids = $this->dispatch($names = array_map(static fn (int $number): string => "job-{$number}", range(1, 20)));
        $this->waitForStatus('completed', $ids);

        $this->assertEqualsCanonicalizing($names, $this->horizon->ran());
        $this->assertEqualsCanonicalizing(array_values($ids), $this->master->zRange('horizon:completed_jobs', 0, -1));
        $this->assertSame(0, $this->master->zCard('horizon:pending_jobs'));
        $this->assertSame(0, $this->master->exists('app:queues:default', 'app:queues:default:reserved'));
        $this->assertSame([], $this->horizon->logged());
    }

    public function test_a_delayed_job_waits_and_a_failed_one_is_tried_again_or_recorded_as_failed(): void
    {
        $this->horizon->start();
        // Due well after the other two have ended: a worker that found no job looks again only after three seconds.
        $delayed = $this->dispatch(['delayed'], delay: 8);
        $recovers = $this->dispatch(['recovers'], failures: 1);
        $fails = $this->dispatch(['fails'], failures: 2);

        $this->waitForStatus('completed', $recovers);
        $this->waitForStatus('failed', $fails);
        $this->assertSame(['pending'], $this->statuses($delayed));
        $this->assertSame(1, $this->master->zCard('app:queues:default:delayed'));
        $this->assertEqualsCanonicalizing(['recovers', 'recovers', 'fails', 'fails'], $this->horizon->ran());

        $this->waitForStatus('completed', $delayed, 2 * self::JOB_SECONDS);
        $this->assertSame(['delayed'], array_slice($this->horizon->ran(), 4));

        $this->assertSame(array_values($fails), $this->master->zRange('horizon:failed_jobs', 0, -1));
        $this->assertStringContainsString('[fails] failed on attempt 2.', (string) $this->master->hGet("horizon:{$fails['fails']}", 'exception'));
        $this->assertEqualsCanonicalizing([
            'ERROR: [recovers] failed on attempt 1.',
            'ERROR: [fails] failed on attempt 1.',
            'ERROR: [fails] failed on attempt 2.',
        ], $this->horizon->logged());
    }

    /**
     * What the dashboard and its scheduled command do, through Horizon's own classes.
     */
    public function test_horizon_reads_its_records_back_and_takes_a_metrics_snapshot(): void
    {
        $this->horizon->start();
        $this->waitForStatus('completed', $ids = $this->dispatch(['one', 'two', 'three']));
        $this->assertStringContainsString('running', $this->horizon->artisan('horizon:status'));
        $this->horizon->artisan('horizon:snapshot');

        $read = $this->horizon->run(<<<'PHP'
            $metrics = app(Laravel\Horizon\Contracts\MetricsRepository::class);

            return [
                'completed' => app(Laravel\Horizon\Contracts\JobRepository::class)->getCompleted()->pluck('id')->all(),
                'supervisors' => count(app(Laravel\Horizon\Contracts\SupervisorRepository::class)->all()),
                'processes' => app(Laravel\Horizon\Contracts\WorkloadRepository::class)->get()[0]['processes'],
                'queue' => $metrics->snapshotsForQueue('default')[0]->throughput,
                'job' => $metrics->snapshotsForJob(App\Jobs\RecordRun::class)[0]->throughput,
            ];
            PHP);
        $this->assertIsArray($read);

        $this->assertEqualsCanonicalizing(array_values($ids), $read['completed']);
        unset($read['completed']);
        $this->assertEquals(['supervisors' => 1, 'processes' => 2, 'queue' => 3, 'job' => 3], $read);
        $this->assertSame([], $this->horizon->logged());
    }

    /**
     * Horizon trims its lists of jobs once a second, each by age.
     */
    public function test_horizon_trims_the_jobs_that_are_past_their_time(): void
    {
        // An hour and a second old: Horizon keeps a job for an hour, and scores it by its negative time.
        $this->master->zAdd('horizon:recent_jobs', -(time() - 3601), 'old');
        $this->master->zAdd('horizon:completed_jobs', -(time() - 3601), 'old');

        $this->horizon->start();
        $this->waitForStatus('completed', $ids = $this->dispatch(['new']));
        $this->horizon->terminate();
        $this->horizon->waitForTheEnd(self::JOB_SECONDS);

        $this->assertSame(array_values($ids), $this->master->zRange('horizon:recent_jobs', 0, -1));
        $this->assertSame(array_values($ids), $this->master->zRange('horizon:completed_jobs', 0, -1));
        $this->assertSame([], $this->horizon->logged());
    }

    public function test_the_terminate_command_ends_every_process_and_takes_the_master_off_the_records(): void
    {
        $this->horizon->start();
        $this->waitForStatus('completed', $this->dispatch(['one']));
        $this->assertSame(1, $this->master->zCard('horizon:masters'));

        $this->assertStringContainsString('TERM', $this->horizon->artisan('horizon:terminate'));

        $this->assertSame(0, $this->horizon->waitForTheEnd(self::JOB_SECONDS));
        $this->assertSame([0, 0], [$this->master->zCard('horizon:masters'), $this->master->zCard('horizon:supervisors')]);
        $this->assertSame([], $this->horizon->logged());
    }
}
