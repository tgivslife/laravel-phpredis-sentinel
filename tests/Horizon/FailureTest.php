<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Horizon;

use PHPUnit\Framework\Attributes\DataProvider;
use RedisException;
use RuntimeException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\HorizonApplication;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Horizon while its servers fail: it works on through a failover and a crash, fails visibly in an outage longer than a
 * recovery may take and works on after it, and ends when told to in the middle of one.
 *
 * What matters is on both replicas before a server fails, and the rest happens once the new master is there. In
 * between, the old master may take writes that the failover then loses: a job, or that one is done, which runs again.
 */
final class FailureTest extends HorizonTestCase
{
    /**
     * A recovery that outlasts a crash, as OUTLASTS_AN_ELECTION does, and the time a job needs to wait for it.
     */
    private const array PATIENT = [
        'REDIS_RETRY_ATTEMPTS' => '150', 'REDIS_RETRY_DELAY' => '250', 'REDIS_RETRY_DEADLINE' => '35000', 'JOB_TIMEOUT' => '50',
    ];

    /**
     * The default `retry_deadline`.
     */
    private const float DEADLINE_SECONDS = 5;

    /**
     * Horizon starts a worker that ended twice in a row only after a minute.
     */
    private const float RESTART_SECONDS = 90;

    /**
     * Longer than the default `read_timeout`, 2 s, and shorter than that and a retry's together. The sentinels take a
     * master for dead only after five seconds.
     */
    private const float BUSY_SECONDS = 3.5;

    /**
     * @return iterable<string, array{array<string, string>}>
     */
    public static function waits(): iterable
    {
        yield 'workers that poll' => [[]];
        yield 'workers that wait in a blocking pop' => [['QUEUE_BLOCK_FOR' => '6']];
    }

    /**
     * @param  array<string, string>  $environment
     */
    #[DataProvider('waits')]
    public function test_horizon_works_on_through_failovers_in_the_processes_it_has(array $environment): void
    {
        $this->start($environment);
        $processes = $this->horizon->processIds();

        // One worker runs a job during each failover, and the other waits for one.
        $fails = $this->dispatchRunning(['fails'], failures: 2);
        $delayed = $this->dispatch(['delayed'], delay: 15);
        $this->waitForTheReplicas();

        $this->master = Servers::node($this->failOverAndWaitForTheDemotion());
        $this->horizon->letTheJobsGoOn();
        $this->waitForStatus('completed', $this->dispatch(['after']));
        $this->waitForStatus('failed', $fails);
        $this->waitForStatus('completed', $delayed, 2 * self::JOB_SECONDS);

        Servers::waitUntil(Servers::readyForFailover(...), self::RECOVERY_SECONDS, 'the servers to be ready for another failover');
        $this->horizon->holdTheJobs();
        $completes = $this->dispatchRunning(['completes']);
        $this->waitForTheReplicas();

        $this->master = Servers::node($this->failOverAndWaitForTheDemotion());
        $this->horizon->letTheJobsGoOn();
        $this->waitForStatus('completed', $completes + $this->dispatch(['after another']));

        $this->assertEqualsCanonicalizing(['fails', 'fails', 'delayed', 'after', 'completes', 'after another'], $this->horizon->ran());
        $this->assertNothingReserved();
        $this->assertSame($processes, $this->horizon->processIds());
        $this->assertSame(['ERROR: [fails] failed on attempt 1.', 'ERROR: [fails] failed on attempt 2.'], $this->horizon->logged('ERROR'));
    }

    public function test_horizon_waits_out_a_crash_of_the_master_in_the_processes_it_has(): void
    {
        $this->start(self::PATIENT);
        $processes = $this->horizon->processIds();

        $ids = $this->dispatchRunning(['one', 'two']) + $this->dispatch(['queued']);
        $this->waitForTheReplicas();

        // Both workers finish their jobs while there is no master, and a job is dispatched.
        Servers::kill(Servers::MASTER);
        $this->horizon->letTheJobsGoOn();
        $ids += $this->dispatch(['meanwhile']);

        $this->connectToTheElectedMaster();
        $this->waitForStatus('completed', $ids);
        $this->assertEqualsCanonicalizing(['one', 'two', 'queued', 'meanwhile'], $this->horizon->ran());
        $this->assertNothingReserved();
        $this->assertSame($processes, $this->horizon->processIds());
        $this->assertSame([], $this->horizon->logged('ERROR'));
    }

    /**
     * Every data node hangs, so there is no replica to promote: the outage lasts until they answer again.
     *
     * The two jobs that ran when it began cannot report back, so their workers leave them reserved and end. Each runs
     * again once `retry_after` has passed, as any job does whose worker ended: Laravel's queue may run a job twice.
     */
    public function test_an_outage_longer_than_a_recovery_fails_visibly_and_horizon_works_on_after_it(): void
    {
        $this->start(['JOB_TIMEOUT' => '15', 'QUEUE_RETRY_AFTER' => '20']);

        $ids = $this->dispatchRunning(['one', 'two']) + $this->dispatch(['queued']);

        Servers::pause(Servers::MASTER, ...Servers::REPLICAS);
        $this->horizon->letTheJobsGoOn();

        // Twice the deadline, so every process of Horizon's runs out of it too.
        foreach (['lost', 'lost as well'] as $name) {
            $this->assertDispatchingFails($name);
        }

        Servers::unpause(Servers::MASTER, ...Servers::REPLICAS);
        Servers::waitUntil(Servers::readyForFailover(...), self::RECOVERY_SECONDS, 'the servers to be well again');
        $this->master = Servers::node(Servers::namedMaster());

        $this->waitForStatus('completed', $ids + $this->dispatch(['after']), self::RESTART_SECONDS);
        $this->assertEqualsCanonicalizing(['one', 'one', 'two', 'two', 'queued', 'after'], $this->horizon->ran());
        $this->assertNothingReserved();
        $this->assertStringContainsString('gave up after', implode("\n", $this->horizon->logged('ERROR')));
    }

    /**
     * A master too busy to answer within the read timeout, behind a slow script say, gets to Horizon's record of a
     * dispatch later, and it may have been written then. It comes before the job is queued and can be written twice, so
     * `command_retries` lets the dispatch go on, and the job is queued once.
     */
    public function test_with_command_retries_a_dispatch_to_a_master_too_busy_to_answer_goes_on_and_runs_once(): void
    {
        $this->start(['REDIS_COMMAND_RETRIES' => '1']);
        $processes = $this->horizon->processIds();

        $this->waitForStatus('completed', $this->dispatchToABusyMaster('during') + $this->dispatch(['after']));

        $this->assertEqualsCanonicalizing(['during', 'after'], $this->horizon->ran());
        $this->assertNothingReserved();
        $this->assertSame($processes, $this->horizon->processIds());
        $this->assertStringContainsString('Redis sentinel connection [horizon]: retryable failure', implode("\n", $this->horizon->logged()));
        $this->assertStringContainsString(', pipeline may have run, ', implode("\n", $this->horizon->logged()));
        $this->assertSame([], $this->horizon->logged('ERROR'));
    }

    /**
     * Without the setting the dispatch is raised, before its job is queued.
     */
    public function test_without_command_retries_a_dispatch_to_a_master_too_busy_to_answer_is_raised_and_queues_nothing(): void
    {
        $failure = null;

        try {
            $this->dispatchToABusyMaster('during');
        } catch (RuntimeException $exception) {
            $failure = $exception->getMessage();
        }

        $this->assertStringContainsString('pipeline may have run, so it was not sent again', (string) $failure);

        Servers::waitUntil($this->masterAnswers(...), self::BUSY_SECONDS, 'the master to answer again');
        $this->assertNothingReserved();
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function waysToEnd(): iterable
    {
        yield 'the signal of a process manager' => ['signal'];
        yield 'horizon:terminate' => ['command'];
    }

    /**
     * A worker finishes its job before it ends, and here the job and what becomes of it have to wait for a master.
     *
     * Horizon takes its master process for gone once its record is 14 seconds old. An outage longer than that leaves
     * the old record behind, so only newer ones count here.
     */
    #[DataProvider('waysToEnd')]
    public function test_told_to_end_while_there_is_no_master_horizon_finishes_its_jobs_and_ends(string $way): void
    {
        $this->start(self::PATIENT);

        $ids = $this->dispatchRunning(['one', 'two']);
        $this->waitForTheReplicas();

        Servers::kill(Servers::MASTER);
        $way === 'signal' ? $this->horizon->terminate() : $this->terminateByCommand();
        $this->horizon->letTheJobsGoOn();
        $this->assertSame(0, $this->horizon->waitForTheEnd(self::RECOVERY_SECONDS));

        $this->connectToTheElectedMaster();
        $this->assertSame(['completed', 'completed'], $this->statuses($ids));
        $this->assertEqualsCanonicalizing(['one', 'two'], $this->horizon->ran());
        $this->assertNothingReserved();
        $this->assertSame([0, 0], [$this->master->zCount('horizon:masters', (string) (time() - 14), '+inf'), $this->master->zCard('horizon:supervisors')]);
        $this->assertSame([], $this->horizon->logged('ERROR'));
    }

    /**
     * A recovery may outlast the job it is for: the worker is killed at the job's timeout all the same, so that the job
     * has ended when `retry_after` hands it to another.
     */
    public function test_a_job_that_waits_for_a_master_is_killed_at_its_timeout_and_runs_again(): void
    {
        $this->start(['JOB_TIMEOUT' => '5', 'QUEUE_RETRY_AFTER' => '10'] + self::PATIENT);
        $workers = $this->horizon->workers();

        $ids = $this->dispatchRunning(['slow']);
        $started = hrtime(true);
        $this->waitForTheReplicas();

        Servers::kill(Servers::MASTER);
        $this->horizon->letTheJobsGoOn();
        Servers::waitUntil(fn (): bool => array_diff($workers, $this->horizon->workers()) !== [], 10, "the job's worker to be killed");
        $this->assertEqualsWithDelta(5.0, (hrtime(true) - $started) / 1e9, 1.0);

        $this->connectToTheElectedMaster();
        $this->waitForStatus('completed', $ids, self::RECOVERY_SECONDS);
        $this->assertSame(['slow', 'slow'], $this->horizon->ran());
        $this->assertNothingReserved();
    }

    /**
     * Start Horizon with the given settings.
     *
     * @param  array<string, string>  $environment
     */
    private function start(array $environment): void
    {
        $this->horizon = HorizonApplication::with($environment);
        $this->horizon->start();
    }

    /**
     * Run `horizon:terminate`, again if it finds no process to end: after an outage longer than 14 seconds it finds
     * none until Horizon has written its record on the new master.
     */
    private function terminateByCommand(): void
    {
        Servers::waitUntil(
            fn (): bool => str_contains($this->horizon->artisan('horizon:terminate'), 'Sending TERM signal'),
            self::RECOVERY_SECONDS,
            'horizon:terminate to find Horizon',
        );
    }

    /**
     * Queue jobs that wait until the test lets them go on, and return their IDs once each runs.
     *
     * @param  list<string>  $names
     * @param  int  $failures  How many of each job's first attempts fail.
     * @return array<string, string>
     */
    private function dispatchRunning(array $names, int $failures = 0): array
    {
        $ids = $this->dispatch($names, $failures, waits: true);
        Servers::waitUntil(fn (): bool => array_diff($names, $this->horizon->ran()) === [], self::JOB_SECONDS, 'the jobs to run');

        return $ids;
    }

    /**
     * Queue a job from a process that has its connections open already, as a running application does, when the master
     * has just become too busy to answer anyone within the read timeout. Returns the job's ID by its name.
     *
     * @return array<string, string>
     */
    private function dispatchToABusyMaster(string $name): array
    {
        $id = $this->horizon->run(sprintf(
            <<<'PHP'
                app('queue')->size();
                app('redis')->connection('horizon')->ping();

                $other = new Redis;
                $other->connect(%s, %d, 1, null, 0, 0.1);

                try {
                    $other->eval(%s);
                } catch (RedisException) {
                    return app('queue')->push(new App\Jobs\RecordRun(%s));
                }
                PHP,
            var_export(Servers::HOST, true),
            Servers::MASTER,
            var_export(Servers::BUSY.'busy('.self::BUSY_SECONDS.')', true),
            var_export($name, true),
        ));
        $this->assertIsString($id);

        return [$name => $id];
    }

    private function masterAnswers(): bool
    {
        try {
            return Servers::node(Servers::MASTER)->ping() === true;
        } catch (RedisException) {
            return false;
        }
    }

    /**
     * Wait until both replicas have all that was written on the master so far, by any client.
     */
    private function waitForTheReplicas(): void
    {
        $this->master->set('written', 'last');

        // Each WAIT is shorter than the client's read timeout, and after a failover a replica may still be syncing.
        Servers::waitUntil(fn (): bool => $this->master->wait(2, 100) === 2, self::RECOVERY_SECONDS, 'both replicas to have every write');
    }

    /**
     * Connect to the master the sentinels elect in place of the one killed.
     */
    private function connectToTheElectedMaster(): void
    {
        Servers::waitUntil(fn (): bool => in_array(Servers::namedMaster(), Servers::REPLICAS, true), self::RECOVERY_SECONDS, 'a replica to be elected');
        $this->master = Servers::node(Servers::namedMaster());
    }

    /**
     * Dispatching raises the package's exception once the deadline has passed, and not much later.
     */
    private function assertDispatchingFails(string $name): void
    {
        $started = hrtime(true);

        try {
            $this->dispatch([$name]);
        } catch (RuntimeException $exception) {
            $this->assertStringContainsString('SentinelFailoverException', $exception->getMessage());
            $this->assertEqualsWithDelta(self::DEADLINE_SECONDS + 1, (hrtime(true) - $started) / 1e9, 1.5);

            return;
        }

        $this->fail('Dispatching did not fail.');
    }

    private function assertNothingReserved(): void
    {
        $this->assertSame(0, $this->master->exists('app:queues:default', 'app:queues:default:reserved', 'app:queues:default:delayed'));
    }
}
