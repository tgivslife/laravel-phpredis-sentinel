<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Horizon;

use Redis;
use Tgi\LaravelPhpRedisSentinel\Tests\Integration\IntegrationTestCase;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\HorizonApplication;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A test of Laravel Horizon, with a supervisor and workers of its own, in an application that installs the package
 * (`composer test:horizon`). It runs on the integration tests' servers, from the same canonical state.
 *
 * What the application did is read from Redis on a connection of the test's, not through the package.
 */
abstract class HorizonTestCase extends IntegrationTestCase
{
    /**
     * Seconds within which a job runs: a worker that found no job looks again after three.
     */
    protected const float JOB_SECONDS = 10;

    protected HorizonApplication $horizon;

    /**
     * A connection to the canonical master, in the queue's database, with no prefix. A test that changes the master
     * connects to the new one.
     */
    protected Redis $master;

    protected function setUp(): void
    {
        parent::setUp();

        $this->horizon = HorizonApplication::with();
        $this->master = Servers::node(Servers::MASTER);
    }

    protected function tearDown(): void
    {
        if (isset($this->horizon)) {
            $this->horizon->kill();
        }

        parent::tearDown();
    }

    /**
     * Queue the application's job once for each name, and return the jobs' IDs by name.
     *
     * @param  list<string>  $names
     * @param  int  $failures  How many of each job's first attempts fail.
     * @param  int|null  $delay  Seconds before a job may run; a job without wakes a worker that waits for one.
     * @param  bool  $waits  Whether a job waits, once it runs, until the test lets it go on.
     * @return array<string, string>
     */
    protected function dispatch(array $names, int $failures = 0, ?int $delay = null, bool $waits = false): array
    {
        $ids = $this->horizon->run(sprintf(
            '$ids = []; foreach (%s as $name) { $ids[$name] = app(\'queue\')->%s new App\Jobs\RecordRun($name, %d, %s)); } return $ids;',
            var_export($names, true),
            $delay === null ? 'push(' : "later({$delay},",
            $failures,
            var_export($waits, true),
        ));
        $this->assertIsArray($ids);

        return $ids;
    }

    /**
     * Wait until Horizon has recorded each job as the given status.
     *
     * @param  array<string, string>  $ids
     */
    protected function waitForStatus(string $status, array $ids, float $seconds = self::JOB_SECONDS): void
    {
        Servers::waitUntil(
            fn (): bool => array_unique($this->statuses($ids)) === [$status],
            $seconds,
            "Horizon to record every job as {$status}",
        );
    }

    /**
     * What Horizon has recorded as each job's status, in the given order.
     *
     * @param  array<string, string>  $ids
     * @return list<mixed>
     */
    protected function statuses(array $ids): array
    {
        return array_map(fn (string $id): mixed => $this->master->hGet("horizon:{$id}", 'status'), array_values($ids));
    }
}
