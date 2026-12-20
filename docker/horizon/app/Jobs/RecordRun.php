<?php

namespace App\Jobs;

use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\Redis;
use RuntimeException;

/**
 * Adds its name to the file `ran` on each attempt, so that a test sees which jobs ran and how often, whatever became
 * of Redis meanwhile, and then fails as many times as it was told to.
 *
 * One that waits goes on once the file `go` is there, so that a test decides what happens while it runs. It then uses
 * Redis, as most jobs do.
 */
class RecordRun implements ShouldQueue
{
    use Queueable;

    public function __construct(public string $name, public int $failures = 0, public bool $waits = false) {}

    public function handle(): void
    {
        file_put_contents(storage_path('logs/ran'), "{$this->name}\n", FILE_APPEND | LOCK_EX);

        while ($this->waits && ! file_exists(storage_path('logs/go'))) {
            usleep(50_000);
        }

        Redis::connection('queue')->set("used-by:{$this->name}", $this->attempts());

        if ($this->attempts() <= $this->failures) {
            throw new RuntimeException("[{$this->name}] failed on attempt {$this->attempts()}.");
        }
    }
}
