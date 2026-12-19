<?php

namespace App\Jobs;

use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\Redis;
use RuntimeException;

/**
 * Adds its name to the list `ran` on each attempt, so that a test sees which jobs ran and how often, and then fails as
 * many times as it was told to.
 */
class RecordRun implements ShouldQueue
{
    use Queueable;

    public function __construct(public string $name, public int $failures = 0) {}

    public function handle(): void
    {
        Redis::connection('queue')->rpush('ran', $this->name);

        if ($this->attempts() <= $this->failures) {
            throw new RuntimeException("[{$this->name}] failed on attempt {$this->attempts()}.");
        }
    }
}
