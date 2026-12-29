<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Redis;

/**
 * An operation the retry loop runs, and what is known of its attempts.
 *
 * @internal
 */
class Operation
{
    /**
     * Whether the last attempt may have run.
     */
    public bool $mayHaveRun = false;

    /**
     * How many attempts may have run.
     */
    public int $unclearAttempts = 0;

    /**
     * The client the last attempt failed on.
     *
     * @var Redis|null Untyped, as Laravel's `$client` property is.
     */
    public $failedOn = null;

    /**
     * @param  string|null  $name  The command, `pipeline` or `transaction`, the last opening a MULTI of its own; null
     *                             for a subscription, which a retry does not repeat.
     * @param  float|null  $wait  A blocking pop's timeout in seconds; null for everything else.
     * @param  bool  $repeatable  Whether it does no harm twice, so that one that may have run is repeated.
     * @param  int|null  $database  The database it began on; null for the configured one.
     */
    public function __construct(
        public readonly ?string $name,
        public readonly ?float $wait = null,
        public readonly bool $repeatable = false,
        public readonly ?int $database = null,
    ) {}

    /**
     * Whether the last attempt may have run, as a retry's warning says it.
     */
    public function outcome(): string
    {
        return $this->name.($this->mayHaveRun ? ' may have run' : ' did not run');
    }

    /**
     * That an attempt may have run, as the final error says it; null if none did, and for a subscription.
     */
    public function unclear(): ?string
    {
        return $this->name !== null && $this->unclearAttempts > 0 ? "{$this->name} may have run" : null;
    }
}
