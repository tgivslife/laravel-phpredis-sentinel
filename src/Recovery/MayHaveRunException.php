<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use RedisException;
use Throwable;

/**
 * A failover-class failure of an operation that may have run, and must not be sent again: a job would be queued twice,
 * or a counter be one too high. The retry loop ends at it, whatever is left of the budget.
 *
 * @internal
 */
final class MayHaveRunException extends RedisException
{
    /**
     * @param  string  $operation  The command, `pipeline` or `transaction`.
     */
    public function __construct(string $operation, Throwable $failure)
    {
        parent::__construct("{$operation} may have run, so it was not sent again: {$failure->getMessage()}", 0, $failure);
    }
}
