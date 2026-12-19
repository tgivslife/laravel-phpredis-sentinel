<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use RedisException;

/**
 * A refusal that is a failover only because the sentinels name another master by now, which its message does not show:
 * the retry loop retries it whatever it says.
 *
 * @internal
 */
final class MasterMovedException extends RedisException
{
    public function __construct(RedisException $refusal)
    {
        parent::__construct($refusal->getMessage(), 0, $refusal);
    }
}
