<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Exceptions;

use RedisException;

/**
 * The failover retry budget was spent, or a write may have run, its reply lost, and `command_retries` does not let it
 * be sent again. The message says which.
 *
 * The last failure, if there was one, is the previous exception.
 *
 * @api
 */
class SentinelFailoverException extends RedisException {}
