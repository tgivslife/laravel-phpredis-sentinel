<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Exceptions;

use RedisException;
use Throwable;

/**
 * The failover retry budget was spent, or a write may have run, its reply lost, and `command_retries` does not let it
 * be sent again. The message says which, and `$mayHaveRun` whether it may have run.
 *
 * The last failure, if there was one, is the previous exception.
 *
 * @api
 */
class SentinelFailoverException extends RedisException
{
    /**
     * Public, as is the code: Laravel's Concurrency::run() makes the exception of a child process anew, from those of
     * its constructor's parameters that it can read as properties.
     *
     * @var string
     */
    public $message = '';

    /**
     * @var int
     */
    public $code = 0;

    /**
     * @param  bool  $mayHaveRun  Whether any attempt of the operation may have run, for a pipeline in part. False only
     *                            when it surely did not, and always for a subscription.
     */
    public function __construct(
        string $message = '',
        int $code = 0,
        ?Throwable $previous = null,
        public readonly bool $mayHaveRun = false,
    ) {
        parent::__construct($message, $code, $previous);
    }
}
