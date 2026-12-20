<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Exceptions;

use RedisException;

/**
 * Finding the master failed: no sentinel named a usable one, or the recovery deadline ran out first.
 *
 * Retried only when a sentinel answered, which `$anySentinelAnswered` tells. When none did, the whole fleet is
 * unreachable, and the message names every host tried.
 *
 * @api
 */
class SentinelDiscoveryException extends RedisException
{
    /**
     * @param  string  $message  Names the sentinels tried, or the node, and why no usable master came of it.
     * @param  bool  $anySentinelAnswered  Whether a sentinel responded, making it retryable (not an outage).
     */
    public function __construct(string $message, public readonly bool $anySentinelAnswered = false)
    {
        parent::__construct($message);
    }
}
