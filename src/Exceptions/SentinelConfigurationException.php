<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Exceptions;

use InvalidArgumentException;

/**
 * A Sentinel connection's configuration cannot be used.
 *
 * An InvalidArgumentException, as Laravel's RedisManager throws. The retry loop could take a RedisException for a
 * failover, by a value quoted in its message.
 *
 * @api
 */
class SentinelConfigurationException extends InvalidArgumentException {}
