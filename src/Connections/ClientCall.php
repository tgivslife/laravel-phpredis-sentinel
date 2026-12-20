<?php

// Without strict types, the package's only such file: the class says why.

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Redis;

/**
 * Calls the client with an application's own arguments, from a file without strict types, as Laravel's is.
 *
 * Laravel, Horizon and applications rely on PHP's conversions: an integer passes for a key, a numeric string for a TTL.
 *
 * @internal
 */
class ClientCall
{
    /**
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  array<array-key, mixed>  $parameters
     */
    public static function run($client, string $method, array $parameters): mixed
    {
        return $client->{$method}(...$parameters);
    }
}
