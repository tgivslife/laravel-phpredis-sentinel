<?php

// Without strict types, the package's only such file: the class says why.

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Redis;

/**
 * Calls the client with an application's own arguments, from a file without strict types, as Laravel's
 * Connection::command() is: PHP then converts them to the types phpredis declares.
 *
 * Laravel, Horizon and applications rely on it: an integer passes for a key or a score, and a numeric string for a TTL.
 * From a file with strict types, the same call is a TypeError.
 *
 * @internal
 */
final class ClientCall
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
