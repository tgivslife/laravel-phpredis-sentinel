<?php

$sentinel = array_filter([
    'sentinel_hosts' => '127.0.0.1:26390,127.0.0.1:26391,127.0.0.1:26392',
    'sentinel_service' => 'mymaster',

    // The package's own defaults, unless a test sets them.
    'retry_attempts' => env('REDIS_RETRY_ATTEMPTS'),
    'retry_delay' => env('REDIS_RETRY_DELAY'),
    'retry_deadline' => env('REDIS_RETRY_DEADLINE'),
    'command_retries' => env('REDIS_COMMAND_RETRIES'),
], static fn (?string $value): bool => $value !== null);

return [
    'redis' => [
        'client' => 'phpredis',

        'options' => [
            'prefix' => 'app:',
        ],

        // Horizon makes its own connection, `horizon`, from this one: see `use` in horizon.php.
        'queue' => $sentinel + ['database' => 0, 'name' => 'queue'],

        'cache' => $sentinel + ['database' => 1, 'name' => 'cache'],
    ],
];
