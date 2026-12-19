<?php

// A worker reads the cache when it starts and before every job, for `queue:restart`.
return [
    'default' => 'redis',

    'stores' => [
        'redis' => [
            'driver' => 'redis',
            'connection' => 'cache',
            'lock_connection' => 'cache',
        ],
    ],

    'prefix' => 'cache:',
];
