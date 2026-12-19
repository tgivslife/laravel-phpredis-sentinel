<?php

return [
    'use' => 'queue',

    'prefix' => env('HORIZON_PREFIX', 'horizon:'),

    'defaults' => [
        'workers' => [
            'connection' => 'redis',
            'queue' => ['default'],
            'balance' => false,
            // Horizon starts as many as the average of the two.
            'minProcesses' => 2,
            'maxProcesses' => 2,
            'tries' => 2,
            'timeout' => 30,
        ],
    ],

    'environments' => [
        'production' => [
            'workers' => [],
        ],
    ],
];
