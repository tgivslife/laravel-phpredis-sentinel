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
            'timeout' => (int) env('JOB_TIMEOUT', 30),
        ],
    ],

    'environments' => [
        'production' => [
            'workers' => [],
        ],
    ],
];
