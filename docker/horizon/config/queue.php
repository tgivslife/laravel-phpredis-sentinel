<?php

$blockFor = env('QUEUE_BLOCK_FOR');

return [
    'default' => 'redis',

    'connections' => [
        'redis' => [
            'driver' => 'redis',
            'connection' => 'queue',
            'queue' => 'default',
            'retry_after' => (int) env('QUEUE_RETRY_AFTER', 90),
            'block_for' => $blockFor === null ? null : (int) $blockFor,
        ],
    ],

    // Horizon keeps the failed jobs too; Laravel's own list of them would need a database.
    'failed' => [
        'driver' => 'null',
    ],
];
