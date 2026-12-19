<?php

$sentinel = [
    'sentinel_hosts' => '127.0.0.1:26390,127.0.0.1:26391,127.0.0.1:26392',
    'sentinel_service' => 'mymaster',
];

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
