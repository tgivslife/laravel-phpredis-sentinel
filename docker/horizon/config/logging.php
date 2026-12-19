<?php

use Monolog\Formatter\JsonFormatter;
use Monolog\Handler\StreamHandler;
use Monolog\Processor\ProcessIdProcessor;

// One file for every process, each line JSON with the ID of the process that wrote it.
return [
    'default' => 'json',

    'channels' => [
        'json' => [
            'driver' => 'monolog',
            'handler' => StreamHandler::class,
            'handler_with' => [
                'stream' => storage_path('logs/laravel.log'),
            ],
            'formatter' => JsonFormatter::class,
            'processors' => [ProcessIdProcessor::class],
        ],
    ],
];
