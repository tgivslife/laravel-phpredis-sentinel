<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Support;

use Psr\Log\AbstractLogger;
use Psr\Log\LogLevel;
use Stringable;

/**
 * A logger that keeps every record, so a test can assert what was logged instead of only silencing it.
 */
final class RecordingLogger extends AbstractLogger
{
    /**
     * Messages by level, each in the order it was logged.
     *
     * @var array<string, list<string>>
     */
    private array $messages = [];

    /**
     * @param  array<array-key, mixed>  $context
     */
    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->messages[(string) $level][] = (string) $message;
    }

    /**
     * The messages logged as warnings, in order.
     *
     * @return list<string>
     */
    public function warnings(): array
    {
        return $this->messages[LogLevel::WARNING] ?? [];
    }

    /**
     * The messages logged as information, in order.
     *
     * @return list<string>
     */
    public function infos(): array
    {
        return $this->messages[LogLevel::INFO] ?? [];
    }

    /**
     * The messages logged as warnings since the last call, in order, which the logger then forgets.
     *
     * @return list<string>
     */
    public function takeWarnings(): array
    {
        $warnings = $this->warnings();
        unset($this->messages[LogLevel::WARNING]);

        return $warnings;
    }

    /**
     * The messages logged as information since the last call, in order, which the logger then forgets.
     *
     * @return list<string>
     */
    public function takeInfos(): array
    {
        $infos = $this->infos();
        unset($this->messages[LogLevel::INFO]);

        return $infos;
    }
}
