<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Throwable;

/**
 * The application's logger, kept from breaking the recovery it is told of.
 *
 * What it raises is dropped. Raised to the caller, it would end the retries with the lost client still in use, and so
 * fail every later command too.
 *
 * Nothing is logged while a record is being written. A listener of the log may use the connection that is failing,
 * which would log that failure, and so on without end: Monolog stops only a loop in its own handlers. Every
 * instance keeps to it, as Laravel builds a connector, and so another one of these, for each connection it opens.
 *
 * @internal
 */
class RecoveryLogger extends AbstractLogger
{
    /**
     * Whether a record is being written, through this logger or another.
     */
    protected static bool $writing = false;

    public function __construct(protected readonly LoggerInterface $logger) {}

    /**
     * {@inheritdoc}
     *
     * The message has no type, as in psr/log 1.
     *
     * @param  string|\Stringable  $message
     * @param  array<array-key, mixed>  $context
     */
    #[\Override]
    public function log($level, $message, array $context = []): void
    {
        if (static::$writing) {
            return;
        }

        static::$writing = true;

        try {
            $this->logger->log($level, $message, $context);
        } catch (Throwable) {
            // The recovery matters more than the record of it.
        } finally {
            static::$writing = false;
        }
    }
}
