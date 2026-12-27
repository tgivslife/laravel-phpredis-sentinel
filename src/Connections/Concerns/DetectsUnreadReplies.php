<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections\Concerns;

use ErrorException;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Support\ReadTimeout;
use Throwable;

/**
 * Finds the clients that are out of step with their server, and closes them.
 *
 * One that has not read a whole reply, or not sent a whole command, would give the next command the wrong reply, or
 * store that command in a value.
 *
 * @internal
 */
trait DetectsUnreadReplies
{
    /**
     * The pipeline pipeline() handed back open, in phpredis the client itself, until the connection sees it sent.
     *
     * @var Redis|null Untyped, as Laravel's `$client` property is.
     */
    protected $handedOut = null;

    /**
     * Raise a send cut off midway that phpredis only answered with false, as a lost connection.
     *
     * Over TLS, PHP reports nothing when the server stops reading. Such a send lasts the read timeout at least, and a
     * PING then fails, which tells it from a reply that is false.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  float  $seconds  How long the call took.
     *
     * @throws RedisException When the send was cut off.
     */
    protected static function raiseIfCutOff($client, string $method, float $seconds): void
    {
        $readTimeout = ReadTimeout::effective($client->getOption(Redis::OPT_READ_TIMEOUT));

        if ($readTimeout < 0 || $seconds < $readTimeout) {
            return;
        }

        if ($client->getMode() === Redis::ATOMIC && static::answersPing($client)) {
            return;
        }

        throw new RedisException("Redis::{$method}(): connection lost, the server stopped reading before the whole command was sent");
    }

    /**
     * Whether the client gets the answer to a PING, its own text, and not one still unread from before.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    protected static function answersPing($client): bool
    {
        try {
            return $client->ping('in step') === 'in step';
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Give up on a client that failed before it had sent the whole command, or read the whole reply, with its socket
     * still up.
     *
     * An error reply is a whole one, and its text is phpredis's last error. Any other RedisException counts.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     */
    protected function giveUpIfUnanswered($client, Throwable $exception): void
    {
        $retried = $this->retryPolicy->isRetryable($exception);

        if (($exception instanceof ErrorException && $retried)
            || ($exception instanceof RedisException && $client->getLastError() !== $exception->getMessage())) {
            $this->giveUpOutOfStep($client, $retried);
        }
    }

    /**
     * Close a client that may hold replies phpredis never read, which later commands would read as their own.
     *
     * phpredis reconnects it on its next command, but without its name, so a named one is rebuilt instead. So is one
     * that phpredis has closed itself, as 6.4 does after a reply it cannot read.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  bool  $retried  Whether the retry loop takes the failure on, rediscovering first.
     */
    protected function giveUpOutOfStep($client, bool $retried = false): void
    {
        if ($client->isConnected()) {
            // Closed, it no longer tells.
            if ($client === $this->client) {
                $this->noteDatabase();
            }

            static::bestEffort(fn () => $client->close());
        }

        if (! $retried && $this->named && $client === $this->client) {
            $this->clientIsStale = true;
        }
    }

    /**
     * Give up on the pipeline pipeline() handed back open, if it has since been sent on phpredis directly and met an
     * error reply: its EXEC never reaches command().
     */
    protected function reclaimHandedOut(): void
    {
        $handedOut = $this->handedOut;

        if ($handedOut === null) {
            return;
        }

        if ($handedOut !== $this->client) {
            $this->handedOut = null;

            return;
        }

        if ($handedOut->getMode() !== Redis::ATOMIC) {
            return;
        }

        $this->handedOut = null;

        if ($handedOut->getLastError() !== null) {
            $this->giveUpOutOfStep($handedOut);
        }
    }
}
