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
     * Over TLS, PHP reports nothing when the server stops reading and the read timeout passes. The socket stays open,
     * and the next command, if it is as long or longer, would end up in this one's value.
     *
     * Such a send lasts the read timeout at least, on the clock microtime() reads. A reply that is false rarely does,
     * and a PING tells the two apart: after a cut-off send, OpenSSL refuses it at once. Inside a transaction it would
     * be queued with the rest, and is not needed: a command that was queued never answers false.
     *
     * A command sent on phpredis directly, in a transaction() callback say, is not seen. The next one fails, and the
     * transaction is replayed, unless the server reads on before it and it is as long or longer. It then ends up in
     * the first one's value, and its own end reaches the server as separate commands, which spoil the transaction: it
     * is replayed, or answers false with nothing stored. Only an end of blank lines, which Redis skips, lets it run.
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
     * still up: the server would take the next command for the rest of the one before it, and store it in its value,
     * or the next command would read what is still to come as its own reply.
     *
     * A send that fails is a notice, which an error handler like Laravel's raises as an ErrorException, or over TLS
     * maybe nothing: see raiseIfCutOff(). phpredis's warnings about a call's arguments are raised the same way, but
     * send nothing and are not failover-class.
     *
     * phpredis leaves the socket open when a value stops halfway, and for some commands, EVAL, raw ones and the scans
     * among them, when no reply comes in time at all. An error reply is a whole one, and its text is phpredis's last
     * error. Any other RedisException counts, whatever its message: a needless close costs a reconnect.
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
     * Give up on a client that may hold replies phpredis never read, which later commands would read as their own:
     * one that stopped waiting for a reply, or whose pipeline's EXEC failed, or answered false, with its socket still
     * up.
     *
     * Inside a pipeline, phpredis reads a transaction's replies expecting QUEUED for each command and stops at the
     * first refusal, raised (NOREPLICAS, READONLY) or answered with false (an error reply starting ERR), leaving the
     * rest on the socket. So the client is closed, best-effort: phpredis reconnects it on its next command, to a
     * socket with nothing left on it, sending AUTH and SELECT again but not CLIENT SETNAME.
     *
     * The close is all it needs. A failure the loop retries is rediscovered from before the retry, and a rediscovery
     * that fails leaves the client in use, as after any other command; flagged, it would be rebuilt again before the
     * retry, where a second failure would end the operation or spend the attempt. A budget that runs out flags it in
     * the loop. Otherwise the master is still the same, and the client is flagged for the next operation to rebuild,
     * if the connection still holds it, only to get its name back.
     *
     * A persistent socket is closed too. With phpredis's pooling turned off, every persistent client with the same
     * host and persistent ID uses one socket, and closing it crashes PHP on another's next command, as phpredis's own
     * close after a read error does; left open, its unread replies would outlive the connection, read by every later
     * one with that persistent ID.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  bool  $retried  Whether the retry loop takes the failure on, rediscovering first.
     */
    protected function giveUpOutOfStep($client, bool $retried = false): void
    {
        if (! $client->isConnected()) {
            return;
        }

        static::bestEffort(fn () => $client->close());

        if (! $retried && $this->named && $client === $this->client) {
            $this->clientIsStale = true;
        }
    }

    /**
     * Give up on the pipeline pipeline() handed back open, if it has since been sent on phpredis directly and met an
     * error reply.
     *
     * Sent that way, its EXEC never reaches command(), so the connection reads phpredis's last error, cleared when
     * the pipeline was handed back, at its next operation; one still open is left to the checks for what was opened
     * by hand. Any error reply counts, though only a refused transaction leaves replies unread: a needless close
     * costs a reconnect.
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
