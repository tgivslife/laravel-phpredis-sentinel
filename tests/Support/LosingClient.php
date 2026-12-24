<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Support;

use ArrayObject;
use ErrorException;
use Redis;
use RedisException;
use Throwable;

/**
 * A client whose first network call throws the given failure and whose later calls all answer, recording each call.
 *
 * Stands in for phpredis without a server: every method arrives through __call. Reading and writing options,
 * closing, the mode, the connection state, the address, the last-error calls and phpredis's local `_` helpers are not
 * network calls and never fail.
 *
 * It keeps phpredis's mode: `multi()` and `pipeline()` hand back the client itself and change the mode, a `multi()`
 * inside a pipeline leaves it a pipeline, `exec()` ends the innermost, a transaction's EXEC inside a pipeline being
 * only queued, and `discard()` ends them all, as phpredis drops the whole pipeline. Queued commands hand back the
 * client too. With neither open, `exec()` and `discard()` answer false without reaching the server, as phpredis's do.
 * The failure closes the socket and ends the mode, as a lost connection does, unless it is an error reply
 * (`$errorReply`), which leaves both as they were, and becomes the last error; one to `exec()` still ends the mode,
 * as phpredis ends the pipeline or transaction whatever its reply. Only a RedisException becomes the last error: an
 * ErrorException stands for a notice or a warning. After the notice for a send cut off midway, every network call fails
 * to send until the client is closed. A failure phpredis does not throw (`$thrown` false) is answered with false; a
 * send cut off that way is one over TLS, after which the calls fail with OpenSSL's error.
 * `close()` closes the socket too and ends the mode, and the next network call that answers opens it again, as phpredis
 * reconnects on the next command.
 *
 * A late failure (`$late`) gives up on a reply still on its way: the socket stays open, and from then on each call is
 * answered with the reply to the one before it, the first with LATE_REPLY, until the socket is closed.
 *
 * It counts the bytes it has sent, as phpredis does: a pipeline's with the EXEC that sends it. The lost connection is
 * one phpredis finds before it sends the call, unless `$sent` says that only the reply was lost, which can read the
 * same. An error reply, a late reply and a send cut off midway have sent something.
 *
 * It counts the bytes it has received too. phpredis raises each refused command of a pipeline with the one before it as
 * previous, so an error reply counts as the whole chain, and `$received` as the other replies that came with it.
 *
 * Clients given one log (`$log`) append each network call to it, with themselves, the failing call included, so the
 * order of calls across a client and its replacement shows.
 */
final class LosingClient
{
    /**
     * The reply a late failure gave up on.
     */
    public const string LATE_REPLY = 'the late reply';

    /**
     * Method names that never reach the server.
     *
     * @var list<string>
     */
    private const array LOCAL = [
        'getoption', 'setoption', 'close', 'getlasterror', 'clearlasterror', 'isconnected', 'getmode', 'gettransferredbytes',
        'gethost', 'getport', 'getdbnum',
    ];

    /**
     * How many bytes every call counts as.
     */
    private const int CALL_BYTES = 21;

    /**
     * How many bytes every reply that is not an error counts as.
     */
    private const int REPLY_BYTES = 5;

    /**
     * Every call, in order, lower-cased.
     *
     * @var list<string>
     */
    public array $calls = [];

    /**
     * Whether the failure has been thrown.
     */
    public bool $failed = false;

    /**
     * Whether the socket is open.
     */
    public bool $connected = true;

    /**
     * phpredis's mode: Redis::ATOMIC, MULTI or PIPELINE.
     */
    public int $mode = Redis::ATOMIC;

    /**
     * The database it is on, as select() has set it.
     */
    private int $database = 0;

    /**
     * How many transactions are open inside the pipeline.
     */
    private int $nestedTransactions = 0;

    /**
     * The calls that reached the server, in order, lower-cased.
     *
     * @var list<string>
     */
    private array $network = [];

    /**
     * What getLastError() answers: the last error reply, until clearLastError().
     */
    private ?string $lastError = null;

    /**
     * The reply the socket holds unread, which the next network call gets instead of its own; null for none.
     */
    private mixed $unread = null;

    /**
     * Whether a send was cut off, leaving a socket nothing can be sent on.
     */
    private bool $broken = false;

    /**
     * How many bytes it has sent, over every socket it had.
     */
    private int $bytesSent = 0;

    /**
     * How many bytes it has received, over every socket it had.
     */
    private int $bytesReceived = 0;

    /**
     * @param  Throwable|null  $failure  What the first network call throws; null for a client that never fails.
     * @param  string|null  $failAt  Fail the first call to this method instead of the first network call.
     * @param  bool  $errorReply  Whether the failure is an error reply, leaving the socket open and the mode as it was.
     * @param  int  $passes  How many calls to $failAt answer before the one that fails.
     * @param  ArrayObject<int, array{self, string}>|null  $log  Shared with other clients: each network call, with
     *                                                           the client that made it, in order.
     * @param  bool  $thrown  Whether phpredis throws the failure; it answers an error reply starting `ERR`, other
     *                        than `ERR AUTH`, with false.
     * @param  list<mixed>  $replies  What an exec() that ends a pipeline or transaction answers.
     * @param  bool  $late  Whether the failure gives up on a reply still on its way, leaving the socket open.
     * @param  float  $takes  How long the call that fails takes, in seconds.
     * @param  float  $readTimeout  The read timeout the client reports, in seconds.
     * @param  bool  $sent  Whether the call was sent before the connection was lost, so that the server may run it.
     * @param  int  $received  How many bytes of other replies came with an error reply.
     * @param  RedisException|null  $discardRefusal  The error reply to every `discard()` of a transaction, which stays
     *                                               open; null for none.
     */
    public function __construct(
        private ?Throwable $failure,
        private readonly ?string $failAt = null,
        private readonly bool $errorReply = false,
        private int $passes = 0,
        private readonly ?ArrayObject $log = null,
        private readonly bool $thrown = true,
        private readonly array $replies = [],
        private readonly bool $late = false,
        private readonly float $takes = 0.0,
        private readonly float $readTimeout = 2.0,
        private readonly bool $sent = false,
        private readonly int $received = 0,
        private readonly ?RedisException $discardRefusal = null,
    ) {}

    /**
     * The calls that reach the server, in order, lower-cased.
     *
     * @return list<string>
     */
    public function sent(): array
    {
        return $this->network;
    }

    /**
     * @param  array<array-key, mixed>  $arguments
     */
    public function __call(string $method, array $arguments): mixed
    {
        $method = strtolower($method);
        $this->calls[] = $method;

        if (in_array($method, self::LOCAL, true) || str_starts_with($method, '_')) {
            return $this->answerLocally($method, $arguments);
        }

        if (in_array($method, ['exec', 'discard'], true) && $this->mode === Redis::ATOMIC) {
            return false;
        }

        $this->network[] = $method;
        $this->log?->append([$this, $method]);

        if ($this->broken) {
            throw new ErrorException("Redis::{$method}(): ".($this->thrown
                ? 'Send of 14 bytes failed with errno=32 Broken pipe'
                : "SSL operation failed with code 1. OpenSSL Error messages:\nerror:0A00010F:SSL routines::bad length"));
        }

        if ($method === 'discard' && $this->mode === Redis::MULTI && $this->discardRefusal !== null) {
            $this->lastError = $this->discardRefusal->getMessage();

            return str_starts_with($this->lastError, 'ERR ') ? false : throw $this->discardRefusal;
        }

        // pipeline() and what it queues only reach the server with the EXEC that ends it.
        $bytes = $method === 'pipeline' || ($this->mode === Redis::PIPELINE && ($method !== 'exec' || $this->nestedTransactions > 0))
            ? 0
            : self::CALL_BYTES;

        if ($this->failure !== null && ($this->failAt === null || $this->failAt === $method) && $this->passes-- <= 0) {
            $this->bytesSent += $this->sent || $this->errorReply || $this->late ? $bytes : 0;

            return $this->fail($method, $this->failure);
        }

        $this->bytesSent += $bytes;
        $this->bytesReceived += $bytes === 0 ? 0 : self::REPLY_BYTES;
        $this->connected = true;

        $reply = match ($method) {
            'pipeline', 'multi' => $this->open($method),
            'exec', 'discard' => $this->end($method),
            default => $this->mode === Redis::ATOMIC ? $this->answer($method, $arguments) : $this,
        };

        if ($this->unread !== null) {
            [$reply, $this->unread] = [$this->unread, $reply];
        }

        return $reply;
    }

    /**
     * Answer a call that never reaches the server. `close()` closes the socket, with what it holds unread, and ends the
     * mode.
     *
     * @param  array<array-key, mixed>  $arguments
     */
    private function answerLocally(string $method, array $arguments): mixed
    {
        if ($method === 'close') {
            $this->connected = false;
            $this->unread = null;
            $this->broken = false;
            $this->mode = Redis::ATOMIC;
            $this->nestedTransactions = 0;
        }

        if ($method === 'clearlasterror') {
            $this->lastError = null;
        }

        return match ($method) {
            'getoption' => ($arguments[0] ?? null) === Redis::OPT_READ_TIMEOUT ? $this->readTimeout : 0,
            'getmode' => $this->mode,
            'isconnected' => $this->connected,
            'getlasterror' => $this->lastError,
            'gettransferredbytes' => [$this->bytesSent, $this->bytesReceived],
            'gethost' => '10.0.0.9',
            'getport' => 6379,
            'getdbnum' => $this->connected ? $this->database : false,
            default => true,
        };
    }

    /**
     * Fail, once: throw the failure, or answer false for one phpredis does not throw. A lost connection closes the
     * socket and ends the mode; an error reply leaves both, except at `exec()`, which ends the mode; a late reply
     * leaves the socket open.
     */
    private function fail(string $method, Throwable $failure): false
    {
        $this->failure = null;
        $this->failed = true;
        usleep((int) ($this->takes * 1_000_000));

        if ($this->late) {
            $this->unread = self::LATE_REPLY;
        } elseif (! $this->errorReply) {
            $this->connected = false;
        } elseif ($failure instanceof RedisException) {
            $this->lastError = $failure->getMessage();
            $this->bytesReceived += $this->received;

            for ($refusal = $failure; $refusal !== null; $refusal = $refusal->getPrevious()) {
                $this->bytesReceived += strlen("-{$refusal->getMessage()}\r\n");
            }
        } elseif (str_contains($failure->getMessage(), 'bytes failed with errno=')) {
            $this->broken = true;
        }

        if (! $this->errorReply || $method === 'exec') {
            $this->mode = Redis::ATOMIC;
            $this->nestedTransactions = 0;
        }

        if ($this->thrown) {
            throw $failure;
        }

        return false;
    }

    private function open(string $method): self
    {
        if ($this->mode === Redis::PIPELINE && $method === 'multi') {
            $this->nestedTransactions++;
        } else {
            $this->mode = $method === 'multi' ? Redis::MULTI : Redis::PIPELINE;
        }

        return $this;
    }

    /**
     * @return list<mixed>|bool|self
     */
    private function end(string $method): array|bool|self
    {
        if ($method === 'exec' && $this->nestedTransactions > 0) {
            $this->nestedTransactions--;

            return $this;
        }

        $this->mode = Redis::ATOMIC;
        $this->nestedTransactions = 0;

        return $method === 'exec' ? $this->replies : true;
    }

    /**
     * @param  array<array-key, mixed>  $arguments
     */
    private function answer(string $method, array $arguments): mixed
    {
        if ($method === 'select' && is_int($arguments[0] ?? null)) {
            $this->database = $arguments[0];
        }

        return match ($method) {
            'ping' => $arguments[0] ?? true,
            'blpop', 'brpop', 'scan', 'zscan', 'hscan', 'sscan', 'mget', 'hmget' => [],
            default => true,
        };
    }
}
