<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections\Concerns;

use Closure;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Connections\Subscription;
use Tgi\LaravelPhpRedisSentinel\Recovery\UnretriedException;
use Throwable;

/**
 * The connection's subscriptions, which go on through a failover until their callback ends them.
 *
 * @internal
 */
trait ManagesSubscriptions
{
    /**
     * The subscription that is running, for its callback to leave: see unsubscribe().
     */
    protected ?Subscription $subscription = null;

    /**
     * The subscription whose channels phpredis may still have on the client, or null for none: see receiveMessages().
     */
    protected ?Subscription $unfinished = null;

    /**
     * {@inheritdoc}
     *
     * The callback ends it with unsubscribe(). An exception in the callback ends it too, and is raised: see
     * receiveMessages().
     *
     * @param  array<array-key, string>|string  $channels
     */
    #[\Override]
    public function subscribe($channels, Closure $callback)
    {
        $this->runSubscription(new Subscription($this->client, (array) $channels), $callback);
    }

    /**
     * {@inheritdoc}
     *
     * The callback ends it with punsubscribe(). An exception in the callback ends it too, and is raised: see
     * receiveMessages().
     *
     * @param  array<array-key, string>|string  $channels
     */
    #[\Override]
    public function psubscribe($channels, Closure $callback)
    {
        $this->runSubscription(new Subscription($this->client, (array) $channels, patterns: true), $callback);
    }

    /**
     * Unsubscribe from a set of given channels, in the callback of subscribe(), which ends once none is left.
     *
     * Safe while more messages are on their way, and before other commands in the callback, as phpredis's own, called
     * on client(), is not: see leaveSubscription().
     *
     * @param  array<array-key, string>|string  $channels
     */
    public function unsubscribe($channels): void
    {
        $this->leaveSubscription((array) $channels, patterns: false);
    }

    /**
     * Unsubscribe from a set of given patterns, in the callback of psubscribe(), as unsubscribe() does from channels.
     *
     * @param  array<array-key, string>|string  $channels
     */
    public function punsubscribe($channels): void
    {
        $this->leaveSubscription((array) $channels, patterns: true);
    }

    /**
     * Run a subscription through the retry loop until it ends, and raise what its callback throws.
     *
     * @param  Closure  $callback  Takes a message and its channel.
     *
     * @throws RedisException When Redis refuses the subscription.
     */
    protected function runSubscription(Subscription $subscription, Closure $callback): void
    {
        $outer = $this->subscription;

        $this->retryOnFailure(function () use ($subscription, $callback, $outer): void {
            $this->subscription = $subscription;

            try {
                $this->receiveMessages($subscription, $callback);
            } finally {
                $this->subscription = $outer;
            }
        }, policy: $this->retryPolicy->forBlockingOperations(), repeatable: true);
    }

    /**
     * Subscribe the client, and run the callback for each message until the subscription ends.
     *
     * phpredis reads on after the callback throws, runs it no more, and does not let the exception out. So the
     * exception is kept and the client closed, which ends the subscription at once, with an error of phpredis's own.
     * An UNSUBSCRIBE would take a message already on its way for its reply, and leave the rest to later commands.
     *
     * A callback that leaves every channel with unsubscribe() ends the subscription as an exception does, with nothing
     * to raise. The client is closed once more after it, as a command of its own has reconnected it, and phpredis
     * would read on there for good. Nothing is retried from then on, as there is no channel to subscribe to again.
     *
     * phpredis keeps the channels of a subscription that failed, and while it has any, subscribing only adds to them
     * and returns at once, as if it had ended. So a client that is still in use, no sentinel having answered say, is
     * first unsubscribed from them.
     *
     * @throws Throwable When the subscription fails, or its callback throws.
     */
    protected function receiveMessages(Subscription $subscription, Closure $callback): void
    {
        $this->unfinished?->clear();
        $this->unfinished = null;

        $client = $this->client;
        $client->clearLastError();
        /** @var bool $handled */
        $handled = false;
        /** @var Throwable|null $failure */
        $failure = null;

        $handler = function (mixed $message, string $channel) use ($subscription, $client, $callback, &$handled, &$failure): void {
            $handled = true;

            try {
                $callback($message, $channel);
            } catch (Throwable $exception) {
                $failure = ! $subscription->ended() && static::failedOn($client, $exception) ? $exception : new UnretriedException($exception);
            }

            if ($failure !== null || $subscription->ended()) {
                $this->giveUpOutOfStep($client);
            }
        };

        try {
            $this->withoutReadTimeout(fn () => $subscription->run($client, $handler));
        } catch (Throwable $exception) {
            $this->leaveUnfinished($subscription);

            if ($failure === null && $subscription->ended()) {
                return;
            }

            throw $failure ?? $exception;
        }

        // The callback unsubscribed before it threw.
        if ($failure !== null) {
            throw $failure;
        }

        $this->checkHowItEnded($subscription, $client, $handled);
    }

    /**
     * Find out whether Redis refused a subscription that phpredis says has ended, or it left replies unread.
     *
     * A subscription Redis refuses, for want of a permission say, phpredis answers with false, which Laravel drops.
     * Only the callback can end one, so if it never ran, the last error reply is the refusal, and is raised. Without
     * one, nothing was sent, or the subscription was queued in a transaction opened by hand, as a PING would be.
     *
     * A callback that unsubscribes phpredis itself, on client(), while more messages are on their way, ends the
     * subscription with replies unread, and maybe with a channel left. A PING finds them, and the client is closed.
     *
     * @param  Redis  $client  The client it ran on; untyped, as Laravel's `$client` property is.
     * @param  bool  $handled  Whether the callback has run.
     *
     * @throws RedisException When Redis refused the subscription.
     */
    protected function checkHowItEnded(Subscription $subscription, $client, bool $handled): void
    {
        if (! $handled && ($refusal = $client->getLastError()) !== null) {
            throw new RedisException($refusal);
        }

        if ($handled && $client->isConnected() && ! static::answersPing($client)) {
            $this->giveUpOutOfStep($client);
            $this->leaveUnfinished($subscription);
        }
    }

    /**
     * Leave channels or patterns of the running subscription, and end it once none is left.
     *
     * phpredis takes whatever comes next for the reply to UNSUBSCRIBE, so with messages on their way it may go on
     * waiting for a channel the server has ended, or leave replies for the next command. So the server is sent nothing:
     * the messages of a channel that was left are dropped, and after the last one the client is closed. A command of
     * the callback's own then runs on a new socket, or on a new client if the connection names them.
     *
     * With no subscription running, or only one started on client(), phpredis is left to it.
     *
     * @param  array<array-key, string>  $channels
     */
    protected function leaveSubscription(array $channels, bool $patterns): void
    {
        $subscription = $this->subscription;

        if ($subscription === null) {
            $this->command($patterns ? 'punsubscribe' : 'unsubscribe', [$channels]);

            return;
        }

        $subscription->leave($channels, $patterns);

        if ($subscription->ended()) {
            $this->giveUpOutOfStep($subscription->client);
            $this->leaveUnfinished($subscription);
        }
    }

    /**
     * Note that phpredis may still have the subscription's channels, for the next one to clear: see receiveMessages().
     *
     * Not on a client the callback's own commands have put in its place, nor over a subscription the callback has
     * started since.
     */
    protected function leaveUnfinished(Subscription $subscription): void
    {
        if ($subscription->client === $this->client) {
            $this->unfinished ??= $subscription;
        }
    }

    /**
     * Run a subscription with the read timeout lifted, restored afterward.
     *
     * An idle subscriber would otherwise hit the read timeout every few seconds with a failover-class read error.
     */
    protected function withoutReadTimeout(Closure $callback): mixed
    {
        return $this->withReadTimeout(-1.0, $callback);
    }
}
