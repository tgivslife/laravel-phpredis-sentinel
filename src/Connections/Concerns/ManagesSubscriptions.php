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
     * One that got no message for a while starts over, which checks the master. That is not a failure: it logs nothing,
     * and the retries are counted anew.
     *
     * @param  Closure  $callback  Takes a message and its channel.
     *
     * @throws RedisException When Redis refuses the subscription.
     */
    protected function runSubscription(Subscription $subscription, Closure $callback): void
    {
        $outer = $this->subscription;

        do {
            $ended = $this->retryOnFailure(function () use ($subscription, $callback, $outer): bool {
                $this->subscription = $subscription;

                try {
                    return $this->receiveMessages($subscription, $callback);
                } finally {
                    $this->subscription = $outer;
                }
            }, policy: $this->retryPolicy->forBlockingOperations(), repeatable: true);
        } while (! $ended);
    }

    /**
     * Subscribe the client, and run the callback for each message until the subscription ends; returns false if it only
     * got no message for the subscription timeout, and is to start over.
     *
     * phpredis would read on after a callback that throws, or that has left every channel, so the client is closed,
     * which ends the subscription at once.
     *
     * @throws Throwable When the subscription fails, or its callback throws.
     */
    protected function receiveMessages(Subscription $subscription, Closure $callback): bool
    {
        // Under the ordinary read timeout, so that a master that hangs fails here, and is not taken for a quiet one.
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
            $this->withReadTimeout($this->subscriptionTimeout, fn () => $subscription->run($client, $handler));
        } catch (Throwable $exception) {
            $this->leaveUnfinished($subscription);

            if ($failure === null && $subscription->ended()) {
                return true;
            }

            // phpredis words this like a connection the server closed, so the time tells them apart.
            if ($failure === null && ! $client->isConnected() && $subscription->hasWaited($this->subscriptionTimeout)) {
                // It has closed the client, and would reconnect it without a name, and without asking the sentinels.
                $this->clientIsStale = $this->clientIsStale || $this->named || $this->follow === null;

                return false;
            }

            throw $failure ?? $exception;
        }

        // The callback unsubscribed before it threw.
        if ($failure !== null) {
            throw $failure;
        }

        $this->checkHowItEnded($subscription, $client, $handled);

        return true;
    }

    /**
     * Find out whether Redis refused a subscription that phpredis says has ended, or it left replies unread.
     *
     * Only the callback can end one, so if it never ran, the last error reply is the refusal. Replies are left when it
     * has unsubscribed on client() itself.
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
     * The server is sent nothing, as phpredis would take a message on its way for the reply to UNSUBSCRIBE. With no
     * subscription running, phpredis is left to it.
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
}
