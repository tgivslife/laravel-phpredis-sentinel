<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Connections;

use Closure;
use Redis;

/**
 * The channels, or patterns, of one subscribe() or psubscribe() call, and those its callback has left since.
 *
 * Leaving sends nothing, as phpredis may take a message for the reply: the server goes on sending the messages of a
 * channel that was left, and they are dropped here.
 *
 * @internal
 */
class Subscription
{
    /**
     * The channels or patterns left, without phpredis's prefix.
     *
     * @var list<string>
     */
    protected array $left = [];

    /**
     * @param  Redis  $client  The client it runs on; untyped, as Laravel's `$client` property is.
     * @param  array<array-key, string>  $channels
     * @param  bool  $patterns  Whether the channels are patterns, for psubscribe().
     */
    public function __construct(
        public $client,
        protected readonly array $channels,
        protected readonly bool $patterns = false,
    ) {}

    /**
     * Listen on the client to the channels not left yet, until phpredis ends the subscription.
     *
     * @param  Redis  $client  Untyped, as Laravel's `$client` property is.
     * @param  Closure(mixed, string): void  $handler  Takes a message and its channel, as Laravel's callbacks do.
     */
    public function run($client, Closure $handler): void
    {
        $this->client = $client;

        if ($this->patterns) {
            $client->psubscribe($this->remaining(), function ($redis, string $pattern, string $channel, mixed $message) use ($handler): void {
                if (! $this->hasLeft($pattern)) {
                    $handler($message, $channel);
                }
            });

            return;
        }

        $client->subscribe($this->remaining(), function ($redis, string $channel, mixed $message) use ($handler): void {
            if (! $this->hasLeft($channel)) {
                $handler($message, $channel);
            }
        });
    }

    /**
     * Leave channels or patterns; those of the other kind are none of this subscription's.
     *
     * @param  array<array-key, string>  $channels
     */
    public function leave(array $channels, bool $patterns): void
    {
        if ($patterns === $this->patterns) {
            $this->left = [...$this->left, ...array_values($channels)];
        }
    }

    /**
     * Whether no channel is left to listen to.
     */
    public function ended(): bool
    {
        return $this->remaining() === [];
    }

    /**
     * Unsubscribe the client from every channel phpredis may still have, on a socket with nothing left to read.
     */
    public function clear(): void
    {
        $this->client->{$this->patterns ? 'punsubscribe' : 'unsubscribe'}($this->channels);
    }

    /**
     * @return list<string>
     */
    protected function remaining(): array
    {
        return array_values(array_diff($this->channels, $this->left));
    }

    /**
     * @param  string  $name  The channel or pattern, as Redis names it, with phpredis's prefix.
     */
    protected function hasLeft(string $name): bool
    {
        return in_array($name, array_map(fn (string $channel): string => $this->client->_prefix($channel), $this->left), true);
    }
}
