<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Recovery;

use ValueError;

/**
 * The instant a failover recovery must be over by, on the monotonic clock.
 *
 * Handed down into every socket wait, so that each measures what is left when it starts. Null means unbounded.
 *
 * @internal
 */
readonly class RecoveryDeadline
{
    /**
     * The shortest socket timeout ever handed out, in seconds: phpredis never reads zero as a short wait.
     */
    protected const float MINIMUM_TIMEOUT_SECONDS = 0.001;

    /**
     * @param  MonotonicClock  $clock  The clock every reading of what is left is taken from.
     * @param  int  $at  Nanoseconds on that clock.
     */
    public function __construct(protected MonotonicClock $clock, protected int $at) {}

    /**
     * A deadline the given number of milliseconds after an instant read from the clock.
     *
     * @param  int  $startedAtNs  A reading of $clock itself; an instant from another clock (hrtime() beside a stand-in)
     *                            puts the deadline anywhere.
     */
    public static function after(MonotonicClock $clock, int $startedAtNs, int $milliseconds): self
    {
        return new self($clock, $startedAtNs + $milliseconds * 1_000_000);
    }

    /**
     * The same deadline moved later by the given number of milliseconds; this one when there is nothing to add.
     *
     * @throws ValueError When the extension is negative: a deadline is never moved earlier.
     */
    public function extendedBy(int $milliseconds): self
    {
        if ($milliseconds < 0) {
            throw new ValueError('A recovery deadline cannot be moved earlier.');
        }

        return $milliseconds === 0 ? $this : new self($this->clock, $this->at + $milliseconds * 1_000_000);
    }

    /**
     * Milliseconds left, never negative.
     *
     * Rounded down, so it reaches 0 up to a millisecond early: spent() tells whether the deadline has passed.
     */
    public function remainingMs(): int
    {
        return max(0, intdiv($this->at - $this->clock->now(), 1_000_000));
    }

    public function spent(): bool
    {
        return $this->clock->now() >= $this->at;
    }

    /**
     * A socket timeout cut down to what is left, in seconds; a negative one, phpredis's no limit, becomes what is left.
     *
     * Never 0, to which phpredis gives meanings of its own.
     */
    public function clamp(float $configuredSeconds): float
    {
        $remainingSeconds = max($this->at - $this->clock->now(), 0) / 1_000_000_000;

        $clamped = $configuredSeconds > 0 ? min($configuredSeconds, $remainingSeconds) : $remainingSeconds;

        return max($clamped, static::MINIMUM_TIMEOUT_SECONDS);
    }
}
