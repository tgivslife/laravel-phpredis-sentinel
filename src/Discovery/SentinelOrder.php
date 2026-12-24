<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Discovery;

/**
 * The sentinels in the order they are asked: as configured, but one that did not answer goes last.
 *
 * Every lookup and check of the process with the same settings shares one, so that a sentinel that hangs holds up one
 * of them only.
 *
 * @internal
 */
class SentinelOrder
{
    /**
     * @param  list<array{0: string, 1: int}>  $sentinels  As configured.
     */
    public function __construct(protected array $sentinels) {}

    /**
     * @return list<array{0: string, 1: int}>
     */
    public function sentinels(): array
    {
        return $this->sentinels;
    }

    /**
     * Ask a sentinel last from now on.
     */
    public function putLast(string $host, int $port): void
    {
        $place = array_search([$host, $port], $this->sentinels, true);

        if ($place !== false) {
            array_splice($this->sentinels, $place, 1);
            $this->sentinels[] = [$host, $port];
        }
    }
}
