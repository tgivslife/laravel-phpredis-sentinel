<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Discovery;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use Tgi\LaravelPhpRedisSentinel\Discovery\MasterCheck;
use Tgi\LaravelPhpRedisSentinel\Discovery\SentinelOrder;
use Tgi\LaravelPhpRedisSentinel\Recovery\RecoveryDeadline;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;

/**
 * When the sentinels are asked whether the master has moved, how many have to agree, and what a check may cost.
 */
final class MasterCheckTest extends TestCase
{
    private const array OLD = ['10.0.0.1', 6379];

    private const array NEW = ['10.0.0.2', 6379];

    private const array OTHER = ['10.0.0.3', 6379];

    private FakeClock $clock;

    /**
     * The master each sentinel names, or null for one that does not answer.
     *
     * @var array<string, array{0: string, 1: int}|null>
     */
    private array $names = [];

    /**
     * How long a sentinel takes to answer, or to fail to, in milliseconds.
     *
     * @var array<string, int>
     */
    private array $answersAfterMs = [];

    /**
     * The sentinels asked, in order, and the milliseconds each was given.
     *
     * @var list<array{0: string, 1: int}>
     */
    private array $asked = [];

    /**
     * The nodes a client was asked for, in order, and the milliseconds each was given.
     *
     * @var list<array{0: array{0: string, 1: int}, 1: int}>
     */
    private array $opened = [];

    /**
     * Why the new master cannot be used, or null when it can.
     */
    private ?RedisException $refusal = null;

    private int $opensAfterMs = 0;

    protected function setUp(): void
    {
        parent::setUp();

        $this->clock = new FakeClock;
    }

    public function test_nobody_is_asked_until_the_interval_has_passed(): void
    {
        $check = $this->check(['s1' => self::OLD, 's2' => self::OLD, 's3' => self::OLD]);

        $this->clock->advance(999);
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame([], $this->asked);

        $this->clock->advance(1);
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame(['s1', 's2'], $this->takeAsked(), 'most of them, which is enough');

        $this->clock->advance(999);
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame([], $this->asked);

        $this->clock->advance(1);
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame(['s1', 's2'], $this->takeAsked());
    }

    public function test_the_connection_moves_to_the_node_most_sentinels_name(): void
    {
        $check = $this->dueCheck(['s1' => self::OLD, 's2' => self::NEW, 's3' => self::NEW]);

        $this->assertTrue($this->moves($check, self::OLD));
        $this->assertSame(['s1', 's2', 's3'], $this->takeAsked());
        $this->assertSame([self::NEW], array_column($this->opened, 0));
    }

    public function test_an_outdated_sentinel_does_not_take_the_connection_back(): void
    {
        $check = $this->dueCheck(['s1' => self::OLD, 's2' => self::NEW, 's3' => self::NEW]);

        $this->assertFalse($this->moves($check, self::NEW));
        $this->assertSame([], $this->opened);
    }

    /**
     * @return iterable<string, array{array<string, array{0: string, 1: int}|null>, bool}>
     */
    public static function answers(): iterable
    {
        yield 'one of one' => [['s1' => self::NEW], true];
        yield 'one of two, the other silent' => [['s1' => self::NEW, 's2' => null], false];
        yield 'two of two' => [['s1' => self::NEW, 's2' => self::NEW], true];
        yield 'one of three, the others silent' => [['s1' => null, 's2' => self::NEW, 's3' => null], false];
        yield 'one of three, the others divided' => [['s1' => self::OLD, 's2' => self::NEW, 's3' => self::OTHER], false];
        yield 'two of three, the first silent' => [['s1' => null, 's2' => self::NEW, 's3' => self::NEW], true];
        yield 'two of four' => [['s1' => self::OLD, 's2' => self::NEW, 's3' => self::NEW, 's4' => self::OLD], false];
        yield 'three of four' => [['s1' => self::NEW, 's2' => self::OLD, 's3' => self::NEW, 's4' => self::NEW], true];
        yield 'none of three' => [['s1' => null, 's2' => null, 's3' => null], false];
    }

    /**
     * @param  array<string, array{0: string, 1: int}|null>  $names
     */
    #[DataProvider('answers')]
    public function test_the_connection_moves_only_if_more_than_half_of_the_sentinels_agree(array $names, bool $moves): void
    {
        $check = $this->dueCheck($names);

        $this->assertSame($moves, $this->moves($check, self::OLD));
        $this->assertCount($moves ? 1 : 0, $this->opened);
    }

    public function test_a_sentinel_that_did_not_answer_is_asked_last_from_then_on(): void
    {
        $check = $this->dueCheck(['s1' => null, 's2' => self::OLD, 's3' => self::OLD]);

        $this->moves($check, self::OLD);
        $this->assertSame(['s1', 's2', 's3'], $this->takeAsked());

        $this->clock->advance(1000);
        $this->moves($check, self::OLD);
        $this->assertSame(['s2', 's3'], $this->takeAsked());
    }

    /**
     * A sentinel that hangs takes all the time there is: the rest are asked at the next check, which comes the later
     * the more time this one took.
     */
    public function test_a_check_takes_no_longer_than_its_timeout_and_the_next_one_waits_for_it(): void
    {
        $check = $this->dueCheck(['s1' => null, 's2' => self::NEW, 's3' => self::NEW]);
        $this->answersAfterMs = ['s1' => 500];

        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame([['s1', 500]], $this->asked);

        $this->clock->advance(9_999);
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertSame(['s1'], $this->takeAsked());

        $this->clock->advance(1);
        $this->assertTrue($this->moves($check, self::OLD));
        $this->assertSame(['s2', 's3'], $this->takeAsked());
    }

    public function test_each_sentinel_and_the_new_master_get_what_is_left_of_the_timeout(): void
    {
        $check = $this->dueCheck(['s1' => self::NEW, 's2' => self::NEW]);
        $this->answersAfterMs = ['s1' => 20, 's2' => 10];

        $this->assertTrue($this->moves($check, self::OLD));
        $this->assertSame([['s1', 500], ['s2', 480]], $this->asked);
        $this->assertSame([[self::NEW, 470]], $this->opened);
    }

    public function test_the_time_the_new_master_took_counts_too(): void
    {
        $check = $this->dueCheck(['s1' => self::NEW]);
        $this->opensAfterMs = 100;
        $this->assertTrue($this->moves($check, self::OLD));
        $this->takeAsked();

        $this->clock->advance(1_999);
        $this->moves($check, self::NEW);
        $this->assertSame([], $this->asked);

        $this->clock->advance(1);
        $this->moves($check, self::NEW);
        $this->assertSame(['s1'], $this->takeAsked());
    }

    /**
     * The sentinels name it before it calls itself the master, and it may refuse or hang.
     */
    public function test_a_new_master_that_cannot_be_used_is_left_alone_until_the_next_check(): void
    {
        $check = $this->dueCheck(['s1' => self::NEW]);
        $this->refusal = new RedisException('Connection refused');

        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertFalse($this->moves($check, self::OLD));
        $this->assertCount(1, $this->opened);

        $this->refusal = null;
        $this->clock->advance(1000);
        $this->assertTrue($this->moves($check, self::OLD));
    }

    public function test_every_connection_that_shares_the_check_moves_by_the_same_answer(): void
    {
        $check = $this->dueCheck(['s1' => self::NEW, 's2' => self::NEW, 's3' => self::NEW]);

        $this->assertTrue($this->moves($check, self::OLD));
        $this->takeAsked();

        $this->assertTrue($this->moves($check, self::OLD), 'the second connection');
        $this->assertFalse($this->moves($check, self::NEW), 'the first one, again');
        $this->assertSame([], $this->asked);
        $this->assertCount(2, $this->opened);
    }

    /**
     * A connection that lost its client has rediscovered the master: the last answer may be the older one, and must not
     * take it back.
     */
    public function test_an_answer_is_dropped_once_a_connection_has_found_the_master_elsewhere(): void
    {
        $check = $this->dueCheck(['s1' => self::NEW]);
        $this->assertTrue($this->moves($check, self::OLD));

        $check->foundOn(self::NEW);
        $this->assertTrue($this->moves($check, self::OLD), 'confirmed');

        $check->foundOn(self::OTHER);
        $this->assertFalse($this->moves($check, self::OTHER));
        $this->assertFalse($this->moves($check, self::OLD));
    }

    /**
     * A check every second that may take half of one, of sentinels that say what they are given to say.
     *
     * @param  array<string, array{0: string, 1: int}|null>  $names
     */
    private function check(array $names): MasterCheck
    {
        $this->names = $names;

        return new MasterCheck(
            new SentinelOrder(array_map(static fn (string $host): array => [$host, 26379], array_keys($names))), 1000, 0.5, $this->clock,
        );
    }

    /**
     * @param  array<string, array{0: string, 1: int}|null>  $names
     */
    private function dueCheck(array $names): MasterCheck
    {
        $check = $this->check($names);
        $this->clock->advance(1000);

        return $check;
    }

    /**
     * Whether the check moves a connection that is on the given node.
     *
     * @param  array{0: string, 1: int}  $node
     */
    private function moves(MasterCheck $check, array $node): bool
    {
        $client = new Redis;

        return $client !== $check->follow(
            $client,
            $node,
            function (string $host, int $port, RecoveryDeadline $deadline): ?array {
                $this->assertSame(26379, $port);
                $this->asked[] = [$host, $deadline->remainingMs()];
                $this->clock->advance($this->answersAfterMs[$host] ?? 0);

                return $this->names[$host];
            },
            function (string $host, int $port, RecoveryDeadline $deadline): Redis {
                $this->opened[] = [[$host, $port], $deadline->remainingMs()];
                $this->clock->advance($this->opensAfterMs);

                return $this->refusal === null ? new Redis : throw $this->refusal;
            },
        );
    }

    /**
     * The sentinels asked since the last call, in order.
     *
     * @return list<string>
     */
    private function takeAsked(): array
    {
        $asked = array_column($this->asked, 0);
        $this->asked = [];

        return $asked;
    }
}
