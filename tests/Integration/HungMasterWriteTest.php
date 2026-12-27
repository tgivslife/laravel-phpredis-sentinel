<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * A large write to a master that hangs: the master stops reading, the socket's buffers fill, and the send stops halfway
 * once the read timeout passes. phpredis returns `false` with an E_NOTICE (an E_WARNING from PHP 8.6 on), "Send of N
 * bytes failed with errno=11 Resource temporarily unavailable", which Laravel's error handler turns into an exception.
 */
final class HungMasterWriteTest extends IntegrationTestCase
{
    /**
     * More than the socket's buffers hold: measured, they took 2.6 MB of a write before it stopped.
     */
    private const int VALUE_BYTES = 8 * 1024 * 1024;

    public function test_a_large_write_to_a_master_that_hangs_lands_on_the_next_one(): void
    {
        $connection = $this->sentinelConnection([
            'read_timeout' => 0.5, 'retry_attempts' => 100, 'retry_delay' => 250, 'retry_deadline' => 30000,
        ]);
        $this->assertTrue($connection->ping());

        Servers::pause(Servers::MASTER);

        $this->assertTrue($connection->set('big', str_repeat('x', self::VALUE_BYTES)));

        $master = $connection->client()->getPort();
        $this->assertContains($master, Servers::REPLICAS);
        $this->assertSame(self::VALUE_BYTES, Servers::node($master)->strlen('big'));
        $this->assertStringContainsString('errno=11 Resource temporarily unavailable', $this->logger->warnings()[0]);
        $this->assertStringContainsString(', set did not run, ', $this->logger->warnings()[0]);
    }

    /**
     * With no sentinel answering, the connection goes on with the client it has. The master holds half a SET from it,
     * and would take the next one for the rest of the value. phpredis 6.4 refuses that one, until a sentinel answers.
     */
    public function test_a_large_write_cut_off_halfway_does_not_take_in_the_next_one(): void
    {
        $connection = $this->sentinelConnection(['read_timeout' => 0.5, 'sentinel_timeout' => 0.2, 'retry_attempts' => 0]);
        $this->assertTrue($connection->ping());

        Servers::pause(...Servers::SENTINELS);
        Servers::pause(Servers::MASTER);

        try {
            $connection->set('big', str_repeat('a', self::VALUE_BYTES));
            $this->fail('Expected the write to stop halfway.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringContainsString('errno=11 Resource temporarily unavailable', $exception->getMessage());
        }

        Servers::unpause(Servers::MASTER);

        $value = str_repeat('b', self::VALUE_BYTES);

        if (self::phpredisGivesUpAfterAFailedSend()) {
            try {
                $connection->set('big', $value);
                $this->fail('Expected phpredis to refuse the write.');
            } catch (SentinelFailoverException $exception) {
                $this->assertStringContainsString('went away', $exception->getMessage());
            }

            Servers::unpause(...Servers::SENTINELS);
        }

        $this->assertTrue($connection->set('big', $value));
        // Not assertSame(), which would print both values.
        $this->assertTrue(Servers::node(Servers::MASTER)->get('big') === $value, 'the second value, whole');
    }
}
