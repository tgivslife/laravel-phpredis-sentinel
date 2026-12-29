<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use ErrorException;
use PHPUnit\Framework\Attributes\DataProvider;
use Redis;
use RedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisSentinelConnector;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * TLS to the sentinels and to the data nodes, verified against the test CA, on the TLS-only servers of the `tls`
 * profile (their certificates are generated at startup into /certs).
 *
 * The two sides are configured apart: `sentinel_scheme` and `sentinel_context` for the sentinels, Laravel's own
 * `scheme` and `context` for the data nodes. Either setting turns TLS on: phpredis uses TLS whenever SSL options are
 * given, and a scheme alone verifies against the system's CAs.
 */
final class TlsTest extends IntegrationTestCase
{
    private const string TLS_SENTINEL_HOSTS = '127.0.0.1:26490,127.0.0.1:26491,127.0.0.1:26492';

    /**
     * The same sentinels' plaintext ports.
     */
    private const string PLAINTEXT_SENTINEL_HOSTS = '127.0.0.1:26493,127.0.0.1:26494,127.0.0.1:26495';

    private const int TLS_MASTER = 6490;

    private const int TLS_REPLICA = 6491;

    /** @var list<int> */
    private const array TLS_SENTINELS = [26490, 26491, 26492];

    /**
     * More than the socket's buffers hold: measured, they took 2.6 MB of a write before it stopped.
     */
    private const int LARGE_VALUE_BYTES = 8 * 1024 * 1024;

    /**
     * Settings under which an operation goes on until the sentinels have elected the replica.
     *
     * @var array<string, float|int>
     */
    private const array OUTLASTS_A_FAILOVER = [
        'timeout' => 1.0, 'read_timeout' => 0.5, 'retry_attempts' => 100, 'retry_delay' => 250, 'retry_deadline' => 30_000,
    ];

    /**
     * The test CA, which signed the servers' certificate.
     */
    private const string CA = '/certs/ca.pem';

    /**
     * A second CA, which signed nothing the servers present.
     */
    private const string OTHER_CA = '/certs/other-ca.pem';

    protected function setUp(): void
    {
        parent::setUp();

        Servers::startTls();
    }

    public function test_with_verified_tls_to_the_sentinels_and_the_data_nodes_a_connection_works(): void
    {
        $connection = $this->tlsConnection();

        $this->assertSame(['tls://127.0.0.1', self::TLS_MASTER], [$connection->client()->getHost(), $connection->client()->getPort()]);
        $this->assertTrue($connection->set('tls', 'verified'));
        $this->assertSame('verified', $connection->get('tls'));
        $this->assertSame([], $this->logger->warnings());
    }

    /**
     * The test servers have IPv4 addresses only, so a scripted sentinel names the master by its own in IPv6 notation,
     * which works without IPv6 in the container. Written in full, as Laravel misreads only an address with something
     * before its first colon. PHP doesn't check a certificate against an IPv6 address by itself, hence the peer name.
     */
    public function test_a_tls_master_with_an_ipv6_address_is_connected_to(): void
    {
        $sentinel = new class extends RedisSentinel
        {
            public function __construct() {}

            /**
             * @return array{string, string}
             */
            public function getMasterAddrByName(string $master): array
            {
                return ['0:0:0:0:0:ffff:127.0.0.1', '6490'];
            }
        };

        $connection = (new PhpRedisSentinelConnector($this->logger, static fn (): RedisSentinel => $sentinel))->connect(
            ['context' => ['ssl' => ['peer_name' => '127.0.0.1'] + $this->verifiedAgainst(self::CA)]] + $this->verifiedSettings(),
            [],
        );

        $this->assertSame(
            ['tls://[0:0:0:0:0:ffff:127.0.0.1]', self::TLS_MASTER],
            [$connection->client()->getHost(), $connection->client()->getPort()],
        );
        $this->assertTrue($connection->set('tls', 'over IPv6'));
        $this->assertSame('over IPv6', $connection->get('tls'));
        $this->assertSame([], $this->logger->warnings());
    }

    public function test_the_sentinel_context_alone_turns_tls_on_for_the_sentinels(): void
    {
        // Not through tlsConnection(), which would put the scheme back.
        $settings = $this->verifiedSettings();
        unset($settings['sentinel_scheme']);

        $this->assertSame(self::TLS_MASTER, $this->sentinelConnection($settings)->client()->getPort());
    }

    /**
     * The two sides configured apart, TLS to the data nodes only: the sentinels' plaintext ports with no sentinel TLS
     * settings. The sentinels' TLS settings would not do on those ports.
     */
    public function test_plaintext_sentinels_and_tls_data_nodes_work_together(): void
    {
        $settings = ['sentinel_hosts' => self::PLAINTEXT_SENTINEL_HOSTS] + $this->verifiedSettings();
        unset($settings['sentinel_scheme'], $settings['sentinel_context']);

        $connection = $this->sentinelConnection($settings);
        $this->assertSame(['tls://127.0.0.1', self::TLS_MASTER], [$connection->client()->getHost(), $connection->client()->getPort()]);
        $this->assertTrue($connection->ping());

        $this->expectException(SentinelDiscoveryException::class);
        $this->tlsConnection(['sentinel_hosts' => self::PLAINTEXT_SENTINEL_HOSTS]);
    }

    public function test_a_sentinel_certificate_from_another_ca_fails_discovery_at_once_naming_every_sentinel(): void
    {
        try {
            $this->tlsConnection(['sentinel_context' => $this->verifiedAgainst(self::OTHER_CA)]);
            $this->fail('Expected discovery to fail.');
        } catch (SentinelDiscoveryException $exception) {
            $this->assertFalse($exception->anySentinelAnswered);

            foreach (self::TLS_SENTINELS as $port) {
                $this->assertStringContainsString(Servers::HOST.":{$port} (", $exception->getMessage());
            }

            // Each reads "went away", as a sentinel that is down would, so the message points at TLS.
            $this->assertStringContainsString('with sentinel TLS configured, a failed handshake reads the same way', $exception->getMessage());
        }

        $this->assertSame([], $this->logger->warnings(), 'not retried');
    }

    public function test_a_data_node_certificate_from_another_ca_fails_opening_without_a_retry(): void
    {
        $this->assertOpeningFailsOnTheDataNode(['context' => ['ssl' => $this->verifiedAgainst(self::OTHER_CA)]], 'certificate verify failed');
    }

    /**
     * The right CA, but a certificate for another name than the one asked for: the name is checked too, on each side.
     */
    public function test_a_certificate_for_another_name_is_refused_on_each_side(): void
    {
        $elsewhere = ['peer_name' => 'not-127.0.0.1'] + $this->verifiedAgainst(self::CA);

        $this->assertOpeningFailsOnTheDataNode(
            ['context' => ['ssl' => $elsewhere]],
            "Peer certificate CN=`127.0.0.1' did not match expected CN=`not-127.0.0.1'",
        );

        $this->expectException(SentinelDiscoveryException::class);
        $this->tlsConnection(['sentinel_context' => $elsewhere]);
    }

    /**
     * A TLS master that hangs accepts the connection and never answers the handshake, so opening fails before any
     * command is sent. It is retried as any other hang is, until the sentinels name the replica they elected.
     */
    public function test_a_connection_opened_while_the_master_hangs_opens_on_the_new_master(): void
    {
        Servers::pause(self::TLS_MASTER);

        try {
            $connection = $this->tlsConnection([
                'timeout' => 1.0, 'retry_attempts' => 100, 'retry_delay' => 250, 'retry_deadline' => 15_000,
            ]);

            $this->assertSame(self::TLS_REPLICA, $connection->client()->getPort());
            $this->assertTrue($connection->set('after', 'the failover'));
        } finally {
            Servers::resetTls();
        }

        $this->assertNotSame([], $this->logger->warnings());
        $this->assertStringContainsString('SSL: Handshake timed out', $this->logger->warnings()[0]);
    }

    /**
     * @return iterable<string, array{Closure(PhpRedisSentinelConnection, string): mixed, mixed, string}>
     */
    public static function largeWrites(): iterable
    {
        // the write, its reply, what the warning says
        yield 'a command' => [
            static fn (PhpRedisSentinelConnection $c, string $value): mixed => $c->set('big', $value),
            true,
            'set did not run',
        ];
        yield 'a pipeline' => [
            static fn (PhpRedisSentinelConnection $c, string $value): mixed => $c->pipeline(static fn (Redis $p) => $p->set('big', $value)),
            [true],
            'pipeline may have run',
        ];
    }

    /**
     * The master stops reading, and the send stops halfway once the read timeout passes. Without TLS PHP reports that;
     * with it, phpredis answers false and nothing is raised. Of a pipeline, the master may have got the first commands,
     * so only `command_retries` lets it be sent again.
     *
     * @param  Closure(PhpRedisSentinelConnection, string): mixed  $write
     */
    #[DataProvider('largeWrites')]
    public function test_a_large_write_to_a_master_that_hangs_lands_on_the_new_master(Closure $write, mixed $reply, string $outcome): void
    {
        $connection = $this->tlsConnection(['command_retries' => 1] + self::OUTLASTS_A_FAILOVER);
        $this->assertTrue($connection->ping());

        Servers::pause(self::TLS_MASTER);

        try {
            $this->assertSame($reply, $write($connection, str_repeat('x', self::LARGE_VALUE_BYTES)));
            $this->assertSame(self::TLS_REPLICA, $connection->client()->getPort());
            $this->assertSame(self::LARGE_VALUE_BYTES, $connection->strlen('big'));
        } finally {
            Servers::resetTls();
        }

        $this->assertStringContainsString('connection lost, the server stopped reading', $this->logger->warnings()[0]);
        $this->assertStringContainsString(", {$outcome}, ", $this->logger->warnings()[0]);
    }

    /**
     * The callback's commands go to phpredis directly, so the connection does not see the false. The sign is the EXEC,
     * which OpenSSL refuses to send, or phpredis itself from 6.4 on.
     */
    public function test_a_transaction_whose_master_hangs_during_a_large_write_is_replayed_on_the_new_master(): void
    {
        $connection = $this->tlsConnection(self::OUTLASTS_A_FAILOVER);
        $queued = [];

        try {
            $replies = $connection->transaction(static function (Redis $transaction) use (&$queued): void {
                if ($queued === []) {
                    Servers::pause(self::TLS_MASTER);
                }

                $queued[] = $transaction->set('big', str_repeat('x', self::LARGE_VALUE_BYTES)) !== false;
            });

            $this->assertSame([false, true], $queued);
            $this->assertSame([true], $replies);
            $this->assertSame(self::TLS_REPLICA, $connection->client()->getPort());
            $this->assertSame(self::LARGE_VALUE_BYTES, $connection->strlen('big'));
        } finally {
            Servers::resetTls();
        }

        $this->assertStringContainsString(self::phpredisGivesUpAfterAFailedSend() ? 'went away' : 'bad length', $this->logger->warnings()[0]);
        $this->assertStringContainsString(', transaction did not run, ', $this->logger->warnings()[0]);
    }

    /**
     * With no sentinel answering, the connection goes on with the client it has. The master holds half a SET from it,
     * and would take the next one for the rest of the value. phpredis 6.4 refuses that one, until a sentinel answers.
     */
    public function test_a_large_write_cut_off_halfway_does_not_take_in_the_next_one(): void
    {
        $connection = $this->tlsConnection(['read_timeout' => 0.5, 'sentinel_timeout' => 0.2, 'retry_attempts' => 0]);
        $this->assertTrue($connection->ping());

        Servers::pause(self::TLS_MASTER, ...self::TLS_SENTINELS);

        try {
            $failure = null;

            try {
                $connection->set('big', str_repeat('a', self::LARGE_VALUE_BYTES));
            } catch (SentinelFailoverException $exception) {
                $failure = $exception;
            }

            Servers::unpause(self::TLS_MASTER);

            $value = str_repeat('b', self::LARGE_VALUE_BYTES);

            if (self::phpredisGivesUpAfterAFailedSend()) {
                try {
                    $connection->set('big', $value);
                    $this->fail('Expected phpredis to refuse the write.');
                } catch (SentinelFailoverException $exception) {
                    $this->assertStringContainsString('went away', $exception->getMessage());
                }

                Servers::unpause(...self::TLS_SENTINELS);
            }

            $this->assertTrue($connection->set('big', $value));
            // Not assertSame(), which would print both values.
            $this->assertTrue($connection->get('big') === $value, 'the second value, whole');
            $this->assertStringContainsString('connection lost', (string) $failure?->getMessage());
        } finally {
            Servers::resetTls();
        }
    }

    /**
     * Opening fails on the data node's certificate, as an ErrorException from Laravel's error handler, not retried.
     *
     * @param  array<string, mixed>  $settings
     */
    private function assertOpeningFailsOnTheDataNode(array $settings, string $error): void
    {
        try {
            $this->tlsConnection($settings);
            $this->fail('Expected opening to fail.');
        } catch (ErrorException $exception) {
            $this->assertStringContainsString($error, $exception->getMessage());
        }

        $this->assertSame([], $this->logger->warnings(), 'a configuration error is not retried');
    }

    /**
     * A Sentinel connection to the TLS servers: verified TLS on both sides, but for what the given settings replace.
     *
     * @param  array<string, mixed>  $settings
     */
    private function tlsConnection(array $settings = []): PhpRedisSentinelConnection
    {
        return $this->sentinelConnection($settings + $this->verifiedSettings());
    }

    /**
     * @return array<string, mixed>
     */
    private function verifiedSettings(): array
    {
        return [
            'sentinel_hosts' => self::TLS_SENTINEL_HOSTS,
            'sentinel_scheme' => 'tls',
            'sentinel_context' => $this->verifiedAgainst(self::CA),
            'scheme' => 'tls',
            'context' => ['ssl' => $this->verifiedAgainst(self::CA)],
        ];
    }

    /**
     * SSL options that verify the peer's certificate, and that it is for the host connected to, against the given CA.
     *
     * @return array<string, mixed>
     */
    private function verifiedAgainst(string $ca): array
    {
        return ['cafile' => $ca, 'verify_peer' => true, 'verify_peer_name' => true];
    }
}
