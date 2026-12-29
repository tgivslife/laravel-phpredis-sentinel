<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Unit\Connectors;

use Closure;
use Illuminate\Redis\Connections\PhpRedisConnection;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Redis;
use RedisException;
use RedisSentinel;
use ReflectionProperty;
use RuntimeException;
use stdClass;
use Stringable;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Connectors\PhpRedisSentinelConnector;
use Tgi\LaravelPhpRedisSentinel\Discovery\MasterResolver;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelConfigurationException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelFailoverException;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\FakeClock;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\RecordingLogger;

/**
 * Discovery and connection opening against scripted sentinels and data nodes, driven through connect().
 */
final class PhpRedisSentinelConnectorTest extends TestCase
{
    private FakeClock $clock;

    private RecordingLogger $logger;

    /** @var int How many sentinel probes were started. */
    private int $discoveries = 0;

    /** @var list<float|null> The sentinel_timeout each probe was given. */
    private array $sentinelTimeouts = [];

    /** @var list<string> The host:port each data-node client was asked for. */
    private array $clientHosts = [];

    /** @var list<array<array-key, mixed>> The full configuration each data-node client was built from. */
    private array $clientConfigs = [];

    /** @var list<object> Every data-node client handed out. */
    private array $clients = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->clock = new FakeClock;
        $this->logger = new RecordingLogger;
    }

    /**
     * A connector whose sentinels and data nodes are scripted.
     *
     * @param  array<string, Closure(string): mixed>  $sentinels  host:port => its getMasterAddrByName() answer.
     * @param  list<string>  $deadMasters  Hosts whose client fails to connect, after $deadConnectMs on the clock.
     * @param  list<string>  $replicaHosts  Hosts that report role:slave.
     * @param  list<string>  $noInfoHosts  Hosts whose INFO returns false instead of an array.
     * @param  list<string>  $infoErrorHosts  Hosts whose INFO throws.
     * @param  array<string, int>  $buildMs  host => how far building its client moves the clock.
     * @param  array<string, int>  $commandMs  auth, select, client or info => how far each call moves the clock.
     * @param  list<string>  $wrongPasswordHosts  Hosts that refuse the password.
     * @param  int  $databases  How many databases every data node has.
     * @param  LoggerInterface|null  $logger  The application's logger; null for one that keeps every record.
     * @param  array<string, string>  $connectErrors  host => what phpredis says when it cannot connect to it.
     */
    private function connector(
        array $sentinels,
        array $deadMasters = [],
        array $replicaHosts = [],
        int $deadConnectMs = 0,
        array $noInfoHosts = [],
        array $infoErrorHosts = [],
        array $buildMs = [],
        array $commandMs = [],
        array $wrongPasswordHosts = [],
        int $databases = 16,
        ?LoggerInterface $logger = null,
        array $connectErrors = [],
    ): PhpRedisSentinelConnector {
        $sentinelClient = function (string $host, int $port, array $config) use ($sentinels): RedisSentinel {
            $this->discoveries++;
            $this->sentinelTimeouts[] = isset($config['sentinel_timeout']) && is_float($config['sentinel_timeout'])
                ? $config['sentinel_timeout'] : null;

            $script = $sentinels["{$host}:{$port}"] ?? static fn (): never => throw new RedisException('Connection refused');

            return new class($script) extends RedisSentinel
            {
                public function __construct(private readonly Closure $script) {}

                public function getMasterAddrByName(string $master): mixed
                {
                    return ($this->script)($master);
                }
            };
        };

        $dataClient = function (array $config) use (
            $deadMasters, $replicaHosts, $deadConnectMs, $noInfoHosts, $infoErrorHosts, $buildMs, $commandMs, $wrongPasswordHosts, $databases,
            $connectErrors,
        ): Redis {
            $this->clientHosts[] = "{$config['host']}:{$config['port']}";
            $this->clientConfigs[] = $config;
            $this->clock->advance($buildMs[$config['host']] ?? 0);

            if (in_array($config['host'], $deadMasters, true)) {
                $this->clock->advance($deadConnectMs);

                throw new RedisException("read error on connection to {$config['host']}:{$config['port']}");
            }

            if (isset($connectErrors[$config['host']])) {
                throw new RedisException($connectErrors[$config['host']]);
            }

            if (in_array($config['host'], $wrongPasswordHosts, true)) {
                throw new RedisException('WRONGPASS invalid username-password pair or user is disabled.');
            }

            $role = match (true) {
                in_array($config['host'], $replicaHosts, true) => 'slave',
                in_array($config['host'], $noInfoHosts, true) => null,
                in_array($config['host'], $infoErrorHosts, true) => 'error',
                default => 'master',
            };

            return $this->clients[] = new class($role, $this->clock, $commandMs, $databases) extends Redis
            {
                /** @var list<float> Every value OPT_READ_TIMEOUT was set to, in order. */
                public array $readTimeouts = [];

                public int $infoCalls = 0;

                /** @var list<list<mixed>> Every setup command and INFO sent, in order, with its arguments. */
                public array $calls = [];

                /**
                 * @param  array<string, int>  $commandMs
                 */
                public function __construct(
                    private readonly ?string $role,
                    private readonly FakeClock $clock,
                    private readonly array $commandMs,
                    private readonly int $databases,
                ) {}

                public function auth(mixed $credentials): Redis|bool
                {
                    $this->sent('auth', $credentials);

                    return true;
                }

                public function select(int $db): Redis|bool
                {
                    $this->sent('select', $db);

                    return $db < $this->databases;
                }

                public function getLastError(): ?string
                {
                    return 'ERR DB index is out of range';
                }

                public function client(string $opt, mixed ...$args): mixed
                {
                    $this->sent('client', $opt, ...$args);

                    return true;
                }

                /**
                 * @return array<string, string>|false
                 */
                public function info(string ...$sections): array|false
                {
                    $this->infoCalls++;
                    $this->sent('info', ...$sections);

                    if ($this->role === 'error') {
                        throw new RedisException('ERR the INFO reply could not be read');
                    }

                    return $this->role === null ? false : ['role' => $this->role];
                }

                public function setOption(int $option, mixed $value): bool
                {
                    if ($option === Redis::OPT_READ_TIMEOUT && is_numeric($value)) {
                        $this->readTimeouts[] = (float) $value;
                    }

                    return true;
                }

                public function close(): bool
                {
                    return true;
                }

                /**
                 * Record a command, then let it take its scripted time.
                 */
                private function sent(string $command, mixed ...$arguments): void
                {
                    $this->calls[] = [$command, ...$arguments];
                    $this->clock->advance($this->commandMs[$command] ?? 0);
                }
            };
        };

        return new PhpRedisSentinelConnector($logger ?? $this->logger, $sentinelClient, $dataClient, $this->clock);
    }

    /**
     * A per-test unique service, so the process-wide master cache never carries over between tests.
     *
     * @return array<string, mixed>
     */
    private function config(string $hosts, array $extra = []): array
    {
        return ['sentinel_hosts' => $hosts, 'sentinel_service' => 'svc-'.uniqid(), 'retry_delay' => 0] + $extra;
    }

    /**
     * What the connection asks before an operation: its client in, the same or a client of the new master out.
     *
     * @return Closure(Redis): Redis
     */
    private function follow(PhpRedisSentinelConnection $connection): Closure
    {
        $follow = (new ReflectionProperty($connection, 'follow'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $follow);

        return $follow;
    }

    private function forgetRecordings(): void
    {
        $this->discoveries = 0;
        $this->sentinelTimeouts = $this->clientHosts = $this->clientConfigs = $this->clients = [];
    }

    public function test_skips_failing_sentinels_and_uses_the_first_that_answers(): void
    {
        $connector = $this->connector([
            'bad:26379' => static fn (): never => throw new RedisException('Connection refused'),
            'unaware:26379' => static fn (): bool => false,
            'good:26379' => static fn (): array => ['10.0.0.9', '6380'],
        ]);

        $connector->connect($this->config('bad:26379,unaware:26379,good:26379'), []);

        $this->assertSame(['10.0.0.9:6380'], $this->clientHosts);
    }

    public function test_names_every_sentinel_tried_when_none_answers(): void
    {
        $connector = $this->connector([
            'down-a:26379' => static fn (): never => throw new RedisException('Connection refused'),
            'down-b:26380' => static fn (): bool => false,
            // An empty host or an unusable port counts as no master known, and never reaches the client.
            'weird:26381' => static fn (): array => ['', '6380'],
            'text-port:26382' => static fn (): array => ['10.0.0.9', '6380abc'],
            'port-zero:26383' => static fn (): array => ['10.0.0.9', '0'],
            'port-over:26384' => static fn (): array => ['10.0.0.9', '65536'],
        ]);

        try {
            $connector->connect($this->config(
                'down-a:26379,down-b:26380,weird:26381,text-port:26382,port-zero:26383,port-over:26384',
                ['retry_attempts' => 0],
            ), []);
            $this->fail('Expected discovery to fail, naming every sentinel tried.');
        } catch (SentinelFailoverException $exception) {
            $discovery = $exception->getPrevious();

            $this->assertInstanceOf(SentinelDiscoveryException::class, $discovery);
            $this->assertStringContainsString('down-a:26379 (Connection refused)', $discovery->getMessage());
            $this->assertStringContainsString('down-b:26380 (no usable master known', $discovery->getMessage());
            $this->assertStringContainsString('weird:26381 (no usable master known', $discovery->getMessage());
            $this->assertStringContainsString('text-port:26382 (no usable master known', $discovery->getMessage());
            $this->assertStringContainsString('port-zero:26383 (no usable master known', $discovery->getMessage());
            $this->assertStringContainsString('port-over:26384 (no usable master known', $discovery->getMessage());
            $this->assertSame([], $this->clientHosts);
        }
    }

    public function test_rejects_an_empty_sentinel_host_list(): void
    {
        $this->expectExceptionObject(new SentinelConfigurationException('No Redis sentinel hosts configured: set sentinel_hosts.'));

        $this->connector([])->connect($this->config(''), []);
    }

    /**
     * @return array<string, array{array<string, mixed>, string}>
     */
    public static function malformedSettings(): array
    {
        return [
            'options' => [['options' => 'x'], 'options must be an array, string given.'],
            'hosts type' => [['sentinel_hosts' => 5], 'sentinel_hosts must be a string or a list, int given.'],
            'hosts entry' => [['sentinel_hosts' => [['s1']]], 'sentinel_hosts entries must be strings, array given.'],
            'service' => [['sentinel_service' => []], 'sentinel_service must be a string, array given.'],
            'empty service, as a blank env()' => [
                ['sentinel_service' => ''], 'sentinel_service must not be empty: set it to the name the sentinels know the master by.',
            ],
            'sentinel_timeout' => [['sentinel_timeout' => []], 'sentinel_timeout must be a positive number of seconds, array given.'],
            'sentinel_check_interval in seconds' => [
                ['sentinel_check_interval' => 0.5], 'sentinel_check_interval must be a whole number of milliseconds, 0 or more, 0.5 given.',
            ],
            'sentinel_subscription_timeout without a limit' => [
                ['sentinel_subscription_timeout' => -1], 'sentinel_subscription_timeout must be a positive number of seconds, -1 given.',
            ],
            'retry_delay in seconds' => [['retry_delay' => 0.5], 'retry_delay must be a whole number of milliseconds, 0 or more, 0.5 given.'],
            'database' => [['database' => []], 'database must be a whole number, 0 or more, array given.'],
            'database above what phpredis can select' => [['database' => 4_294_967_296], 'database must be at most 2147483647, 4294967296 given.'],
            'scheme' => [['scheme' => ['tls']], 'scheme must be a string, array given.'],
            'password entry' => [['password' => [['ops']]], 'password must be a string, array given.'],
            'username' => [['username' => ['ops'], 'password' => 'secret'], 'username must be a string, array given.'],
            // Read for the master cache key before any sentinel is asked, so refused before it is serialized.
            'sentinel_password' => [['sentinel_password' => new class {}], 'sentinel_password must be a string, class@anonymous given.'],
            'sentinel_username' => [['sentinel_username' => ['ops']], 'sentinel_username must be a string, array given.'],
            // Also read for the cache key: the sentinel stand-in replaces the factory, so only that read refuses it.
            'sentinel_username with a space' => [
                ['sentinel_username' => 'ops ', 'sentinel_password' => 'secret'],
                "sentinel_username must not contain whitespace, which no Redis username can, 'ops ' given.",
            ],
            // The context is serialized for the cache key too, where PHP's own error would not name the setting.
            'sentinel_context with a closure' => [
                ['sentinel_context' => ['cafile' => static fn (): string => '/certs/ca.pem']],
                "sentinel_context must hold only values that can be serialized: Serialization of 'Closure' is not allowed",
            ],
            'sentinel_context, a closure' => [
                ['sentinel_context' => static fn (): array => []], 'sentinel_context must be an array, Closure given.',
            ],
        ];
    }

    /**
     * @return array<string, array{string, array<string, mixed>, array<string, mixed>}>
     */
    public static function schemesPhpDoesNotSupport(): array
    {
        return [
            'as in a Redis URL' => ['rediss', ['scheme' => 'rediss'], []],
            'another case: transports are case-sensitive' => ['TLS', ['scheme' => 'TLS'], []],
            "in the connection's options" => ['tsl', ['options' => ['scheme' => 'tsl']], []],
            'in the global options' => ['tsl', [], ['scheme' => 'tsl']],
        ];
    }

    /**
     * PHP's error has the word "socket" in it, so the retry loop would take it for a lost connection.
     *
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('schemesPhpDoesNotSupport')]
    public function test_a_scheme_php_does_not_support_is_refused_before_anything_is_contacted(string $scheme, array $settings, array $options): void
    {
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', $settings), $options);

            $this->fail('Expected the scheme to be refused.');
        } catch (SentinelConfigurationException $exception) {
            // The list that follows is the platform's own.
            $this->assertStringStartsWith("scheme [{$scheme}] is not a transport PHP supports; it supports tcp, ", $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * A blank line in an env file makes it empty. Laravel would put it before the host, which gives `://10.0.0.9`.
     */
    public function test_an_empty_scheme_counts_as_not_set(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['fd00::1', '6380']]);

        $connector->connect($this->config('s1:26379', ['scheme' => '']), []);
        $connector->connect($this->config('s1:26379'), ['scheme' => '']);

        foreach ($this->clientConfigs as $client) {
            $this->assertArrayNotHasKey('scheme', $client);
            $this->assertSame('fd00::1', $client['host'], 'and an IPv6 address gets no brackets');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, string}>
     */
    public static function schemesInSeveralPlaces(): array
    {
        $own = static fn (mixed $scheme): array => ['scheme' => 'tls', 'options' => ['scheme' => $scheme]];

        return [
            'empty in the global options' => [['scheme' => 'tls'], ['scheme' => ''], 'tls'],
            'null in the global options, as an unset env() gives' => [['scheme' => 'tls'], ['scheme' => null], 'tls'],
            'false in the global options' => [['scheme' => 'tls'], ['scheme' => false], 'tls'],
            "empty in the connection's options" => [$own(''), [], 'tls'],
            "null in the connection's options" => [$own(null), [], 'tls'],
            "false in the connection's options" => [$own(false), [], 'tls'],
            'empty in both' => [$own(''), ['scheme' => ''], 'tls'],
            "tls in the global options, empty in the connection's" => [['options' => ['scheme' => '']], ['scheme' => 'tls'], 'tls'],
            'another scheme still replaces it' => [['scheme' => 'tls'], ['scheme' => 'tcp'], 'tcp'],
        ];
    }

    /**
     * The options are merged over the connection: an empty scheme there would turn its TLS off without a word, and the
     * password would go out unencrypted.
     *
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('schemesInSeveralPlaces')]
    public function test_an_empty_scheme_in_the_options_does_not_turn_tls_off(array $settings, array $options, string $scheme): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), $options);

        $this->assertSame($scheme, $this->clientConfigs[0]['scheme'] ?? null);
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, int}>
     */
    public static function databasesInSeveralPlaces(): array
    {
        return [
            'null in the global options, as an unset env() gives' => [['database' => 2], ['database' => null], 2],
            "null in the connection's options" => [['database' => 2, 'options' => ['database' => null]], [], 2],
            'null in both' => [['database' => 2, 'options' => ['database' => null]], ['database' => null], 2],
            "one in the global options, null in the connection's" => [['options' => ['database' => null]], ['database' => 2], 2],
            'another database still replaces it' => [['database' => 2], ['database' => 3], 3],
            'so does 0' => [['database' => 2], ['database' => 0], 0],
        ];
    }

    /**
     * The options are merged over the connection: a null there would leave it on database 0 without a word.
     *
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('databasesInSeveralPlaces')]
    public function test_a_null_database_in_the_options_keeps_the_connections_own(array $settings, array $options, int $database): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), $options);

        $this->assertSame([['select', $database]], $this->clients[0]->calls);
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('addressesInOptions')]
    public function test_a_host_or_port_in_options_is_refused_before_anything_is_contacted(array $settings, array $options, string $message): void
    {
        // The options are merged over the discovered address, so the client would open against another server.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', $settings), $options);

            $this->fail('Expected the address in the options to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, string}>
     */
    public static function addressesInOptions(): array
    {
        return [
            "port in the connection's options" => [['options' => ['port' => 6482]], [], "port must not be set in the connection's options: it would replace the master the sentinels name."],
            "host in the connection's options" => [['options' => ['host' => '10.0.0.7']], [], "host must not be set in the connection's options: it would replace the master the sentinels name."],
            'port in the global options' => [[], ['port' => 6482], 'port must not be set in the global Redis options: it would replace the master the sentinels name.'],
            'host in the global options' => [[], ['host' => '10.0.0.7'], 'host must not be set in the global Redis options: it would replace the master the sentinels name.'],
            'a null host still replaces it' => [['options' => ['host' => null]], [], "host must not be set in the connection's options: it would replace the master the sentinels name."],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('sentinelKeysInOptions')]
    public function test_a_sentinel_key_in_options_is_refused_before_anything_is_contacted(array $settings, array $options, string $message): void
    {
        // The Sentinel settings are read from the connection itself: one in the options would be ignored.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', $settings), $options);

            $this->fail('Expected the Sentinel setting in the options to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, string}>
     */
    public static function sentinelKeysInOptions(): array
    {
        return [
            "in the connection's options" => [
                ['options' => ['sentinel_password' => 'secret']],
                [],
                "sentinel_password must not be set in the connection's options: the package reads Sentinel settings only on the Sentinel connection itself.",
            ],
            'a default in the global options' => [
                [],
                ['sentinel_timeout' => 0.5],
                'sentinel_timeout must not be set in the global Redis options: the package reads Sentinel settings only on the Sentinel connection itself.',
            ],
            'in another case' => [
                ['options' => ['Sentinel_Timeout' => 0.5]],
                [],
                "Sentinel_Timeout must not be set in the connection's options: the package reads Sentinel settings only on the Sentinel connection itself.",
            ],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('retryKeysInOptions')]
    public function test_a_retry_key_in_options_is_refused_before_anything_is_contacted(array $settings, array $options, string $message): void
    {
        // Read from the connection itself too: retry_attempts => 0 in the options would go on retrying.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', $settings), $options);

            $this->fail('Expected the retry setting in the options to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, string}>
     */
    public static function retryKeysInOptions(): array
    {
        return [
            "in the connection's options" => [
                ['options' => ['retry_attempts' => 0]],
                [],
                "retry_attempts must not be set in the connection's options: the package reads the retry settings only on the Sentinel connection itself.",
            ],
            'a default in the global options' => [
                [],
                ['retry_deadline' => 10000],
                'retry_deadline must not be set in the global Redis options: the package reads the retry settings only on the Sentinel connection itself.',
            ],
            'misspelled' => [
                ['options' => ['retry_atempts' => 0]],
                [],
                "retry_atempts must not be set in the connection's options: the package reads the retry settings only on the Sentinel connection itself.",
            ],
            'retry_interval in a case Laravel does not read' => [
                ['options' => ['Retry_Interval' => 100]],
                [],
                "Retry_Interval must not be set in the connection's options: the package reads the retry settings only on the Sentinel connection itself.",
            ],
        ];
    }

    #[DataProvider('sentinelKeysNeverRead')]
    public function test_a_sentinel_key_that_is_not_a_setting_is_refused_before_anything_is_contacted(string $key): void
    {
        // A misspelled sentinel_password would leave every probe anonymous, which only shows once an ACL is enforced.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', [$key => 'secret']), []);

            $this->fail('Expected the key to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame(
                "{$key} is not a Sentinel setting; the settings are sentinel_hosts, sentinel_service, sentinel_username,"
                .' sentinel_password, sentinel_timeout, sentinel_check_interval, sentinel_subscription_timeout, sentinel_scheme'
                .' and sentinel_context.',
                $exception->getMessage(),
            );
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{string}>
     */
    public static function sentinelKeysNeverRead(): array
    {
        return [
            'misspelled' => ['sentinel_pasword'],
            // Read with the exact case, so this one would be ignored just the same.
            'in another case' => ['Sentinel_Password'],
            'not a setting at all' => ['sentinel_retries'],
        ];
    }

    #[DataProvider('retryKeysNeverRead')]
    public function test_a_retry_key_that_is_not_a_setting_is_refused_before_anything_is_contacted(string $key): void
    {
        // A misspelled retry_attempts => 0 would go on retrying 3 times.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', [$key => 0]), []);

            $this->fail('Expected the key to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame(
                "{$key} is not a retry setting; the settings are retry_attempts, retry_delay, retry_deadline and retry_interval.",
                $exception->getMessage(),
            );
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{string}>
     */
    public static function retryKeysNeverRead(): array
    {
        return [
            'misspelled' => ['retry_atempts'],
            'in another case' => ['Retry_Attempts'],
            'a queue connection\'s setting' => ['retry_after'],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('retryIntervals')]
    public function test_laravels_retry_interval_reaches_the_client_from_wherever_laravel_reads_it(array $settings, array $options): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), $options);

        $this->assertSame(100, $this->clientConfigs[0]['retry_interval'] ?? null);
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function retryIntervals(): array
    {
        return [
            'on the connection' => [['retry_interval' => 100], []],
            "in the connection's options" => [['options' => ['retry_interval' => 100]], []],
            'in the global options' => [[], ['retry_interval' => 100]],
        ];
    }

    public function test_a_host_and_port_on_the_connection_itself_are_replaced_by_the_discovered_master(): void
    {
        // Laravel's stock connection block carries both; only the options are merged over the discovered address.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', ['host' => '127.0.0.1', 'port' => '6379']), ['cluster' => 'redis', 'prefix' => 'app:']);

        $this->assertSame(['10.0.0.9:6380'], $this->clientHosts);
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('commandRetries')]
    public function test_a_command_retries_that_is_a_count_is_accepted(array $settings, array $options): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), $options);

        $this->assertSame(['10.0.0.9:6380'], $this->clientHosts);
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function commandRetries(): array
    {
        return [
            'null' => [['command_retries' => null], []],
            'zero' => [['command_retries' => 0], []],
            'zero as env() returns it' => [['command_retries' => '0'], []],
            'a count' => [['command_retries' => 3], []],
            'a count as env() returns it' => [['command_retries' => '3'], []],
            'a body shared with standalone connections' => [
                ['host' => '127.0.0.1', 'port' => '6379', 'database' => '0', 'max_retries' => '1', 'command_retries' => '1'],
                [],
            ],
            // Only a Cluster connection reads it from the options.
            "any value in the connection's options" => [['options' => ['command_retries' => -1]], []],
            'any value in the global options' => [[], ['command_retries' => -1]],
        ];
    }

    #[DataProvider('commandRetriesThatAreNoCount')]
    public function test_a_command_retries_that_is_no_count_is_refused_before_anything_is_contacted(mixed $retries, string $given): void
    {
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', ['command_retries' => $retries]), []);

            $this->fail('Expected command_retries to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame("command_retries must be a whole number, 0 or more, {$given} given.", $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{mixed, string}>
     */
    public static function commandRetriesThatAreNoCount(): array
    {
        return [
            'negative' => [-1, '-1'],
            'a fraction' => [0.5, '0.5'],
            'not a number' => ['abc', "'abc'"],
            // Laravel's (int) cast reads these two as 0; refused like a blank retry_delay or timeout.
            'empty, as a blank env()' => ['', "''"],
            'false' => [false, 'false'],
            'boolean' => [true, 'true'],
            'not a scalar' => [[3], 'array'],
        ];
    }

    public function test_a_sentinel_timeout_is_refused_at_connect_even_when_the_master_is_cached(): void
    {
        // It is not part of the cache key, and a cache hit asks no sentinel: checked only in a probe, this connection
        // would open, and its error would first appear at a failover, as a failed rediscovery.
        $config = $this->config('s1:26379');
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);

        $connector->connect($config, []);

        try {
            $connector->connect(['sentinel_timeout' => 0] + $config, []);

            $this->fail('Expected the sentinel timeout to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame('sentinel_timeout must be a positive number of seconds, 0 given.', $exception->getMessage());
            $this->assertSame(1, $this->discoveries, 'no sentinel is asked');
            $this->assertSame(['10.0.0.9:6380'], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @param  array<string, mixed>  $override
     */
    #[DataProvider('malformedSettings')]
    public function test_a_malformed_setting_is_refused_before_anything_is_contacted(array $override, string $message): void
    {
        try {
            // array_replace, not +: the override must win over the helper's sentinel_hosts and sentinel_service.
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect(array_replace($this->config('s1:26379'), $override), []);

            $this->fail('Expected the setting to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, string}>
     */
    public static function waitsTooLongToMeasure(): array
    {
        return [
            'retry_deadline, for no limit' => [
                ['retry_deadline' => PHP_INT_MAX], 'retry_deadline must be at most 2147483647 milliseconds, 9223372036854775807 given; 0 removes the limit.',
            ],
            'sentinel_check_interval, for never' => [
                ['sentinel_check_interval' => PHP_INT_MAX],
                'sentinel_check_interval must be at most 2147483647 milliseconds, 9223372036854775807 given; 0 turns the check off.',
            ],
            'retry_delay' => [['retry_delay' => '2147483648'], "retry_delay must be at most 2147483647 milliseconds, '2147483648' given."],
            'sentinel_timeout' => [['sentinel_timeout' => 10 ** 13], 'sentinel_timeout must be at most 2147483647 seconds, 10000000000000 given.'],
            'sentinel_subscription_timeout' => [
                ['sentinel_subscription_timeout' => 1e10], 'sentinel_subscription_timeout must be at most 2147483647 seconds, 10000000000.0 given.',
            ],
            'timeout' => [['timeout' => 2_147_483_648], 'timeout must be at most 2147483647 seconds, 2147483648 given.'],
            'read_timeout' => [['read_timeout' => 2_147_483_648], 'read_timeout must be at most 2147483647 seconds, 2147483648 given.'],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     */
    #[DataProvider('waitsTooLongToMeasure')]
    public function test_a_time_setting_too_long_to_measure_is_refused_before_anything_is_contacted(array $settings, string $message): void
    {
        try {
            // array_replace, not +: the setting must win over the helper's retry_delay.
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect(array_replace($this->config('s1:26379'), $settings), []);

            $this->fail('Expected the setting to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    public function test_caches_the_master_per_process(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);
        $config = $this->config('s1:26379');

        $connector->connect($config, []);
        $connector->connect($config, []);

        $this->assertSame(1, $this->discoveries, 'the second connection must use the cached master');
        $this->assertSame(['10.0.0.9:6380', '10.0.0.9:6380'], $this->clientHosts);
    }

    public function test_rewrites_host_and_port_and_strips_discovery_keys(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);

        $connector->connect($this->config('s1:26379', [
            'url' => 'redis://stale-host:9999',
            'host' => 'placeholder',
            'port' => '6379',
            'password' => 'secret',
            'database' => '2',
            'backoff_cap' => 1000,
            'sentinel_username' => 'ops',
            'sentinel_password' => 'sentinel-secret',
            'sentinel_timeout' => 0.25,
            'retry_attempts' => 5,
            'retry_deadline' => 4000,
        ]), []);

        $client = $this->clientConfigs[0];

        $this->assertSame('10.0.0.9', $client['host']);
        $this->assertSame(6380, $client['port']);

        // Every discovery key: adding one to the connector's list without adding it here leaves a leak unnoticed.
        foreach ([
            'url', 'sentinel_hosts', 'sentinel_service', 'sentinel_username', 'sentinel_password', 'sentinel_timeout',
            'retry_attempts', 'retry_delay', 'retry_deadline',
        ] as $stripped) {
            $this->assertArrayNotHasKey($stripped, $client, "[{$stripped}] must not reach the data-node client");
        }

        // The data-node credentials and database are not discovery keys: the connector sends them itself.
        $this->assertArrayNotHasKey('password', $client);
        $this->assertArrayNotHasKey('database', $client);
        $this->assertSame([['auth', 'secret'], ['select', 2]], $this->clients[0]->calls);
        $this->assertSame(1000, $client['backoff_cap']);
    }

    /**
     * With a scheme set, Laravel looks for one in the host too, and would take the `fd00` for it.
     */
    public function test_an_ipv6_master_gets_brackets_when_a_scheme_is_set(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['fd00::1', '6380']]);
        $config = $this->config('s1:26379');

        $connection = $connector->connect(['scheme' => 'tls'] + $config, []);
        $connector->connect($config, ['scheme' => 'tls']);
        $connector->connect($config, []);

        $this->assertSame(['[fd00::1]:6380', '[fd00::1]:6380', 'fd00::1:6380'], $this->clientHosts);
        $this->assertSame(1, $this->discoveries, 'all three use the cached address, which has no brackets');

        $this->clock->advance(1000);
        $client = $connection->client();

        $this->assertSame($client, $this->follow($connection)($client), 'the sentinels still name the node it is on');
        $this->assertSame(2, $this->discoveries);
        $this->assertCount(3, $this->clientHosts, 'so no other client is opened');
    }

    /**
     * Laravel's createClient() still connects the client and applies every local option, but gets no password,
     * database or name: the connector sends AUTH, SELECT and CLIENT SETNAME itself, after the options.
     */
    public function test_setup_commands_leave_createclient_and_run_in_laravels_order(): void
    {
        $config = $this->config('s1:26379', [
            'password' => 'secret', 'database' => '2', 'name' => 'worker', 'username' => 'ops', 'prefix' => 'app:',
        ]);

        // A connection before the failover caches 10.0.0.7, which then dies: the next connect rediscovers.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']], deadMasters: ['10.0.0.7'])
            ->connect($config, ['serializer' => 1]);

        foreach ($this->clientConfigs as $built) {
            foreach (['password', 'database', 'name'] as $sent) {
                $this->assertArrayNotHasKey($sent, $built, "[{$sent}] is sent by the connector, not createClient()");
            }

            $this->assertSame('ops', $built['username']);
            $this->assertSame('app:', $built['prefix']);
            $this->assertSame(1, $built['serializer']);
        }

        $this->assertSame(
            [['auth', ['ops', 'secret']], ['select', 2], ['client', 'SETNAME', 'worker'], ['info', 'replication']],
            $this->clients[0]->calls,
            'AUTH, SELECT and SETNAME in that order, then the role check of a rediscovery',
        );
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function maxRetriesSettings(): array
    {
        return [
            // the connection's own settings, the global options
            'unset' => [[], []],
            "Laravel's stock 3, on the connection" => [['max_retries' => 3], []],
            'in the connection options' => [['options' => ['max_retries' => 1]], []],
            'in the global options' => [[], ['max_retries' => 10]],
        ];
    }

    /**
     * phpredis reconnects a socket closed while idle to the same address by itself, up to `max_retries` times: after
     * a graceful failover, the demoted master. With none, the close fails the next command, which the policy moves.
     * Laravel's stock config sets 3, which cannot be told from a deliberate 3, so any value is overridden.
     * createClient() applies `max_retries` right after connecting, so it is in force before AUTH.
     *
     * @param  array<string, mixed>  $extra
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('maxRetriesSettings')]
    public function test_the_data_node_client_gets_no_reconnects_of_its_own(array $extra, array $options): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $extra), $options);

        $this->assertSame(0, $this->clientConfigs[0]['max_retries']);
    }

    /**
     * @return array<string, array{array<string, mixed>, list<list<mixed>>}>
     */
    public static function setupCommands(): array
    {
        return [
            'empty password' => [['password' => ''], []],
            'password "0"' => [['password' => '0'], []],
            'password alone' => [['password' => 'secret'], [['auth', 'secret']]],
            'username and password' => [['username' => 'ops', 'password' => 'secret'], [['auth', ['ops', 'secret']]]],
            'empty username' => [['username' => '', 'password' => 'secret'], [['auth', 'secret']]],
            // phpredis turns a scalar into a string itself, so '1234' sends the bytes Laravel's 1234 sends.
            'int password with a username' => [['username' => 'ops', 'password' => 1234], [['auth', '1234']]],
            'array password' => [['password' => ['ops', 'secret']], [['auth', ['ops', 'secret']]]],
            'database 0' => [['database' => 0], [['select', 0]]],
            'database as a string' => [['database' => '3'], [['select', 3]]],
            'database as a whole float' => [['database' => 3.0], [['select', 3]]],
            'no database' => [[], []],
            'empty name' => [['name' => ''], []],
            'name' => [['name' => 'worker'], [['client', 'SETNAME', 'worker']]],
        ];
    }

    /**
     * Laravel's rules, from PhpRedisConnector::createClient().
     *
     * @param  array<string, mixed>  $settings
     * @param  list<list<mixed>>  $calls
     */
    #[DataProvider('setupCommands')]
    public function test_setup_commands_follow_laravels_rules(array $settings, array $calls): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), []);

        $this->assertSame($calls, $this->clients[0]->calls);
    }

    /**
     * @return array<string, array{array<string, mixed>, int|null, list<list<mixed>>}>
     */
    public static function selectedDatabases(): array
    {
        return [
            // the settings, the database the old client was on, the new client's calls
            'none known' => [['database' => 2], null, [['select', 2]]],
            'the configured one' => [['database' => 2], 2, [['select', 2]]],
            'another' => [['database' => 2], 3, [['select', 3]]],
            'back on 0' => [['database' => 2], 0, [['select', 0]]],
            'none configured' => [[], 3, [['select', 3]]],
            'none configured, and none selected' => [[], 0, []],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  list<list<mixed>>  $calls
     */
    #[DataProvider('selectedDatabases')]
    public function test_a_client_that_replaces_another_goes_on_in_its_database(array $settings, ?int $selected, array $calls): void
    {
        $connection = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), []);
        $rediscover = (new ReflectionProperty($connection, 'rediscover'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rediscover);

        $rediscover(true, null, null, $selected);

        $this->assertSame([...$calls, ['info', 'replication']], $this->clients[1]->calls);
    }

    /**
     * Retried, as the next master may have it.
     */
    public function test_a_node_that_refuses_the_database_the_connection_was_on_is_not_used(): void
    {
        $connection = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']], databases: 2)
            ->connect($this->config('s1:26379', ['database' => 1]), []);
        $rediscover = (new ReflectionProperty($connection, 'rediscover'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rediscover);

        $this->expectException(SentinelDiscoveryException::class);
        $this->expectExceptionMessage(
            'The node [10.0.0.9:6380] refused database 3, which the connection was on: ERR DB index is out of range'
        );

        $rediscover(true, null, null, 3);
    }

    /**
     * Laravel goes on, and what is meant for the cache is written to database 0, or flushed there with the queue.
     */
    public function test_a_configured_database_that_the_node_refuses_is_raised_and_not_retried(): void
    {
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', ['database' => 16]), []);

            $this->fail('Expected the database to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame('The node [10.0.0.9:6380] refused database 16: ERR DB index is out of range', $exception->getMessage());
            $this->assertCount(1, $this->clients, 'a retry would be refused too');
        }
    }

    #[DataProvider('databasesThatAreNoWholeNumber')]
    public function test_a_database_that_is_no_whole_number_is_refused_before_anything_is_contacted(mixed $database, string $given): void
    {
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', ['database' => $database]), []);

            $this->fail('Expected the database to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame("database must be a whole number, 0 or more, {$given} given.", $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * What Laravel's (int) cast makes a number of.
     *
     * @return array<string, array{mixed, string}>
     */
    public static function databasesThatAreNoWholeNumber(): array
    {
        return [
            'not a number, 0 for Laravel' => ['abc', "'abc'"],
            'empty, as a blank env(), 0 for Laravel' => ['', "''"],
            'false, 0 for Laravel' => [false, 'false'],
            'a number with text after it, 2 for Laravel' => ['2abc', "'2abc'"],
            'a fraction, 1 for Laravel' => [1.5, '1.5'],
            'negative' => [-1, '-1'],
        ];
    }

    public function test_connection_options_override_the_global_ones_and_prefix_joins_them(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);

        // No deadline, so the recorded read_timeout is the merged value, not one cut by the clamp.
        $connector->connect(
            $this->config('s1:26379', [
                'prefix' => 'app:', 'retry_deadline' => 0, 'options' => ['serializer' => 1, 'read_timeout' => 3.0],
            ]),
            ['read_timeout' => 1.5, 'serializer' => 2, 'scan' => 1, 'prefix' => 'global:'],
        );

        $client = $this->clientConfigs[0];

        $this->assertSame(1, $client['serializer']);
        $this->assertSame(3.0, $client['read_timeout'], 'the connection options override the global ones');
        $this->assertSame(1, $client['scan'], 'a global option nothing overrides still reaches the client');
        $this->assertSame('app:', $client['prefix'], "the connection's prefix beats Laravel's default global one");
        $this->assertArrayNotHasKey('options', $client, 'the options are merged in, not passed nested');
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, bool}>
     */
    public static function nameSettings(): array
    {
        return [
            // the connection's own settings, the global options, whether its clients are named
            'unset' => [[], [], false],
            'empty' => [['name' => ''], [], false],
            'on the connection' => [['name' => 'worker'], [], true],
            'in the connection options' => [['options' => ['name' => 'worker']], [], true],
            'in the global options' => [[], ['name' => 'worker'], true],
            'the connection options over the global ones' => [['options' => ['name' => '']], ['name' => 'worker'], false],
        ];
    }

    /**
     * The connection knows whether its clients are named, from the merge they are built from: a client closed after
     * a pipeline's failed EXEC reconnects without its name, and is rebuilt only for that.
     *
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('nameSettings')]
    public function test_the_connection_knows_whether_its_clients_are_named(array $settings, array $options, bool $named): void
    {
        $connection = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', $settings), $options);

        $this->assertSame($named, in_array(['client', 'SETNAME', 'worker'], $this->clients[0]->calls, true), 'as the client was built');
        $this->assertSame($named, (new ReflectionProperty($connection, 'named'))->getValue($connection));
    }

    public function test_connect_falls_back_to_fresh_discovery_when_the_cached_master_is_dead(): void
    {
        $config = $this->config('s1:26379');

        // A connection before the failover caches the old master.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])->connect($config, []);
        $this->forgetRecordings();

        // 10.0.0.9 dies, and the sentinel now names the promoted node.
        $connection = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.2', '6381']], deadMasters: ['10.0.0.9'])
            ->connect($config, []);

        $this->assertSame(['10.0.0.9:6380', '10.0.0.2:6381'], $this->clientHosts, 'the cached master first, then a rediscovery');
        $this->assertSame(1, $this->discoveries);
        $this->assertCount(1, $this->logger->warnings(), 'the rediscovery is a retry');
        $this->assertInstanceOf(PhpRedisSentinelConnection::class, $connection);
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function roleCheckRefusals(): array
    {
        return [
            // how the rediscovered 10.0.0.9 is refused, extra connection settings
            'a replica' => [['replicaHosts' => ['10.0.0.9']], []],
            'an INFO that throws' => [['infoErrorHosts' => ['10.0.0.9']], []],
            'an INFO that is not an array' => [['noInfoHosts' => ['10.0.0.9']], []],
            'the deadline spent before its role check' => [['buildMs' => ['10.0.0.9' => 200]], ['retry_deadline' => 100]],
        ];
    }

    /**
     * A cache hit skips the role check, so an address may be cached only once its client was built and, on a
     * rediscovery, passed that check: otherwise the next connect() in the process is served the refused node.
     *
     * @param  array<string, mixed>  $refusal
     * @param  array<string, mixed>  $extra
     */
    #[DataProvider('roleCheckRefusals')]
    public function test_a_node_the_role_check_refuses_is_never_served_from_the_cache(array $refusal, array $extra): void
    {
        $config = $this->config('s1:26379', ['retry_attempts' => 1] + $extra);

        // A connection before the failover caches 10.0.0.7.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);

        // 10.0.0.7 dies, and the sentinel names 10.0.0.9 before its promotion has landed: the budget runs out.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']], ...$refusal, deadMasters: ['10.0.0.7'])
                ->connect($config, []);
            $this->fail('Expected the budget to run out on the refused node.');
        } catch (SentinelFailoverException) {
            // As expected.
        }

        $this->forgetRecordings();

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.2', '6381']])->connect($config, []);

        $this->assertSame(['10.0.0.2:6381'], $this->clientHosts, 'the next connect() discovers instead of taking 10.0.0.9');
        $this->assertSame(1, $this->discoveries);
    }

    public function test_a_cached_master_whose_client_fails_is_evicted(): void
    {
        $config = $this->config('s1:26379');

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);

        // 10.0.0.7 dies while no sentinel answers either: the connect fails, and the dead address must not stay.
        try {
            $this->connector([], deadMasters: ['10.0.0.7'])->connect($config, []);
            $this->fail('Expected the connect to fail.');
        } catch (SentinelDiscoveryException) {
            // As expected: no sentinel answered.
        }

        $this->forgetRecordings();

        // 10.0.0.7 is back, now as a replica the sentinels no longer name.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.2', '6381']])->connect($config, []);

        $this->assertSame(['10.0.0.2:6381'], $this->clientHosts, 'the next connect() discovers at once');
        $this->assertSame(1, $this->discoveries);
    }

    /**
     * Only the address whose client failed is evicted: a rediscovered node the role check refuses leaves the
     * entry for the master that still works.
     */
    public function test_a_refused_rediscovery_keeps_the_cached_master_it_did_not_replace(): void
    {
        $answers = [['10.0.0.7', '6380'], ['10.0.0.9', '6380']];
        $config = $this->config('s1:26379');

        $connection = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }], replicaHosts: ['10.0.0.9'])->connect($config, []);

        $rebuild = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rebuild);

        try {
            $rebuild();
            $this->fail('Expected the role check to refuse 10.0.0.9.');
        } catch (SentinelDiscoveryException) {
            // As expected.
        }

        $this->forgetRecordings();
        $this->connector([])->connect($config, []);

        $this->assertSame(['10.0.0.7:6380'], $this->clientHosts, 'still served from the cache');
        $this->assertSame(0, $this->discoveries);
    }

    /**
     * The first sentinel still names a node that is gone: the next one is asked in the same attempt. Two sentinels
     * disagree, so the node it names gets the role check, which a first attempt otherwise goes without.
     */
    public function test_when_the_master_a_sentinel_names_is_dead_the_next_sentinel_is_asked_at_once(): void
    {
        $config = $this->config('outdated:26379,good:26379,third:26379', ['retry_attempts' => 0]);

        $connector = $this->connector([
            'outdated:26379' => static fn (): array => ['10.0.0.7', '6379'],
            'good:26379' => static fn (): array => ['10.0.0.2', '6379'],
        ], deadMasters: ['10.0.0.7']);

        $connector->connect($config, []);

        $this->assertSame(['10.0.0.7:6379', '10.0.0.2:6379'], $this->clientHosts);
        $this->assertSame(2, $this->discoveries, 'no sentinel is asked after the one that names a usable master');
        $this->assertSame(1, $this->clients[0]->infoCalls, 'the role check');
        $this->assertSame([], $this->logger->warnings(), 'not a retry');

        $connector->connect($config, []);

        $this->assertSame('10.0.0.2:6379', $this->clientHosts[2] ?? null, 'the usable one is cached');
        $this->assertSame(2, $this->discoveries);
    }

    /**
     * @return array<string, array{array<string, list<string>>}>
     */
    public static function nodesTheRoleCheckRefuses(): array
    {
        return [
            'a replica' => [['replicaHosts' => ['10.0.0.7']]],
            'an INFO that throws' => [['infoErrorHosts' => ['10.0.0.7']]],
            'an INFO that is not an array' => [['noInfoHosts' => ['10.0.0.7']]],
        ];
    }

    /**
     * @param  array<string, list<string>>  $refusal
     */
    #[DataProvider('nodesTheRoleCheckRefuses')]
    public function test_when_the_role_check_refuses_the_node_a_sentinel_names_the_next_sentinel_is_asked_at_once(array $refusal): void
    {
        $connection = $this->connector([
            'outdated:26379' => static fn (): array => ['10.0.0.7', '6379'],
            'good:26379' => static fn (): array => ['10.0.0.2', '6379'],
        ], ...$refusal)->connect($this->config('outdated:26379,good:26379'), []);

        $rebuild = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rebuild);
        $this->forgetRecordings();

        $this->assertSame($rebuild(), $this->clients[1] ?? null);
        $this->assertSame(['10.0.0.7:6379', '10.0.0.2:6379'], $this->clientHosts);
        $this->assertSame(2, $this->discoveries);
    }

    /**
     * A master that has died, before any sentinel names another: it is tried once an attempt, and its own failure is
     * raised.
     */
    public function test_a_dead_master_every_sentinel_names_is_tried_once_an_attempt(): void
    {
        $dead = static fn (): array => ['10.0.0.7', '6379'];

        $connector = $this->connector(
            ['s1:26379' => $dead, 's2:26379' => $dead, 'unaware:26379' => static fn (): bool => false, 's5:26379' => $dead],
            deadMasters: ['10.0.0.7'],
        );

        try {
            $connector->connect($this->config('s1:26379,s2:26379,unaware:26379,down:26379,s5:26379', ['retry_attempts' => 1]), []);
            $this->fail('Expected the dead master to fail the connect.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame('read error on connection to 10.0.0.7:6379', $exception->getPrevious()?->getMessage());
            $this->assertSame(['10.0.0.7:6379', '10.0.0.7:6379'], $this->clientHosts, 'once an attempt');
            $this->assertSame(10, $this->discoveries, 'every sentinel, in both attempts');
        }
    }

    public function test_when_no_node_the_sentinels_name_can_be_used_the_failure_names_each_and_is_retried(): void
    {
        $connector = $this->connector([
            's1:26379' => static fn (): array => ['10.0.0.7', '6379'],
            's2:26379' => static fn (): array => ['10.0.0.9', '6380'],
        ], deadMasters: ['10.0.0.7'], replicaHosts: ['10.0.0.9']);

        try {
            $connector->connect(['sentinel_service' => 'orders'] + $this->config('s1:26379,s2:26379', ['retry_attempts' => 1]), []);
            $this->fail('Expected neither node to be usable.');
        } catch (SentinelFailoverException $exception) {
            $this->assertInstanceOf(SentinelDiscoveryException::class, $exception->getPrevious());
            $this->assertSame(
                'No Redis master the sentinels name for service [orders] can be used:'
                .' 10.0.0.7:6379 (read error on connection to 10.0.0.7:6379);'
                .' 10.0.0.9:6380 (The node the sentinels named as master [10.0.0.9:6380] reports role:slave'
                .' - the promotion has not landed yet.)',
                $exception->getPrevious()->getMessage(),
            );
            $this->assertCount(1, $this->logger->warnings());
            $this->assertSame(4, $this->discoveries);
        }
    }

    /**
     * phpredis does not say where a connect failed, and the address comes from the sentinels, so no setting has it.
     */
    public function test_a_master_that_cannot_be_reached_is_named_in_the_failure_and_in_the_log(): void
    {
        $connector = $this->connector(
            ['s1:26379' => static fn (): array => ['10.0.0.7', '6379']],
            connectErrors: ['10.0.0.7' => 'Connection timed out'],
        );
        $reason = 'No Redis master the sentinels name for service [orders] can be used: 10.0.0.7:6379 (Connection timed out)';

        try {
            $connector->connect(['sentinel_service' => 'orders'] + $this->config('s1:26379', ['retry_attempts' => 1]), []);
            $this->fail('Expected the master to be out of reach.');
        } catch (SentinelFailoverException $exception) {
            $this->assertStringEndsWith(": {$reason}", $exception->getMessage());
            $this->assertCount(1, $this->logger->warnings());
            $this->assertStringEndsWith(": {$reason}", $this->logger->warnings()[0]);
        }
    }

    /**
     * Another sentinel has no better answer to a wrong password, so it is raised at once.
     */
    public function test_a_failure_that_is_not_a_failover_asks_no_other_sentinel(): void
    {
        $connector = $this->connector([
            's1:26379' => static fn (): array => ['10.0.0.7', '6379'],
            's2:26379' => static fn (): array => ['10.0.0.2', '6379'],
        ], wrongPasswordHosts: ['10.0.0.7']);

        try {
            $connector->connect($this->config('s1:26379,s2:26379'), []);
            $this->fail('Expected the wrong password to be raised.');
        } catch (RedisException $exception) {
            $this->assertSame('WRONGPASS invalid username-password pair or user is disabled.', $exception->getMessage());
            $this->assertSame(1, $this->discoveries);
            $this->assertSame(['10.0.0.7:6379'], $this->clientHosts);
        }
    }

    public function test_a_dead_master_that_spends_the_budget_has_no_other_sentinel_asked(): void
    {
        $connector = $this->connector([
            's1:26379' => static fn (): array => ['10.0.0.7', '6379'],
            's2:26379' => static fn (): array => ['10.0.0.2', '6379'],
        ], deadMasters: ['10.0.0.7'], deadConnectMs: 60);

        try {
            $connector->connect($this->config('s1:26379,s2:26379', ['retry_deadline' => 40]), []);
            $this->fail('Expected the budget to run out on the dead master.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame('read error on connection to 10.0.0.7:6379', $exception->getPrevious()?->getMessage());
            $this->assertSame(1, $this->discoveries);
        }
    }

    /**
     * @return array<string, array{string}>
     */
    public static function sentinelsThatNameTheClientsNode(): array
    {
        return [
            'the first sentinel names it' => ['10.0.0.9'],
            'an outdated first sentinel names a dead node, the next one names it' => ['10.0.0.7'],
        ];
    }

    /**
     * Given the client in use, the connector tells whether the master has moved: it hands the client back when it has
     * not, and opens no other to the node it is on.
     */
    #[DataProvider('sentinelsThatNameTheClientsNode')]
    public function test_the_client_in_use_is_handed_back_while_the_sentinels_still_name_its_node(string $firstNames): void
    {
        $first = '10.0.0.9';

        $connection = $this->connector([
            's1:26379' => static function () use (&$first): array {
                return [$first, '6379'];
            },
            's2:26379' => static fn (): array => ['10.0.0.9', '6379'],
        ], deadMasters: ['10.0.0.7'])->connect($this->config('s1:26379,s2:26379'), []);

        $rebuild = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rebuild);
        $this->forgetRecordings();
        $first = $firstNames;

        $this->assertSame($connection->client(), $rebuild(true, null, $connection->client()));
        $this->assertSame([], $this->clients, 'none opened');
    }

    public function test_a_client_of_the_new_master_is_handed_over_once_the_sentinels_name_another_node(): void
    {
        $config = $this->config('s1:26379');
        $answers = [['10.0.0.9', '6379'], ['10.0.0.9', '6380'], ['10.0.0.9', '6380']];

        $connector = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }]);
        $connection = $connector->connect($config, []);

        $rebuild = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rebuild);

        $moved = $rebuild(true, null, $connection->client());

        $this->assertSame($this->clients[1] ?? null, $moved);
        $this->assertSame(1, $this->clients[1]->infoCalls, 'verified as the master');
        $this->assertSame($moved, $rebuild(true, null, $moved), 'each client is known by its own node');

        $connector->connect($config, []);
        $this->assertSame(['10.0.0.9:6379', '10.0.0.9:6380', '10.0.0.9:6380'], $this->clientHosts, 'and cached');
        $this->assertSame(3, $this->discoveries);
    }

    public function test_a_connection_held_open_asks_most_sentinels_every_second_by_default_whether_the_master_has_moved(): void
    {
        $answersAfterMs = 0;
        $answer = function () use (&$answersAfterMs): array {
            $this->clock->advance($answersAfterMs);

            return ['10.0.0.9', '6379'];
        };
        $connection = $this->connector(['s1:26379' => $answer, 's2:26379' => $answer, 's3:26379' => $answer])
            ->connect($this->config('s1:26379,s2:26379,s3:26379'), []);
        $follow = $this->follow($connection);
        $this->forgetRecordings();
        $answersAfterMs = 100;

        $this->clock->advance(999);
        $this->assertSame($connection->client(), $follow($connection->client()));
        $this->assertSame(0, $this->discoveries);

        $this->clock->advance(1);
        $this->assertSame($connection->client(), $follow($connection->client()));
        $this->assertSame([0.5, 0.4], $this->sentinelTimeouts, 'two of three, within one timeout');
        $this->assertSame([], $this->clients, 'none opened');
    }

    public function test_the_check_of_the_master_is_paced_by_the_setting_and_0_turns_it_off(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6379']]);
        $config = $this->config('s1:26379');

        $slow = $connector->connect($config, []);
        $fast = $connector->connect(['sentinel_check_interval' => '250'] + $config, []);
        $never = $connector->connect(['sentinel_check_interval' => 0] + $config, []);
        $this->forgetRecordings();
        $this->clock->advance(250);

        $this->follow($slow)($slow->client());
        $this->assertSame(0, $this->discoveries);
        $this->follow($fast)($fast->client());
        $this->assertSame(1, $this->discoveries);
        $this->assertNull((new ReflectionProperty($never, 'follow'))->getValue($never));
    }

    public function test_a_connection_gets_its_subscription_timeout(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6379']]);
        $timeout = static fn (array $settings): mixed => (new ReflectionProperty(PhpRedisSentinelConnection::class, 'subscriptionTimeout'))
            ->getValue($connector->connect($settings, []));

        $this->assertSame(60.0, $timeout($this->config('s1:26379')));
        $this->assertSame(15.0, $timeout($this->config('s1:26379', ['sentinel_subscription_timeout' => 15])));
    }

    /**
     * A check may take one `sentinel_timeout` in all, so connections that differ in it do not share one: the first
     * opened would decide how long the others wait.
     */
    public function test_connections_with_different_sentinel_timeouts_check_the_master_apart(): void
    {
        $answersAfterMs = 0;
        $answer = function () use (&$answersAfterMs): array {
            $this->clock->advance($answersAfterMs);

            return ['10.0.0.9', '6379'];
        };
        $connector = $this->connector(['s1:26379' => $answer, 's2:26379' => $answer, 's3:26379' => $answer]);
        $config = $this->config('s1:26379,s2:26379,s3:26379');

        $connector->connect(['sentinel_timeout' => 2.0] + $config, []);
        $quick = $connector->connect(['sentinel_timeout' => 0.1] + $config, []);
        $this->forgetRecordings();
        $answersAfterMs = 80;
        $this->clock->advance(1000);

        $this->follow($quick)($quick->client());
        $this->assertSame([0.1, 0.02], $this->sentinelTimeouts, 'two sentinels, within its own 0.1 s');
    }

    public function test_flushing_the_state_forgets_the_masters_and_the_checks_of_the_process(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6379']]);
        $config = $this->config('s1:26379');

        $connector->connect($config, []);
        $this->clock->advance(999);
        $connector->connect($config, []);
        $this->assertSame(1, $this->discoveries, 'cached');

        PhpRedisSentinel::flushState();

        $connection = $connector->connect($config, []);
        $this->assertSame(2, $this->discoveries, 'asked again');

        $this->clock->advance(1);
        $this->follow($connection)($connection->client());
        $this->assertSame(2, $this->discoveries, 'a new check, which is not due yet');
    }

    /**
     * The connections of a process ask once for all of them, and those opened later start on the new master. The first
     * sentinel is down.
     */
    public function test_once_the_sentinels_name_another_node_every_connection_gets_a_client_of_it(): void
    {
        $config = $this->config('down:26379,s1:26379,s2:26379', ['retry_deadline' => 0]);
        $port = '6379';
        $answer = static function () use (&$port): array {
            return ['10.0.0.9', $port];
        };
        $connector = $this->connector(['s1:26379' => $answer, 's2:26379' => $answer]);
        $connections = [$connector->connect($config, []), $connector->connect($config, [])];
        $this->forgetRecordings();

        $port = '6380';
        $this->clock->advance(1000);

        foreach ($connections as $i => $connection) {
            $follow = $this->follow($connection);
            $client = $follow($connection->client());

            $this->assertSame($client, $this->clients[$i] ?? null);
            $this->assertSame(1, $this->clients[$i]->infoCalls, 'verified as the master');
            $this->assertSame(2.0, end($this->clients[$i]->readTimeouts), 'under its own read timeout again');
            $this->assertSame($client, $follow($client), 'and stays');
        }

        $this->assertSame(2, $this->discoveries, 'two of three are enough, and the one that is down is asked last');

        $connector->connect($config, []);
        $this->assertSame(['10.0.0.9:6380', '10.0.0.9:6380', '10.0.0.9:6380'], $this->clientHosts);
        $this->assertSame(2, $this->discoveries, 'cached');
    }

    /**
     * The sentinels name the new master before it calls itself one.
     */
    public function test_a_connection_stays_where_it_is_while_the_node_the_sentinels_name_is_a_replica(): void
    {
        $answers = [['10.0.0.9', '6379'], ['10.0.0.7', '6379']];
        $connection = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }], replicaHosts: ['10.0.0.7'])->connect($this->config('s1:26379'), []);

        $this->clock->advance(1000);

        $this->assertSame($connection->client(), $this->follow($connection)($connection->client()));
        $this->assertSame(['10.0.0.9:6379', '10.0.0.7:6379'], $this->clientHosts);
    }

    /**
     * The check that moved it is over, and its answer is older than where the connection has found the master since.
     */
    public function test_a_connection_that_has_rediscovered_the_master_is_not_taken_back_by_the_last_check(): void
    {
        $port = '6380';
        $connection = $this->connector(['s1:26379' => static function () use (&$port): array {
            return ['10.0.0.9', $port];
        }])->connect($this->config('s1:26379'), []);
        $this->clock->advance(1000);
        $follow = $this->follow($connection);
        $follow($connection->client());

        $port = '6381';
        $rebuild = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $rebuild);
        $rediscovered = $rebuild();

        $this->assertInstanceOf(Redis::class, $rediscovered);
        $this->assertSame($rediscovered, $follow($rediscovered));
    }

    /**
     * @return array<string, array{array<string, mixed>, bool}>
     */
    public static function sentinelsThatWentAway(): array
    {
        return [
            'with a sentinel scheme' => [['sentinel_scheme' => 'tls'], true],
            'with a sentinel context alone' => [['sentinel_context' => ['cafile' => '/certs/ca.pem']], true],
            'without sentinel TLS' => [[], false],
        ];
    }

    /**
     * RedisSentinel reports a failed TLS handshake as "went away", like a sentinel that is down: with sentinel TLS
     * configured and every sentinel gone away, the message says so.
     *
     * @param  array<string, mixed>  $settings
     */
    #[DataProvider('sentinelsThatWentAway')]
    public function test_a_hint_names_tls_when_every_tls_sentinel_went_away(array $settings, bool $hinted): void
    {
        $wentAway = static fn (): never => throw new RedisException('Redis server tls://s1:26379 went away');
        $connector = $this->connector(['s1:26379' => $wentAway, 's2:26379' => $wentAway]);

        try {
            $connector->connect($this->config('s1:26379,s2:26379') + $settings, []);
            $this->fail('Expected discovery to fail.');
        } catch (SentinelDiscoveryException $exception) {
            $hint = 'with sentinel TLS configured, a failed handshake reads the same way';
            $hinted
                ? $this->assertStringContainsString($hint, $exception->getMessage())
                : $this->assertStringNotContainsString($hint, $exception->getMessage());
        }
    }

    public function test_no_tls_hint_when_a_sentinel_failed_otherwise(): void
    {
        $connector = $this->connector([
            's1:26379' => static fn (): never => throw new RedisException('Redis server tls://s1:26379 went away'),
            's2:26379' => static fn (): never => throw new RedisException('Connection refused'),
        ]);

        try {
            $connector->connect($this->config('s1:26379,s2:26379') + ['sentinel_scheme' => 'tls'], []);
            $this->fail('Expected discovery to fail.');
        } catch (SentinelDiscoveryException $exception) {
            $this->assertStringNotContainsString('failed handshake', $exception->getMessage());
        }
    }

    /**
     * The same for the sentinel TLS settings: one with a wrong CA, or no TLS at all, would reuse a master another
     * connection found, and first fail during a failover.
     */
    public function test_the_master_cache_is_kept_apart_by_sentinel_tls_settings(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);
        $tls = $this->config('s1:26379') + ['sentinel_scheme' => 'tls', 'sentinel_context' => ['cafile' => '/certs/ca.pem']];

        $connector->connect($tls, []);
        $connector->connect(['sentinel_context' => ['cafile' => '/certs/other-ca.pem']] + $tls, []);
        $this->assertSame(2, $this->discoveries, 'a different context discovers');

        $connector->connect(['sentinel_scheme' => ''] + $tls, []);
        $this->assertSame(3, $this->discoveries, 'no scheme discovers too');

        $connector->connect($this->config('s1:26379'), []);
        $this->assertSame(4, $this->discoveries, 'and so does no TLS at all');

        $connector->connect($tls, []);
        $this->assertSame(4, $this->discoveries, 'identical settings share the entry');
    }

    /**
     * A cache hit asks no sentinel, so connections that differ only in their sentinel credentials must not share an
     * entry: one with wrong credentials would work until its first rediscovery, during a failover.
     */
    public function test_the_master_cache_is_kept_apart_by_sentinel_credentials(): void
    {
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']]);
        $config = $this->config('s1:26379');

        $connector->connect($config + ['sentinel_username' => 'ops', 'sentinel_password' => 'sentinel-secret'], []);
        $connector->connect($config + ['sentinel_username' => 'ops', 'sentinel_password' => 'another-secret'], []);
        $this->assertSame(2, $this->discoveries, 'a different password discovers');

        // ACL users made from one template often share a password.
        $connector->connect($config + ['sentinel_username' => 'other', 'sentinel_password' => 'sentinel-secret'], []);
        $this->assertSame(3, $this->discoveries, 'a different username discovers too');

        $connector->connect($config + ['sentinel_username' => 'ops', 'sentinel_password' => 'sentinel-secret'], []);
        $this->assertSame(3, $this->discoveries, 'identical credentials share the entry');

        $keys = implode("\n", array_keys((new ReflectionProperty(MasterResolver::class, 'masters'))->getValue()));
        $this->assertStringNotContainsString('secret', $keys, 'no password in the cache key');
        $this->assertStringNotContainsString('ops', $keys, 'nor a username');
        $this->assertStringNotContainsString('other', $keys);
    }

    /**
     * Laravel's own rebuild paths call the connector with no argument; a future one would reconnect to the cached,
     * possibly demoted, master. Called that way the connector rediscovers instead, with the role check.
     */
    public function test_an_argument_less_connector_call_rediscovers_instead_of_reusing_the_cached_master(): void
    {
        $answers = [['10.0.0.9', '6380'], ['10.0.0.2', '6381']];

        $connection = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }])->connect($this->config('s1:26379'), []);

        $connector = (new ReflectionProperty(PhpRedisConnection::class, 'connector'))->getValue($connection);
        $this->assertInstanceOf(Closure::class, $connector);

        $connector();

        $this->assertSame(2, $this->discoveries, 'the sentinels are asked again, not the cache');
        $this->assertSame(['10.0.0.9:6380', '10.0.0.2:6381'], $this->clientHosts);
        $this->assertSame(1, $this->clients[1]->infoCalls, 'a rediscovered node gets the role check');
    }

    public function test_connect_retries_until_the_election_names_a_master(): void
    {
        // The php-fpm case: the sentinels answer but know no master until the promotion lands.
        $answers = [false, false, ['10.0.0.5', '6379']];

        $connector = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }]);

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(['10.0.0.5:6379'], $this->clientHosts, 'only the promoted node is ever connected to');
        $this->assertSame(3, $this->discoveries);
        $this->assertCount(2, $this->logger->warnings(), 'every retry logs a warning');
    }

    public function test_a_log_that_fails_does_not_end_the_retries(): void
    {
        $answers = [false, ['10.0.0.5', '6379']];

        $connector = $this->connector(['s1:26379' => static function () use (&$answers): mixed {
            return array_shift($answers);
        }], logger: new class extends AbstractLogger
        {
            /**
             * @param  array<array-key, mixed>  $context
             */
            public function log($level, string|Stringable $message, array $context = []): never
            {
                throw new RuntimeException('No space left on device');
            }
        });

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(['10.0.0.5:6379'], $this->clientHosts);
    }

    public function test_connect_fails_fast_when_no_sentinel_answers_at_all(): void
    {
        // An unreachable fleet does not become reachable by waiting, so no budget is spent on it.
        $connector = $this->connector([]);

        try {
            $connector->connect($this->config('down-a:26379,down-b:26379'), []);
            $this->fail('Expected discovery to fail fast.');
        } catch (SentinelDiscoveryException $exception) {
            $this->assertFalse($exception->anySentinelAnswered);
            $this->assertSame(4, $this->discoveries, 'each asked again with the whole timeout, but no retries');
            $this->assertStringContainsString('down-b:26379', $exception->getMessage());
        }
    }

    public function test_a_rediscovered_node_that_is_still_a_replica_is_rejected_and_retried(): void
    {
        // Sentinels switch before the old master finishes demoting; the role check runs only on rediscovery,
        // so the dead node comes first to put the loop there.
        $addresses = [['10.0.0.7', '6379'], ['10.0.0.9', '6379'], ['10.0.0.2', '6379']];

        $connector = $this->connector(
            ['s1:26379' => static function () use (&$addresses): mixed {
                return array_shift($addresses);
            }],
            deadMasters: ['10.0.0.7'],
            replicaHosts: ['10.0.0.9'],
        );

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(
            ['10.0.0.7:6379', '10.0.0.9:6379', '10.0.0.2:6379'],
            $this->clientHosts,
            'the replica must be rejected and rediscovery tried again, not accepted as the master',
        );
    }

    public function test_a_rediscovered_node_whose_info_is_not_an_array_is_rejected_and_retried(): void
    {
        // phpredis returns false for INFO in some failure modes; the role is then unknown, and unknown is not master.
        $addresses = [['10.0.0.7', '6379'], ['10.0.0.8', '6379'], ['10.0.0.2', '6379']];

        $connector = $this->connector(
            ['s1:26379' => static function () use (&$addresses): mixed {
                return array_shift($addresses);
            }],
            deadMasters: ['10.0.0.7'],
            noInfoHosts: ['10.0.0.8'],
        );

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(['10.0.0.7:6379', '10.0.0.8:6379', '10.0.0.2:6379'], $this->clientHosts);
        $this->assertStringContainsString('reports role:unknown', $this->logger->warnings()[1] ?? '');
    }

    public function test_a_rediscovered_node_whose_role_cannot_be_read_is_rejected_and_retried(): void
    {
        // The INFO error names no failover fragment, so only the connector's wrapping makes it retryable.
        $addresses = [['10.0.0.7', '6379'], ['10.0.0.8', '6379'], ['10.0.0.2', '6379']];

        $connector = $this->connector(
            ['s1:26379' => static function () use (&$addresses): mixed {
                return array_shift($addresses);
            }],
            deadMasters: ['10.0.0.7'],
            infoErrorHosts: ['10.0.0.8'],
        );

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(['10.0.0.7:6379', '10.0.0.8:6379', '10.0.0.2:6379'], $this->clientHosts);
        $this->assertStringContainsString('Could not verify the role', $this->logger->warnings()[1] ?? '');
    }

    public function test_an_unset_service_and_probe_timeout_take_their_defaults(): void
    {
        // Unique hosts instead of a unique service, so the cache entry stays per test with the default service.
        $sentinel = 'defaults-'.uniqid().':26379';
        $asked = [];

        $connector = $this->connector([$sentinel => static function (string $service) use (&$asked): array {
            $asked[] = $service;

            return ['10.0.0.9', '6380'];
        }]);

        $connector->connect(['sentinel_hosts' => $sentinel, 'retry_delay' => 0], []);

        $this->assertSame(['mymaster'], $asked);
        $this->assertSame([0.1], $this->sentinelTimeouts, 'a fifth of 0.5 s at first');
    }

    /**
     * A sentinel that hangs holds up every request under php-fpm, but a short timeout alone would fail a connection
     * that all of them only answer late.
     */
    public function test_a_sentinel_gets_all_of_its_timeout_only_if_none_answers_sooner(): void
    {
        $asked = [];
        $sentinel = static function (string $name) use (&$asked): Closure {
            return static function () use (&$asked, $name): array {
                $asked[] = $name;

                return count($asked) === 4 ? ['10.0.0.9', '6380'] : throw new RedisException('read error on connection');
            };
        };
        $connector = $this->connector(['s1:26379' => $sentinel('s1'), 's2:26379' => $sentinel('s2')]);

        $connector->connect($this->config('s1:26379,s2:26379', ['sentinel_timeout' => 1.0]), []);

        $this->assertSame(['s1', 's2', 's1', 's2'], $asked);
        $this->assertSame([0.2, 0.2, 1.0, 1.0], $this->sentinelTimeouts);
        $this->assertSame([], $this->logger->warnings(), 'not a retry');
    }

    /**
     * @return array<string, array{mixed}>
     */
    public static function answersOfNoUse(): array
    {
        return [
            'it knows no master' => [false],
            'it names a node that is gone' => [['10.0.0.7', '6379']],
        ];
    }

    /**
     * Otherwise a sentinel that is wrong would keep the others at the short timeout, on every retry too.
     */
    #[DataProvider('answersOfNoUse')]
    public function test_one_answer_of_no_use_does_not_keep_the_others_from_all_of_their_timeout(mixed $answer): void
    {
        $slow = fn (): array => end($this->sentinelTimeouts) === 1.0
            ? ['10.0.0.9', '6380'] : throw new RedisException('read error on connection');
        $connector = $this->connector([
            'wrong:26379' => static fn (): mixed => $answer, 's2:26379' => $slow, 's3:26379' => $slow,
        ], deadMasters: ['10.0.0.7']);

        $connector->connect($this->config('wrong:26379,s2:26379,s3:26379', ['sentinel_timeout' => 1.0]), []);

        $this->assertSame([0.2, 0.2, 0.2, 1.0, 1.0], $this->sentinelTimeouts);
        $this->assertSame('10.0.0.9:6380', end($this->clientHosts));
        $this->assertSame([], $this->logger->warnings(), 'not a retry');
    }

    /**
     * When the master is gone, most sentinels name it until the failover: asking the one that hangs again, for longer,
     * would only hold up the retries.
     */
    public function test_a_sentinel_that_hangs_is_not_asked_again_when_most_have_answered(): void
    {
        $dead = static fn (): array => ['10.0.0.7', '6379'];
        $connector = $this->connector([
            'hangs:26379' => static fn (): never => throw new RedisException('read error on connection'),
            's2:26379' => $dead, 's3:26379' => $dead,
        ], deadMasters: ['10.0.0.7']);

        try {
            $connector->connect($this->config('hangs:26379,s2:26379,s3:26379', ['retry_attempts' => 0]), []);
            $this->fail('Expected no usable master.');
        } catch (SentinelFailoverException) {
            $this->assertSame([0.1, 0.1, 0.1], $this->sentinelTimeouts);
        }
    }

    /**
     * Asked first again, one that hangs would hold up each of them. One that was not asked keeps its place.
     */
    public function test_a_sentinel_that_did_not_answer_is_asked_last_by_every_later_lookup_and_check(): void
    {
        $asked = [];
        $hangs = 's1';
        $sentinel = function (string $name) use (&$asked, &$hangs): Closure {
            return function () use (&$asked, &$hangs, $name): array {
                $asked[] = $name;

                if ($hangs === $name) {
                    $this->clock->advance(5000);

                    throw new RedisException('read error on connection');
                }

                return ['10.0.0.9', '6380'];
            };
        };
        $connector = $this->connector(['s1:26379' => $sentinel('s1'), 's2:26379' => $sentinel('s2'), 's3:26379' => $sentinel('s3')]);
        $config = $this->config('s1:26379,s2:26379,s3:26379', ['retry_deadline' => 5000]);

        try {
            $connector->connect($config, []);
            $this->fail('Expected the sentinel that hangs to use up the deadline.');
        } catch (SentinelDiscoveryException) {
            $this->assertSame(['s1'], $asked);
        }

        $asked = [];
        $connection = $connector->connect($config, []);
        $this->assertSame(['s2'], $asked, 'the next lookup');

        $asked = [];
        $this->clock->advance(1000);
        $this->follow($connection)($connection->client());
        $this->assertSame(['s2', 's3'], $asked, 'the check of the master');

        // The check finds another that hangs, and the next lookup knows.
        $asked = [];
        $hangs = 's2';
        $this->clock->advance(1000);
        $this->follow($connection)($connection->client());
        (new ReflectionProperty(MasterResolver::class, 'masters'))->setValue(null, []);
        $connector->connect($config, []);
        $this->assertSame(['s2', 's3'], $asked);
    }

    /**
     * A rediscovery whose client setup spends the rest of the budget starts no role check: INFO is one more round
     * trip the deadline cannot cover, and an unverified node must not be handed out as the master either.
     */
    public function test_a_rediscovery_whose_setup_spends_the_budget_starts_no_role_check(): void
    {
        $config = $this->config('s1:26379', ['retry_deadline' => 100]);

        // A connection before the failover caches 10.0.0.7; it then dies, and setting up 10.0.0.9 takes 150 ms.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $connector = $this->connector(
            ['s1:26379' => static fn (): array => ['10.0.0.9', '6380']],
            deadMasters: ['10.0.0.7'],
            buildMs: ['10.0.0.9' => 150],
        );

        try {
            $connector->connect($config, []);
            $this->fail('Expected the spent budget to end the connect.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame(['10.0.0.7:6380', '10.0.0.9:6380'], $this->clientHosts);
            $this->assertSame(0, $this->clients[0]->infoCalls, 'no role check may start on a spent budget');
            $this->assertStringContainsString(
                'spent before the role check of [10.0.0.9:6380]',
                $exception->getPrevious()?->getMessage() ?? '',
            );
        }
    }

    /**
     * @return array<string, array{array<string, int>, array<string, int>, list<string>, string}>
     */
    public static function stagesAfterASpentBudget(): array
    {
        return [
            'AUTH' => [['10.0.0.9' => 150], [], [], 'before AUTH on [10.0.0.9:6380]'],
            'SELECT' => [[], ['auth' => 150], ['auth'], 'before SELECT on [10.0.0.9:6380]'],
            'CLIENT SETNAME' => [[], ['select' => 150], ['auth', 'select'], 'before CLIENT SETNAME on [10.0.0.9:6380]'],
            'role check' => [[], ['client' => 150], ['auth', 'select', 'client'], 'before the role check of [10.0.0.9:6380]'],
        ];
    }

    /**
     * Each setup stage is a round trip of its own: once the stages before it have spent the budget it does not
     * start, the error names it, and the client gets its configured read timeout back.
     *
     * @param  array<string, int>  $buildMs
     * @param  array<string, int>  $commandMs
     * @param  list<string>  $sent
     */
    #[DataProvider('stagesAfterASpentBudget')]
    public function test_no_setup_stage_starts_once_the_budget_is_spent(
        array $buildMs,
        array $commandMs,
        array $sent,
        string $stage,
    ): void {
        $config = $this->config('s1:26379', [
            'password' => 'secret', 'database' => 2, 'name' => 'worker', 'read_timeout' => 2.0, 'retry_deadline' => 100,
        ]);

        // A connection before the failover caches 10.0.0.7, which then dies: the next connect rediscovers.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $connector = $this->connector(
            ['s1:26379' => static fn (): array => ['10.0.0.9', '6380']],
            deadMasters: ['10.0.0.7'],
            buildMs: $buildMs,
            commandMs: $commandMs,
        );

        try {
            $connector->connect($config, []);
            $this->fail('Expected the spent budget to end the connect.');
        } catch (SentinelFailoverException $exception) {
            $this->assertSame($sent, array_column($this->clients[0]->calls, 0));
            $this->assertStringContainsString(
                "The recovery deadline was spent {$stage}",
                $exception->getPrevious()?->getMessage() ?? '',
            );
            $this->assertSame(2.0, end($this->clients[0]->readTimeouts), 'the configured read timeout comes back');
        }
    }

    public function test_a_configured_read_timeout_shorter_than_what_is_left_is_kept_for_each_stage(): void
    {
        // The default 5 s deadline leaves far more than 0.5 s: every stage waits the configured 0.5 s, never longer.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', ['password' => 'secret', 'database' => 2, 'read_timeout' => 0.5]), []);

        $this->assertSame([0.5, 0.5, 0.5], $this->clients[0]->readTimeouts, 'AUTH, SELECT, then the restore');
    }

    public function test_unset_timeouts_default_to_two_seconds_without_a_deadline(): void
    {
        // Nothing else bounds the wait: a node that accepts the connection but never answers would hold the process.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', ['retry_deadline' => 0, 'read_timeout' => null]), []);

        $this->assertSame([2.0, 2.0], [$this->clientConfigs[0]['timeout'], $this->clientConfigs[0]['read_timeout']]);
    }

    public function test_an_unset_read_timeout_comes_back_as_two_seconds_after_a_rediscovery(): void
    {
        // A deadline far longer than the default must not lengthen the connect or the role check.
        $config = $this->config('s1:26379', ['retry_deadline' => 100_000]);

        // A connection before the failover caches 10.0.0.7, which then dies: the next connect rediscovers.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']], deadMasters: ['10.0.0.7'])
            ->connect($config, []);

        $this->assertSame([2.0, 2.0], [$this->clientConfigs[1]['timeout'], $this->clientConfigs[1]['read_timeout']]);
        $this->assertSame([2.0, 2.0], $this->clients[0]->readTimeouts, 'the role check, then the restore');
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('timeoutPlacements')]
    public function test_a_timeout_set_wherever_laravel_reads_it_replaces_the_default(array $settings, array $options): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', ['retry_deadline' => 0] + $settings), $options);

        $this->assertSame(1.5, $this->clientConfigs[0]['timeout']);
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function timeoutPlacements(): array
    {
        return [
            'connection' => [['timeout' => 1.5], []],
            'connection options' => [['options' => ['timeout' => 1.5]], []],
            'global options' => [[], ['timeout' => 1.5]],
            'numeric string, as env() returns it' => [['timeout' => '1.5'], []],
        ];
    }

    /**
     * @param  array<string, mixed>  $settings
     * @param  array<string, mixed>  $options
     */
    #[DataProvider('unusableTimeouts')]
    public function test_an_unusable_timeout_is_refused_before_anything_is_contacted(array $settings, array $options, string $message): void
    {
        // Without a deadline the connector reads no timeout itself: the check must not depend on one.
        try {
            $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
                ->connect($this->config('s1:26379', ['retry_deadline' => 0] + $settings), $options);

            $this->fail('Expected the timeout to be refused.');
        } catch (SentinelConfigurationException $exception) {
            $this->assertSame($message, $exception->getMessage());
            $this->assertSame(0, $this->discoveries, 'no sentinel is asked');
            $this->assertSame([], $this->clientHosts, 'no client is built');
        }
    }

    /**
     * @return array<string, array{array<string, mixed>, array<string, mixed>, string}>
     */
    public static function unusableTimeouts(): array
    {
        return [
            'zero' => [['timeout' => 0], [], 'timeout must be a positive number of seconds, 0 given.'],
            'zero read timeout' => [['read_timeout' => 0.0], [], 'read_timeout must be a positive number of seconds, 0.0 given.'],
            'negative, the usual phpredis setting for a subscriber' => [['read_timeout' => -1], [], 'read_timeout must be a positive number of seconds, -1 given; subscribe() and psubscribe() already go on when no message comes.'],
            'not a number' => [['timeout' => 'abc'], [], "timeout must be a positive number of seconds, 'abc' given."],
            'empty, as a blank env()' => [['read_timeout' => ''], [], "read_timeout must be a positive number of seconds, '' given."],
            'boolean' => [['timeout' => true], [], 'timeout must be a positive number of seconds, true given.'],
            'infinite' => [['timeout' => '1e999'], [], "timeout must be a positive number of seconds, '1e999' given."],
            'array' => [['timeout' => []], [], 'timeout must be a positive number of seconds, array given.'],
            'object' => [['read_timeout' => new stdClass], [], 'read_timeout must be a positive number of seconds, stdClass given.'],
            'in the connection options' => [['options' => ['read_timeout' => 0]], [], 'read_timeout must be a positive number of seconds, 0 given.'],
            'in the global options' => [[], ['timeout' => -0.5], 'timeout must be a positive number of seconds, -0.5 given.'],
        ];
    }

    public function test_each_setup_stage_waits_at_most_what_the_stages_before_it_left(): void
    {
        $config = $this->config('s1:26379', [
            'password' => 'secret', 'database' => 2, 'name' => 'worker', 'read_timeout' => 2.0, 'retry_deadline' => 100,
        ]);

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $this->connector(
            ['s1:26379' => static fn (): array => ['10.0.0.9', '6380']],
            deadMasters: ['10.0.0.7'],
            commandMs: ['auth' => 30, 'select' => 20, 'client' => 10],
        )->connect($config, []);

        $this->assertSame(
            [0.1, 0.07, 0.05, 0.04, 2.0],
            $this->clients[0]->readTimeouts,
            'AUTH, SELECT, SETNAME and the role check each get what is left, then the configured value comes back',
        );
    }

    public function test_the_role_check_stays_off_the_happy_path(): void
    {
        // One INFO per rediscovery is cheap; one per connection would be paid on every request.
        $connector = $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6379']], replicaHosts: ['10.0.0.9']);

        $connector->connect($this->config('s1:26379'), []);

        $this->assertSame(['10.0.0.9:6379'], $this->clientHosts);
    }

    /**
     * A sentinel probe waits at most what the deadline has left, and once a probe has spent it the sweep stops;
     * the untried sentinels are named as such.
     */
    public function test_a_sentinel_probe_that_spends_the_budget_stops_the_sweep(): void
    {
        $connector = $this->connector([
            'slow:26379' => function (): never {
                $this->clock->advance(60);

                throw new RedisException('read error on connection');
            },
            'good:26379' => static fn (): array => ['10.0.0.9', '6380'],
        ]);

        try {
            $connector->connect($this->config('slow:26379,good:26379', [
                'sentinel_timeout' => 0.5, 'retry_attempts' => 3, 'retry_deadline' => 40,
            ]), []);

            $this->fail('Expected discovery to stop once the budget was spent.');
        } catch (SentinelDiscoveryException $exception) {
            $this->assertSame(1, $this->discoveries, 'the second sentinel must not be probed');
            $this->assertStringContainsString('slow:26379 (read error on connection)', $exception->getMessage());
            $this->assertStringContainsString('good:26379 (not tried', $exception->getMessage());
            $this->assertSame([0.04], $this->sentinelTimeouts, 'the probe is clamped to the budget');
        }
    }

    /**
     * A sentinel that answers after the deadline has passed may name a perfectly good master, but building a client
     * from it could only overrun: nothing is connected to, and the late answer is not cached.
     */
    public function test_a_sentinel_answer_that_arrives_after_the_deadline_builds_no_client(): void
    {
        $config = $this->config('late:26379,next:26379', ['retry_deadline' => 40]);

        $connector = $this->connector([
            'late:26379' => function (): array {
                $this->clock->advance(60);

                return ['10.0.0.9', '6380'];
            },
            'next:26379' => static fn (): array => ['10.0.0.2', '6381'],
        ]);

        try {
            $connector->connect($config, []);
            $this->fail('Expected the late answer to end the connect.');
        } catch (SentinelFailoverException $exception) {
            $discovery = $exception->getPrevious()?->getMessage() ?? '';

            $this->assertSame([], $this->clientHosts, 'no data-node client may be built from a late answer');
            $this->assertSame(1, $this->discoveries, 'no probe starts after a late answer');
            $this->assertStringContainsString('late:26379 (answered after the recovery deadline was spent)', $discovery);
            $this->assertStringContainsString('next:26379 (not tried', $discovery);
        }

        // The late answer was not cached: the next connect asks the sentinels again.
        $this->forgetRecordings();
        $this->connector(['late:26379' => static fn (): array => ['10.0.0.2', '6381']])->connect($config, []);

        $this->assertSame(1, $this->discoveries);
        $this->assertSame(['10.0.0.2:6381'], $this->clientHosts);
    }

    public function test_a_fast_sentinel_failure_still_lets_the_next_sentinel_be_tried_under_a_deadline(): void
    {
        $connector = $this->connector([
            'fast:26379' => static fn (): never => throw new RedisException('Connection refused'),
            'good:26379' => static fn (): array => ['10.0.0.9', '6380'],
        ]);

        $connector->connect($this->config('fast:26379,good:26379', ['retry_deadline' => 40]), []);

        $this->assertSame(2, $this->discoveries);
        $this->assertSame(['10.0.0.9:6380'], $this->clientHosts);
    }

    /**
     * Each client is built with its connect and read timeouts cut to what the deadline has left, the first attempt
     * included, and then gets its configured read timeout back, since it serves every later command.
     */
    public function test_a_client_is_built_under_the_remaining_budget_and_keeps_its_configured_read_timeout(): void
    {
        $config = $this->config('s1:26379', ['timeout' => 2.0, 'read_timeout' => 2.0, 'retry_deadline' => 100]);

        // A connection before the failover caches 10.0.0.7; it then dies, and its connect attempt takes 30 ms.
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.7', '6380']])->connect($config, []);
        $this->forgetRecordings();

        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']], deadMasters: ['10.0.0.7'], deadConnectMs: 30)
            ->connect($config, []);

        $this->assertSame(['10.0.0.7:6380', '10.0.0.9:6380'], $this->clientHosts);
        $this->assertSame([0.1, 0.1], [$this->clientConfigs[0]['timeout'], $this->clientConfigs[0]['read_timeout']]);
        $this->assertSame(
            [0.07, 0.07],
            [$this->clientConfigs[1]['timeout'], $this->clientConfigs[1]['read_timeout']],
            'the rediscovery gets what is left, never more',
        );
        $this->assertSame([0.07, 2.0], $this->clients[0]->readTimeouts, 'clamped for the role check, then restored');
    }

    /**
     * The connect timeout stays the configured one when it is shorter than what the deadline has left, though the read
     * timeout, longer than that, is cut: each is cut from its own setting.
     */
    public function test_each_timeout_is_cut_from_its_own_setting(): void
    {
        $this->connector(['s1:26379' => static fn (): array => ['10.0.0.9', '6380']])
            ->connect($this->config('s1:26379', ['timeout' => 0.5, 'read_timeout' => 3.0, 'retry_deadline' => 1000]), []);

        $this->assertSame([0.5, 1.0], [$this->clientConfigs[0]['timeout'], $this->clientConfigs[0]['read_timeout']]);
    }

    public function test_cluster_connections_are_refused_with_a_named_error(): void
    {
        $this->expectExceptionObject(new SentinelConfigurationException(
            'A Sentinel connection cannot be a Redis Cluster: define the cluster under `clusters`, without sentinel_hosts.'
        ));

        $this->connector([])->connectToCluster([], [], []);
    }
}
