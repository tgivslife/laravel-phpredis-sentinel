<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Integration;

use Closure;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\RedisManager;
use LogicException;
use PHPUnit\Framework\Attributes\Group;
use Redis;
use RedisException;
use ReflectionClass;
use Tgi\LaravelPhpRedisSentinel\Connections\PhpRedisSentinelConnection;
use Tgi\LaravelPhpRedisSentinel\Exceptions\SentinelDiscoveryException;
use Tgi\LaravelPhpRedisSentinel\Tests\Support\Servers;

/**
 * Passwords and ACL users, set at runtime, on the data nodes and on the sentinels separately; and a client built by
 * the package compared with one Laravel builds for the same settings.
 *
 * Each test undoes what it set when it ends, as differences() cannot see an ACL user: one that added a user deletes
 * it, in milliseconds, and one that set a password resets the servers.
 */
final class AuthenticationTest extends IntegrationTestCase
{
    private const string PASSWORD = 'data-secret';

    private const string SENTINEL_PASSWORD = 'sentinel-secret';

    private const array APP_USER = ['on', '>app-secret', '~*', '&*', '+@all'];

    /**
     * The connection settings both parity clients get.
     */
    private const array PARITY_SETTINGS = [
        'username' => 'app',
        'password' => 'app-secret',
        'database' => 2,
        'name' => 'parity',
        'timeout' => 1.5,
        'read_timeout' => 1.5,
    ];

    public function test_a_data_node_password_is_sent_and_a_wrong_one_is_refused_without_a_retry(): void
    {
        try {
            $this->requireADataNodePassword();

            $connection = $this->sentinelConnection(['password' => self::PASSWORD]);
            $this->assertTrue($connection->set('key', 'value'));
            $this->assertSame('value', $connection->get('key'));

            $this->assertOpeningFails(['password' => 'wrong'], 'WRONGPASS');
            $this->assertSame([], $this->logger->warnings(), 'a configuration error is not retried');
        } finally {
            Servers::reset();
        }
    }

    public function test_a_data_node_acl_user_is_sent_and_a_wrong_password_is_refused_without_a_retry(): void
    {
        $this->withAclUser([Servers::MASTER, ...Servers::REPLICAS], 'app', self::APP_USER, function (): void {
            $connection = $this->sentinelConnection(['username' => 'app', 'password' => 'app-secret']);
            $this->assertSame('app', $connection->command('acl', ['whoami']));

            $this->assertOpeningFails(['username' => 'app', 'password' => 'wrong'], 'WRONGPASS');
            $this->assertSame([], $this->logger->warnings());
        });
    }

    /**
     * The README's list is complete: Redis logs every command it refuses, and here it refuses none.
     *
     * Each step makes the package or phpredis send one of them, but for PING, which the package seldom sends.
     */
    #[Group('failover')]
    public function test_a_data_node_user_with_only_the_documented_commands_follows_a_failover(): void
    {
        $readme = (string) file_get_contents(dirname(__DIR__, 2).'/README.md');
        $this->assertSame(1, preg_match('/^ACL SETUSER laravel (\+info [^\r\n]+)/m', $readme, $documented));

        $nodes = [Servers::MASTER, ...Servers::REPLICAS];
        $rules = ['on', '>app-secret', '~*', '&news', ...explode(' ', $documented[1])];
        $ownCommands = ['+set', '+incr', '+watch', '+multi', '+eval', '+client|id', '+subscribe', '+psubscribe'];

        $this->withAclUser($nodes, 'app', [...$rules, ...$ownCommands], function () use ($nodes): void {
            foreach ($nodes as $port) {
                $this->assertTrue(Servers::node($port)->rawCommand('ACL', 'LOG', 'RESET'));
            }

            $settings = ['username' => 'app', 'password' => 'app-secret', 'database' => 1, 'name' => 'worker', 'persistent' => true];
            $connection = $this->sentinelConnection($settings);

            // ECHO: phpredis checks a persistent socket before it uses it again. Its pool is a queue, so any that
            // earlier tests left there come first.
            $sockets = [];

            do {
                $sockets[] = $connection->client()->client('id');
                $this->application()->make('redis')->purge('default');
                $connection = null;
                gc_collect_cycles();
                $connection = $this->sentinelConnection($settings);
                $usedAgain = in_array($connection->client()->client('id'), $sockets, true);
            } while (! $usedAgain && count($sockets) < 10);

            $this->assertTrue($usedAgain, 'a socket is used again');

            // DISCARD
            try {
                $connection->transaction(static function (Redis $transaction): never {
                    $transaction->incr('runs');

                    throw new LogicException('from the callback');
                });
                $this->fail('Expected the exception of the callback.');
            } catch (LogicException $exception) {
                $this->assertSame('from the callback', $exception->getMessage());
            }

            // UNWATCH
            $connection->watch('key');

            try {
                $connection->eval("return redis.error_reply('READONLY from the script')", 0);
                $this->fail('Expected the error of the script.');
            } catch (RedisException $exception) {
                $this->assertSame('READONLY from the script', $exception->getMessage());
            }

            // UNSUBSCRIBE and PUNSUBSCRIBE: a subscription that gets no message for a while starts over. A connection
            // with a name does that on a new client, which has nothing to unsubscribe from.
            $listener = $this->sentinelConnection([
                'username' => 'app', 'password' => 'app-secret', 'sentinel_check_interval' => 1000, 'sentinel_subscription_timeout' => 0.3,
            ]);

            foreach (['subscribe' => 'unsubscribe', 'psubscribe' => 'punsubscribe'] as $subscribe => $unsubscribe) {
                $publisher = $this->inBackground('usleep(800_000); while ($redis->publish("news", "late") === 0) { usleep(10_000); }');
                $received = [];

                $listener->{$subscribe}('news', static function (string $message) use ($listener, $unsubscribe, &$received): void {
                    $received[] = $message;
                    $listener->{$unsubscribe}('news');
                });

                $this->assertSame(['late'], $received, $subscribe);
                $this->assertBackgroundSucceeded($publisher);
            }

            // INFO, and AUTH, SELECT and CLIENT SETNAME again, on the new master.
            $this->assertTrue($connection->set('key', 'before'));
            $master = Servers::failover();
            Servers::waitUntil(static fn (): bool => Servers::role(Servers::MASTER) === 'slave', 30, 'the old master to be demoted');
            $this->assertTrue($connection->set('key', 'after'));
            $this->assertSame($master, $connection->client()->getPort());

            foreach ($nodes as $port) {
                $this->assertSame([], Servers::node($port)->rawCommand('ACL', 'LOG'), "refused by the node on port {$port}");
            }
        });
    }

    /**
     * The refusal quotes the user's name, which here reads like the error of a demoted master.
     */
    public function test_a_refusal_that_quotes_a_user_named_readonly_is_raised_without_a_retry(): void
    {
        $rules = ['on', '>app-secret', '~*', '&*', '+@all', '-@write', '-subscribe', '-client|setname'];

        $this->withAclUser([Servers::MASTER], 'readonly', $rules, function (): void {
            $user = ['username' => 'readonly', 'password' => 'app-secret'];
            $connection = $this->sentinelConnection($user);

            foreach ([
                'set' => static fn (): mixed => $connection->set('key', 'value'),
                'brpoplpush' => static fn (): mixed => $connection->command('brpoplpush', ['queue', 'reserved', 1]),
                'subscribe' => static fn (): mixed => $connection->subscribe('news', static fn () => null),
                'incr' => static fn (): mixed => $connection->transaction(static fn (Redis $transaction): mixed => $transaction->incr('key')),
            ] as $command => $refused) {
                try {
                    $refused();
                    $this->fail("Expected {$command} to be refused.");
                } catch (RedisException $exception) {
                    $this->assertSame("NOPERM User readonly has no permissions to run the '{$command}' command", $exception->getMessage());
                }
            }

            $this->assertNull($connection->get('key'), 'the connection works on');
            $this->assertOpeningFails(['name' => 'worker'] + $user, "NOPERM User readonly has no permissions to run the 'client|setname' command");
            $this->assertSame([], $this->logger->warnings());
        });
    }

    /**
     * phpredis only answers false, which Laravel drops, as if the handler had unsubscribed.
     */
    public function test_a_subscription_the_user_has_no_permission_for_is_raised(): void
    {
        $this->withAclUser([Servers::MASTER], 'app', ['on', '>app-secret', '~*', '&news', '+@all'], function (): void {
            $connection = $this->sentinelConnection(['username' => 'app', 'password' => 'app-secret']);

            foreach (['subscribe' => 'secrets', 'psubscribe' => 'secrets*'] as $method => $channel) {
                try {
                    $connection->{$method}($channel, static fn () => null);
                    $this->fail("Expected {$method}() to be refused.");
                } catch (RedisException $exception) {
                    $this->assertStringStartsWith('NOPERM', $exception->getMessage());
                }
            }

            $this->assertTrue($connection->set('key', 'value'));
            $this->assertSame('value', $connection->get('key'));
            $this->assertSame([], $this->logger->warnings());
        });
    }

    /**
     * phpredis keeps the channels of a subscription that has ended, so the next one unsubscribes from them first. With
     * the refusal ignored, that one would end at once, and Redis would refuse the connection's next commands.
     */
    public function test_a_refusal_to_unsubscribe_is_raised_by_the_next_subscription_and_the_connection_works_on(): void
    {
        $rules = [...self::APP_USER, '-unsubscribe', '-punsubscribe'];

        $this->withAclUser([Servers::MASTER], 'app', $rules, function (): void {
            foreach (['subscribe' => 'unsubscribe', 'psubscribe' => 'punsubscribe'] as $subscribe => $unsubscribe) {
                $connection = $this->sentinelConnection(['username' => 'app', 'password' => 'app-secret']);
                $listen = static fn () => $connection->{$subscribe}('news', static fn () => $connection->{$unsubscribe}('news'));

                $publisher = $this->inBackground('while ($redis->publish("news", "once") === 0) { usleep(10_000); }');
                $listen();
                $this->assertBackgroundSucceeded($publisher);

                try {
                    $listen();
                    $this->fail("Expected {$unsubscribe} to be refused.");
                } catch (RedisException $exception) {
                    $this->assertSame("NOPERM User app has no permissions to run the '{$unsubscribe}' command", $exception->getMessage());
                }

                $this->assertTrue($connection->set('key', $subscribe));
                $this->assertSame($subscribe, $connection->get('key'));
            }

            $this->assertSame([], $this->logger->warnings());
        });
    }

    /**
     * Redis closes the connection of a subscriber it takes the channel from, so the subscription is retried first.
     */
    public function test_a_subscriber_whose_permission_is_taken_away_gets_the_refusal(): void
    {
        $this->withAclUser([Servers::MASTER], 'app', self::APP_USER, function (): void {
            $child = $this->fork(function (): array {
                $connection = $this->sentinelConnection(['username' => 'app', 'password' => 'app-secret']);
                $raised = null;

                try {
                    $connection->subscribe('news', static fn () => null);
                } catch (RedisException $exception) {
                    $raised = substr($exception->getMessage(), 0, 6);
                }

                return ['raised' => $raised, 'warnings' => count($this->logger->warnings())];
            });

            Servers::waitUntil(static fn (): bool => Servers::subscribers(Servers::MASTER, 'news') > 0, 5, 'the subscription');
            $this->assertTrue(Servers::node(Servers::MASTER)->rawCommand('ACL', 'SETUSER', 'app', 'resetchannels'));

            $this->assertSame(['raised' => 'NOPERM', 'warnings' => 1], $child->result(5));
        });
    }

    public function test_a_sentinel_password_is_sent_and_a_wrong_one_fails_discovery_at_once_naming_every_sentinel(): void
    {
        try {
            foreach (Servers::SENTINELS as $port) {
                $sentinel = Servers::node($port);
                // The sentinels talk to each other too, so each gets the password to present first.
                $this->assertTrue($sentinel->rawCommand('SENTINEL', 'CONFIG', 'SET', 'sentinel-pass', self::SENTINEL_PASSWORD));
                $this->assertTrue($sentinel->rawCommand('ACL', 'SETUSER', 'default', 'resetpass', '>'.self::SENTINEL_PASSWORD));
            }

            $this->assertSame(Servers::MASTER, $this->sentinelConnection(['sentinel_password' => self::SENTINEL_PASSWORD])->client()->getPort());

            $this->assertDiscoveryFails(['sentinel_password' => 'wrong']);
        } finally {
            Servers::reset();
        }
    }

    /**
     * A sentinel user needs one permission: SENTINEL GET-MASTER-ADDR-BY-NAME. AUTH is always allowed.
     */
    public function test_a_sentinel_acl_user_with_only_the_discovery_command_is_enough(): void
    {
        $rules = ['on', '>discovery-secret', '+sentinel|get-master-addr-by-name'];

        $this->withAclUser(Servers::SENTINELS, 'discovery', $rules, function (): void {
            $settings = ['sentinel_username' => 'discovery', 'sentinel_password' => 'discovery-secret'];
            $this->assertSame(Servers::MASTER, $this->sentinelConnection($settings)->client()->getPort());

            $this->assertDiscoveryFails(['sentinel_password' => 'wrong'] + $settings);
        });
    }

    /**
     * The package builds its data-node client with Laravel's own createClient() and sends AUTH, SELECT and CLIENT
     * SETNAME itself, with Laravel's rules: a client it builds is set up as Laravel's is, but for max_retries, which
     * it overrides to 0 on purpose.
     */
    public function test_a_client_the_package_builds_is_set_up_as_laravels_own_but_for_max_retries(): void
    {
        $this->withAclUser([Servers::MASTER], 'app', self::APP_USER, function (): void {
            $this->assertTheClientsMatch(...$this->bothClients(self::PARITY_SETTINGS));
        });
    }

    /**
     * The same with persistent connections, which Laravel's createClient() opens with pconnect() and the persistent ID.
     *
     * Each client gets an ID of its own, unique to the run, so that each reporting the one it was given shows the ID
     * reached pconnect(). The IDs do not keep the sockets apart: with phpredis's pooling, on by default, two live
     * clients never share one, and a released socket goes to the next pconnect() to the same server whatever its ID,
     * with its database and login. Deleting the user afterwards makes Redis close both sockets, so none is left.
     */
    public function test_a_persistent_client_the_package_builds_is_set_up_as_laravels_own(): void
    {
        $run = uniqid('parity-', true);

        $this->withAclUser([Servers::MASTER], 'app', self::APP_USER, function () use ($run): void {
            [$laravels, $packages] = $this->bothClients(
                self::PARITY_SETTINGS + ['persistent' => true],
                ['persistent_id' => "{$run}-laravel"],
                ['persistent_id' => "{$run}-package"],
            );

            $this->assertTheClientsMatch($laravels, $packages);
            $this->assertSame("{$run}-laravel", $laravels->getPersistentID());
            $this->assertSame("{$run}-package", $packages->getPersistentID());
        });

        $this->assertStringNotContainsString('name=parity', (string) Servers::node(Servers::MASTER)->rawCommand('CLIENT', 'LIST'), 'both sockets closed');
    }

    /**
     * Every phpredis option, the database, credentials, timeouts and client name match, but for max_retries.
     */
    private function assertTheClientsMatch(Redis $laravels, Redis $packages): void
    {
        $this->assertSame(0, $this->clientOptions($packages)['OPT_MAX_RETRIES']);
        $this->assertSame(
            array_diff_key($this->clientOptions($laravels), ['OPT_MAX_RETRIES' => true]),
            array_diff_key($this->clientOptions($packages), ['OPT_MAX_RETRIES' => true]),
        );

        foreach (['getDBNum', 'getAuth', 'getTimeout', 'getReadTimeout'] as $getter) {
            $this->assertSame($laravels->{$getter}(), $packages->{$getter}(), $getter);
        }

        $this->assertSame(2, $packages->getDBNum());
        $this->assertSame(['app', 'app-secret'], $packages->getAuth());
        $this->assertSame('parity', $laravels->client('getname'));
        $this->assertSame('parity', $packages->client('getname'));
    }

    /**
     * Run the test with an ACL user on the servers on the given ports, and delete it afterwards.
     *
     * @param  list<int>  $ports
     * @param  list<string>  $rules  The user's ACL SETUSER rules.
     */
    private function withAclUser(array $ports, string $user, array $rules, Closure $test): void
    {
        // Inside the try, so a user created on some servers before one refused it is deleted too.
        try {
            foreach ($ports as $port) {
                $this->assertTrue(Servers::node($port)->rawCommand('ACL', 'SETUSER', $user, ...$rules));
            }

            $test();
        } finally {
            foreach ($ports as $port) {
                Servers::node($port)->rawCommand('ACL', 'DELUSER', $user);
            }
        }
    }

    /**
     * Make the data nodes require a password, and tell the replicas and the sentinels, which connect to them too.
     */
    private function requireADataNodePassword(): void
    {
        foreach ([Servers::MASTER, ...Servers::REPLICAS] as $port) {
            $node = Servers::node($port);
            $this->assertTrue($node->config('SET', 'masterauth', self::PASSWORD));
            $this->assertTrue($node->config('SET', 'requirepass', self::PASSWORD));
        }

        // So a sentinel that reconnects is not refused: its open links stay authenticated, but a new one would fail its
        // checks, and the master could be failed over.
        foreach (Servers::SENTINELS as $port) {
            $this->assertTrue(Servers::node($port)->rawCommand('SENTINEL', 'SET', Servers::SERVICE, 'auth-pass', self::PASSWORD));
        }
    }

    /**
     * @param  array<string, mixed>  $settings
     */
    private function assertOpeningFails(array $settings, string $error): void
    {
        try {
            $this->sentinelConnection($settings);
            $this->fail('Expected opening to fail.');
        } catch (RedisException $exception) {
            $this->assertStringContainsString($error, $exception->getMessage());
        }
    }

    /**
     * @param  array<string, mixed>  $settings
     */
    private function assertDiscoveryFails(array $settings): void
    {
        try {
            $this->sentinelConnection($settings);
            $this->fail('Expected discovery to fail.');
        } catch (SentinelDiscoveryException $exception) {
            foreach (Servers::SENTINELS as $port) {
                $this->assertStringContainsString(Servers::HOST.":{$port} (", $exception->getMessage());
            }

            $this->assertStringContainsString('WRONGPASS', $exception->getMessage());
        }

        $this->assertSame([], $this->logger->warnings(), 'not retried');
    }

    /**
     * A client Laravel builds for a plain connection to the master, and one the package builds for a Sentinel
     * connection, from the same settings and the parity options, through one manager with the package's provider.
     *
     * @param  array<string, mixed>  $settings  Both connections'.
     * @param  array<string, mixed>  $plainOnly  Added to the plain connection's.
     * @param  array<string, mixed>  $sentinelOnly  Added to the Sentinel connection's.
     * @return array{Redis, Redis}
     */
    private function bothClients(array $settings, array $plainOnly = [], array $sentinelOnly = []): array
    {
        $app = $this->application();

        $app['config']->set('database.redis', [
            'client' => 'phpredis',
            'options' => ['prefix' => 'parity:', 'serializer' => Redis::SERIALIZER_PHP]
                + (defined('Redis::COMPRESSION_LZF') ? ['compression' => Redis::COMPRESSION_LZF] : []),
            'plain' => ['host' => Servers::HOST, 'port' => Servers::MASTER] + $plainOnly + $settings,
            'sentinel' => [
                'sentinel_hosts' => self::SENTINEL_HOSTS,
                'sentinel_service' => Servers::SERVICE,
            ] + $sentinelOnly + $settings,
        ]);
        $app->forgetInstance('redis');

        $redis = $app->make('redis');
        $this->assertInstanceOf(RedisManager::class, $redis);

        $plain = $redis->connection('plain');
        $sentinel = $redis->connection('sentinel');
        $this->assertSame(PhpRedisConnection::class, $plain::class, "Laravel's own");
        $this->assertInstanceOf(PhpRedisSentinelConnection::class, $sentinel);

        return [$plain->client(), $sentinel->client()];
    }

    /**
     * Every OPT_* option of the client, by name.
     *
     * @return array<string, mixed>
     */
    private function clientOptions(Redis $client): array
    {
        $options = [];

        foreach ((new ReflectionClass(Redis::class))->getConstants() as $name => $value) {
            if (str_starts_with($name, 'OPT_') && is_int($value)) {
                $options[$name] = $client->getOption($value);
            }
        }

        ksort($options);

        return $options;
    }
}
