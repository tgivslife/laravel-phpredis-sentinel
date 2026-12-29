# Laravel PhpRedis Sentinel

Redis Sentinel support for Laravel, using the PhpRedis extension.

Laravel's `phpredis` client connects to one address. After a failover, that address belongs to the old master. This package asks your sentinels which node is the master, connects to it, and finds the new one when it changes, inside the command that failed. Your code goes on using `Redis`, the cache, sessions, queues and Horizon as before.

> **Status:** pre-release. The package is not on Packagist yet, and its API can still change. See the [changelog](CHANGELOG.md).

- [Requirements](#requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Queues and Horizon](#queues-and-horizon)
- [What happens in a failover](#what-happens-in-a-failover)
- [Subscriptions](#subscriptions)
- [Health checks](#health-checks)
- [Errors and logs](#errors-and-logs)
- [Testing your application](#testing-your-application)
- [What you can rely on](#what-you-can-rely-on)
- [Development](#development)

## Requirements

- PHP 8.3 to 8.6
- Laravel 13, from 13.46 on
- The `redis` extension (phpredis) 6, from 6.3 on. PHP 8.6 needs 6.4 or later, or a 6.3 package patched for it, such as the one from [packages.sury.org](https://packages.sury.org/php/)
- Redis with Sentinel; the package is tested with Redis 7.2, 7.4, 8.2 and the newest 8.x

Use PHP 8.3, 8.4.27 or later, 8.5.12 or later, or 8.6 for queue workers. Other 8.4 and 8.5 releases can [lose a signal](docs/failovers.md#workers-that-miss-a-signal).

## Installation

Until the first release, install the package from its repository:

```bash
composer config repositories.laravel-phpredis-sentinel vcs https://github.com/tgivslife/laravel-phpredis-sentinel
composer require tgivslife/laravel-phpredis-sentinel:dev-main
```

Laravel discovers the service provider. There is no configuration file to publish.

## Configuration

Add `sentinel_hosts` to a connection in `config/database.php`, and it goes through Sentinel:

```php
'redis' => [

    'client' => env('REDIS_CLIENT', 'phpredis'),

    'options' => [
        'prefix' => env('REDIS_PREFIX', 'laravel-database-'),
    ],

    'default' => [
        'sentinel_hosts' => env('REDIS_SENTINEL_HOSTS'),
        'sentinel_service' => env('REDIS_SENTINEL_SERVICE', 'mymaster'),
        'username' => env('REDIS_USERNAME'),
        'password' => env('REDIS_PASSWORD'),
        'database' => env('REDIS_DB', '0'),
    ],

    'cache' => [
        'sentinel_hosts' => env('REDIS_SENTINEL_HOSTS'),
        'sentinel_service' => env('REDIS_SENTINEL_SERVICE', 'mymaster'),
        'username' => env('REDIS_USERNAME'),
        'password' => env('REDIS_PASSWORD'),
        'database' => env('REDIS_CACHE_DB', '1'),
    ],

],
```

```ini
REDIS_SENTINEL_HOSTS=10.0.0.1:26379,10.0.0.2:26379,10.0.0.3:26379
```

- **Every connection needs the keys.** Laravel uses `default` and `cache` out of the box. Connections without `sentinel_hosts`, and Redis Clusters, work exactly as before.
- **List every sentinel, each once.** An open connection moves to a new master once more than half of the listed sentinels name it. One listed by name and again by IP address counts twice.
- **The client has to be `phpredis`.** A `sentinel_` key under another client is refused, and so is one in a place where the package doesn't read it.
- **The master's address has to be reachable.** The sentinels hand out the address they know the master by, which can be an internal one in Docker or Kubernetes. If a connection can't reach it, the error names it.

A connection with a `sentinel_hosts` key is always a Sentinel connection: an empty value is an error, not a standalone connection. If some environments have no Sentinel, leave the key out there:

```php
$sentinel = env('REDIS_SENTINEL_HOSTS') === null ? [] : [
    'sentinel_hosts' => env('REDIS_SENTINEL_HOSTS'),
    'sentinel_service' => env('REDIS_SENTINEL_SERVICE', 'mymaster'),
];

// ...

'default' => [
    ...$sentinel,
    'host' => env('REDIS_HOST', '127.0.0.1'),
    'port' => env('REDIS_PORT', '6379'),
    'database' => env('REDIS_DB', '0'),
],
```

### Sentinel settings

Set these on the connection itself, not in `options`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `sentinel_hosts` | required | The sentinels: a comma-separated string or an array of `host` or `host:port`. The port is 26379 when left out. An IPv6 address with a port needs brackets: `[fd00::1]:26379`. URLs are refused: TLS and passwords have settings of their own. |
| `sentinel_service` | `mymaster` | The name the sentinels know the master by. |
| `sentinel_username`, `sentinel_password` | none | Credentials for the sentinels. The password can be used alone. |
| `sentinel_timeout` | `0.5` | How long to wait for a sentinel to connect, and again to answer, in seconds. Each gets a fifth of it at first, and all of it only if half of them or more don't answer. See [Sentinels that hang](docs/failovers.md#sentinels-that-hang). |
| `sentinel_check_interval` | `1000` | How often an open connection asks whether the master has moved, in milliseconds. `0` turns the check off. |
| `sentinel_subscription_timeout` | `60` | How long a subscription waits for a message before it checks the master and subscribes again, in seconds. |
| `sentinel_scheme`, `sentinel_context` | none | TLS to the sentinels: see [TLS](#tls). |
| `retry_attempts` | `3` | How many times a failed operation is retried. |
| `retry_delay` | `500` | The wait before each retry, in milliseconds. |
| `retry_deadline` | `5000` | The time limit for one operation, in milliseconds. It covers the first attempt too, so a command that takes longer fails, even on a healthy master. A blocking pop [can take longer](docs/failovers.md#time-limits). `0` removes the limit. |

A misspelled `sentinel_` or `retry_` key is refused, rather than ignored.

### Laravel's settings

Laravel's own settings work as on any other connection, with these differences:

| Setting | On a Sentinel connection |
| --- | --- |
| `host`, `port` | Ignored: the sentinels name the master. In `options` they are refused. |
| `url` | Its host and port are ignored. Its username, password, database and scheme still apply, and replace the connection's own. The scheme can turn [TLS](#tls) on or off. |
| `timeout`, `read_timeout` | `2.0` seconds by default. They have to be positive: `0` and `-1` are refused. To wait longer than `retry_deadline`, raise that too. A blocking pop and a subscription wait longer on their own. |
| `database` | Has to be a whole number, and a database that Redis has. Where Laravel would go on in another one, usually `0`, the connection doesn't open. A `null` in `options` doesn't replace the connection's own. |
| `scheme` | Has to be one that PHP supports, such as `tls`. `rediss` is refused. An empty one counts as not set, so in `options` it doesn't turn off the connection's TLS. |
| `max_retries` | Ignored, along with the `backoff_` settings. phpredis would reconnect to the old master. |
| `command_retries` | How many times a write that [may have run](#writes-that-may-have-run) is sent again, `0` by default. |

### Passwords and ACL users

The data nodes and the sentinels have separate credentials: `username` and `password` for the nodes, `sentinel_username` and `sentinel_password` for the sentinels. `sentinel_password` is sent exactly as written, spaces included.

On the sentinels, an ACL user for the package needs one command:

```
ACL SETUSER laravel on >secret +sentinel|get-master-addr-by-name
```

On the data nodes, the user needs these commands besides what your application runs:

```
ACL SETUSER laravel +info +ping +select +discard +unwatch +client|setname +echo +unsubscribe +punsubscribe
```

- Without `INFO`, the connection works until a failover, and then can't move to the new master.
- `DISCARD` is for transactions, `UNWATCH` for `watch()`, `CLIENT SETNAME` for a connection with a `name`, `ECHO` for a `persistent` one, and `UNSUBSCRIBE` and `PUNSUBSCRIBE` for subscriptions. Leave out what you don't use.
- `evalsha()` needs `EVAL`, as the package sends the script itself.

Redis doesn't replicate its users, so give every data node the same one, replicas included. If the data nodes require a password, the sentinels need it too (`sentinel auth-pass`).

### TLS

TLS is configured separately for the data nodes and for the sentinels:

```php
'default' => [
    'sentinel_hosts' => env('REDIS_SENTINEL_HOSTS'),

    'sentinel_scheme' => 'tls',
    'sentinel_context' => ['cafile' => '/etc/ssl/redis-ca.pem'],

    'scheme' => 'tls',
    'context' => ['cafile' => '/etc/ssl/redis-ca.pem'],
],
```

The contexts take PHP's [SSL context options](https://www.php.net/manual/en/context.ssl.php). Without one, the certificate is checked against the system's certificate authorities.

If the connection has a `url`, the scheme in it decides for the data nodes. `rediss://` turns TLS on. `redis://` turns it off, even next to `'scheme' => 'tls'`, and the password then goes out unencrypted.

If your data nodes or sentinels have IPv6 addresses, set `peer_name` in their context to a name that all their certificates share, such as `'peer_name' => 'redis.example.com'`. PHP can't match a certificate with an IPv6 address, so without it the connection fails.

## Queues and Horizon

Give the queue a connection of its own, so that you can tune its retries separately:

```php
// config/database.php, under 'redis'
'queue' => [
    'sentinel_hosts' => env('REDIS_SENTINEL_HOSTS'),
    'sentinel_service' => env('REDIS_SENTINEL_SERVICE', 'mymaster'),
    'username' => env('REDIS_USERNAME'),
    'password' => env('REDIS_PASSWORD'),
    'database' => env('REDIS_DB', '0'),
    'command_retries' => 1,
],

// config/queue.php, under 'connections'
'redis' => [
    'driver' => 'redis',
    'connection' => 'queue',
    'queue' => env('REDIS_QUEUE', 'default'),
    'retry_after' => (int) env('REDIS_QUEUE_RETRY_AFTER', 90),
    'block_for' => null,
],

// config/horizon.php
'use' => 'queue',
```

Horizon copies the connection named in `use`, with its Sentinel settings, into one of its own called `horizon`. Don't define a connection with that name yourself.

**Make your jobs safe to run twice.** Redis replicates asynchronously, so a failover can lose a job that was dispatched in its last second or two, and can run a job again that finished then. In a [network split](docs/failovers.md#a-network-split), that can be many seconds more. No client can prevent that.

### Riding out a crash

With the default settings, an operation gives up about 2 seconds after the master crashed. That suits web requests. The sentinels need longer to name a new master: first their `down-after-milliseconds` has to pass, 30 seconds by default, and then they hold an election.

A worker can wait for that. Make `retry_deadline` a few seconds longer than `down-after-milliseconds`, and allow enough attempts to fill it. These settings are for sentinels with `down-after-milliseconds 5000`:

```php
'retry_attempts' => 100,
'retry_delay' => 250,
'retry_deadline' => 15000,
'command_retries' => 100,
```

- They apply to every process that uses the connection, so a web request that dispatches a job waits too. If your workers run in a container of their own, set the values through environment variables.
- If your cache is in Redis too, give its connection the three `retry_` settings as well, in your workers. Between jobs, a worker reads Laravel's restart signal from the cache, and stops with an error if that fails. Leave `command_retries` out there, as it can raise the cache's counters twice.
- Run `queue:work` under a process manager in any case, so that a worker that stops is started again. Horizon does that itself.
- Keep a job's `timeout` well below `retry_after`, with room for `retry_deadline` in between.
- Don't use them for reads that take longer than `read_timeout`: they are sent again and again, which can overload Redis. See [Time limits](docs/failovers.md#time-limits).
- After a long outage, Horizon can take up to a minute to start processing again: that is how long it waits with a worker that failed to start twice in a row.
- `horizon:terminate` finds Horizon only by a record that is less than about 14 seconds old. During an outage longer than that, or just after one, it can say `No processes to terminate`, exit without an error, and leave Horizon running. In a deploy script, run it again if you see that message, or let your process manager restart Horizon.

**Now and then an election fails,** because the sentinels vote for different candidates. The next one starts only after twice their `failover-timeout`, which is 6 minutes with Redis's default of 3 minutes. With `failover-timeout 10000`, that happened in 1 of 100 crashes in our tests, and the new master was named after 26 seconds instead of 6.

The settings above give up before that. To ride it out as well, lower `failover-timeout` on the sentinels. Then make `retry_deadline` a few seconds longer than `down-after-milliseconds` plus twice that value, and raise `retry_attempts` and `command_retries` to match. For `5000` and `10000`, `'retry_deadline' => 30000` with `120` for each of the other two is enough.

## What happens in a failover

The package retries an operation that failed because the master went away or was demoted. Before each retry, it asks the sentinels for the master again.

- **In a planned failover,** connections move to the new master within about two seconds, usually without an error. Writes that the old master accepts in that time are lost.
- **In a crash,** operations fail once their retries run out, until the sentinels have named a new master.

This holds for commands sent through the connection. Those sent on `client()`, phpredis's own object, stay with the old master: see [Commands on `client()`](docs/failovers.md#commands-on-client).

[Failovers: what to expect](docs/failovers.md) has the measurements, and the limits for scans, transactions, reads and persistent connections.

### Writes that may have run

When a connection breaks, the reply to a command can be lost. Nobody can tell then whether Redis ran it. The package sends such a command again only if that does no harm:

- **Sent again:** reads, blocking pops, and writes that are safe to repeat, such as `del`, `mset` and a `set` without options. So is every command that surely did not run.
- **Raised as an error:** any other write, such as `incr`, `Cache::put()` or a job being queued. So are scripts, raw commands, and a `pipeline()` or `transaction()` that may have run, even if it only reads.

That error doesn't mean the write was not done, so code that catches it and tries again can do it twice. `$mayHaveRun` on the exception tells: if it is `false`, Redis surely didn't run the command that failed. Others before it, in the same dispatch for example, may have run all the same. And if a listener of Laravel's Redis events, or a callback given to `transaction()` or `pipeline()`, runs a command on a Sentinel connection itself, the exception can be about that command rather than yours.

Set `command_retries` to send these writes again too, as with Laravel's own connections. It is worth it for the connection Horizon uses: without it, a Redis that hangs for longer than `read_timeout` makes dispatches fail. Use `1` with the default retry settings, and as many as `retry_attempts` with patient ones.

### Transactions and pipelines

`transaction()` and `pipeline()` with a callback are replayed whole, so the callback can run more than once. What you open by hand, with `multi()`, `watch()` or a `pipeline()` without a callback, is never retried: the error is raised, and the next command runs on the new master.

## Subscriptions

A subscription carries on after a failover, as long as its retries last until the sentinels have named a new master. In a planned failover they do. After a crash the default ones usually run out, and the subscription ends with a `SentinelFailoverException`: use [patient settings](#riding-out-a-crash), or a supervisor that starts it again. A subscription has no deadline, so `retry_attempts` times `retry_delay` has to be longer than the sentinels need.

Messages published while it reconnects are missed, as Redis doesn't keep them. It also reconnects, within a few milliseconds, whenever no message has come for `sentinel_subscription_timeout`. That is how it notices a master that is gone without having closed the connection.

To end one, call `unsubscribe()` or `punsubscribe()` on the connection, never on `client()`, where phpredis can hang:

```php
use Illuminate\Support\Facades\Redis;

$redis = Redis::connection();

$redis->subscribe(['orders'], function (string $message) use ($redis) {
    if ($message === 'stop') {
        $redis->unsubscribe(['orders']);
    }
});
```

Pass the name you subscribed with. The channel that the callback gets as its second argument has the key prefix in front of it.

An exception in the callback ends the subscription too, and is raised. Don't call `exit()` in the callback: phpredis hangs on it.

## Health checks

A health check should report that Redis is down, not wait for it to come back. `withoutRetries()` turns the package's retries off for a callback, in the whole process:

```php
use Illuminate\Support\Facades\Redis;
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;

PhpRedisSentinel::withoutRetries(fn () => Redis::connection()->ping());
```

Leave `sentinel_check_interval` on for a connection you check. With `0`, a check in a long-lived process can stay on the old master after a planned failover, and pass or fail wrongly.

To look at the sentinels themselves, build clients from a connection's own settings:

```php
use Tgi\LaravelPhpRedisSentinel\Discovery\SentinelClientFactory;

$config = config('database.redis.default');
$sentinels = new SentinelClientFactory;

foreach ($sentinels->parseHosts($config['sentinel_hosts']) as [$host, $port]) {
    $master = $sentinels->make($host, $port, $config)->getMasterAddrByName($config['sentinel_service']);
}
```

## Errors and logs

| Exception | When |
| --- | --- |
| `SentinelFailoverException` | The retries ran out, or a write may have run and is not sent again. `$mayHaveRun` tells whether the command [may have run](#writes-that-may-have-run), and `getPrevious()` has the last failure. |
| `SentinelDiscoveryException` | No sentinel answered. The message names each one that was tried. |
| `SentinelConfigurationException` | A setting can't be used. The message names it. |

The first two are `RedisException`s, so code that catches those keeps working. Any other Redis error is raised as phpredis raised it.

Each retry logs a warning to your default log channel. It says what failed, and whether the command may have run:

```
Redis sentinel connection [default]: retryable failure (attempt 1/3, 0ms elapsed), get did not run, rediscovering master: Connection lost
```

A connection that moves to a new master without a failure logs an info line instead:

```
Redis sentinel connection [default]: the master has moved, continuing on 10.0.0.2:6379
```

The time the channel takes counts towards `retry_deadline`, so a slow one leaves less for the retries. An error in it is ignored, so that it doesn't stop a recovery.

## Testing your application

The package remembers the master's address for the whole process, so also from one test to the next. If your tests cause a failover, or start Redis at another address, let it forget that in between. Otherwise the next test starts on the old master, and can read old data there or log a retry:

```php
use Tgi\LaravelPhpRedisSentinel\PhpRedisSentinel;

protected function tearDown(): void
{
    PhpRedisSentinel::flushState();

    parent::tearDown();
}
```

A connection that is already open doesn't change. Laravel builds a new application for each test, which opens its own.

## What you can rely on

Until version 1.0, a new minor version, such as 0.2, can change anything. The [changelog](CHANGELOG.md) says what, and Composer doesn't install it for `^0.1`. A patch version, such as 0.1.1, keeps:

- the settings in this README, with their meaning and their defaults
- the public methods of the classes marked `@api`: `PhpRedisSentinel`, `SentinelClientFactory` and the service provider
- the three exceptions above, the classes they extend, `$mayHaveRun` on `SentinelFailoverException`, and `$anySentinelAnswered` on `SentinelDiscoveryException`, which tells whether any sentinel answered
- the connection's `unsubscribe()` and `punsubscribe()`, and its parent class, Laravel's `PhpRedisConnection`

Anything else can change in any version: the texts of errors and logs, protected members, and classes marked `@internal`. No class is final, so you can extend them all, but an update can then break your code.

## Development

```bash
composer install
composer test        # composer validate, Pint, PHPStan, and the tests that need no server
composer lint        # apply Pint's formatting
```

The other tests run on Linux against real servers, which they stop, pause and fail over. Docker provides both:

```bash
composer servers:reset      # start the servers, or bring them back to their first state
composer test:integration
composer test:horizon
composer servers:stop
```

The servers run Redis 7.4. Set the environment variable `REDIS_VERSION` for all of these commands to use another version: `7.2`, `8.2`, or `8` for the newest 8.x. The tests run on phpredis 6.3.0, the lowest version supported. `PHPREDIS_VERSION` sets another: `6.4.0`, or `stable` for the newest. They run on PHP 8.5, and `TEST_PHP_VERSION` sets another: `8.6`, which needs phpredis 6.4.0 or later.

Laravel Horizon requires `ext-pcntl` and `ext-posix`. `composer.json` declares both as platform overrides, for this package's development install only, so that `composer install` works on Windows too.

[How it works](docs/how-it-works.md) explains why the package behaves as it does.

Report bugs in the [issues](https://github.com/tgivslife/laravel-phpredis-sentinel/issues). Report a security problem by email instead, to the address in `composer.json`.

## License

MIT. See [LICENSE.md](LICENSE.md).
