# Changelog

All notable changes to this package are documented in this file.

## 0.1.0 - 2026-12-29

The first version, for PHP 8.3 to 8.6, Laravel 13 from 13.46 on, and phpredis 6 from 6.3 on.

- A connection in `config/database.php` goes through Sentinel when it has `sentinel_hosts`. Other connections and Redis Clusters use Laravel's own connector.
- Commands, scans, transactions, pipelines, blocking pops and subscriptions find the new master after a failover and carry on, within a limited number of retries and a deadline.
- An open connection asks the sentinels every second whether the master has moved, so a planned failover loses fewer writes.
- `evalsha()` sends the script with one `EVAL`, so that it also runs when the master changes.
- A database chosen with `select()` is kept after a retry or a failover.
- A subscription that gets no message for `sentinel_subscription_timeout`, 60 seconds by default, checks the master and subscribes again, so it notices one that is gone without closing the connection.
- A sentinel that hangs holds up a new connection for a fifth of `sentinel_timeout`, and the process asks it last from then on.
- A write that may have run is raised as an error rather than sent again, unless `command_retries` allows it. `$mayHaveRun` on `SentinelFailoverException` tells whether the command may have run.
- TLS and credentials for the sentinels, separate from those for the data nodes.
- Misspelled and misplaced settings are refused.
- A `database` that is not a whole number, or that Redis doesn't have, is refused. Laravel would go on in another one, usually 0.
- `PhpRedisSentinel::withoutRetries()` turns the retries off for health checks.
- `PhpRedisSentinel::flushState()` makes the process forget where the master is, for tests that cause a failover.
- `SentinelClientFactory` builds clients for the sentinels from a connection's settings.
- Tested with Laravel Horizon 5.47 and later, with phpredis 6.3 and 6.4, and with Redis 7.2, 7.4, 8.2 and the newest 8.x.

If you installed `dev-main` before this release, move to it with these commands. Without the first one, Composer goes on installing the package from its Git repository.

```bash
composer config --unset repositories.laravel-phpredis-sentinel
composer require tgivslife/laravel-phpredis-sentinel
```
