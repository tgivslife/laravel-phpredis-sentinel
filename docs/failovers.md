# Failovers: what to expect

This page describes what your application sees while the master changes, and what the package can't do for it. The measurements come from a setup with one master, two replicas and three sentinels, on Redis 7.4, with `down-after-milliseconds 5000`.

- [A planned failover](#a-planned-failover)
- [A crash](#a-crash)
- [A master that hangs](#a-master-that-hangs)
- [A network split](#a-network-split)
- [Workers that miss a signal](#workers-that-miss-a-signal)
- [Blocking pops, streams and subscriptions](#blocking-pops-streams-and-subscriptions)
- [Scans](#scans)
- [Transactions, pipelines and WATCH](#transactions-pipelines-and-watch)
- [Commands on `client()`](#commands-on-client)
- [Scripts](#scripts)
- [Sentinels that hang](#sentinels-that-hang)
- [Many workers or requests on one host](#many-workers-or-requests-on-one-host)
- [Time limits](#time-limits)
- [Persistent connections](#persistent-connections)
- [Not supported](#not-supported)

## A planned failover

You start one with `SENTINEL FAILOVER`, for example to update a server. Redis then keeps the old master writable for about 11 seconds. It accepts your commands, and drops what they wrote once it has become a replica.

So an open connection asks the sentinels every `sentinel_check_interval`, a second by default, and moves as soon as more than half of them name the new master. In a test with one connection that wrote every 5 ms, repeated on Redis 7.4 and 8:

| | With the check | Without it |
| --- | --- | --- |
| The connection moved after | 1.2 to 2.2 s | about 12 s |
| Writes lost | 150 to 380 | about 2,100 |
| Commands that failed | 0 | 0 |

A shorter interval helps little, because the sentinels themselves take about a second to agree: with `250`, the connection moved after 1.1 to 1.4 s and lost 170 to 220 writes. A longer one costs more: with `5000`, it took up to 6 s and lost up to 1,100.

Until it moves, a connection also **reads** from the old master. It can see a value that the new master no longer has, and miss one that only the new master has. Code that reads a value and writes back a new one can carry the old state over.

**Redis can refuse those writes instead of losing them.** With `min-replicas-to-write 1`, the old master refuses writes once its replicas have left. The package moves on if the sentinels name another master, and otherwise raises the `NOREPLICAS` error. The new master refuses writes too until a replica has synced, so in a test writes failed for 4.8 seconds.

## A crash

The sentinels wait `down-after-milliseconds` before they call a master down, and then elect a new one. With 5 seconds, that took about 6 seconds in all. Redis's default is 30 seconds.

Now and then an election fails, and the next one starts only after twice the sentinels' `failover-timeout`. With `failover-timeout 10000`, that happened in 1 of 100 crashes, and the new master was named after 26 seconds. With Redis's default of 3 minutes, it takes more than 6 minutes. [Riding out a crash](../README.md#riding-out-a-crash) has settings for that.

With the default retry settings, an operation gives up after about 2 seconds. So operations fail until the election is over, and work again after it. [Patient settings](../README.md#riding-out-a-crash) let a worker wait. Measured with Horizon and a steady stream of jobs:

| What failed | Settings | Dispatches that failed | Longest pause between jobs |
| --- | --- | --- | --- |
| Planned failover | default | 0 of 247 | 3 s |
| Crash of the master | default | 3 of 237 | 9 s |
| Crash of the master | patient | 0 of 234 | 8 s |
| No master for about 40 s | default | 16 of 66 | 54 s |
| No master for about 45 s | patient | 3 of 53 | 115 s |

No accepted job was lost in a crash or an outage, and none ran twice. In the planned failover, 10 jobs that the old master had accepted in its last second were lost.

If no sentinel answers, an operation that needs a new connection fails at once: there is nobody to wait for.

## A master that hangs

A master that stops answering without closing its connections is the hardest case, because a command that was sent has usually run. In a test, a master was busy for 3 seconds, longer than the `read_timeout` of 2 seconds, while processes queued jobs and raised counters. The reply to 211 of those commands was lost, and all 211 had run.

That is why such a write is raised by default. With `command_retries` it is sent again:

| 100 interrupted operations of each kind | By default | With `command_retries: 1` |
| --- | --- | --- |
| Plain Laravel queue | 100 raised, 0 done twice | 0 raised, 100 done twice |
| Counter (`INCR`) | 100 raised, 0 done twice | 0 raised, 100 done twice |
| Horizon, 10 jobs a second | 100 raised, nothing queued | 0 raised, 0 done twice |
| Horizon, jobs back to back | 86 raised | 0 raised, 10 done twice |

Horizon does better because it first writes a record of the job, which is safe to repeat, and a hang usually catches that. Hence the advice to set `command_retries` for Horizon's connection, and not for counters.

A hang shorter than `read_timeout` only makes the command slower.

## A network split

If the network cuts the master off from its replicas and the sentinels, it still accepts writes from every application that reaches it. The sentinels name another master, as after a crash, and all that the old one has accepted since the split is lost, without an error or a warning.

An application that still reaches the sentinels moves within about a second of their naming the new master. One that is cut off together with the old master stays there until the split is over, and with the default settings up to 10 seconds longer. In tests with one connection that queued a job every 5 ms, on Redis 7.4 and 8, every job was lost for:

| Settings of the data nodes | Sentinels within reach | Cut off with the old master for 25 s |
| --- | --- | --- |
| Redis's defaults | 6 s | 32 s |
| `min-replicas-to-write 1` | 6 to 8 s | 10 s |
| `min-replicas-to-write 1` and `min-replicas-max-lag 2` | 1.4 to 3 s | 2.4 s |

With `min-replicas-to-write 1`, the old master refuses writes with the `NOREPLICAS` error once it has heard from no replica for `min-replicas-max-lag`, 10 seconds by default. Don't set that below 2, as replicas report only once a second.

## Workers that miss a signal

PHP 8.4.0 to 8.4.26 and 8.5.0 to 8.5.11 can drop a signal that arrives while a built-in function is about to throw, such as a Redis read that times out. A worker can then run past its job timeout, or ignore a request to stop. PHP 8.4.27 and 8.5.12 fix it, and 8.3 and 8.6 don't have it.

## Blocking pops, streams and subscriptions

- **Blocking pops** wait for as long as you ask, also when that is longer than `read_timeout` and `retry_deadline`.
- **`XREAD`, `XREADGROUP`, `WAIT` and `WAITAOF`** don't get that treatment: keep the time they wait shorter than both `read_timeout` and `retry_deadline`. To wait longer, raise both, on a connection of its own: in an outage, its operations then keep trying for longer too.
- **Subscriptions** have no time limit. `retry_attempts` counts for each failover separately.
- **A master can be gone without closing its connections,** after a power loss or a network split, or when it hangs. A subscription hears nothing then, as on a quiet channel. So after `sentinel_subscription_timeout` without a message, 60 seconds by default, it checks the master and subscribes again. Messages published on a new master before that are missed.
- **The check can come before the election is over.** The subscription then needs [patient settings](../README.md#riding-out-a-crash), as after a crash. In tests with `down-after-milliseconds 30000`, 7 of 24 quiet subscriptions with the default settings ended with an error, and none with patient ones.
- **On a master that is well,** subscribing again took 1 to 2 ms, and a message published in that time is missed. A slow network makes it longer, and so does a sentinel that hangs, by up to `sentinel_timeout`. It only happens on a channel that was quiet for the whole timeout, and a longer one makes it rarer.
- **In a planned failover,** a subscription, or a pop that is waiting, stays with the old master until that closes the connection, after about 11 seconds. Messages published on the new master before that are missed.

## Scans

A cursor only means something to the server that gave it. A scan page that is retried therefore starts again from the beginning, on any retry. No key is skipped, but keys you already have can come back, so don't count them.

- **A loop that runs other commands between pages can skip keys.** If one of those commands moves the connection, the next page takes the old cursor to the new master. Laravel's `Cache::tags(...)->flush()` is such a loop: flush the tags again after a failover.
- **A loop on a master that often stalls for longer than `read_timeout` may never finish,** as each stall starts it over. A larger `COUNT` makes the loop shorter.

## Transactions, pipelines and WATCH

- **With a callback,** `transaction()` and `pipeline()` are replayed whole. Keep other side effects out of the callback.
- **Opened by hand,** they are never retried. Nothing of a transaction is applied, the error is raised, and the next command runs on the new master.
- **A `WATCH`** is protected when you send it through the connection: nothing is retried until it has ended. One that you send on `client()` is only protected if the connection breaks, not if a reply times out.
- **Let an error in a nested transaction through.** A transaction that fails inside a `pipeline()` discards the whole pipeline, as in Laravel. A callback that catches the error loses what it had queued before.
- **`transaction()` can answer `false`** without an error if the master is demoted by hand, with `REPLICAOF`, between its commands and its `EXEC`. Plain Laravel does the same. In a failover run by the sentinels, the old master closes its connections instead, and the transaction is replayed.

## Commands on `client()`

`client()` returns phpredis's own object, and what you send on it bypasses the package. Send commands through the connection instead, which passes on any phpredis method, `rawCommand()` included.

- **Commands on `client()` stay with the old master.** Only a command sent through the connection looks for a new one. In a planned failover, the old master answers a write with `true`, and it is lost. Once that master has been demoted, every call fails with "went away".
- **Calling `client()` each time doesn't help** if nothing else goes through the connection, as it returns the same object. One that you keep, in a property for example, never moves.
- **Nothing on it is retried.**
- **An option that you set on it is gone** once the connection moves. Set it in `options` in the configuration.

## Scripts

`eval()` and `evalsha()` on the connection both take the script itself, and work after a failover too.

An `EVALSHA` that you send with a hash of your own, in a pipeline for example, does not: Redis doesn't replicate the scripts that `SCRIPT LOAD` has loaded. The new master then answers `false`, and nothing has run. Load the script again, or use `eval()`.

## Sentinels that hang

A sentinel that hangs, or whose machine is gone, holds up whoever asks it. A sentinel that is only stopped doesn't: its port refuses at once.

- **Opening a connection, or finding a new master,** takes a fifth of `sentinel_timeout` longer, 0.1 seconds by default.
- **The regular check on an open connection** can take the whole `sentinel_timeout`, once.
- **A process then asks that sentinel last,** so a worker or a command waits only once.
- **Under php-fpm every request starts anew.** If the sentinel is the first in `sentinel_hosts`, every request that uses Redis waits, until it is back or you move it to the end of the list.
- **Sentinels that are far away need a higher `sentinel_timeout`.** If none can answer within a fifth of it, each lookup asks all of them in vain first.

In a test with 20 php-fpm workers and requests that only read one key, that wait cut the throughput from 9,800 to 195 requests a second. A lower `sentinel_timeout` helps if your sentinels are near: with `0.1`, each request waited 0.02 seconds, and there were 905 a second.

## Many workers or requests on one host

Each time a process asks a sentinel, it opens a connection and closes it again. Linux then holds the port back for 60 seconds, and has about 28,000 ports for each sentinel. Once they are all in use, connections fail with an error that says the sentinels `went away`. With three sentinels on other machines and Linux's default settings, one host gets there with about:

- **700 busy workers.** Each asks two sentinels every `sentinel_check_interval`. An idle worker that looks for a job every 3 seconds asks a third as often.
- **1,400 requests a second under php-fpm.** Each request asks one sentinel, even on a `persistent` connection. Without persistent connections, the ports for Redis itself run out first, at about 470 requests a second, as they do with plain Laravel.

These numbers are calculated from a test with 600 ports. If you come near them, set `net.ipv4.tcp_tw_reuse` to `1` on that host, so that Linux uses the ports again sooner. In the test, nothing failed after that. For workers, a longer `sentinel_check_interval` helps too, but then [a planned failover](#a-planned-failover) loses more writes.

## Time limits

`retry_deadline` bounds connecting, TLS and waiting for replies, from the first attempt on. Once it has passed, nothing new is started, but a wait that has begun can end later: in tests, by up to `timeout` for a single command, which is 2 seconds by default.

**A blocking pop can take longer,** as the time it waits comes on top, again for each attempt. In tests on a master that hangs, a pop of 3 seconds failed after 8 to 11 seconds with the default settings, and after 24 seconds with [patient ones](../README.md#riding-out-a-crash). A pop without a timeout waits `read_timeout` at a time, and failed after 7 and 21 seconds.

It doesn't bound **DNS**. A name server that doesn't answer holds up each lookup for as long as the system's resolver waits, often 10 seconds. The names in `sentinel_hosts` are looked up every time a sentinel is asked, so use IP addresses there, or a local caching resolver.

**With phpredis 6.3, a `pipeline()` of scripts or raw commands** can take longer too. On a master that hangs, it waits up to `read_timeout` for each of them.

**A slow command fails on a healthy master too,** once it has taken as long as `read_timeout` or `retry_deadline`, whichever is shorter. Redis finishes it all the same.

**A slow read is sent again too,** because a slow master looks like one that hangs. Redis runs it each time, and answers nobody else meanwhile. In tests with `read_timeout` 2, a read of 3 seconds ran twice with the default settings and five times with [patient ones](../README.md#riding-out-a-crash), and failed all the same. With patient ones, a read of 4.5 seconds kept a healthy master so busy that the sentinels replaced it each time, with `down-after-milliseconds 5000`. So run `KEYS` on many keys, or `HGETALL` on a large hash, on a connection whose `read_timeout` and `retry_deadline` are both longer than that takes.

**A script that runs too long costs you the master,** and what it wrote. While it runs, Redis doesn't give the sentinels a proper answer. After `down-after-milliseconds` they take the master for down and name another one. In tests with scripts of 7 seconds and `down-after-milliseconds 5000`, that happened every time:

- **With the default `read_timeout`,** `eval()` failed after 2 seconds, but the script ran on.
- **With a `read_timeout` and `retry_deadline` longer than the script,** the sentinels stopped a script that had only read, and `eval()` answered `false`. One that had written ran to its end and gave its normal answer, but the new master didn't have what it wrote.

So keep scripts well below `down-after-milliseconds`.

## Persistent connections

`persistent` works as in Laravel, with two things to know:

- **Set `database` on every persistent connection.** phpredis pools the sockets, and one that another connection used comes with the database it had selected.
- **Leave `redis.pconnect.pooling_enabled` on,** which is the default. Without the pool, connections with the same `persistent_id` share one socket, and closing it for one of them can crash PHP in another.

## Not supported

- **Reading from replicas.** Every command goes to the master.
- **Octane with Swoole, and other servers that run several requests at once in one process.** Nothing is tested there, and `withoutRetries()` applies to the whole process.
- **Other Redis clients.** There is no Predis version, and no fallback to it.
- **Lowering `error_reporting` below Laravel's level.** phpredis reports some failed writes only as a PHP notice, or as a warning from PHP 8.6 on, and Laravel turns either into an exception. Where they are switched off, such a write answers `false`.
