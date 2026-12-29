# How it works

This page explains why the package behaves as it does, for anyone who changes it or wonders about a behaviour. You don't need it to use the package: the [README](../README.md) says how to do that, and [Failovers: what to expect](failovers.md) what your application sees.

- [Choosing the connector](#choosing-the-connector)
- [Opening a connection](#opening-a-connection)
- [Finding the master](#finding-the-master)
- [Noticing that the master has moved](#noticing-that-the-master-has-moved)
- [Retrying](#retrying)
- [Errors](#errors)
- [Running a command](#running-a-command)
- [Transactions, pipelines and WATCH](#transactions-pipelines-and-watch)
- [Replies left unread](#replies-left-unread)
- [Blocking pops](#blocking-pops)
- [Subscriptions](#subscriptions)
- [Settings](#settings)

## Choosing the connector

`PhpRedisSentinelServiceProvider` puts `PhpRedisTopologyConnector` behind Laravel's `phpredis` client. It does so with a container extender rather than a resolving callback, for three reasons:

- It runs before the Redis manager is cached, so a refused configuration is refused every time the manager is resolved.
- It never matches phpredis's own `Redis` class.
- It applies at once to a manager that is already resolved.

Nothing is read or opened until the manager is first resolved, and a connection opens only when it is used. An `extend('phpredis', ...)` registered later, by the application or another package, replaces this one.

A connection with `sentinel_hosts` goes to the Sentinel connector. Every other connection, and every Cluster, goes to Laravel's own. `sentinel_hosts` selects Sentinel even when it is null or empty, so that a bad value fails as a configuration error instead of opening a standalone connection.

A `sentinel_` key is refused wherever the package does not read it, so a misspelled `sentinel_hosts`, or one in another case, cannot open a standalone connection either. The `retry_*` keys are left alone there, because a block shared with a Sentinel connection may carry them.

When `database.redis.client` is not `phpredis`, the package's connector never runs, and Predis would open a standalone connection to the block's host and port without a word. So the provider refuses any `sentinel_` key then. Laravel reads a missing `client` as `phpredis`, but not a null one, and the provider does the same. Its messages name the place and the client, so that one attempt is enough to set both right.

## Opening a connection

The [settings](#settings) are checked before anything is contacted. After that, opening the connection runs in the retry loop like any command: php-fpm reconnects on every request, so a request that arrives during an election fails while connecting and never reaches a command.

**The client.** It is built by Laravel's own `createClient()`, so authentication, database, prefix and client options work as on a standalone connection. Three settings are held back, and the connector sends their commands itself: AUTH, SELECT and CLIENT SETNAME. That way each one waits at most as long as the deadline has left. The rules are copied from `createClient()`, and the replies are ignored, as Laravel ignores them, except for a `SELECT` that Redis refuses: see [Settings](#settings). The commands are sent after the local options are set rather than among them, which changes nothing: their arguments are never serialized, compressed or prefixed.

**The role check.** After a rediscovery, and as soon as two sentinels name different nodes, the node has to report `role:master`. Sentinels switch before the old master has finished demoting, and a replica answers reads, so the mistake would otherwise stay hidden until the next write. A first connection skips the check, so the normal case costs nothing.

**phpredis's own reconnects are turned off** (`max_retries` is 0, whatever is configured). phpredis would reconnect a socket that was closed while idle to the same address, which after a planned failover is the demoted master. Without its reconnects, the close fails the next command, and the retry rediscovers. The setting is overridden because Laravel's stock configuration sets 3, which cannot be told from a chosen 3.

**Rediscovery.** Laravel gives a connection a closure that pins the address it started with, after a failover the old master's. The package's closure asks the sentinels again. Given the client in use, it hands that one back if its node is still the master, which tells the connection whether the master has moved.

**Addresses in `options` are refused.** Both options arrays are merged over the connection, so a `host` or `port` there would replace the master the sentinels name.

## Finding the master

`MasterResolver` asks the configured sentinels in order. The next one is asked only when another address is needed, and the search stops at the first node that can be used, so most often one sentinel is asked. A sentinel that was cut off during a failover goes on naming the old master, and the next one may know better.

A sentinel that doesn't answer, or doesn't know the service, is skipped. When none names a master, the error lists every host that was tried, and records whether any of them answered. That tells an election, which is worth a retry, from an outage, which is not. When they name one that can't be used, the error has its address: it is in no setting, and phpredis doesn't say where a connect failed. Under a deadline, each sentinel gets at most the time that is left, and the rest are listed as not tried.

**A sentinel that hangs should cost little.** Each one gets a fifth of `sentinel_timeout` at first, and all of it only if no usable master is found and at least half have not answered by then. A short timeout alone would fail a connection whenever all of them stall for a moment, since no answer at all isn't retried. And if only one answers, it may be the one that is wrong. One that did not answer is asked last from then on, by every lookup and check of the process with the same settings. Under php-fpm that lasts for one request, as there is nothing the processes share.

**The address is cached for the process,** so the connections of one request pay for one round trip. Only a node whose client was opened is cached, and it is dropped when a client of it fails. A stale entry therefore costs one failed attempt, after which the retry rediscovers. There is no cache across processes, by design.

**The cache key** holds the service, the sentinels' addresses, and a hash of their credentials and TLS settings. A cache hit asks no sentinel, so connections that differ only in those must not share an entry: one with a wrong password or certificate would work until its first rediscovery, in the middle of a failover. Only a hash goes into the key, never the values. The TLS context is hashed as it is written, so two ways of writing the same options cost one more discovery.

**Credentials for the sentinels** follow Redis 6.2 and later: a username with a password, or the password alone. A username alone is refused. It authenticates nothing, and talking to the sentinels anonymously would only surface once an ACL is enforced. The password is sent as written, so spaces count.

**TLS to the sentinels** is configured apart from the data nodes' `scheme` and `context`, as the two often differ. `sentinel_scheme` goes before the host, and `sentinel_context` becomes the `ssl` option. The scheme has to be one that PHP supports, because `RedisSentinel` reports an unknown one as "went away", like a sentinel that is down. It reports a failed TLS handshake the same way, so the error adds a hint when every sentinel went away and TLS is configured.

## Noticing that the master has moved

After a planned failover, Redis lets the old master take writes for about 10 seconds more, and drops them when it becomes a replica. Only then does it close its clients, which is the first they hear of it. So a connection that is held open asks the sentinels every `sentinel_check_interval`, a second by default, whether the master has moved. With 0 it never asks.

- **A majority decides.** A node counts as the master once more than half of the configured sentinels name it; an entry listed twice counts once. A failover takes that many too, and no sentinel goes back to an older master, so an outdated one cannot take a connection back.
- **The check is cheap.** It delays the command it runs before by one `sentinel_timeout` at most, opening the new client included. After a slow check the next one comes later, so that checks take at most a twentieth of the process's time. A sentinel that did not answer is asked last from then on.
- **It is shared.** One check serves every connection of the process with the same settings. Connections with a different `sentinel_timeout` have a check each, or the first one opened would decide how long the others wait.
- **A failed check changes nothing.** The connection stays where it is until the next check is due.

The connection doesn't ask while something belongs to its client: a transaction, pipeline or `WATCH` opened by hand, or a subscription.

**A health check asks too,** inside `PhpRedisSentinel::withoutRetries()`, since a master that has moved is not a failure. Otherwise it would pass on the old master until that is demoted, and then fail once, although Redis is well. A check that opens a new connection each time would never leave the old master, as the process keeps the master's address.

**Leaving the old client.** phpredis knows of a `WATCH` that was sent on the client itself, which the connection cannot see, but it reports the loss only once it finds the socket closed. So the old master is asked to close it (`QUIT`) and given a moment to do so. If a `WATCH` was lost, phpredis's own error is raised.

## Retrying

`SentinelRetryPolicy` runs both opening a connection and every command. `retry_attempts` limits the number of retries and `retry_deadline` the total time. The deadline is the limit that matters: one attempt against a dead master can cost a connect timeout, a read timeout, and a round of every sentinel.

**The deadline is one instant,** handed down into every socket wait, so that each phase measures what is left when it starts. Every attempt, the first included, runs with its read timeout cut to that. Once it has passed, the package starts nothing new: no attempt, rediscovery, sentinel probe or setup command. It cannot cut short a wait that is already under way, or work inside phpredis such as DNS, TCP and TLS setup. So a recovery can end after the deadline. For a single command, that was by up to `timeout` in tests, 2 seconds by default: phpredis reconnects a closed client with the whole `timeout`, and that can begin just before the deadline. It happened when packets were dropped, and over TLS also when the master hung. No maximum is promised.

**Waiting by design is not recovery time.** A blocking pop's deadline moves later by its wait, again for each attempt, so only its headroom is cut. An attempt that fails before the wait is over moves it only by the time it took. If rebuilding the client has used up so much that the whole wait no longer fits, the pop is given up, since even an empty wait would end in an error. A subscription has no deadline at all: it lasts as long as the process, and would have spent one before its first failover. Its attempts are counted anew after an attempt that lasted longer than the whole deadline, and at least a second, since that one had been working. Otherwise a subscriber would survive only `retry_attempts` failovers in its lifetime. A misjudgement costs one retry at most. Ordinary commands never qualify: one that runs that long and then fails is what the deadline exists to stop.

**One warning per retry.** For a command, it says whether the failed attempt may have run. A rediscovery that fails is named in the next warning, or in the final error, rather than on a line of its own.

**The log cannot stop a recovery.** An error it raises is dropped. Raised to the caller, it would leave the connection on the client it lost, and every later command would fail too. Nothing is logged while a record is being written, on any connection, as a listener of the log may use the connection that is failing, for example to queue a job, and would be called again for its own failure, without end. The time it takes does count towards the deadline, which is a promise to the caller, and the log may be slow because of the same outage.

### What counts as a failover

A failure is retried when its message contains one of the fragments in `SentinelRetryPolicy`. They include every one that Laravel's `PhpRedisConnection::command()` recovers from, except the two that only a Cluster gives. Some need an explanation:

| Fragment | Where it comes from |
| --- | --- |
| `instance state changed` | The `UNBLOCKED` error a demoted master gives its blocked clients |
| `actively refused`, `did not properly respond` | Windows, for a refused and an unanswered connect |
| `connection timed out`, `operation timed out` | An unanswered connect on glibc (Debian) and on musl (Alpine) |
| `no route to host`, `host is unreachable` | An unreachable host, on glibc and on musl |
| `network is unreachable`, `network unreachable` | An address without a route to it, on glibc and on musl, such as an internal one that a sentinel hands out |
| `cannot assign requested address`, `address not available` | An IPv6 address where IPv6 is turned off, or no local port left to connect from, on glibc and on musl |
| `handshake timed out` | PHP, for a server that accepts a TLS connection and then hangs |
| `bytes failed with errno=` | PHP, for a send that failed, whatever the cause. A server does not run a command it got half of |
| `:bad length` | OpenSSL, for a send on a TLS socket where a longer one was cut off, which PHP did not report |

**An error reply has to begin with the right code too:** `READONLY`, `MASTERDOWN`, `LOADING` or `UNBLOCKED`. Its text can hold a fragment by chance: a `NOPERM` quotes the user's name, which may be `readonly`, and a script words its errors as it likes. The reply is known by the code in capitals that it begins with. Redis asks scripts to give their errors one too, and an error without a code is still judged by its text. phpredis has two messages that begin like one, `AUTH failed while reconnecting` and `SELECT failed while reconnecting`, and those are retried.

Two messages are left out on purpose:

- `Failed to enable crypto` names no cause, and a TLS setup that is refused reads the same as a server that closed the connection.
- `NOREPLICAS` comes from a new master too, until a replica has synced. That can outlast any budget, so a retry would only add the deadline to every write. It is retried in one case only: see [NOREPLICAS](#noreplicas).

phpredis reports some failed sends as a PHP notice, or as a warning from PHP 8.6 on. Laravel's error handler turns either into an `ErrorException`, so those are judged by their message too.

## Errors

The package's own errors about Redis and the sentinels are `RedisException`s. Laravel's `command()` declares that type, and callers guard their Redis work with it.

- **`SentinelFailoverException`**: the retry budget was spent, or a write may have run and is not sent again. The message says which, `$mayHaveRun` tells whether any attempt may have run, and `previous` holds the last failure. There is no previous when the budget was spent before any attempt failed, for example on rebuilding a client. If that rebuild found no sentinel answering, its error is the previous.
- **`SentinelDiscoveryException`**: no usable master was found. `$anySentinelAnswered` tells the two cases apart. If no sentinel answered, the whole fleet is unreachable and a retry changes nothing, so it fails at once. If one did, an election is under way, the node it names can't be reached or is still being promoted, or time ran out during setup, and it is retried.
- **`SentinelConfigurationException`**: a setting cannot be used. It is an `InvalidArgumentException`, as Laravel's `RedisManager` throws for a connection that is not configured. It is never a `RedisException`: the retry loop goes by the message, and a message that quotes a host named `socket.internal` would read like a failover.

## Running a command

After a failover, Laravel's own recovery reconnects to the address it already has, the old master's. So each method of the connection that talks to the client runs in the package's loop instead, and a retry rediscovers the master first. The other methods (`__call`, `eval`, `flushdb` and so on) already go through `command()`, and wrapping them again would nest two loops.

The client is called from `ClientCall`, the one file without strict types. Laravel, Horizon and applications rely on PHP's conversions there: an integer passes for a key or a score, and a numeric string for a TTL.

**`evalsha()` sends one `EVAL`.** Laravel's own takes the script itself too, loads it with `SCRIPT LOAD`, and then runs it by its hash. The master can change between the two, and Redis doesn't replicate loaded scripts. So the new master would answer `NOSCRIPT`, which phpredis turns into false, and the script would not have run. An ACL user needs the `EVAL` permission for it.

An error that a listener of Laravel's command events raises is never retried, whatever its message. Taken for a failover, it would run a command again that the server has answered.

### What is sent again

When a reply is lost, nobody can tell whether the command ran. So a write that may have run is raised rather than sent again, unless `command_retries` allows it, Laravel's own setting, 0 by default. What does no harm twice is sent again either way:

- **Reads.** These are the commands Redis flags as read-only. A command with subcommands that write, such as `CONFIG`, is not among them, nor are scripts and raw commands, as the connection cannot tell what they do.
- **Commands that only concern the connection,** which a retry makes anew.
- **Blocking pops.** A crash nearly always finds one waiting, with nothing taken, and every idle consumer would fail. If it had taken an element, that one is lost whether or not the pop is sent again, and the next pop takes another. Nothing is handed out twice.
- **Scans,** but from the start. A cursor is a position in one server's hash table, and each Redis process seeds its hash at random. Keys that were already returned may come back. A cursor of 0 is left as it is, since it ends a scan without asking Redis. phpredis 6.4's `bless('SCAN')` is not one of them: the iterator it returns asks phpredis for each page, so a failure there is raised.

### Did it run?

Redis runs a command once it has all of it. phpredis can word a command it never sent like one whose reply was lost, so its count of the bytes it has sent tells them apart. It logs in again before it sends the command, and those bytes count too. A send that failed midway is a notice that begins with phpredis's method, such as `Redis::set()`, while a reply that never came is a `RedisException`.

- **Of a pipeline,** the server runs every command it has got. Those before the one that was cut off have run, and so have those that came before a demotion in the middle of it. Only a pipeline that was refused whole did not run. phpredis chains the refusals as previous exceptions, and when they make up all the bytes it received, no command got another reply. A read in the pipeline does get one, and the pipeline then counts as run in part.
- **Of a transaction,** the server runs nothing before the `EXEC` and everything after it. A refusal after the `EXEC` comes from a script among commands that ran. An `EXEC` that the callback sends itself is not seen.
- **Of a command sent more than once,** any attempt may have run, even if the last one surely did not. So `$mayHaveRun` and the final error's message go by all of them. If a later attempt ends in an error that is not retried, that error is raised as it came, and only the log tells of the earlier attempt.

### NOREPLICAS

Under `min-replicas-to-write`, a master that has been replaced refuses writes once its replicas have left. It is demoted only about 10 seconds after the sentinels named the new one. So on a `NOREPLICAS` the connection asks the sentinels, and retries if they name another node, on the client it opened to check that node; the refused command did not run. Otherwise the refusal is raised. The new master refuses writes too until a replica has synced, as does a master that has only lost its replicas, and waiting could take any time.

### Rebuilding the client

When a budget runs out, the client is marked, and the next operation rebuilds it: doing so at once would spend time the deadline has refused. A rebuild is a connect, and fails like one. A failover-class failure is retried and nothing is sent to the dead client, and any other is raised. The exception is when no sentinel answers, which says nothing about the data node. Then the old client gets the attempt, and is unmarked first, so that a working one is not rebuilt before every later operation.

A rediscovery between two attempts that fails keeps the old client as well, since it may still serve reads.

A client that is replaced is not closed. Its socket may be a persistent one that another connection shares, and dropping it is enough.

**The new client is on the database the old one was on,** which `select()` may have changed since the connection opened. phpredis no longer tells the database once the connection is lost, and reconnects a closed client to answer, so the connection takes note of it before and after every operation, and before it closes a client. A retry on a new client goes back to the database the operation began on, as a pipeline that selects another is replayed whole. A new master that refuses that database is not used: phpredis answers false and stays on database 0, where the next write would go. A `SELECT` sent as a raw command is lost, as under Laravel, because phpredis doesn't see it.

**`withoutSerializationOrCompression()`** turns two options off for the length of a callback. Laravel does that on the client it holds at the start. A failover inside the callback replaces that client, so the package turns the options off on the new one too, and restores them on the one in use at the end. A nested call finds them off already and leaves them to the outer one.

## Transactions, pipelines and WATCH

**With a callback,** `transaction()` and `pipeline()` are replayed whole. What the callback queues goes to phpredis directly, so the connection cannot see it, and a `pipeline()` that only reads counts as a write too. Laravel's `getManyViaPipeline()` and `idempotentPipeline()`, which its cache uses, are safe to run twice, and are always sent again. The package replaces both, because Laravel's would recover through Laravel's own loop. They accept any parameter that a later Laravel adds, so that release still loads the package, and a test on Laravel's signatures shows the change. An error of the callback's own is never retried, because an application's error can read like a failover: a missing array key named `socket`, for example.

**Opened by hand,** nothing is retried, as the retry would run on a new client, outside the transaction, pipeline or `WATCH`. The failure is raised as phpredis raised it, and the next operation rebuilds the client.

- **What is still open is ended as far as the socket allows.** A transaction is discarded, a pipeline is dropped, and a `WATCH` is ended, since a persistent socket would carry it into the next connection.
- **A refusal that is no failover discards the transaction too.** The caller's sequence ends there, and may have no cleanup: left open, the transaction would queue every later command for good. Redis has flagged it by then, so its `EXEC` could only abort. A caller that catches the refusal and goes on queuing runs those commands outside a transaction, and its `exec()` answers false. A failure that doesn't come from Redis or phpredis leaves the transaction to the caller.
- **If the discard doesn't get through, or is refused,** the client is closed, and the next operation rebuilds it. An ACL user may lack the permission for `DISCARD`, for example. phpredis still has the transaction open then, and its destructor would send another `DISCARD`, in whatever the application runs by that time. Closing alone is not enough: in its next transaction, phpredis 6.3 would also wait for the replies to what was queued in this one, until the read timeout.

**After a callback that fails,** what it was given is discarded, on the client it was opened on. That may no longer be the connection's client, since a callback that carries on after a failed call gets a rebuilt one. For a transaction nested in a pipeline, that drops the whole outer pipeline, as under Laravel. After a socket failure nothing is discarded: phpredis would reconnect to the client's address, after a failover the old master's, and log in there.

**A `WATCH`** ends with its socket, and phpredis's mode doesn't show it, so the connection keeps track:

- One sent through the connection is seen. One sent on `client()` isn't, but phpredis says so when it loses it (`MULTI/watching mode`), and then nothing is retried. `transaction()`'s own `MULTI` gets the same message, so there it counts only while the transaction is being opened.
- One queued in a pipeline counts at once, because the server runs it with the pipeline. An `EXEC` queued after it ends it once the pipeline is sent.
- A transaction queued on phpredis directly isn't seen either. The `WATCH` it ends still counts, which holds back the retries of later commands until the connection sees one end.
- A socket that died unnoticed still reports connected, and its `WATCH` counts as lost.

## Replies left unread

A client that has not read a whole reply, or not sent a whole command, is out of step with its server. The next command would get the wrong reply, or be stored in the value of the one before it. Such a client is closed, unless phpredis 6.4 has already closed it. phpredis reconnects it on its next command, to a socket with nothing left on it.

**When it happens:**

- A send fails midway, or a value stops halfway. For some commands, `EVAL`, raw ones and the scans among them, phpredis 6.3 leaves the socket open even when no reply comes in time at all. An error reply is a whole one, and its text is phpredis's last error, so any other `RedisException` counts. phpredis's warnings about a call's arguments don't, as nothing was sent.
- A pipeline holds a transaction that is refused. phpredis expects `QUEUED` for each command and stops at the first refusal, leaving the rest unread. The refusal is raised (`NOREPLICAS`, `READONLY`), or answered with false (an error that starts with `ERR`).
- A pipeline that `pipeline()` handed back open is sent on phpredis directly. The connection never sees its `EXEC`, so it looks at phpredis's last error at its next operation. Any error counts there, as a needless close costs only a reconnect.

**Over TLS, a send that is cut off may not be reported at all.** PHP says nothing when the server stops reading and the read timeout passes, and phpredis only answers false. Such a send lasts the read timeout at least, and a `PING` tells it from a reply that really is false, because OpenSSL refuses the `PING` at once. Inside a transaction the `PING` would be queued, and isn't needed, as a queued command never answers false.

With phpredis 6.3, one case is not caught: a command sent on phpredis directly, in a `transaction()` callback for example. The next command fails, and the transaction is replayed, unless the server reads on before it and it is as long or longer. It then ends up in the first one's value, and its own end reaches the server as separate commands, which spoil the transaction. It is replayed, or answers false with nothing stored. Only an end of blank lines, which Redis skips, lets it run.

**Closing is enough.** A failure that is retried is followed by a rediscovery anyway. Otherwise the master is still the same, and the client is marked for a rebuild only if it has a name, since phpredis sends AUTH and SELECT again when it reconnects, but not CLIENT SETNAME.

**After a send that failed, phpredis 6.4 doesn't reconnect the client.** It refuses every later command with `went away`, as all versions do once a connection has dropped. The failure is retried or marks the client for a rebuild, so the next operation has a new one. Only while no sentinel answers do the commands go on failing, where phpredis 6.3 would reconnect.

**Persistent sockets are closed too.** With phpredis's pooling turned off, every persistent client with the same host and persistent ID uses one socket, and closing it crashes PHP on another's next command, as phpredis's own close after a read error does. Left open, the unread replies would outlive the connection, and every later one with that persistent ID would read them.

A listener of Laravel's command events runs before a failed `EXEC` closes the client. If it runs a command on this connection, it would read those replies, unless the pipeline came from `pipeline()`, whose client every operation checks first.

## Blocking pops

A blocking pop waits longer than the read timeout by design. One with a timeout gets that timeout plus the configured read timeout as headroom. One without a timeout runs as a series of finite pops, each as long as the read timeout: lifting the read timeout instead would leave a hung master unnoticed. If the read timeout has no limit, 2 seconds take its place, or the headroom would end the read before the wait does, and a slice would never end.

**Hidden errors.** phpredis throws some error replies (`READONLY`, `UNBLOCKED`) for `brpoplpush` and `blmove`, and returns the rest as false. For the other pops it returns them all as an empty reply, with the text only in `getLastError()`. Among them are `READONLY` from a node that is no longer the master, and `UNBLOCKED … instance state changed` from a master that was demoted by a plain `REPLICAOF`. Those that mean a failover are raised and retried. Any other, such as `WRONGTYPE`, stays an empty reply, as in Laravel. The text outlives later commands, so it is cleared before each pop.

The timeout is found by its position, or by phpredis's name for it in a call with named arguments, such as `blmove(..., timeout: 5)`. A numeric string counts only where phpredis takes one: `brpoplpush`, `blmove`, `blmovem`, `blmpop` and `bzmpop` wait it out, and the others refuse it at once.

## Subscriptions

A subscription goes on through a failover, as long as its retries last until the sentinels have named a new master, and until its callback ends it. It waits for a message for `sentinel_subscription_timeout` rather than for the read timeout, or an idle subscriber would fail every few seconds.

**When no message comes in that time,** it checks the master and subscribes again. Without a limit, it would never notice a master that is gone without having closed the connection. phpredis closes the client when a read times out, so messages can be missed until it has subscribed again.

- **It is not a failure.** Nothing is logged, and the retries are counted anew. phpredis words it like a connection that the server closed, so the time since the last message tells them apart.
- **A signal starts the wait over,** so a process that gets them more often than the timeout never checks.
- **A master that hangs fails here.** Unsubscribing from the channels left behind takes a reply under the ordinary read timeout, and so does the role check of a new client.
- **The check of the master comes first,** if it is due. A connection without that check is rebuilt, as its old address may be a replica's by now. So is one with a name, which phpredis would reconnect without it.
- **There is no way around the gap.** The sentinels publish to `__sentinel__:hello` on every node every two seconds, which would tell a quiet master from a dead one. But Redis advises to keep all other users away from that channel. TCP keepalive doesn't notice a server that hangs, and phpredis can only turn it on: the kernel then waits two hours by default.

**Ending one.** Call `unsubscribe()` or `punsubscribe()` on the connection, not on `client()`. phpredis takes whatever comes next for the reply to `UNSUBSCRIBE`. With messages on their way, it may go on waiting for a channel that has ended, or leave replies for the next command. So the connection sends the server nothing: the messages of a channel that was left are dropped, and after the last one the client is closed. A command that the callback runs after that gets a new socket, or a new client if the connection has a name.

**A callback that throws** ends the subscription. phpredis would read on, run the callback no more, and not let the exception out. So the exception is kept, the client is closed, which ends the subscription at once, and the exception is raised. The client is closed once more after a callback that has left every channel, in case a command of its own has reconnected it. Nothing is retried from then on, as there is no channel left to subscribe to.

**A subscription that Redis refuses,** for want of a permission for example, is answered with false, which Laravel drops. Only the callback can end a subscription, so if it never ran, the last error reply is the refusal, and is raised. Without an error reply, nothing was sent, or the subscription was queued in a transaction opened by hand.

**A callback that unsubscribes on `client()`** while more messages are on their way ends the subscription with replies unread, and maybe with a channel left. A `PING` finds them, and the client is closed.

**Channels left behind.** phpredis keeps the channels of a subscription that failed. While it has any, subscribing only adds to them and returns at once, as if the subscription had ended. So a client that is still in use is unsubscribed from them first. If Redis refuses that, for want of a permission, the refusal is raised.

## Settings

The package's own settings, the timeouts, `database`, `scheme` and the credentials are read before anything is contacted, so a bad value fails when the connection is made and not at a failover. A scalar is cast as PHP casts it, unless a setting has a stricter rule. Laravel's other settings, such as `name` and `prefix`, are passed on unchecked.

- **Units.** Socket waits are seconds and may be fractional, as phpredis takes them. The retry settings and the check interval are whole milliseconds, like phpredis's `retry_interval` and Sentinel's own settings. A fraction is refused rather than cut: `retry_delay => 0.5`, meant as seconds, would otherwise be 0 ms.
- **Timeouts have to be positive.** phpredis gives 0 and negative values meanings of its own: `default_socket_timeout`, 60 seconds by default, or no limit. A sentinel that accepts the connection and never answers would stall discovery that long.
- **`sentinel_` and `retry_` keys have to be known,** in the exact case they are read in. A misspelled `sentinel_password` would leave every sentinel probe anonymous, and a misspelled `retry_attempts => 0` would go on retrying. Laravel's own `retry_interval` is accepted.
- **Neither belongs in `options`,** where the package does not read them. `retry_interval` is the exception, as Laravel reads it there too.
- **`command_retries`** is not read inside `options`, as on Laravel's standalone connections. It does not limit the other retries, which `retry_attempts` does.
- **`database`** has to be a whole number, and one that Redis has. Laravel casts `'abc'` to 0, and ignores it when Redis refuses the database. The connection then stays on database 0, or on the one that a pooled socket was left on. With `REDIS_CACHE_DB=16` on a server with the usual 16 databases, `cache:clear` would empty database 0, and the queue with it. A blank value is refused too, and so is one above 2147483647: phpredis doesn't send it, and gives no error. A `null` in `options` counts as not set. Laravel would merge it over the connection's own, and go on in database 0.
- **`scheme`** has to be one that PHP supports, in lower case, as `sentinel_scheme` does. With `rediss` or `TLS`, PHP's error reads like a lost connection, so it would come only once the retries have run out. An empty one, as a blank line in an env file makes it, counts as not set, and so does `null`. That holds in `options` too. Laravel merges those over the connection, so a `null` there would turn the connection's `tls` off without a word, and the password would go out unencrypted. To turn TLS off in `options`, set `tcp`. The scheme of a `url` arrives here as Laravel has read it: `redis://` as `tcp` and `rediss://` as `tls`, in place of the connection's own `scheme`. Laravel knows them only in lower case. It ignores `REDISS://`, so without a `scheme` the connection opens without TLS.
- **`sentinel_service`** must not be empty, as a blank line in an env file makes it. No sentinel would know the master, and the error would come only once the retries have run out.
- **`sentinel_username`** must not hold whitespace. Redis refuses such a username, so it could never authenticate, and a stray space from an env file would fail every sentinel.
- **`sentinel_context`** must hold only values that PHP can serialize, so no closures: a hash of it is part of the [cache key](#finding-the-master).

**Host lists.** An IPv6 address holds colons of its own, so a port after one needs brackets: `[fd00::1]:26379`. Without brackets, an entry with several colons has to be an IPv6 address on the default port. Anything else, such as a doubled port, is a typo: split at its last colon, `fd00::1` would become host `fd00:` on port 1. Inside brackets, an entry with a colon has to be an IPv6 address too, so a port inside them is refused. One without a colon is a host name. The brackets are stripped, since phpredis adds them back. A bad port is refused rather than replaced by the default, which would turn a wrong port into an unreachable host much later. So is an entry with whitespace or a comma inside, such as a whole list given as one entry of an array, as it would read like a sentinel that is down.

**An entry with a scheme, an `@`, a `?` or a `=`** looks like a URL or a connection string and may hold a password, so it is refused before anything is contacted, and the error does not repeat it. Taken for a host name, it would end up in errors and logs, and on Alpine in a query to the name server. All entries are looked at before the first is parsed, as a comma in a password splits it over two of them.

**The phpredis version** is checked when a connection opens. Composer checks `ext-redis` only when it installs, not after `--ignore-platform-reqs`, nor in an image whose extensions differ from the one that installed the dependencies. Its runtime check covers only the PHP version by default.
