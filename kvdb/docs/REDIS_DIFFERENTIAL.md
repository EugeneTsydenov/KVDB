# Redis differential tests

The reference is Redis **7.4.2**, using RESP2. Supply a local binary from the
[official Redis 7.4.2 source archive](https://download.redis.io/releases/redis-7.4.2.tar.gz)
or from a trusted installation of that version. The suite checks the version
before starting each fixture.

From the repository root on a Unix system with Go and the pinned Redis binary:

```bash
KVDB_REDIS_SERVER=/absolute/path/to/redis-server go -C kvdb test -tags redis_diff -v -count=1 -run '^TestRedis' ./internal/server
```

If `KVDB_REDIS_SERVER` is unset, the test looks for `redis-server` on PATH. It
always starts its own process with TCP disabled and a private Unix socket in a
temporary directory. RDB and AOF are disabled. The fixture starts a fresh KVDB
server with 64 shards on an OS-assigned loopback port. It stops both servers and
removes its temporary directory at the end of the test. The tests never attach to
an existing Redis instance. Docker and Internet access are unnecessary once the
binary is installed. Without the tag, ordinary Go tests have no Redis dependency.

## Comparison rules

| KVDB | Redis reference | Comparison |
|---|---|---|
| PING, SET, GET, DEL | PING, SET, GET, single-key DEL | Acknowledgement, exact bytes, missing vs empty, deletion count and final state |
| SETNX | SETNX or SET NX PX | Applied vs unchanged, exact value, TTL preservation |
| TTL, EXPIRE | PTTL, PEXPIRE | Milliseconds and expiration transitions. Missing TTL maps to -2 and persistent TTL to -1. Positive TTL is checked against the measured request window. |
| KEYS | KEYS with an equivalent glob | Compare matching key sets. Assert KVDB bytewise ordering separately. |
| MULTI, EXEC, DISCARD | Same commands on one connection | Queueing phase, result order, pre-EXEC visibility, aborts and final state |
| BATCH | Ordered sequence of Redis commands | Compare only single-client sequential results and effects. BATCH is a KVDB extension. |

Characterization tests assert exact expected results from both systems for
zero EXPIRE, regexp vs glob, nested MULTI, allowed transaction commands and KVDB
size and queue limits. The Redis-only WRONGTYPE case verifies that an execution
error can be returned inside EXEC while other operations remain applied. KVDB
supports string values, so it has no corresponding list fixture.

Concurrent tests compare invariants independently on each server. The winner of
a SETNX race can differ. The observer groups both GET operations in its own
transaction. Concurrent KEYS snapshots are outside the comparison because KEYS
does not participate in KVDB transactions. The suite has no Redis persistence,
WATCH, cluster or replica scenarios.

Repeat the time-sensitive tests independently:

```bash
KVDB_REDIS_SERVER=/absolute/path/to/redis-server go -C kvdb test -tags redis_diff -count=10 -run 'TestRedisCompatibility(TTL|Keys|TransactionTTL)$' ./internal/server
```
