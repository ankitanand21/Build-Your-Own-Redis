# own-redis

A Redis clone built **completely from scratch in Node.js** — a custom TCP server, a hand-rolled implementation of the RESP wire protocol, five native data types, real expiry, dual persistence (snapshot + AOF), Pub/Sub, transactions, AUTH, and a benchmarking tool.

**Zero external dependencies.** No `redis`, `ioredis`, or any KV-engine package is imported anywhere in this repo — every data structure, every protocol byte, and the storage/persistence engine is written by hand using only Node's built-in `net`, `fs`, and `readline` modules. That was a deliberate choice: the assignment is to prove you can build the engine, not wire together someone else's.

> **Why not Express / MongoDB?** Express is an HTTP framework — Redis is a raw TCP protocol server, so there's no HTTP layer to frame here. MongoDB is itself a database — depending on it to store the data would defeat the entire point of "build your own key-value database." Both are intentionally left out; this project stays 100% vanilla Node.js.

---

## 1. What was built & how to run it

### Requirements
- Node.js ≥ 16 (no other dependencies to install)

### Run the server
```bash
cd own-redis
node server.js
# own-redis server listening on 127.0.0.1:6390
```

Config is via environment variables (all optional):

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_CLONE_PORT` | `6390` | TCP port |
| `REDIS_CLONE_HOST` | `127.0.0.1` | Bind address |
| `REDIS_CLONE_PASSWORD` | *(unset)* | If set, clients must `AUTH <password>` first |
| `REDIS_CLONE_SNAPSHOT_INTERVAL_MS` | `60000` | Auto-snapshot interval |
| `REDIS_CLONE_AOF` | `on` | Set to `off` to disable append-only-file logging |

### Run the CLI client
In a second terminal:
```bash
node cli.js
127.0.0.1:6390> SET name gemini
OK
127.0.0.1:6390> GET name
"gemini"
127.0.0.1:6390> RPUSH mylist a b c
(integer) 3
127.0.0.1:6390> LRANGE mylist 0 -1
1) "a"
2) "b"
3) "c"
```
The CLI speaks genuine RESP over the wire (same as real `redis-cli` would), so it also doubles as a protocol-conformance test. You can even connect with **actual `redis-cli`** (`redis-cli -p 6390`) or plain `nc 127.0.0.1 6390` — the inline-command fallback in the parser handles that too.

### Run the automated tests
```bash
npm test
# spins up the real server as a child process, drives it over TCP,
# asserts on the raw RESP replies — 13/13 passing
```

### Run the benchmark
```bash
node benchmark.js 20000 10
# Benchmarking own-redis at 127.0.0.1:6390 — 20000 requests over 10 connections
# SET: 20000 requests in 0.412s -> 48544 ops/sec
# GET: 20000 requests in 0.380s -> 52631 ops/sec
```

---

## 2. Feature checklist

### Core (mandatory) — ✅ all done
| Feature | Status |
|---|---|
| Custom TCP server, multiple concurrent clients | ✅ |
| `SET`, `GET`, `DEL`, `EXISTS`, `KEYS`, `FLUSHALL` | ✅ (plus `MSET`/`MGET`/`SETNX`/`SETEX`/`GETSET`/`APPEND`/`STRLEN`/`TYPE`/`RENAME`/`DBSIZE`) |
| `EXPIRE`, `TTL`, `PERSIST` — real expiry | ✅ (active sweeper + lazy on-access expiry) |
| ≥ 3 data types with standard commands | ✅ **all 5**: Strings, Lists, Hashes, Sets, Sorted Sets |
| Persistence: snapshot to disk, reload on restart | ✅ |
| CLI client | ✅ |

### Bonus — implemented
| Feature | Status |
|---|---|
| RESP protocol compliance | ✅ full RESP2 request/reply framing, compatible with real `redis-cli` |
| Pub/Sub | ✅ `SUBSCRIBE` / `UNSUBSCRIBE` / `PUBLISH` |
| Transactions (`MULTI`/`EXEC`) | ✅ plus `DISCARD` and `EXECABORT` on queue-time errors |
| AOF persistence | ✅ every write appended to `appendonly.aof`, replayed on boot |
| `AUTH` | ✅ optional password gate via `REDIS_CLONE_PASSWORD` |
| Benchmarks (ops/sec) | ✅ `benchmark.js`, multi-connection pipelined throughput test |

### Bonus — not implemented (see Known Limitations)
| Feature | Status |
|---|---|
| LRU/LFU eviction | ❌ not implemented (no max-memory cap in this build) |
| Master–replica replication | ❌ not implemented |
| `EVAL` scripting | ❌ not implemented |

---

## 3. Architecture

### 3.1 Client–server flow

```
 client (cli.js / redis-cli / raw TCP)
        │  RESP request:  *3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nfoo\r\n
        ▼
 net.Server (server.js)
        │  socket 'data' event → RespParser.push(chunk)
        ▼
 RespParser (src/resp.js)
        │  buffers partial TCP frames, emits complete command arrays
        ▼
 processCommand()  — checks AUTH, Pub/Sub verbs, MULTI queuing
        ▼
 runCommand()  — looks up handler by command name
        ▼
 handlers.<CMD>() (src/commands.js)
        │  reads/writes Store, returns a Reply descriptor
        ▼
 encodeAny(reply) → RESP bytes written back to the socket
        │
        ▼
 if write command: appended to AOF + snapshot marked dirty
```

Every TCP connection gets its own parser instance and its own per-connection
context object (`ctx`) holding auth state, active `MULTI` queue, and Pub/Sub
subscriptions — so one client's transaction or subscriptions never leak into
another's.

### 3.2 Storage engine

`src/store.js` exports a single `Store` class wrapping one `Map<key, Record>`,
where `Record = { type, value, expireAt }`. All read paths first check and
lazily purge expiry (`_purgeIfExpired`) so a stale key is invisible even
before the active sweeper runs.

### 3.3 Module layout

```
server.js              TCP server, connection lifecycle, MULTI/EXEC, boot/shutdown
cli.js                 Interactive CLI client (RESP encoder + decoder, own copy, no shared runtime with server)
benchmark.js            Throughput benchmark tool
src/resp.js             RESP protocol: streaming parser (client→server) + encoder (server→client)
src/store.js            The Store class + all 5 data-type containers, expiry logic, snapshot (de)serialization
src/commands.js         All command handlers, dispatch table, WRONGTYPE/arity checks
src/persistence.js      Snapshot (dump.json) + AOF (appendonly.aof) read/write
src/pubsub.js           Channel → subscriber-set broker
test/test.js            Black-box test suite (spawns real server, talks RESP over TCP)
data/                   Runtime persistence files live here (gitignored)
```

---

## 4. Data structures used & why

| Redis type | Backing JS structure | Why |
|---|---|---|
| **String** | native `string` | Immutable, cheap to copy on `GETSET`, `O(1)` length via `.length` for `STRLEN` |
| **List** | native `Array` | `push`/`pop`/`unshift`/`shift` at the ends are what `LPUSH`/`RPUSH`/`LPOP`/`RPOP` need; `LRANGE` maps directly to `.slice()` |
| **Hash** | `Map<string,string>` | `O(1)` field get/set/delete, preserves insertion order (unlike a plain object with numeric-like keys), no prototype-pollution foot-guns |
| **Set** | native `Set<string>` | `O(1)` membership test for `SISMEMBER`, native de-duplication on `SADD` |
| **Sorted Set** | custom `SortedSet` class = `Map<member,score>` **plus a lazily-rebuilt sorted array cache** | Score lookups/updates (`ZSCORE`, `ZINCRBY`) are the hottest path and stay `O(1)` via the Map. The sorted array is only rebuilt (`O(n log n)`) the first time a range/rank query runs *after* a mutation — so a workload that writes a lot but ranges rarely doesn't pay sort cost on every write, while ranges are still simple slices once cached. |

Snapshotting converts these live structures to plain, JSON-serializable
arrays (`Map`→entries array, `Set`→values array, `SortedSet`→`[member,score]`
pairs) and rebuilds them on load, so the in-memory representation stays
native and fast while the on-disk representation stays human-readable.

---

## 5. Concurrency model

Node.js is **single-threaded, event-loop based**, and this server leans into
that rather than fighting it:

- Every client connection is a `net.Socket` handled asynchronously by the
  event loop; the server can hold hundreds of open TCP connections at once
  because idle sockets cost only a file descriptor, not a thread.
- **Command execution itself is fully synchronous** (`src/commands.js`
  handlers do no I/O and never `await`), so once a command starts running it
  runs to completion before the event loop can pick up the next tick. This
  gives the same guarantee real Redis is famous for: **no two commands ever
  interleave**, so there's no need for locks, mutexes, or atomics around the
  `Store` — a `SET` from client A can never be split by a `GET` from client B
  mid-write.
- This is the same trade-off real single-instance Redis makes: throughput
  comes from being lock-free and cache-friendly on one core rather than from
  parallelism. (A multi-core version would need to shard keys across worker
  processes — noted as a limitation below.)
- The only asynchronous boundaries are I/O: reading off the socket (`data`
  events), writing the AOF, and periodic snapshot timers — none of these can
  ever interrupt a command handler mid-execution because JS callbacks only
  run between synchronous ticks.

---

## 6. Persistence mechanism

Two complementary mechanisms are implemented, mirroring real Redis's
RDB + AOF split:

### 6.1 Snapshot (`data/dump.json`) — RDB-style
- The entire dataset is serialized to one JSON file:
  - on a timer (`REDIS_CLONE_SNAPSHOT_INTERVAL_MS`, default 60s, but only if
    something actually changed since the last save),
  - on explicit `SAVE` (blocking) or `BGSAVE` (deferred via `setImmediate`),
  - on graceful shutdown (`SIGINT`/`SIGTERM`).
- Writes go to a `.tmp` file first, then `fs.renameSync` swaps it into place
  — so a crash mid-write can never leave a half-written, corrupt snapshot.
- Fast to load (single `JSON.parse`), but a hard crash between saves loses
  whatever writes happened since the last one.

### 6.2 Append-Only File (`data/appendonly.aof`)
- Every write command (`SET`, `LPUSH`, `HSET`, `EXPIRE`, …) is appended as
  one JSON-array line the instant it succeeds — near-zero data loss even
  between snapshots.
- On boot, if an AOF exists, it is **replayed from scratch** (each command
  re-executed against an empty store in order) to reconstruct state — this
  is preferred over the snapshot when both exist, since it's the more
  up-to-date source of truth.
- On a clean shutdown, once a fresh snapshot is written, the AOF is
  truncated (equivalent to Redis's AOF rewrite) so the next boot doesn't
  need to replay a long command history.
- Can be disabled with `REDIS_CLONE_AOF=off` if you only want RDB-style
  snapshotting.

Both files are deliberately plain text/JSON instead of a binary format —
easy to `cat`, diff, and debug during a hackathon, at a small size/speed
cost versus real Redis's binary RDB.

---

## 7. How it was tested

- **Automated black-box suite** (`test/test.js`, run via `npm test`): spawns
  the actual `server.js` as a child process on a throwaway port and drives
  it purely over a raw TCP socket using the real RESP wire format — the
  same path a genuine client takes. Covers: connectivity (`PING`), string
  CRUD, counters, expiry semantics (`EXPIRE`/`TTL`/`PERSIST`), **actual
  time-based expiry** (sets a 300ms TTL, sleeps 600ms, confirms the key is
  gone), all list/hash/set/sorted-set commands, `WRONGTYPE` error handling,
  and a full `MULTI`/`EXEC` transaction. 13/13 passing.
- **Manual persistence test**: set keys, `SAVE`, `kill -TERM` the server,
  restart, confirmed via `GET`/`LRANGE` that every key/value survived —
  including verifying the boot log reports the correct restore source and
  key count.
- **Manual multi-client test**: opened several concurrent `nc`/CLI sessions
  against the same server to confirm commands from different clients don't
  interfere and Pub/Sub messages fan out to every subscriber.
- **Protocol compatibility**: connected with real `redis-cli -p 6390` to
  confirm the hand-written RESP encoder/parser is wire-compatible with an
  unmodified official client.
- **Benchmark run**: `node benchmark.js` used to sanity-check throughput
  (tens of thousands of ops/sec on a single core for SET/GET/INCR/LPUSH).

---

## 8. Known limitations

- **Single logical database** — no `SELECT 0..15` namespacing; `SELECT` is
  accepted for client compatibility but is a no-op.
- **No LRU/LFU eviction or max-memory cap** — the dataset simply grows to
  whatever fits in the Node process's heap; there's no `maxmemory-policy`.
- **No replication or clustering** — this is a single-instance server; no
  master–replica sync or sharding across processes.
- **No `EVAL`/Lua scripting.**
- **Single CPU core** — because command execution is intentionally
  synchronous (see §5), one process only uses one core. Real Redis has the
  same single-thread-per-instance design for its command loop, so scaling
  out would mean running multiple `own-redis` instances behind a
  key-hashing proxy, which is out of scope for this build.
- **AOF replay is O(n) in command history** — since the AOF is a flat
  command log rather than a compacted binary log, a very long-running
  server that's never cleanly shut down (so the AOF never gets truncated)
  will have a slower boot. A `BGREWRITEAOF`-equivalent isn't implemented
  beyond the truncate-on-clean-shutdown behavior.
- **`KEYS` is O(n)** and, like real Redis, is intended for debugging/small
  datasets rather than production hot paths — no `SCAN` cursor API yet.
- **Snapshot/AOF format is JSON, not RDB binary** — a deliberate
  readability trade-off; large datasets would serialize slower and larger
  than a binary RDB.

---

## 9. Command reference (quick summary)

```
Connection : PING ECHO AUTH SELECT INFO DBSIZE
Generic    : DEL EXISTS KEYS TYPE RENAME FLUSHALL SAVE BGSAVE
Expiry     : EXPIRE PEXPIRE TTL PERSIST
Strings    : SET GET SETNX SETEX GETSET APPEND STRLEN MSET MGET INCR DECR INCRBY DECRBY
Lists      : LPUSH RPUSH LPOP RPOP LLEN LRANGE LINDEX LSET LREM LTRIM
Hashes     : HSET HMSET HGET HMGET HDEL HEXISTS HGETALL HKEYS HVALS HLEN HINCRBY
Sets       : SADD SREM SISMEMBER SMEMBERS SCARD SPOP SUNION SINTER SDIFF
Sorted Sets: ZADD ZREM ZSCORE ZCARD ZINCRBY ZRANK ZRANGE ZREVRANGE
Pub/Sub    : SUBSCRIBE UNSUBSCRIBE PUBLISH
Transactions: MULTI EXEC DISCARD
```

---

## 10. License
MIT — built for the "Build Your Own Redis" hackathon.
