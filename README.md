# db-redis

Zero-dependency RESP2 and RESP3 in-memory data-structure server in Java 25 LTS implementing Virtual-Thread multi-client TCP concurrency, Strings, Lists, Hashes, dual-indexed Sorted Sets (`ZSET`), lazy and active TTL expiration, `MULTI`/`EXEC` atomic transactions, Append-Only File (`AOF`) crash recovery, and a TeaVM AOT browser playground.

## System Intention & Functional Specification

`db-redis` implements an embeddable and standalone Redis-compatible storage server on TCP port `6379`:

- **RESP2 & RESP3 Wire Protocol Negotiation:** Decodes pipelined bulk-array and inline commands while formatting responses dynamically as classic RESP2 (`*` flat arrays, `$-1` null) or typed RESP3 (`HELLO 3` -> `%` maps and `_` null).
- **Rich In-Memory Data Structures:**
  - *Strings & Atomic Counters:* `SET` (`NX`, `XX`, `EX`, `PX`, `PXAT`), `GET`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY` (with `Math.addExact` 64-bit overflow detection).
  - *Lists, Hashes & Sorted Sets:* `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`; `HSET`, `HGET`, `HDEL`, `HLEN`, `HGETALL`; `ZADD`, `ZSCORE`, `ZCARD`, `ZREM`, `ZRANGE [WITHSCORES]` backed by a paired `HashMap + TreeSet` dual index.
- **Hybrid TTL Expiration & `MULTI`/`EXEC` Transactions:** Combines $O(1)$ lazy key eviction on read/write access with a periodic background sweep janitor, and executes queued `MULTI`..`EXEC` command batches atomically under the store monitor.
- **Deterministic AOF Persistence:** Logs mutating commands as canonical RESP frames (converting relative `EX`/`PX` TTLs into absolute `PXAT`/`PEXPIREAT` timestamps) so startup AOF replay reconstructs live vs. expired keys accurately.

## Architecture & Data Flow

```text
  Redis Clients (TCP :6379 Pipelined Streams)
                      |
                      v
 +----------------------------------------------------------+
 |                         db-redis                         |
 |                                                          |
 |  +----------------------+    +------------------------+  |
 |  | RedisTcpServer       |--->| RespCodec              |  |
 |  | (Java 25 Virtual     |    | - RESP2 / RESP3 Wire   |  |
 |  |  Thread Per Socket)  |    | - Pipelined Flush      |  |
 |  +----------------------+    +-----------+------------+  |
 |                                          |               |
 |                                          v               |
 |  +----------------------+    +------------------------+  |
 |  | Background TTL Sweep |--->| RedisStore             |  |
 |  | & AOF Disk Log/Replay|<---| - String/List/Hash/ZSet|  |
 |  +----------------------+    | - MULTI/EXEC Queue     |  |
 +------------------------------+------------------------+--+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `RespValue.java` / `RespCodec.java` | Sealed RESP2/RESP3 AST and binary-safe stream parser/serializer with pipelining support. |
| `RedisStore.java` | Core data-structure engine, `WRONGTYPE` guards, dual-indexed `ZSET`, `MULTI`/`EXEC` queueing, injectable clock TTLs, and AOF log/replay. |
| `net/RedisTcpServer.java` | Java 25 Virtual-Thread TCP listener, buffered pipelined I/O loop, scheduled TTL janitor, and disk AOF file writer. |
| `demo/DemoEngine.java` | Pure-Java virtual-clock Redis harness shared by `--demo` and TeaVM. |
| `src/teavm/java/.../WebBridge.java` | TeaVM `@JSFunctor` bridge exporting `window.jmjDemoDispatch`. |
| `cli/Main.java` | CLI daemon entrypoint supporting `--port`, `--aof <path>`, and `--demo`. |

## Design Decisions & Trade-offs

- **Translating Relative TTLs (`PX`) to Absolute `PXAT` in AOF:** Writing raw `SET k v PX 5000` into an AOF file would grant expired keys a fresh 5-second lifetime whenever the server restarts hours later. Recording `PXAT <unix_ms>` in the AOF lets replayed keys expire at their original wall-clock deadline.
- **Dual-Indexed Sorted Sets (`HashMap` + `TreeSet`):** Pairing `Map<String, Double>` with `TreeSet<ZEntry>` ordered by `(score, member)` supports $O(1)$ `ZSCORE` lookups alongside $O(\log M)$ `ZADD`/`ZREM` updates and ordered `ZRANGE` traversals.
- **Pipelined Output Coalescing (`in.available() == 0`):** Flushing the socket `BufferedOutputStream` only when no more pipelined bytes are buffered in user space batches multi-command pipeline replies into minimal TCP segments.

## Time & Space Complexity

*Note: Complexity reflects $K$ total keys, collection cardinality $M$ elements, and range slice width $W$.*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| `SET` / `GET` / `INCRBY` / `HSET` / `HGET` | $O(1)$ average | $O(1)$ per entry |
| `LPUSH` / `RPUSH` / `LPOP` / `RPOP` | $O(1)$ amortized (`ArrayDeque`) | $O(M)$ deque elements |
| `ZADD` / `ZREM` | $O(\log M)$ | $O(M)$ map + tree entries |
| `ZRANGE start stop` | $O(M + W)$ | $O(W)$ reply slice |

## Edge Cases Handled

- **Type-Safety (`WRONGTYPE`) & Auto-Cleanup:** Rejects cross-type mutations (`LPUSH` on a String key) with standard `WRONGTYPE` errors and automatically deletes parent keys when the last element of a List, Hash, or ZSet is popped/removed.
- **64-Bit Signed Counter Overflow:** Uses `Math.addExact` on `INCR`/`DECR`/`INCRBY` so overflowing `Long.MAX_VALUE` returns an explicit Redis error instead of silently wrapping negative.
- **Conflicting `SET NX XX` Flags:** Rejects mutually exclusive `NX` + `XX` flag combinations before mutating key state.

## Usage & Verification Commands

```bash
# Compile with strict warnings, run JUnit 5 tests, and build executable JAR
make lint
make test
make build

# Run self-contained CLI RESP3, ZSET, transaction & AOF replay walkthrough
make demo

# Build static GitHub Pages TeaVM playground (./dist)
make build-pages

# Start db-redis TCP server on port 6379 with disk AOF persistence
java -jar target/db-redis.jar --port 6379 --aof ./appendonly.aof
```

## Key Engineering Learnings

- **Java 25 Virtual Threads for Blocking RESP Sockets:** Spawning one lightweight virtual thread per client socket via `Executors.newVirtualThreadPerTaskExecutor()` preserves straightforward blocking `InputStream` RESP parsing while scaling across thousands of idle connections without OS thread exhaustion.
- **Composite `(score, member)` Total Ordering in `TreeSet`:** `TreeSet` treats `compareTo == 0` as set-membership equality; breaking equal-score ties lexicographically by `member` prevents distinct members with identical scores from overwriting one another.
