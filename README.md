# Mini Redis

[![CI](https://github.com/SerpilUmayGedikli/mini-redis/actions/workflows/tests.yml/badge.svg)](https://github.com/SerpilUmayGedikli/mini-redis/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![Dependencies](https://img.shields.io/badge/runtime%20dependencies-none-brightgreen)

A Redis-inspired, in-memory key-value server written in Python with `asyncio`.
It speaks the Redis wire protocol (RESP2), so the official `redis-cli`,
`redis-benchmark` and the `redis-py` client library work with it. It supports
TTLs, crash-safe JSON snapshots and an optional append-only log.

> **Scope.** This is an educational implementation of a **subset** of Redis
> (string keys only; see [Supported commands](#5-supported-commands) and
> [Limitations](#18-limitations)). It is **not** a drop-in Redis replacement
> and is meant for local development and learning. It has no authentication
> or TLS, so do not expose it to a network.

---

## Contents

1. [Project overview](#1-project-overview)
2. [Motivation](#2-motivation)
3. [Architecture](#3-architecture)
4. [Features](#4-features)
5. [Supported commands](#5-supported-commands)
6. [RESP protocol](#6-resp-protocol)
7. [Storage architecture](#7-storage-architecture)
8. [Expiration mechanism](#8-expiration-mechanism)
9. [Persistence strategy](#9-persistence-strategy)
10. [Concurrency model](#10-concurrency-model)
11. [Installation](#11-installation)
12. [Local execution](#12-local-execution)
13. [Docker execution](#13-docker-execution)
14. [Connecting with redis-cli](#14-connecting-with-redis-cli)
15. [Example commands](#15-example-commands)
16. [Running tests](#16-running-tests)
17. [Benchmarking](#17-benchmarking)
18. [Limitations](#18-limitations)
19. [Future improvements](#19-future-improvements)
20. [Architecture diagram](#20-architecture-diagram)
21. [Technical design decisions](#21-technical-design-decisions)
22. [Security considerations](#22-security-considerations)

---

## 1. Project overview

| | |
|---|---|
| Language | Python 3.11+ (tested on 3.11, 3.12 and 3.13) |
| Runtime dependencies | **None** (standard library only) |
| Networking | `asyncio` streams over TCP, default `127.0.0.1:6379` |
| Protocol | RESP2 plus inline commands |
| Persistence | Atomic JSON snapshots; optional append-only log (AOF) |
| Tests | 203 pytest tests, 95% branch coverage, `mypy --strict`, Ruff |
| Packaging | `pip install .`, Docker image, `docker compose`, GitHub Actions CI |

Source layout:

```
mini_redis/
  protocol.py        RESP parser (incremental, sans-IO) and encoder
  storage.py         Key-value engine, TTLs, lazy + active expiration
  commands.py        Command table, argument validation, reply semantics
  server.py          asyncio TCP server, connection limits, idle reaper, shutdown
  persistence.py     JSON snapshots: atomic write, load, quarantine, autosave
  aof.py             Optional append-only log with generations
  config.py          Immutable config from CLI flags and MINI_REDIS_* env vars
  logging_config.py  Text or JSON structured logs
  stats.py           Counters exposed by INFO
  client.py          Minimal async RESP client (tests, benchmark, health check)
  healthcheck.py     PING probe used by Docker HEALTHCHECK
  cli.py             Entry point (python -m mini_redis / mini-redis)
tests/               pytest suite (protocol, storage, commands, server,
                     persistence, concurrency, config)
benchmarks/          Load generator + measured results
scripts/             End-to-end acceptance test against a real process
```

## 2. Motivation

Redis looks like "a dictionary on a socket", but a usable server has to solve
several hard problems:

* **Framing a byte stream.** TCP has no message boundaries, so one `read()` may
  return half a command or five pipelined commands.
* **Serving many clients** without threads or locks.
* **Expiring keys** precisely without scanning the whole dataset.
* **Writing data to disk** so a crash never leaves a half-written file, without
  freezing other clients while saving.
* **Surviving hostile input**: oversized requests, endless partial requests,
  clients that never read their replies.

This project implements each of these from scratch, with tests and with
measurements (profiling and benchmarks) behind the performance claims.

## 3. Architecture

The code is split into layers. Each layer only calls the layer below it:

1. **Server (`server.py`)**: accepts connections and owns one asyncio task per
   client. It feeds received bytes into that client's parser, executes complete
   commands, and writes replies. It also enforces connection limits, runs the
   idle reaper, and handles graceful shutdown.
2. **Protocol (`protocol.py`)**: turns bytes into frames and replies into
   bytes. It never touches a socket, so it can be tested and reused directly.
3. **Commands (`commands.py`)**: validates arguments and maps each command to
   storage calls and Redis-style replies.
4. **Storage (`storage.py`)**: the in-memory data and TTLs. It has no I/O and
   no asyncio.
5. **Persistence (`persistence.py`, `aof.py`)**: snapshots and the append-only
   log, coordinated by `PersistenceManager`.

All mutable state lives on a `MiniRedisServer` instance. There is no
module-level mutable state, which is why the tests can start many independent
servers in one process. See the [diagram](#20-architecture-diagram).

## 4. Features

* RESP2 parsing and encoding: simple strings, errors, integers, bulk strings,
  null bulk strings, arrays, null arrays and nested arrays.
* Inline commands (`PING\r\n` typed into `nc`/telnet).
* Pipelining: all complete commands in a read are executed in order, and their
  replies are sent with a single write.
* 24 commands (below), with Redis-compatible replies and error messages.
* Per-key TTLs on a monotonic clock, with lazy and active (heap-based)
  expiration.
* JSON snapshots: `SAVE`, automatic saves (`every N seconds if >= M changes`),
  a save on shutdown, atomic replacement, recovery of TTLs, and quarantine of
  corrupted files.
* Optional append-only log with `always`, `everysec` or `no` fsync policies,
  replayed on startup and compacted by snapshots.
* Safeguards: maximum request size, array length and nesting depth;
  maximum clients; idle timeout (including slow-loris and stuck readers); and
  error messages that do not expose internals.
* Observability: `INFO` (clients, commands, expirations, persistence status) and
  structured text or JSON logs.
* Graceful shutdown on SIGINT/SIGTERM.
* Docker image (non-root, health check, data volume) and a CI pipeline.

## 5. Supported commands

Command names are case-insensitive. Arity errors use Redis's message:
`ERR wrong number of arguments for 'get' command`.

| Command | Reply | Behaviour |
|---|---|---|
| `PING [message]` | `+PONG`, or a bulk string echoing `message` | Health check |
| `ECHO message` | bulk string | Returns `message` |
| `SET key value [NX\|XX] [EX s\|PX ms\|KEEPTTL]` | `+OK`, or null if NX/XX prevented the write | A plain SET clears any TTL. `EX`/`PX` must be > 0 (`ERR invalid expire time in 'set' command`). Conflicting options give `ERR syntax error`. |
| `GET key` | bulk string or null | Missing or expired key gives null |
| `DEL key [key ...]` | integer | Number of keys removed |
| `EXISTS key [key ...]` | integer | Number of existing keys; duplicates are counted each time (as in Redis) |
| `EXPIRE key seconds` | `1` or `0` | `0` if the key is missing. A non-positive timeout deletes the key and returns `1` |
| `PEXPIRE key ms` | `1` or `0` | Like EXPIRE, in milliseconds |
| `TTL key` | integer | `-2` missing, `-1` no TTL, otherwise seconds rounded to nearest (as in Redis) |
| `PTTL key` | integer | Like TTL, in milliseconds |
| `PERSIST key` | `1` or `0` | Removes the TTL; `0` if the key is missing or has no TTL |
| `INCR key` / `DECR key` | integer | Missing key counts as 0. Keeps the TTL. Non-integer values give `ERR value is not an integer or out of range`; leaving the signed 64-bit range gives `ERR increment or decrement would overflow` |
| `INCRBY key n` / `DECRBY key n` | integer | Like INCR/DECR with a delta |
| `MSET key value [key value ...]` | `+OK` | Atomic: no client can observe a partial MSET |
| `MGET key [key ...]` | array | Null for each missing key |
| `TYPE key` | `+string` or `+none` | Only strings exist |
| `DBSIZE` | integer | Number of stored keys. Like Redis, may briefly include expired keys not yet reclaimed |
| `FLUSHDB [ASYNC\|SYNC]` | `+OK` | Removes all keys. Both modes run synchronously |
| `SAVE` | `+OK` or error | Writes a snapshot and replies when it is on disk. Unlike Redis's SAVE, **other clients keep being served** meanwhile |
| `INFO [section]` | bulk string | Sections: `server`, `clients`, `stats`, `persistence`, `keyspace` |
| `COMMAND [COUNT\|...]` | integer or empty array | Minimal support: `COMMAND COUNT` returns the number of commands; anything else (e.g. `COMMAND DOCS` from interactive redis-cli) returns an empty array |
| `QUIT` | `+OK` | Replies and closes the connection |

Integer arguments are parsed strictly as Redis does: no `+`, spaces, leading
zeros or underscores (all of which Python's `int()` accepts), and values must
fit in a signed 64-bit integer. Keys and values are **binary safe**: any byte
sequence, including `\r\n` and `\x00`, is allowed.

## 6. RESP protocol

RESP is a text-prefixed, length-delimited protocol. A client sends every
command as an array of bulk strings:

```
SET greeting hello   →   *3\r\n$3\r\nSET\r\n$8\r\ngreeting\r\n$5\r\nhello\r\n
```

| Type | Example | Python value |
|---|---|---|
| Simple string | `+OK\r\n` | `SimpleString("OK")` |
| Error | `-ERR bad\r\n` | `ErrorReply("ERR bad")` |
| Integer | `:42\r\n` | `int` |
| Bulk string | `$5\r\nhello\r\n` | `bytes` |
| Null bulk / null array | `$-1\r\n`, `*-1\r\n` | `None` |
| Array (may nest) | `*2\r\n:1\r\n*1\r\n:2\r\n` | `list` |

**How the parser works.** `RespParser` is *sans-IO*. The server calls
`feed(chunk)` with whatever `StreamReader.read()` returned, then iterates over
`frames()` to get every complete frame. Anything incomplete stays buffered for
the next read, so a command split across TCP segments, or many pipelined
commands in one segment, are handled the same way. Bulk strings are read by
their declared length, never by searching for `\r\n`, which makes them
binary safe. When a large bulk string is only partly received, the parser
remembers how many bytes it needs and skips re-parsing until they arrive. This
avoids quadratic re-scanning of large values.

**Limits are checked before allocation:**

| Limit | Default | Error |
|---|---|---|
| Bulk string length / request size (`max_request_bytes`) | 16 MiB | `invalid bulk length` (checked on the header, before the payload arrives) |
| Unparsed bytes buffered per client | 16 MiB + 64 KiB | `request exceeds maximum size` |
| Array length (`max_array_length`) | 1,048,576 | `invalid multibulk length` |
| Nesting depth (`max_nesting_depth`) | 8 | `maximum nesting depth exceeded` |
| Header / inline line length | 64 KiB | `line too long` |

A protocol error gets the reply `-ERR Protocol error: ...` and the connection
is closed, because the byte stream can no longer be trusted (Redis does the
same). Integers are validated with a strict regular expression. Invalid UTF-8
in simple strings or errors is replaced, never fatal. When an error message
echoes client input, CR/LF characters are neutralised so the input cannot
inject a fake reply frame.

## 7. Storage architecture

`Storage` keeps three structures:

* `_data: dict[bytes, bytes]` holds the values. Python dicts give average O(1)
  lookup, insertion and deletion.
* `_expires: dict[bytes, int]` maps a key to its deadline in **monotonic
  milliseconds**. Only keys with a TTL appear here.
* `_expiry_heap: list[(deadline, key)]` is a min-heap used for active
  expiration (next section).

Values are immutable `bytes` objects, so they can be shared with a snapshot
without copying them. Integer operations (INCR) parse the stored bytes and
write the new value back as bytes, as Redis does for its string type. The
engine is synchronous and has no I/O, and it knows nothing about sockets or
asyncio. A `dirty` counter records changes since the last snapshot and drives
autosave.

Measured memory overhead (CPython 3.13): about **200 bytes per key** for short
keys and values (1M keys ≈ 199 MB), mostly from Python object headers.

## 8. Expiration mechanism

* **Monotonic clock.** Deadlines come from `time.monotonic_ns()`, which never
  jumps when the system clock changes (NTP, manual changes). Integer
  milliseconds avoid floating-point rounding.
* **Lazy expiration.** Every read path (`GET`, `EXISTS`, `TTL`, `TYPE`, `INCR`
  and the rest) checks the deadline and deletes a key whose deadline has
  passed before using it. An expired key is never visible.
* **Active expiration.** Without it, keys that nobody reads would use memory
  forever. A background task runs every 100 ms and pops due entries from the
  min-heap. Each run handles at most 1,000 keys, so it never blocks the loop
  for long. If it hits that budget, it yields and runs again immediately.
* **Stale heap entries.** Changing or removing a TTL does not search the heap,
  which would be O(n). The new deadline is pushed, and when an entry is popped
  it is ignored unless it still matches `_expires[key]`. When stale entries
  outnumber live ones 2:1, the heap is rebuilt.
* **Semantics.** `SET` without `KEEPTTL` clears the TTL. `INCR`/`DECR` keep it.
  `EXPIRE` with a timeout ≤ 0 deletes the key. TTL rounds to the nearest second.
* **Across restarts**, monotonic values mean nothing, so snapshots store
  absolute Unix-millisecond expiry times. On load they are converted back to
  remaining time, and keys that expired while the server was down are dropped.

Redis samples random keys for active expiration instead of using a heap. The
heap is exact and costs O(log n) per TTL write; see
[design decisions](#21-technical-design-decisions).

## 9. Persistence strategy

### Snapshots (always available unless `--no-persistence`)

A snapshot is a JSON file (`data/dump.json` by default):

```json
{"format":"mini-redis-snapshot","version":1,"created_at_ms":1795720577367,
 "aof_generation":null,
 "entries":[{"key":"user:1","value":"Ada","encoding":"utf8","expires_at_ms":null}],
 "key_count":1}
```

Keys and values that are valid UTF-8 are stored readably. Binary data is
stored as base64 (`"encoding":"base64"`).

**Saving** (`SAVE`, autosave, or shutdown) works in three steps:

1. **Copy on the event loop.** Shallow-copy the key and TTL dicts. No `await`
   happens during this step, so the copy is a consistent point-in-time view
   and no command can interleave with it. (Measured: 68 ms for 1M keys.)
2. **Serialise and write in a worker thread** (`asyncio.to_thread`). The copy
   is streamed as JSON one entry at a time to a temporary file in the same
   directory, followed by `flush()` and `fsync()`.
3. **Publish atomically.** `os.replace(tmp, dump.json)` is an atomic rename,
   followed by an `fsync` of the directory. A crash at any point leaves either
   the old complete snapshot or the new complete one, never a partial file.
   If writing fails, the temp file is removed and the old snapshot stays.

Only one save runs at a time (an `asyncio.Lock`). Each save is shielded from
cancellation, so a client disconnecting mid-SAVE cannot interrupt it.

**Automatic saves**: every `--save-interval` seconds (default 60) if at least
`--save-min-changes` writes (default 1) happened. A failed autosave is logged
and retried after the next interval. A final snapshot is written on graceful
shutdown (unless `--no-save-on-shutdown`).

**Loading**: leftover `.dump.json.*.tmp` files from a crash are removed. A
missing snapshot means an empty start. A **corrupted** snapshot (invalid JSON,
wrong format or version, `key_count` mismatch, bad field types, invalid
base64) is renamed to `dump.json.corrupt-<timestamp>`, so it is kept for
inspection and never overwritten, and the server starts empty with an `ERROR`
log. With `--strict-snapshot-load` the server refuses to start instead.

### Append-only log (optional: `--aof`)

Each write appends a record to `appendonly.<generation>.aof`. Records hold the
key's **resulting state**, not the client's command:

```
SET <key> <value> [PXAT <unix-ms>]   (key exists after the write)
DEL <key>                            (key does not exist after the write)
FLUSHDB
```

Storing states makes replay idempotent and keeps TTLs exact. Replaying
`EXPIRE k 10` an hour later would extend the TTL, and replaying `INCR` on a
key that has since expired would resurrect it. A `SET ... PXAT` record whose
time has passed simply deletes the key.

* **fsync policy** (`--aof-fsync`): `always` (fsync before replying; slowest),
  `everysec` (default; background fsync of a duplicated fd every second, so up
  to ~1 s of writes can be lost on power failure), or `no` (the OS decides).
* **Generations and compaction**: when a snapshot starts, the log rotates to a
  new generation in the same event-loop step as the data copy. The snapshot
  records "replay from generation N". Older generations are deleted only after
  the snapshot is safely on disk. On startup with the AOF enabled, the server
  loads the snapshot, replays the newer generations, then writes a fresh
  snapshot before accepting clients. If that write fails, the server exits
  instead of running without durability.
* **Damaged logs**: a truncated last record (crash during an append) is
  ignored with a warning. Corruption in the middle of a file stops that file's
  replay, with an error log.

### Durability limitations

* **Snapshots only (default):** every write since the last successful snapshot
  is lost on a crash or `kill -9`. With the default policy, that can be up to
  60 seconds of writes. A graceful shutdown (SIGTERM, `docker stop`) saves
  first.
* **AOF `everysec`:** up to about 1 second of writes can be lost on power
  failure. Records are written to the OS page cache before the reply, so a
  process crash alone (without power loss) loses nothing that was acknowledged.
* **AOF write errors** (for example, a full disk) are logged and counted in
  `INFO` (`aof_write_errors`), but the command still succeeds in memory. Redis
  would instead reject writes.
* JSON is human-readable but larger and slower than a binary format like
  Redis's RDB (1M short keys → 84 MB file; streamed SAVE ≈ 3 s on the benchmark
  machine).

## 10. Concurrency model

* **One thread, one event loop, one task per client.** The server never uses
  threads or locks for command execution.
* **Atomicity.** Command handlers are synchronous functions. The only `await`
  points in the server are socket reads and writes (and SAVE's wait for its
  worker thread, *after* the data copy). A command therefore runs from start
  to finish without interleaving, so **every command is atomic**, including
  multi-key `MSET`, `DEL` and `MGET`. `test_mset_is_atomic_for_concurrent_readers`
  checks that readers never observe a half-applied MSET, and
  `test_concurrent_incr_loses_no_updates` checks that 50 clients × 200 INCRs
  give exactly 10,000.
* **No multi-command transactions** (no `MULTI`/`EXEC`). Atomicity is per
  command.
* **Fairness.** A client's pipelined batch from one `read()` (≤ 64 KiB) runs
  without yielding, which bounds how long one client can hold the loop. Replies
  are flushed whenever they exceed 1 MiB, to bound memory.
* **Backpressure.** If a client stops reading, its replies fill the socket
  buffers and `drain()` waits. Because the waiting client stops refreshing its
  activity time, the idle reaper eventually aborts it (tested).
* **The worker thread.** SAVE serialises in a thread that shares the GIL with
  the event loop. Encoding entry by entry lets the GIL switch back to the loop
  every few milliseconds. Measured with 1M keys: worst-case PING latency during
  a SAVE was 38 ms (it was 495 ms when the whole document was encoded in one
  `json.dumps` call).

## 11. Installation

```bash
git clone https://github.com/SerpilUmayGedikli/mini-redis.git
cd mini-redis
python3 -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                  # only needed for tests/linting
pip install -e .                                     # optional: installs the `mini-redis` command
```

The server itself needs nothing beyond Python 3.11+; `requirements.txt` is
intentionally empty.

## 12. Local execution

```bash
python main.py                          # 127.0.0.1:6379, data in ./data
python -m mini_redis --port 6380        # same thing via the package
mini-redis --help                       # after `pip install -e .`
```

Common options (each also available as a `MINI_REDIS_<NAME>` environment
variable; CLI flags take precedence):

| Flag | Env var | Default |
|---|---|---|
| `--host` | `MINI_REDIS_HOST` | `127.0.0.1` |
| `--port` | `MINI_REDIS_PORT` | `6379` |
| `--data-dir` | `MINI_REDIS_DATA_DIR` | `data` |
| `--save-interval` / `--save-min-changes` | `MINI_REDIS_SAVE_INTERVAL_SECONDS` / `..._SAVE_MIN_CHANGES` | `60` / `1` |
| `--aof`, `--aof-fsync` | `MINI_REDIS_AOF_ENABLED`, `MINI_REDIS_AOF_FSYNC` | off, `everysec` |
| `--no-persistence` | `MINI_REDIS_PERSISTENCE_ENABLED=false` | persistence on |
| `--strict-snapshot-load` | `MINI_REDIS_STRICT_SNAPSHOT_LOAD` | off |
| `--max-clients` | `MINI_REDIS_MAX_CLIENTS` | `1000` |
| `--client-timeout` (0 = off) | `MINI_REDIS_CLIENT_TIMEOUT_SECONDS` | `300` |
| `--max-request-bytes` | `MINI_REDIS_MAX_REQUEST_BYTES` | `16777216` |
| `--log-level`, `--log-format text\|json` | `MINI_REDIS_LOG_LEVEL`, `MINI_REDIS_LOG_FORMAT` | `INFO`, `text` |

Stop the server with `Ctrl+C` or `kill <pid>` (SIGTERM). Both trigger a
graceful shutdown with a final snapshot.

## 13. Docker execution

```bash
docker compose up --build -d     # build and start in the background
docker compose ps                # STATUS shows (healthy) once PING succeeds
docker compose logs -f           # follow the JSON logs
redis-cli -p 6379 PING           # talk to it from the host
docker compose restart           # data survives (named volume mini-redis-data)
docker compose stop              # graceful: SIGTERM → final snapshot
docker compose down              # stop and remove the container (keeps the volume)
docker compose down -v           # ...and delete the data volume
```

The image is `python:3.12-slim` plus the package, running as the non-root
UID 10001 with a health check (`python -m mini_redis.healthcheck`). The
compose file publishes the port on **127.0.0.1 only**. Options can be passed
as environment variables (for example `MINI_REDIS_AOF_ENABLED=true docker
compose up -d`) or by changing the host port with `MINI_REDIS_HOST_PORT=6380`.
Use `PYTHON_IMAGE=<mirror>/python:3.12-slim` to build from a registry mirror.

## 14. Connecting with redis-cli

```bash
redis-cli -h 127.0.0.1 -p 6379          # interactive
redis-cli -p 6379 SET greeting hello    # one-shot
printf 'PING\r\n' | nc 127.0.0.1 6379    # raw inline command → +PONG
```

`redis-cli` (7.x), `redis-benchmark` and `redis-py` (5.x, including
pipelines) have been tested against the server; see
`tests/test_server.py::test_redis_py_client_compatibility` and the `redis-cli`
CI job.

## 15. Example commands

```text
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET user:1 "Ada Lovelace"
OK
127.0.0.1:6379> GET user:1
"Ada Lovelace"
127.0.0.1:6379> SET session abc EX 30
OK
127.0.0.1:6379> TTL session
(integer) 30
127.0.0.1:6379> PERSIST session
(integer) 1
127.0.0.1:6379> TTL session
(integer) -1
127.0.0.1:6379> INCR visits
(integer) 1
127.0.0.1:6379> MSET a 1 b 2
OK
127.0.0.1:6379> MGET a b missing
1) "1"
2) "2"
3) (nil)
127.0.0.1:6379> EXISTS a b missing
(integer) 2
127.0.0.1:6379> DEL a b
(integer) 2
127.0.0.1:6379> INCR user:1
(error) ERR value is not an integer or out of range
127.0.0.1:6379> SET lock owner NX
OK
127.0.0.1:6379> SET lock other NX
(nil)
127.0.0.1:6379> SAVE
OK
127.0.0.1:6379> INFO keyspace
# Keyspace
keys:4
```

## 16. Running tests

```bash
pytest                                   # 203 tests, ~4 s
pytest --cov --cov-report=term-missing   # coverage (95% branch coverage)
ruff check . && ruff format --check .    # lint + formatting
mypy                                     # strict type checking of mini_redis/
python scripts/integration_test.py       # acceptance test against a real process
python scripts/integration_test.py --port 6379   # ...or against a running server/container
```

| Test file | What it covers |
|---|---|
| `test_protocol.py` | Encoding of all types; parsing of valid, invalid, partial (byte by byte), pipelined, binary, nested and 1 MiB messages; every safety limit; deep-nesting attack; inline commands; CRLF injection |
| `test_storage.py` | SET/GET/DEL/EXISTS, NX/XX/KEEPTTL, TTL edge cases, lazy and active expiration, stale heap entries, heap compaction, strict int64 parsing, overflow |
| `test_commands.py` | Reply semantics and error messages of every command, option parsing, sanitised unknown-command errors |
| `test_server.py` | Real TCP: pipelining, split writes, protocol errors closing the connection, oversized requests, 2 MiB values, QUIT, disconnects mid-request, max clients, idle timeout, slow-loris, clients that never read, background expiration, graceful shutdown, SIGTERM on a real subprocess, **redis-py compatibility** |
| `test_persistence.py` | Snapshot round trip (binary/Unicode), 13 kinds of corrupted documents, atomic write under fsync failure, save errors not leaking paths, TTLs across restarts, keys expired while offline, quarantine and strict mode, autosave, AOF crash recovery, truncated or corrupted AOF, generation compaction |
| `test_concurrency.py` | 50 clients × 200 INCR, atomic MSET under concurrent MGET, isolation from misbehaving clients, interleaved pipelines, SAVE during concurrent writes, abrupt disconnects under load, connection limit under concurrent connects |
| `test_config.py` | CLI/env precedence and validation, JSON/text logging, CLI exit codes, health check |

The CI workflow (`.github/workflows/tests.yml`) runs lint, format and type
checks; the tests with an 85% coverage gate on Python 3.11, 3.12 and 3.13; the
acceptance script; a benchmark smoke run; a `redis-cli` compatibility job; and
a Docker job that builds, waits for `healthy`, runs the acceptance checks
against the container, and verifies that data survives a restart.

## 17. Benchmarking

Measured on a 2-vCPU cloud VM (Python 3.13, Redis 7.0.15, persistence off,
50 clients, 100k requests, `redis-benchmark`). Full details, raw data and the
Python generator results are in [benchmarks/README.md](benchmarks/README.md).

| Server | SET req/s | GET req/s | GET p50 | SET req/s (pipeline 16) |
|---|---:|---:|---:|---:|
| Mini Redis | 23,127 | 24,882 | 1.90 ms | 100,301 |
| Redis 7.0 | 119,474 | 118,906 | 0.23 ms | 1,098,901 |

Real Redis is about 5× faster without pipelining and about 10× faster with it.
That is the expected gap between interpreted Python and optimised C. Profiling
led to two optimisations: skipping no-op `drain()` calls and replacing
per-read timers with an idle reaper. Together they gave +20% throughput.

```bash
python -m mini_redis --port 6390 --no-persistence &
python benchmarks/benchmark.py --target mini=127.0.0.1:6390 --clients 50 --requests 100000
redis-benchmark -p 6390 -t set,get -n 100000 -c 50 -r 10000 --csv
```

## 18. Limitations

* **Strings only.** No lists, hashes, sets, sorted sets or streams. `TYPE` only
  returns `string` or `none`.
* **Single database**: no `SELECT`, no `KEYS`/`SCAN`, no `RENAME`.
* **Not supported:** `MULTI`/`EXEC`, `WATCH`, Lua scripting, pub/sub,
  replication, clustering, `AUTH`/ACLs, TLS, RESP3/`HELLO`, `CLIENT`, `CONFIG`,
  `BGSAVE`, `EXPIRE` options (`NX`/`XX`/`GT`/`LT`), `SET ... GET/EXAT/PXAT`,
  eviction policies and `maxmemory`.
* **Inline commands** are split on whitespace; quoted arguments are not
  supported.
* **Single core**: one event loop. CPU-bound work (especially many clients)
  does not scale across cores.
* **Memory**: about 200 bytes per small key. There is no memory limit, so a
  client can fill RAM with large or many values.
* **SAVE pauses**: the copy step blocks the loop (68 ms for 1M keys), and the
  worker thread competes for the GIL (worst-case latency observed: 38 ms with
  1M keys).
* **Durability**: see [durability limitations](#durability-limitations).
* `COMMAND` and `INFO` are minimal, sized for client compatibility and basic
  observability.

## 19. Future improvements

* More data types (hashes and lists are a natural next step) and `WRONGTYPE`
  errors.
* `AUTH` with a password from an environment variable, and TLS via
  `ssl.SSLContext` on `asyncio.start_server`.
* `maxmemory` with LRU/LFU eviction (an approximate LRU via sampling, like
  Redis).
* `MULTI`/`EXEC` (queue the commands and run them in one synchronous step,
  which the single-threaded model makes simple).
* Pub/sub (per-channel subscriber sets, writing to subscribers' transports).
* A binary snapshot format, or snapshotting in a forked child process to
  avoid GIL contention (copy-on-write, like Redis's `BGSAVE`).
* Prometheus metrics endpoint, `SLOWLOG`, `CLIENT LIST`.
* Multi-core scaling with `SO_REUSEPORT` workers that own key shards.
* Property-based protocol fuzzing with Hypothesis.

## 20. Architecture diagram

```mermaid
flowchart LR
    subgraph Clients
        C1[redis-cli]
        C2[redis-py app]
        C3[redis-benchmark]
    end

    subgraph Process["mini-redis process (single asyncio event loop)"]
        L["asyncio.start_server<br/>accept + max_clients check"]
        subgraph PerClient["one task per connection"]
            R["StreamReader.read()"] --> P["RespParser<br/>feed() / frames()<br/>size + depth limits"]
            P --> D["CommandProcessor<br/>arity + arg validation"]
            D --> E["encode() replies<br/>StreamWriter.write / drain"]
        end
        S[("Storage<br/>dict data · dict expires · min-heap")]
        D <--> S
        BG1["active expiry task<br/>every 100 ms, bounded"] --> S
        BG2["idle reaper<br/>closes idle / stuck clients"]
        BG3["autosave task"] --> PM
        PM["PersistenceManager"]
        D -- "SAVE" --> PM
        D -- "write commands" --> AOF["AppendOnlyLog<br/>(optional)"]
    end

    subgraph Disk["data/ directory"]
        SNAP["dump.json"]
        AOFF["appendonly.N.aof"]
    end

    C1 & C2 & C3 -- "RESP over TCP" --> L --> R
    E -- "RESP replies" --> C1 & C2 & C3
    PM -- "1. copy dicts on loop<br/>2. stream JSON in worker thread<br/>3. fsync + os.replace" --> SNAP
    AOF -- "state records, fsync policy" --> AOFF
    PM -. "rotate generation / delete old" .-> AOFF
```

## 21. Technical design decisions

| Decision | Why | Trade-off / alternative |
|---|---|---|
| **asyncio, one thread** | Redis's model: no locks, every command is atomic for free, thousands of idle connections cost little memory | One core only. Threads would need locks around every data structure and would still be limited by the GIL |
| **Sans-IO parser** | Testable byte by byte without sockets; reused for client replies and AOF replay | Slightly more code than `readuntil()` / `readexactly()` directly on the stream |
| **Per-client buffer + "bytes needed" hint** | Avoids re-scanning a 16 MiB value on every 64 KiB read | Some bookkeeping |
| **Integer monotonic ms** | Immune to wall-clock jumps; exact arithmetic | Must convert to Unix time for persistence |
| **Min-heap for active expiry** | Exact: expired keys are reclaimed promptly; O(log n) per TTL write | Redis samples random keys instead (no extra index, approximate). Stale entries need lazy deletion + periodic compaction |
| **JSON snapshots** | Human-readable and debuggable; standard library only | Larger and slower than a binary format |
| **Copy dicts, serialise in a thread** | Consistent point-in-time view; the event loop pauses only for the C-level dict copy | Memory roughly doubles for the dict tables during a save; the thread still shares the GIL (mitigated by streaming) |
| **tmp file + fsync + `os.replace` + dir fsync** | Old snapshot or new, never half | One extra fsync |
| **Quarantine corrupt snapshots** | Keeps the evidence and never overwrites it; the service still starts | Starting empty may surprise users; `--strict-snapshot-load` exists for those who prefer a hard failure |
| **State-based AOF records** | Idempotent replay; TTLs and counters stay correct | Records are larger than the original command for big values |
| **AOF generations** | Snapshot + log compaction without a crash window that loses writes | More files to manage |
| **Idle reaper instead of per-read timeouts** | Profiling: per-read `asyncio.timeout` cost ~10% CPU; one sweep also catches clients stuck in `drain()` | A timed-out client is closed up to 1 s (or timeout/4) late |
| **Strict arity table (Redis convention)** | Uniform error messages; one place to see each command's shape | — |
| **No runtime dependencies** | Easy to audit and run anywhere | Hand-written protocol and client |

## 22. Security considerations

**This server is for local development and education. It has no
authentication and no encryption. Never expose it to the internet or an
untrusted network.**

Implemented safeguards:

* Binds to `127.0.0.1` by default. Docker publishes it on the host's
  `127.0.0.1` only.
* Request size, array length, nesting depth and line length limits are
  enforced before memory is allocated. A `*1\r\n` × 100,000 nesting attack is
  rejected without recursion errors.
* `max_clients` (default 1000). Extra connections get
  `ERR max number of clients reached` and are closed.
* Idle timeout (default 300 s) through the reaper. It also defeats slow-loris
  partial requests and clients that never read their replies. Timed-out
  connections are aborted, not drained.
* Error replies are generic and never include file paths, errno text or stack
  traces (for example `ERR snapshot failed, check the server logs`). Details go
  to the server log only.
* Client input echoed in errors is truncated and stripped of control
  characters, and CR/LF can never appear inside a simple string or error frame.
* Files: atomic writes, temp files created with `mkstemp` (mode 0600), no
  paths taken from clients, and the container runs as a non-root UID.
* No secrets anywhere in the code or configuration.

Known gaps: no AUTH/ACLs, no TLS, no memory cap (a local client can exhaust
RAM), and `FLUSHDB` is available to every client.

To use it beyond localhost, at minimum put it behind a TLS-terminating proxy
with authentication, firewall the port, and add a memory limit (for example a
container memory limit).

## License

[MIT](LICENSE)
