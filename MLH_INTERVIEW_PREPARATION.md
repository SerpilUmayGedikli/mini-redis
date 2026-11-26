# MLH Fellowship Interview Preparation: Mini Redis

> **Read this first: honesty matters.** This project was generated with an
> AI assistant (Claude). That is fine to say in an interview, and you should
> say it if asked. What interviewers assess is whether **you** understand the
> code, can defend its decisions and can change it. Do not claim you wrote it
> by hand. A strong, truthful framing is: *"I used an AI assistant to build
> it, then studied every module, ran the tests and benchmarks myself, and I
> can walk you through any part of it."* Make that true. Before an interview:
>
> 1. Read every file in `mini_redis/` (about 2,300 lines) and the tests.
> 2. Run `pytest`, `python scripts/integration_test.py`, the benchmark and
>    `docker compose up --build` yourself, on your own machine.
> 3. Make at least one change yourself (ideas in section O) so you have a real
>    story about working in the codebase.
>
> All numbers in this document were measured on the build machine (2-vCPU
> cloud VM, Python 3.13). Re-measure on your machine and quote your own
> numbers.

---

## A. Project architecture explanation

Mini Redis is a single-process TCP server with five layers, each calling only
the one below it:

1. **`server.py`, the network layer.** `MiniRedisServer.start()` calls
   `asyncio.start_server()`, and asyncio creates one task per connection
   running `_handle_client`. That task loops: `reader.read(64 KiB)` →
   `parser.feed()` → for each complete frame, `processor.execute()` → collect
   replies → `writer.write()` once. It also enforces `max_clients`, runs the
   **idle reaper** and the **active expiry** background tasks, and implements
   graceful shutdown.
2. **`protocol.py`, the wire format.** `RespParser` is *sans-IO*: it turns bytes
   into Python values (`frames()`) and `encode()` turns values into bytes. It
   never touches a socket.
3. **`commands.py`, semantics.** A table of `CommandSpec(name, handler, arity,
   write, key_fn)`. `execute()` looks up the command, checks arity, calls the
   handler, converts `CommandError` into a RESP error, and, for write commands,
   tells the AOF which keys changed.
4. **`storage.py`, data.** Dicts for values and TTL deadlines plus a min-heap
   for expiry. No I/O, no asyncio.
5. **`persistence.py` + `aof.py`, durability.** JSON snapshots (atomic write)
   and an optional append-only log, coordinated by `PersistenceManager`.

Cross-cutting pieces: `config.py` (a frozen dataclass from CLI flags and env
vars), `logging_config.py` (text or JSON logs), `stats.py` (counters for
INFO), `client.py` (a small async client used by the tests, benchmark and
health check).

**One-sentence summary:** *"It's an asyncio TCP server where each connection
has its own incremental RESP parser; commands execute synchronously against
an in-memory dict, which makes every command atomic; and persistence copies
the data on the event loop but serialises it in a worker thread with an
atomic file replace."*

## B. Why asyncio was selected

* **The workload is I/O-bound with many connections.** Most of a cache
  server's time is spent waiting on sockets. asyncio multiplexes thousands of
  connections on one thread with `epoll`/`kqueue`. Each connection costs a
  small task object and a buffer, not a thread stack.
* **Atomicity without locks.** With a single thread, code between two `await`s
  cannot be interrupted by another client. Command handlers contain no
  `await`, so every command is atomic. With threads, every access to the dict
  and heap would need a lock, and INCR's read-modify-write would be a classic
  race.
* **It matches Redis's design.** Redis executes commands on one main thread
  with an event loop (`ae`). Copying the model makes the comparison
  meaningful.
* **The GIL makes threads a poor fit anyway.** CPython threads don't run
  Python bytecode in parallel, so threads would add locking complexity
  without adding throughput for CPU-bound command execution.

**Costs to acknowledge:** one CPU core only; any blocking call (disk I/O,
heavy CPU work) stalls *every* client, which is why snapshot serialisation
runs in a worker thread; and asyncio's per-event overhead in Python is why the
server is about 5× slower than Redis.

**Alternatives:** threads plus locks (simpler code, worse scaling, lock
contention); `selectors` directly (less overhead, much more code);
multiprocessing with sharding (multi-core, but cross-shard commands like MSET
become hard); `uvloop` (a drop-in faster event loop, but a dependency).

## C. How TCP communication works

* TCP gives a **reliable, ordered byte stream**, *not messages*. The server
  must find message boundaries itself; that is what RESP's length prefixes are
  for.
* **Connection setup:** the client sends SYN, the server's kernel answers
  SYN-ACK, the client sends ACK. The kernel completes the handshake and queues
  the connection in the listen backlog. asyncio's `accept()` takes it and
  calls `_handle_client` with a `StreamReader`/`StreamWriter` pair.
* **Reading:** `await reader.read(65536)` returns *whatever bytes have
  arrived*: possibly half a command, possibly 500 pipelined commands. An empty
  `b""` means the peer closed its side (FIN). This is why the code never
  assumes one read equals one request.
* **Writing:** `writer.write()` tries to send immediately and buffers the rest
  in user space. `await writer.drain()` waits while that buffer is above a
  high-water mark. That wait is **backpressure**: a client that stops reading
  stops the server from writing more to it. The server skips `drain()` when
  the buffer is empty (it cannot block, and skipping it saves CPU).
* **Closing:** `writer.close()` sends FIN after the buffer flushes.
  `transport.abort()` (used by the idle reaper) drops the connection
  immediately, sending RST and discarding unsent data. That's important for a
  client that will never read.
* **Loopback:** benchmarks run over `127.0.0.1`, so there is no real network
  latency. Real deployments would add RTT to every non-pipelined request,
  which makes pipelining even more valuable.
* `SO_REUSEADDR` (`reuse_address=True`) allows a restart to bind even while
  old connections sit in `TIME_WAIT`.

## D. How RESP parsing works

Walk through `RespParser._parse()` for
`*2\r\n$3\r\nGET\r\n$1\r\nk\r\n`:

1. The first byte `*` means an array. `_read_line` finds `\r\n` and reads the
   count `2`, validated by the regex `-?[0-9]{1,19}`, so `+2`, ` 2` and `2_0`
   are rejected.
2. For each element it recurses with `depth + 1`. `$3` means a bulk string of
   **exactly 3 bytes**, read by length rather than by searching for `\r\n`.
   That makes bulk strings *binary safe*: values may contain `\r\n` or
   `\x00`. Then it checks that the next two bytes are `\r\n`.
3. It returns `([b"GET", b"k"], end_position)`. `frames()` advances `_pos` and
   yields the frame.

**Incomplete input:** if the buffer ends mid-frame, the inner code raises the
private `_IncompleteError`, possibly carrying `needed_total` (for a bulk
string, the exact byte count needed). `frames()` stops, keeping the buffer.
On the next `feed()`, if the buffer is still shorter than `needed_total`, it
doesn't even try to parse. Without this hint, a 16 MiB value arriving in
64 KiB chunks would be re-parsed 256 times (quadratic work).

**Errors and limits:** bad type bytes, bad integers, a missing CRLF, a length
over `max_bulk_length`, an array over `max_array_length`, depth over
`max_depth`, or a header line over 64 KiB all raise `ProtocolError`. The
limits are checked on the **header** (`$999999999`), before the payload
arrives, so memory is never reserved for a size the client merely claimed.
The server replies `-ERR Protocol error: ...` and closes the connection,
because once framing is lost it is impossible to know where the next command
starts.

**Buffer management:** consumed bytes are dropped from the `bytearray` after
each complete frame, either cleared entirely or trimmed once more than 64 KiB
has been consumed. That keeps memory bounded without an O(n) copy per frame.

**Encoding:** `encode()` maps `SimpleString` → `+`, `ErrorReply` → `-`,
`int` → `:`, `bytes` → `$len`, `None` → `$-1`, `list` → `*n` (recursively).
CR/LF in simple strings and errors are replaced with spaces, because an error
that echoes client input could otherwise inject a forged `+OK` frame.

## E. How multiple clients are handled

* Each connection gets its own **task** and its own **parser**, so partial
  data from one client can never mix with another's.
* While one task awaits `read()`, the event loop runs other tasks. A slow or
  silent client costs nothing except its buffer.
* **Shared state** is the single `Storage` instance, which is safe because
  only the event loop thread touches it.
* **Pipelining:** all complete frames from one read are executed in order and
  their replies sent with one `write()`, which preserves Redis's ordering
  guarantee per connection.
* **Limits:** at `max_clients`, new connections get
  `-ERR max number of clients reached` and are closed. The **idle reaper**
  (`_idle_reaper`) sweeps every `min(1 s, timeout/4)` and aborts connections
  whose `last_activity` is older than `client_timeout_seconds`. Because
  `last_activity` is updated after reads and after a blocked `drain()`
  completes, it catches idle clients, slow-loris partial requests, and
  clients that never read their replies.
* **Cleanup:** the `finally:` block in `_handle_client` always removes the
  connection from the registry, decrements counters and closes the writer,
  whatever happened (EOF, reset, protocol error, cancellation).
* **Tests:** `tests/test_concurrency.py` (50 clients × 200 INCR = exactly
  10,000; no torn MSET reads; misbehaving clients isolated; the connection
  limit under 30 concurrent connects).

## F. How expiration works

* **Storage:** `_expires[key] = deadline` in monotonic milliseconds
  (`time.monotonic_ns() // 1_000_000`). The monotonic clock never goes
  backwards when NTP or a user changes the wall clock. With `time.time()`, a
  clock change of one hour could expire or extend every key.
* **Lazy expiration:** `_contains()` → `_evict_if_expired()` runs on every
  read path. An expired key is deleted the moment anyone touches it, so it is
  never visible.
* **Active expiration:** a background task calls `expire_due_keys(1000)`
  every 100 ms. It pops heap entries whose deadline has passed and deletes the
  key only if `_expires[key] == deadline`; otherwise the entry is stale
  because the TTL changed or was removed. At most 1,000 entries are examined
  per call, so one call cannot stall clients; if the budget was used up, it
  runs again right away (after yielding).
* **Heap compaction:** when the heap holds over twice as many entries as there
  are live TTLs (and over 1,024 entries), it is rebuilt from `_expires`.
* **Edge semantics** (matching Redis): the deadline is exclusive (expired when
  `deadline <= now`); `SET` clears the TTL unless `KEEPTTL`; `INCR` keeps it;
  `EXPIRE key 0` or a negative value deletes the key; `TTL` rounds to the
  nearest second; `DBSIZE` can briefly count expired-but-unreclaimed keys.
* **Persistence:** deadlines are converted to absolute Unix ms when saved
  (`wall_now + (deadline - mono_now)`) and back when loaded; already-expired
  keys are skipped.
* **Testing:** `FakeClock` in `tests/conftest.py` is injected into `Storage`,
  so TTL tests are instant and deterministic (no `sleep`).

## G. How persistence works

**Snapshot (`PersistenceManager.save` → `_save_locked`):**

1. Take the `asyncio.Lock` so only one save runs at a time.
2. On the event loop: `storage.snapshot()` does `dict(self._data)` and
   `dict(self._expires)`, two C-level shallow copies (68 ms for 1M keys).
   Because there is no `await`, this is a consistent point-in-time copy.
   Values are immutable `bytes`, so sharing them is safe. If the AOF is on, it
   rotates to a new generation in the same step.
3. In a worker thread (`asyncio.to_thread`): `SnapshotEncoder` streams JSON
   entry by entry into a temp file from `tempfile.mkstemp` in the same
   directory, then `flush()` + `os.fsync()`.
4. `os.replace(tmp, dump.json)`: an atomic rename on POSIX and Windows. Then
   the directory is fsynced so the rename itself is durable.
5. On success, subtract the "dirty" count captured at copy time (writes made
   *during* the save still count), record the timestamp, and delete old AOF
   generations. On failure, delete the temp file, log the details and raise
   `PersistenceError`; the client sees only `ERR snapshot failed, check the
   server logs`.

**Why `asyncio.shield`?** If the client that issued SAVE disconnects, its task
is cancelled. Without the shield, cancellation would release the lock while
the thread was still writing. With it, the save completes regardless.

**Load:** remove leftover temp files → parse and validate (`parse_document`
checks format, version, types, base64 and `key_count`) → on corruption,
rename to `dump.json.corrupt-<ts>` and start empty (or exit with
`--strict-snapshot-load`) → restore keys, converting TTLs → replay the AOF if
enabled.

**AOF:** after each successful write command, `record_keys()` appends the
*resulting state* of each touched key (`SET k v [PXAT unix_ms]` or `DEL k`).
Replay is therefore idempotent and TTL-safe. Generations let a snapshot
"cover" older log files, which are deleted only after the snapshot is safely
on disk.

## H. How atomicity is maintained

* **Per command:** handlers are synchronous; there is no `await` inside
  `execute()` for anything except SAVE. The event loop can't switch tasks in
  the middle, so `MSET a 1 b 2` is visible all at once or not at all, and
  INCR's read-modify-write can't race. Verified by
  `test_mset_is_atomic_for_concurrent_readers` and
  `test_concurrent_incr_loses_no_updates`.
* **Snapshot consistency:** the copy happens in one synchronous step, so a
  snapshot never contains half of an MSET.
* **On disk:** temp file + fsync + `os.replace` means a reader or crash sees
  the complete old file or the complete new file.
* **AOF vs snapshot:** rotation happens in the same synchronous step as the
  copy, so every write is either in the snapshot or in a newer log
  generation, never in neither.
* **What is *not* atomic:** sequences of commands (no MULTI/EXEC), and a
  pipelined batch: other clients can run between batches.
* **The rule to remember:** *"In asyncio, atomicity boundaries are the
  `await`s. If I ever add an `await` inside a command handler, that command
  stops being atomic."*

## I. Performance bottlenecks

Measured numbers (see `benchmarks/README.md`):

* **Throughput:** `redis-benchmark`, 50 clients: Mini Redis about 23k SET and
  25k GET req/s, versus Redis about 119k. With pipeline 16: about 100–125k
  versus about 1.1M.
* **Where the time goes** (from `cProfile` under load): `epoll` wait, socket
  `send`, RESP parsing (`_parse` with recursion and slicing), asyncio's
  per-read machinery (`StreamReader.read`, futures, task switches), and,
  before optimisation, `asyncio.timeout` timers at about 13%.
* **Optimisations made from profiling:**
  1. Skip `drain()` when the write buffer is empty.
  2. Replace per-read `asyncio.timeout` with a periodic idle reaper.

  Together: +20% throughput (19.3k → 23.1k SET).
* **Snapshot pauses:**
  1. Building per-key objects on the loop took 1,099 ms for 1M keys. Copying
     only the dicts there takes 68 ms (16× better).
  2. Encoding the whole document in one `json.dumps` held the GIL, giving a
     worst-case PING of 495 ms during SAVE. Streaming entry by entry brought
     it to 38 ms. The trade-off: SAVE itself got slower (about 1.7 s → 3 s),
     because the thread now shares the GIL with the loop.
* **Memory:** about 200 bytes per small key (Python object headers, dict
  entries). Redis uses much less per key.
* **Single core:** one Python thread can't use more cores.
* **The benchmark trap:** the Python load generator itself becomes the
  bottleneck at ≥ 10 clients and showed Mini Redis "faster" than Redis.
  Cross-checking with `redis-benchmark` exposed the artefact. Be ready to tell
  this story; it shows measurement maturity.

**Next steps if asked:** `uvloop`; a hand-optimised parser fast path for
"array of bulk strings"; avoiding `bytes(bytearray[...])` copies with
`memoryview`; multiple processes with `SO_REUSEPORT` and key sharding; moving
the hot path to C, Cython or Rust.

## J. Known limitations

* Strings only; no lists, hashes, sets or sorted sets.
* No AUTH, TLS, ACLs, MULTI/EXEC, pub/sub, replication, clustering, eviction
  or `maxmemory`.
* Only RESP2; `COMMAND` is a stub; inline commands don't support quotes.
* One core; about 5× slower than Redis.
* Snapshot-only mode can lose up to `save_interval` seconds of writes on a
  crash. AOF `everysec` can lose about 1 s on power loss. AOF write failures
  don't reject writes.
* SAVE still pauses the loop briefly (68 ms at 1M keys) and causes GIL
  contention (38 ms worst case).
* No memory limit: a local client can exhaust RAM.
* JSON snapshots are large (84 MB for 1M small keys).

## K. Trade-offs and alternative designs

| Area | Chosen | Alternative | Why chosen / when the alternative wins |
|---|---|---|---|
| Concurrency | single-threaded asyncio | threads + locks; multiprocess sharding | No locks, atomic commands. Sharding wins for multi-core throughput |
| Parsing | sans-IO incremental parser | `readuntil` / `readexactly` | Testable byte by byte and reused for AOF; the stream approach is less code |
| Active expiry | min-heap, exact | Redis-style random sampling | Exact and simple to test. Sampling needs no extra index (less memory) and is probabilistically good enough |
| Clock | monotonic ms | wall clock | Robust to clock jumps. Wall clock is needed only on disk |
| Snapshot format | JSON | binary (RDB-like), pickle | Readable, no dependencies. Binary is smaller and faster. Pickle is unsafe to load from untrusted files |
| Snapshot mechanism | copy + thread | `fork()` with copy-on-write (Redis BGSAVE) | Portable (Windows has no fork). Fork avoids the GIL and the copy, but CPython's reference counting touches pages and defeats copy-on-write |
| AOF content | resulting state | original commands | Idempotent and TTL-safe. Command logs are smaller for big values |
| Corrupt snapshot | quarantine + start empty (strict mode optional) | refuse to start (Redis default) | Availability vs safety; both offered |
| Timeouts | periodic reaper | per-operation `asyncio.timeout` | Measured cheaper. Per-operation timeouts are more precise |
| Durability | fsync policies | WAL with group commit | Group commit gives `always`-level durability at higher throughput |

## L. 30 likely technical interview questions with detailed answers

**1. Walk me through what happens when I run `redis-cli SET foo bar`.**
`redis-cli` opens a TCP connection; `asyncio.start_server` accepts it and
starts `_handle_client`, which checks `max_clients`, registers the connection
and enters `_serve`. The client sends
`*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n`. `reader.read()` returns those
bytes, `parser.feed()` buffers them, and `frames()` yields
`[b"SET", b"foo", b"bar"]`. `as_command` checks it's an array of bulk strings.
`CommandProcessor.execute` uppercases the name, finds the `SET` spec, checks
arity (-3: at least 3 arguments), and calls `_set`, which parses options and
calls `storage.set()`. The reply `SimpleString("OK")` is encoded as `+OK\r\n`
and written. If the AOF is on, `record_keys` appends `SET foo bar`.

**2. Why can't you just call `reader.readline()` and split on spaces?**
Because bulk strings can contain `\r\n` and spaces: they're length-prefixed
precisely so binary data works. A line-based reader would break on a value
like `"a\r\nb"`. Inline commands do work line-based, but only as a
convenience for telnet and netcat.

**3. What happens if a client sends half a command and waits?**
The parser keeps the bytes and yields nothing; the task awaits the next
`read()`. Other clients are unaffected. If the client never finishes, the
idle reaper aborts the connection after `client_timeout_seconds`
(`test_slowloris_partial_request_times_out`).

**4. What if a client sends 1,000 commands in one packet?**
That's pipelining. `frames()` yields all 1,000; each is executed in order;
replies are concatenated and sent with one `write()` (flushed early if they
exceed 1 MiB). Order is preserved, as tested by
`test_pipelined_requests_get_ordered_replies`.

**5. How do you protect against a client claiming a 10 GB bulk string?**
The length is in the header (`$10000000000`), and `_parse_bulk` rejects any
length over `max_bulk_length` (16 MiB by default) *before* reading the
payload. Separately, the unparsed buffer per client is capped. Memory is
bounded at roughly `max_clients × (16 MiB + 64 KiB)` in the worst case, which
is why `max_clients` matters too.

**6. Why does a protocol error close the connection instead of just replying with an error?**
After invalid framing we can't know where the next command begins; continuing
could interpret garbage or payload bytes as commands. Redis does the same.
Command errors (bad arguments) keep the connection open, because the framing
is intact.

**7. Why are all commands atomic?**
They execute synchronously on the single event-loop thread with no `await` in
between. asyncio only switches tasks at `await` points.

**8. Is INCR safe with 50 concurrent clients?**
Yes. Read, add and write happen in one synchronous call to
`storage.incr_by`. The test runs 50 × 200 INCRs and asserts exactly 10,000.

**9. What's the difference between lazy and active expiration, and why both?**
Lazy: check on access, which guarantees correctness (an expired key is never
returned) and costs nothing until a key is touched. Active: a background
sweep reclaims memory for keys nobody reads again. Lazy alone leaks memory;
active alone isn't precise between sweeps.

**10. Why a heap, and what's the stale-entry trick?**
A min-heap gives the soonest deadline in O(1) and pops in O(log n), so the
sweep only touches due keys. Updating a key's position in a heap would be
O(n), so when a TTL changes we push a new entry and, when an old entry is
popped, ignore it unless it still equals `_expires[key]`. Compaction rebuilds
the heap if stale entries dominate. Redis instead samples 20 random keys with
TTLs and repeats while more than 25% were expired: no extra memory, but
approximate.

**11. Why the monotonic clock?**
The wall clock can jump (NTP corrections, manual changes, VM migration). A
jump backwards would make keys live too long; a jump forwards would expire
everything. The monotonic clock only moves forward. On disk we must use wall
time, because monotonic values are per-boot.

**12. How do TTLs survive a restart?**
When saving: `expires_at_ms = wall_now + (deadline - mono_now)`. When loading:
`deadline = mono_now + (expires_at_ms - wall_now)`, and keys already past
their time are skipped. Tested with a fake wall clock advanced between "runs".

**13. How do you guarantee a crash never leaves a half-written snapshot?**
Write to a temp file in the same directory, fsync it, `os.replace()` it over
the target (rename is atomic within a filesystem), then fsync the directory.
At every instant the target name points to a complete file.
`test_atomic_write_failure_keeps_previous_file` simulates ENOSPC during fsync.

**14. Why must the temp file be in the same directory?**
`rename`/`os.replace` is only atomic within one filesystem. `/tmp` could be a
different mount (tmpfs), and then the "rename" becomes a copy that can be
interrupted.

**15. Why fsync the directory?**
The rename updates the directory entry, which is metadata. Until the directory
is flushed, a power loss could lose the rename even though the file data was
synced.

**16. Does SAVE block other clients?**
Only for the dict copy (68 ms for 1M keys). Serialising and writing happen in
a worker thread, and other clients keep being served; the SAVE caller gets
`+OK` once the file is durable. Worst-case latency for other clients during a
1M-key SAVE was 38 ms, caused by GIL sharing.

**17. Why is the snapshot consistent if writes continue during the save?**
The copy is taken in one synchronous step, so later writes modify the live
dicts, not the copies. Values are immutable `bytes`, so sharing them is safe.

**18. What happens if the disk is full during SAVE?**
The write or fsync raises `OSError`; the temp file is removed; the old
snapshot is untouched; `last_save_status` becomes `err` in INFO; the client
gets a generic error; the details are logged. The dirty counter is not reset,
so autosave retries later.

**19. What happens on startup with a corrupted snapshot?**
`parse_document` raises `SnapshotCorruptedError`. By default the file is
renamed to `dump.json.corrupt-<ts>` (kept as evidence, never overwritten) and
the server starts empty with an ERROR log. With `--strict-snapshot-load` it
refuses to start, which is safer when silently starting empty would be worse
than downtime.

**20. Why does the AOF log resulting states instead of commands?**
Commands aren't safe to replay later. `EXPIRE k 10` replayed tomorrow would
give a fresh 10 s, and `INCR` on a key that has since expired would recreate
it as 1. Logging `SET k v PXAT <absolute time>` or `DEL k` is idempotent and
time-correct.

**21. How do snapshots and the AOF work together without losing writes?**
Generations. In the same synchronous step that copies the data, the log
rotates to generation N+1. The snapshot says "replay from N+1". Generations
up to N are deleted only after the snapshot is safely written. If the
snapshot fails, the old generations are still there.

**22. What does `everysec` mean and what can you lose?**
Records are written to the OS page cache before replying, and fsynced about
once a second in a background thread on a duplicated fd. A process crash
loses nothing that was acknowledged (the kernel still has the data); a power
or kernel failure can lose about 1 s.

**23. How does graceful shutdown work?**
SIGTERM/SIGINT set an `asyncio.Event`. `stop()` closes the listening socket,
cancels client tasks (they're at an `await`, between commands), waits up to
the grace period, cancels background tasks, takes a final snapshot, and closes
the AOF. In Docker, the exec-form `ENTRYPOINT` makes Python PID 1 so it
receives SIGTERM directly; `stop_grace_period: 20s` gives it time.

**24. How do you test networking code reliably?**
Servers bind to port 0 (the OS picks a free port), each test gets a fresh
server and temp data directory, a fake clock removes sleeps from TTL tests,
polling loops with bounded waits replace fixed sleeps, and the suite was run
repeatedly to check for flakiness. There is also a subprocess test that sends
a real SIGTERM.

**25. Is 95% coverage meaningful?**
Coverage says which lines ran, not that behaviour is right. The value is in
the assertions: exact reply values, error messages, file contents after
failures, concurrency invariants. Uncovered lines are mostly defensive error
paths (for example, a failed directory fsync). I'd add property-based fuzzing
of the parser next.

**26. Why no runtime dependencies?**
An easier security audit, no supply-chain risk, and a tiny Docker image. The
stdlib has everything needed: asyncio, json, tempfile, os. `redis-py` is used
only in tests, to prove compatibility with a real client.

**27. How would you add AUTH?**
Read a password from an env var (never from code). Keep a per-connection
`authenticated` flag; reject everything except `AUTH`, `PING` and `QUIT`
until it's set; compare with `hmac.compare_digest` (constant time); rate-limit
failures. Add TLS too, otherwise the password crosses the network in plain
text.

**28. How would you add MULTI/EXEC?**
Per-connection state: after MULTI, queue commands (reply `+QUEUED`). On EXEC,
run all queued handlers in one synchronous loop. With a single thread,
nothing can interleave, so the transaction is atomic for free. WATCH would
need per-key version counters.

**29. What would you monitor in production?**
INFO metrics: `connected_clients`, `rejected_connections` (capacity),
`timed_out_clients`, `protocol_errors` (bad clients or attacks),
`changes_since_last_save` and `last_save_status` (durability risk),
`aof_write_errors`, key count and expirations. Plus latency percentiles,
process RSS, and event-loop lag. Alert on `last_save_status:err`, on memory
approaching its limit, and on rejected connections.

**30. What was the hardest bug or most interesting finding?**
*(Answer truthfully from your own work. Here are real findings from building
this project that you can study and reproduce yourself.)* (a) The Python
benchmark claimed Mini Redis beat real Redis; checking with `redis-benchmark`
showed the load generator was the bottleneck. (b) Moving `json.dumps` to a
thread didn't stop the freeze, because one big C call holds the GIL: worst
PING was 495 ms until serialisation was streamed (38 ms). (c) Profiling
showed per-read timers cost about 13% of CPU, which led to the reaper design.
Reproduce at least one of these on your own machine so you can speak from
experience.

## M. 10 challenging system-design questions

**1. Scale this to use all cores on one machine.**
Run N processes on the same port with `SO_REUSEPORT`; the kernel balances
connections. But a key must live in exactly one process, so either clients
hash keys to processes (like Redis Cluster's 16,384 hash slots, with a
`MOVED` redirect), or a thin proxy routes requests. Multi-key commands work
only when all keys are in one slot (hash tags `{user1}.a`). Trade-offs:
cross-shard atomicity is lost, and connection-level routing gets complex.

**2. Add replication for read scaling and failover.**
The primary streams its write log (the state records already used by the AOF
are ideal: idempotent and absolute-time) to replicas. A new replica first
receives a snapshot plus the log offset it covers (the generation mechanism
maps naturally), then the stream from that offset. Replication is
asynchronous by default, so acknowledged writes can be lost on failover; add
`WAIT n` for synchronous acknowledgement. Failover needs an external quorum
(Sentinel, Raft or etcd) to avoid split-brain.

**3. The dataset outgrows RAM. What now?**
Options: an eviction policy (`maxmemory` + approximate LRU/LFU via sampling,
cheap metadata per key); sharding across machines; or a tiered design (hot
keys in RAM, cold on SSD with an LSM tree like RocksDB) at the cost of
latency. For a cache, eviction is right; for a database of record, sharding
or a disk-based store.

**4. Achieve "no acknowledged write is ever lost".**
fsync before replying (`always`). To keep throughput, use **group commit**:
gather all writes from one event-loop iteration, write them and fsync once,
then send all their replies. Replicate synchronously to at least one other
machine, since a disk can die. Measure the p99 latency of fsync: it varies
widely between devices.

**5. How would you implement snapshots without a pause or GIL contention at 100 GB?**
`fork()`: the child gets a copy-on-write view and serialises it while the
parent continues. That's Redis's approach. In CPython, reference counting
writes to object headers, so copy-on-write pages get copied anyway (memory
blow-up); `gc.freeze()` helps partially. Alternatives: incremental snapshots
(iterate in chunks across event-loop ticks and record changes made
meanwhile), or rely on log-structured persistence with periodic compaction
done in another process.

**6. Design pub/sub.**
`channel → set of subscriber connections`. `PUBLISH` iterates subscribers and
writes to their transports. A subscriber that doesn't read must not grow
memory without bound, so cap each output buffer and disconnect on overflow
(Redis's `client-output-buffer-limit pubsub`). Delivery is at-most-once; for
durable messaging use streams (an append-only log with consumer offsets).

**7. Expose this safely to the internet.**
Bind privately behind a TLS terminator, or implement TLS with `ssl` in
`start_server`. Require AUTH with constant-time comparison, ACLs per command,
rate limits, a memory cap, and disabled admin commands (`FLUSHDB`, `SAVE`).
Add network policies and security groups, audit logs, and dependency/image
scanning in CI. Defence in depth: assume each layer can fail.

**8. You see p99 latency spikes every 60 seconds. Investigate.**
Hypothesis: autosave (`save_interval=60`). Confirm by correlating the logs'
`snapshot saved` timestamps (with duration) with latency metrics. The causes
are the copy pause and GIL contention. Mitigations: incremental snapshots,
fork, a smaller dataset per process (sharding), a longer interval plus the
AOF, or scheduling saves off-peak. Measure event-loop lag directly
(`loop.time()` drift of a periodic task) to prove it.

**9. Design a distributed rate limiter with this store.**
Fixed window: `INCR user:{id}:{minute}` plus `EXPIRE 60` on the first hit. It
is atomic per command, but INCR and EXPIRE are two commands, so a crash
between them leaves a key without a TTL. Use `SET key 0 EX 60 NX` and then
INCR, or a script or transaction. A sliding window needs sorted sets (not
implemented here) or approximate two-window weighting. Discuss accuracy at
window edges and behaviour when the store is unavailable (fail open vs fail
closed).

**10. How would you run this as a reliable service (SRE view)?**
Define SLOs: availability, p99 latency, and an RPO matching the persistence
mode. Add health checks (liveness = PING; readiness = data loaded),
structured logs, metrics (INFO → Prometheus), alerts on save failures,
memory, rejected connections and event-loop lag. Back up snapshots off-host,
restore-test them regularly, use rolling deploys with graceful shutdown, set
resource limits, write runbooks (corrupt snapshot → quarantined file
investigation), and chaos-test (`kill -9` during SAVE and verify recovery).

## N. Five-minute project presentation script

> *(About 600 words, roughly 5 minutes at a calm pace. Adapt it to your own
> words, and keep the line about AI assistance truthful.)*

**[0:00–0:30] Hook.**
"Redis looks like a dictionary on a network socket. I wanted to understand
what it really takes to make that reliable, so I built Mini Redis, a
Redis-compatible server in Python using asyncio. The official `redis-cli` and
the `redis-py` library talk to it unchanged. I built it with an AI coding
assistant, then went through every module, ran and extended the tests, and
reproduced the benchmarks myself."

**[0:30–1:30] Architecture.**
"There are five layers. The network layer is an asyncio server with one task
per client. The protocol layer is a sans-IO RESP parser: TCP is a byte
stream, so one read can contain half a command or a hundred, and the parser
buffers per client and only yields complete frames. The command layer is a
table with Redis-style arity checks. Storage is a dict plus a TTL dict and a
min-heap. Persistence does snapshots and an optional append-only log.
Because commands run synchronously on one event loop, every command is
atomic without a single lock. I proved that with a test where 50 clients do
200 increments each and the result is exactly 10,000."

**[1:30–2:30] Expiration and persistence.**
"TTLs use the monotonic clock, so changing the system time can't expire
data. Expiration is lazy on every read, and active through a heap that a
background task drains in bounded batches. For persistence, the hard
requirement was never to replace a good snapshot with a broken one: we write
to a temp file, fsync it, atomically rename it over the old one, and fsync
the directory. A corrupted file found on startup is quarantined, not
overwritten. The append-only log stores resulting states with absolute
expiry times, so replay is idempotent, and log generations make snapshot
compaction safe."

**[2:30–3:45] Measuring and what I learned.**
"I benchmarked against real Redis 7. With 50 clients, Mini Redis does about
23 to 25 thousand requests per second and Redis about 119 thousand, roughly
5 times faster, which is expected for Python against C. Two findings stood
out. First, my Python load generator initially showed Mini Redis beating
Redis. Cross-checking with Redis's own C benchmark tool showed that my
generator was the bottleneck, which taught me to always validate a benchmark
with an independent tool. Second, profiling showed that 13% of the CPU went
to arming timeout timers on every read. I replaced them with one periodic
idle-reaper task, the same idea Redis uses, and throughput went up 20%. I
also found that saving a million keys froze other clients for half a second,
even though it ran in a thread, because one big `json.dumps` call holds the
GIL. Streaming the encoding cut the worst case to 38 milliseconds."

**[3:45–4:30] Reliability and operations.**
"On the SRE side: there are request-size and nesting limits checked before
any allocation, a connection limit, and an idle reaper that also disconnects
clients that stop reading. Errors never leak paths or stack traces, and logs
can be structured JSON. Shutdown on SIGTERM is graceful with a final
snapshot. It ships as a non-root Docker image with a health check, and CI
runs lint, strict type checks, 203 tests on three Python versions with a
coverage gate, a redis-cli compatibility job, and a Docker job that checks
data survives a container restart."

**[4:30–5:00] Limits and next steps.**
"It's intentionally a subset: strings only, no authentication or TLS, single
core. So it's for local use only. Next I'd add AUTH and TLS, a memory limit
with LRU eviction, and MULTI/EXEC, which the single-threaded design makes
straightforward. Happy to dive into any part of the code."

## O. Implementation decisions you should be able to explain yourself

Go through each one and make sure you can answer "why?" and "what's the
alternative?" without notes. The file and function names tell you where to
look.

1. Why `asyncio` instead of threads (`server.py`).
2. Why the parser is sans-IO and how `frames()` handles partial input
   (`protocol.py: RespParser.frames, _parse`).
3. What `_needed` / `needed_total` does and the quadratic re-parse it
   prevents.
4. Why limits are checked on headers before payloads arrive.
5. Why a protocol error closes the connection but a command error doesn't.
6. Why CR/LF are stripped from error messages (`_single_line`).
7. Why integers use a strict regex instead of `int()` (`parse_int64`,
   `_INT_RE`).
8. Redis arity convention: positive vs negative (`CommandSpec.arity_ok`).
9. Why command handlers contain no `await`, and what would break if they did.
10. Why SAVE is the only async handler, and why it uses `asyncio.shield`.
11. Monotonic vs wall clock; integer milliseconds (`monotonic_ms`, `wall_ms`).
12. Lazy expiration points (`_contains`, `_evict_if_expired`).
13. Heap with stale entries and compaction (`expire_due_keys`,
    `_maybe_compact_heap`).
14. Why `expire_due_keys` has a budget and why the loop uses `sleep(0)` when
    the budget is exhausted.
15. Why `SET` clears TTL but `INCR` keeps it; `EXPIRE` with ≤ 0 deletes.
16. Why DBSIZE can include expired keys (Redis behaviour, O(1)).
17. The three snapshot steps and which thread runs each (`_save_locked`,
    `_serialise_and_write`).
18. Why copying the dicts (not building entries) on the loop: 1,099 ms → 68 ms.
19. Why streaming JSON reduced GIL stalls: 495 ms → 38 ms worst case, and the
    cost (a slower SAVE).
20. temp file in the same directory + fsync + `os.replace` + directory fsync.
21. How the dirty counter avoids "forgetting" writes made during a save.
22. Corrupt snapshot: quarantine vs strict mode.
23. AOF state records and why `PXAT` is absolute.
24. AOF generations: the invariant that prevents losing writes.
25. Why the AOF fsyncs a **duplicated** fd in a thread (rotation may close the
    original).
26. The startup snapshot in AOF mode and why failing it is fatal.
27. Idle reaper vs per-read timeouts (measured), and why `abort()` not
    `close()`.
28. Skipping `drain()` when the write buffer is empty.
29. Why replies are flushed at 1 MiB within a pipeline batch.
30. Docker: exec-form ENTRYPOINT (PID 1 and signals), numeric non-root UID,
    port bound to `127.0.0.1`, named volume, health check.
31. CI: what each job proves (lint, types, tests × 3 Python versions,
    coverage gate, redis-cli, Docker restart persistence).
32. How the benchmark computes percentiles (nearest rank) and why the Python
    generator results mislead at high concurrency.

**Exercises that give you real experience to talk about** (pick one or two
and do them yourself before interviewing):

* Add `GETDEL` or `SETNX` with tests (about 15 lines plus tests).
* Add `AUTH` with a password from `MINI_REDIS_PASSWORD`, compared with
  `hmac.compare_digest`.
* Implement `EXPIRE key seconds NX|XX|GT|LT`.
* Add an event-loop lag metric to `INFO` (a task that measures how late
  `asyncio.sleep(0.1)` wakes up).
* Re-run `benchmarks/benchmark.py` and `redis-benchmark` on your laptop and
  explain the differences from the numbers here.
