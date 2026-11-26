# Benchmarks

All numbers below were **measured** on the machine described here, on
2026-11-26, with the code in this repository. Raw outputs are in
[`results/`](results/). Your numbers will differ; re-run the commands below to
get your own.

## Environment

| | |
|---|---|
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz, **2 vCPUs** (cloud VM) |
| Memory | 8 GB |
| OS | Linux 6.18 x86_64 (Ubuntu 24.04 userland) |
| Python | 3.13.18 (CPython) |
| Real Redis | 7.0.15, started with `--save "" --appendonly no` |
| Mini Redis | 1.0.0, started with `--no-persistence` |

Persistence was disabled on **both** servers so the comparison measures request
handling only. Client and server ran on the same 2-vCPU machine, so they compete
for CPU; that matters for how to read the results (see below).

## Two load generators, and why both are needed

1. **`redis-benchmark`** (C, ships with Redis). Its per-request cost is tiny, so
   it measures the *server*. **Use these numbers to compare Mini Redis with
   Redis.**
2. **`benchmarks/benchmark.py`** (this repo; Python/asyncio). It can target any
   RESP server, records every request's latency, computes avg/p50/p95/p99 and
   writes JSON/Markdown reports. Python per-request overhead limits it: from
   about 10 concurrent clients it uses a whole core and becomes the bottleneck.

## Results: `redis-benchmark` (server-bound, the meaningful comparison)

`redis-benchmark -p PORT -t set,get -n 100000 -c 50 -r 10000 -P {1|16} --csv`
(50 clients, 100,000 requests per test, random keys from a 10,000-key space,
3-byte values.)

| server | pipeline | test | requests/s | avg ms | p50 ms | p95 ms | p99 ms |
|---|---|---|---:|---:|---:|---:|---:|
| Mini Redis | 1 | SET | 23,127 | 2.148 | 2.079 | 3.007 | 3.287 |
| Mini Redis | 1 | GET | 24,882 | 2.000 | 1.903 | 2.647 | 3.095 |
| Redis 7.0 | 1 | SET | 119,474 | 0.299 | 0.287 | 0.479 | 0.655 |
| Redis 7.0 | 1 | GET | 118,906 | 0.261 | 0.231 | 0.439 | 0.655 |
| Mini Redis | 16 | SET | 100,301 | 7.945 | 7.607 | 10.991 | 11.839 |
| Mini Redis | 16 | GET | 125,156 | 6.355 | 6.271 | 6.919 | 8.111 |
| Redis 7.0 | 16 | SET | 1,098,901 | 0.625 | 0.623 | 0.911 | 1.103 |
| Redis 7.0 | 16 | GET | 1,086,957 | 0.616 | 0.575 | 0.991 | 1.703 |

**Takeaways**

* Real Redis has roughly **5× the throughput** of Mini Redis without pipelining
  and roughly **9–11×** with pipelining. That is expected: Redis is optimised C,
  while every Mini Redis request runs through interpreted Python (parse,
  dispatch, encode, plus asyncio's event-loop machinery).
* Pipelining helps Mini Redis by **4–5×**, because it spreads the
  per-`read()`/per-`write()` and event-loop costs over 16 commands.

### Optimisation measured during development

Profiling under load (`cProfile`, 50 clients) showed about 13% of server time
spent arming `asyncio.timeout()` timers: one around every `read()` and one
around every `drain()`. Two changes removed them:

1. Skip `drain()` when the transport's write buffer is empty (it cannot block).
2. Replace per-read timeouts with one periodic **idle reaper** task, the same
   design as Redis's `clientsCron`.

| version | SET req/s (P1) | GET req/s (P1) | SET req/s (P16) | GET req/s (P16) |
|---|---:|---:|---:|---:|
| before | 19,298 | 20,760 | 82,102 | 109,051 |
| after | 23,127 | 24,882 | 100,301 | 125,156 |
| change | +20% | +20% | +22% | +15% |

## Results: `benchmarks/benchmark.py` (Python generator)

`python benchmarks/benchmark.py --target mini=127.0.0.1:6390 --target redis=127.0.0.1:6391 --clients N --requests R`
(32-byte values, 10,000-key space, no pipelining. Each latency is the full
round trip as seen by the client.)

### 1 client (30,000 requests per workload): latency comparison

| target | workload | ops/s | avg ms | p50 ms | p95 ms | p99 ms |
|---|---|---:|---:|---:|---:|---:|
| Mini Redis | set | 9,458 | 0.098 | 0.092 | 0.131 | 0.189 |
| Mini Redis | get | 9,520 | 0.098 | 0.089 | 0.128 | 0.228 |
| Redis 7.0 | set | 15,557 | 0.057 | 0.057 | 0.077 | 0.124 |
| Redis 7.0 | get | 15,735 | 0.057 | 0.054 | 0.078 | 0.117 |

With one client, the generator is not saturated, and Redis's round trip is
about 40% shorter.

### 50 clients (100,000 requests per workload)

| target | workload | duration s | ops/s | avg ms | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Mini Redis | set | 2.090 | 47,851 | 1.038 | 0.978 | 1.461 | 1.944 | 4.293 |
| Mini Redis | get | 2.303 | 43,419 | 1.144 | 1.025 | 2.005 | 2.483 | 5.062 |
| Mini Redis | mixed | 2.218 | 45,080 | 1.102 | 1.037 | 1.467 | 1.935 | 6.593 |
| Redis 7.0 | set | 4.293 | 23,296 | 2.135 | 2.077 | 2.830 | 3.376 | 9.276 |
| Redis 7.0 | get | 4.429 | 22,581 | 2.204 | 2.109 | 2.966 | 3.308 | 7.422 |
| Redis 7.0 | mixed | 4.408 | 22,685 | 2.192 | 2.096 | 2.955 | 3.840 | 15.425 |

Further runs at 10 and 100 clients are in `results/python_c10.md` and
`results/python_c100.md` and show the same pattern.

> ⚠️ **Do not read this table as "Mini Redis is faster than Redis".** At 10+
> clients the Python generator is the bottleneck (the `redis-benchmark` results
> above show the real gap). The ordering flipping is a measurement artefact.
> A likely explanation (*not verified*): against the slower server, more
> replies are ready per event-loop iteration, so the client amortises its fixed
> per-iteration cost over more requests; against Redis, replies arrive almost
> immediately and the client does more, smaller loop iterations. This is a good
> example of why a benchmark must be checked against a second, independent load
> generator.

## Reproducing

```bash
# Terminal 1: Mini Redis without persistence
python -m mini_redis --port 6390 --no-persistence --log-level WARNING

# Terminal 2: real Redis (optional, for comparison)
redis-server --port 6391 --save "" --appendonly no

# Terminal 3: Python generator (JSON + Markdown reports)
python benchmarks/benchmark.py \
  --target mini=127.0.0.1:6390 --target redis=127.0.0.1:6391 \
  --clients 50 --requests 100000 \
  --json-out results.json --markdown-out results.md

# Server-bound comparison with the official C tool
redis-benchmark -p 6390 -t set,get -n 100000 -c 50 -r 10000 --csv
redis-benchmark -p 6391 -t set,get -n 100000 -c 50 -r 10000 --csv
redis-benchmark -p 6390 -t set,get -n 100000 -c 50 -r 10000 -P 16 --csv
```

Options for `benchmark.py`: `--workloads set,get,mixed`, `--value-size`,
`--keyspace`, `--pipeline`, `--clients`, `--requests`, `--target` (repeatable).
Run it with `--help` for details.

## Caveats

* Same-host client and server on 2 vCPUs. Run the generator on a separate
  machine for cleaner numbers.
* Each configuration was run once (plus a few exploratory runs that gave
  similar results). No confidence intervals were computed.
* Loopback TCP only; no real network latency.
* Small values (3–32 bytes). Large values shift the cost toward copying bytes.
