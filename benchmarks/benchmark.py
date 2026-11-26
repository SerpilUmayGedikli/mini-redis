#!/usr/bin/env python3
"""Load generator for Mini Redis (and any RESP server, e.g. real Redis).

Measures throughput and per-request latency (avg/p50/p95/p99/max) for SET,
GET and a 50/50 mixed workload with N concurrent client connections. Each
client sends one request and waits for the reply before sending the next
(no pipelining unless ``--pipeline`` > 1), so latency is the full round trip.

Examples::

    python benchmarks/benchmark.py --target mini=127.0.0.1:6379
    python benchmarks/benchmark.py --target mini=127.0.0.1:6390 \\
        --target redis=127.0.0.1:6391 --clients 50 --requests 100000 \\
        --json-out results.json --markdown-out results.md

Important: the load generator is itself Python/asyncio and runs on the same
machine, so absolute numbers include client overhead. Compare targets measured
in the same run, and never treat these numbers as Redis's real capacity
(use ``redis-benchmark`` for that).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import platform
import random
import statistics
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mini_redis.client import AsyncClient
from mini_redis.protocol import ErrorReply, encode_command

WORKLOADS = ("set", "get", "mixed")


@dataclass
class Result:
    target: str
    workload: str
    clients: int
    requests: int
    pipeline: int
    duration_s: float
    throughput_ops: float
    avg_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    errors: int


def percentile(sorted_values: list[float], pct: float) -> float:
    """Nearest-rank percentile of an already sorted list."""
    if not sorted_values:
        return 0.0
    rank = max(0, min(len(sorted_values) - 1, math.ceil(pct / 100 * len(sorted_values)) - 1))
    return sorted_values[rank]


def environment() -> dict[str, object]:
    info: dict[str, object] = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "machine": platform.machine(),
    }
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                info["cpu_model"] = line.split(":", 1)[1].strip()
                break
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                info["mem_total"] = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass  # not Linux; the remaining fields are still useful
    return info


async def client_worker(
    host: str,
    port: int,
    *,
    workload: str,
    count: int,
    pipeline: int,
    keyspace: int,
    value: bytes,
    latencies: list[float],
    seed: int,
) -> int:
    rng = random.Random(seed)
    errors = 0
    async with await AsyncClient.connect(host, port) as client:
        sent = 0
        while sent < count:
            batch = min(pipeline, count - sent)
            payload = []
            for _ in range(batch):
                key = f"bench:{rng.randrange(keyspace)}"
                op = workload if workload != "mixed" else rng.choice(("set", "get"))
                payload.append(
                    encode_command("SET", key, value) if op == "set" else encode_command("GET", key)
                )
            start = time.perf_counter_ns()
            await client.send_raw(b"".join(payload))
            for _ in range(batch):
                if isinstance(await client.read_reply(timeout=30), ErrorReply):
                    errors += 1
            elapsed_ms = (time.perf_counter_ns() - start) / 1e6
            latencies.extend([elapsed_ms] * batch)  # per-request latency of the batch
            sent += batch
    return errors


async def prepopulate(host: str, port: int, keyspace: int, value: bytes) -> None:
    async with await AsyncClient.connect(host, port) as client:
        for start in range(0, keyspace, 1000):
            keys = range(start, min(start + 1000, keyspace))
            parts: list[bytes | str] = ["MSET"]
            for i in keys:
                parts += [f"bench:{i}", value]
            await client.execute(*parts)


async def run_workload(
    name: str, host: str, port: int, workload: str, args: argparse.Namespace
) -> Result:
    value = b"x" * args.value_size
    per_client = [args.requests // args.clients] * args.clients
    for i in range(args.requests % args.clients):
        per_client[i] += 1
    latencies: list[float] = []
    start = time.perf_counter()
    errors = await asyncio.gather(
        *(
            client_worker(
                host,
                port,
                workload=workload,
                count=n,
                pipeline=args.pipeline,
                keyspace=args.keyspace,
                value=value,
                latencies=latencies,
                seed=i,
            )
            for i, n in enumerate(per_client)
        )
    )
    duration = time.perf_counter() - start
    latencies.sort()
    return Result(
        target=name,
        workload=workload,
        clients=args.clients,
        requests=args.requests,
        pipeline=args.pipeline,
        duration_s=round(duration, 3),
        throughput_ops=round(args.requests / duration, 1),
        avg_ms=round(statistics.fmean(latencies), 3),
        p50_ms=round(percentile(latencies, 50), 3),
        p95_ms=round(percentile(latencies, 95), 3),
        p99_ms=round(percentile(latencies, 99), 3),
        max_ms=round(latencies[-1], 3),
        errors=sum(errors),
    )


def markdown(results: list[Result], env: dict[str, object], args: argparse.Namespace) -> str:
    lines = [
        "| target | workload | clients | requests | duration (s) | ops/s | avg ms | p50 ms "
        "| p95 ms | p99 ms | max ms | errors |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        lines.append(
            f"| {r.target} | {r.workload} | {r.clients} | {r.requests} | {r.duration_s} "
            f"| {r.throughput_ops:,.0f} | {r.avg_ms} | {r.p50_ms} | {r.p95_ms} | {r.p99_ms} "
            f"| {r.max_ms} | {r.errors} |"
        )
    env_lines = [f"- **{k}**: {v}" for k, v in env.items()]
    params = (
        f"- **value size**: {args.value_size} bytes, **keyspace**: {args.keyspace}, "
        f"**pipeline**: {args.pipeline}"
    )
    return "\n".join(["**Environment**", "", *env_lines, params, "", *lines, ""])


def parse_target(raw: str) -> tuple[str, str, int]:
    name, _, address = raw.partition("=")
    if not address:
        name, address = raw, raw
    host, _, port = address.rpartition(":")
    return name, host or "127.0.0.1", int(port)


async def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument(
        "--target",
        action="append",
        help="name=host:port (repeatable). Default: mini=127.0.0.1:6379",
    )
    parser.add_argument("--clients", type=int, default=50)
    parser.add_argument("--requests", type=int, default=100_000, help="per workload")
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument("--value-size", type=int, default=32)
    parser.add_argument("--keyspace", type=int, default=10_000)
    parser.add_argument("--pipeline", type=int, default=1)
    parser.add_argument("--json-out", type=Path)
    parser.add_argument("--markdown-out", type=Path)
    args = parser.parse_args()

    targets = [parse_target(t) for t in (args.target or ["mini=127.0.0.1:6379"])]
    workloads = [w.strip() for w in args.workloads.split(",") if w.strip()]
    if unknown := set(workloads) - set(WORKLOADS):
        parser.error(f"unknown workloads: {sorted(unknown)}")
    env = environment()
    results: list[Result] = []
    for name, host, port in targets:
        await prepopulate(host, port, args.keyspace, b"x" * args.value_size)
        for workload in workloads:
            result = await run_workload(name, host, port, workload, args)
            results.append(result)
            print(
                f"{name:>8} {workload:>5}: {result.throughput_ops:>10,.0f} ops/s  "
                f"p50={result.p50_ms}ms p95={result.p95_ms}ms p99={result.p99_ms}ms "
                f"errors={result.errors}",
                flush=True,
            )
    report = markdown(results, env, args)
    print("\n" + report)
    if args.markdown_out:
        args.markdown_out.write_text(report)
    if args.json_out:
        payload = {"environment": env, "results": [asdict(r) for r in results]}
        args.json_out.write_text(json.dumps(payload, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
