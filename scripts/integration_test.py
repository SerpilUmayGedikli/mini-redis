#!/usr/bin/env python3
"""End-to-end acceptance test against a real server process.

By default it starts ``python -m mini_redis`` on a free port with a temporary
data directory, runs the acceptance checks, restarts the process to verify
persistence, and stops it with SIGTERM. Use ``--port`` to test an already
running server instead (e.g. the Docker container); restart checks are then
skipped.

    python scripts/integration_test.py
    python scripts/integration_test.py --port 6379   # existing server
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import socket
import sys
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from mini_redis.client import AsyncClient  # noqa: E402
from mini_redis.protocol import OK, PONG, ErrorReply, encode_command  # noqa: E402

Check = Callable[[AsyncClient, int], Awaitable[None]]
_results: list[tuple[str, bool, str]] = []


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def start_process(port: int, data_dir: Path) -> asyncio.subprocess.Process:
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "mini_redis", "--port", str(port), "--data-dir", str(data_dir),
        "--log-level", "WARNING", cwd=ROOT,
    )  # fmt: skip
    for _ in range(100):
        try:
            c = await AsyncClient.connect(port=port, timeout=0.5)
            await c.close()
            return proc
        except OSError:
            await asyncio.sleep(0.05)
    proc.kill()
    raise RuntimeError("server did not start")


async def stop_process(proc: asyncio.subprocess.Process) -> int:
    proc.send_signal(signal.SIGTERM)
    return await asyncio.wait_for(proc.wait(), timeout=10)


def expect(condition: bool, detail: str) -> None:
    if not condition:
        raise AssertionError(detail)


# --------------------------------------------------------------------- checks
async def check_ping(c: AsyncClient, port: int) -> None:
    expect(await c.execute("PING") == PONG, "PING did not return PONG")


async def check_set_get(c: AsyncClient, port: int) -> None:
    expect(await c.execute("SET", "it:key", "value") == OK, "SET failed")
    expect(await c.execute("GET", "it:key") == b"value", "GET returned wrong value")
    expect(await c.execute("GET", "it:missing") is None, "GET missing key not null")


async def check_del_exists(c: AsyncClient, port: int) -> None:
    await c.execute("MSET", "it:a", "1", "it:b", "2")
    expect(await c.execute("EXISTS", "it:a", "it:b", "it:zz") == 2, "EXISTS count")
    expect(await c.execute("DEL", "it:a", "it:zz") == 1, "DEL count")


async def check_expiration(c: AsyncClient, port: int) -> None:
    await c.execute("SET", "it:ttl", "v", "PX", "200")
    expect(await c.execute("EXISTS", "it:ttl") == 1, "key missing before TTL")
    await asyncio.sleep(0.3)
    expect(await c.execute("GET", "it:ttl") is None, "key not expired")


async def check_ttl(c: AsyncClient, port: int) -> None:
    await c.execute("SET", "it:t", "v")
    expect(await c.execute("TTL", "it:t") == -1, "TTL without expiry != -1")
    expect(await c.execute("TTL", "it:nope") == -2, "TTL missing != -2")
    await c.execute("EXPIRE", "it:t", "100")
    ttl = await c.execute("TTL", "it:t")
    expect(isinstance(ttl, int) and 99 <= ttl <= 100, f"TTL after EXPIRE: {ttl!r}")
    expect(await c.execute("PERSIST", "it:t") == 1, "PERSIST")


async def check_concurrency(c: AsyncClient, port: int) -> None:
    async def worker() -> None:
        async with await AsyncClient.connect(port=port) as w:
            for _ in range(100):
                await w.execute("INCR", "it:counter")

    await c.execute("DEL", "it:counter")
    await asyncio.gather(*(worker() for _ in range(25)))
    expect(await c.execute("GET", "it:counter") == b"2500", "lost concurrent increments")


async def check_invalid_requests(c: AsyncClient, port: int) -> None:
    async with await AsyncClient.connect(port=port) as bad:
        await bad.send_raw(b"*1\r\n$-7\r\n")
        reply = await bad.read_reply()
        expect(isinstance(reply, ErrorReply), "no protocol error reply")
    expect(isinstance(await c.execute("NOSUCHCMD"), ErrorReply), "unknown command")
    expect(isinstance(await c.execute("INCR", "it:key"), ErrorReply), "INCR on string")
    expect(await c.execute("PING") == PONG, "server unhealthy after bad input")


async def check_pipelining(c: AsyncClient, port: int) -> None:
    await c.send_raw(b"".join(encode_command("ECHO", str(i)) for i in range(100)))
    replies = [await c.read_reply() for _ in range(100)]
    expect(replies == [str(i).encode() for i in range(100)], "pipelined replies out of order")


CHECKS: list[tuple[str, Check]] = [
    ("PING", check_ping),
    ("SET/GET", check_set_get),
    ("DEL/EXISTS", check_del_exists),
    ("Expiration", check_expiration),
    ("TTL/EXPIRE/PERSIST", check_ttl),
    ("Concurrent clients", check_concurrency),
    ("Invalid requests", check_invalid_requests),
    ("Pipelining", check_pipelining),
]


async def run_checks(port: int) -> None:
    async with await AsyncClient.connect(port=port) as c:
        for name, check in CHECKS:
            try:
                await check(c, port)
                _results.append((name, True, ""))
            except Exception as exc:  # report and continue
                _results.append((name, False, str(exc)))


async def check_restart(port: int, data_dir: Path, proc: asyncio.subprocess.Process) -> None:
    async with await AsyncClient.connect(port=port) as c:
        await c.execute("SET", "it:persist", "kept", "EX", "1000")
        expect(await c.execute("SAVE") == OK, "SAVE failed")
    expect(await stop_process(proc) == 0, "non-zero exit on SIGTERM")
    proc2 = await start_process(port, data_dir)
    try:
        async with await AsyncClient.connect(port=port) as c:
            expect(await c.execute("GET", "it:persist") == b"kept", "value lost on restart")
            ttl = await c.execute("TTL", "it:persist")
            expect(isinstance(ttl, int) and 0 < ttl <= 1000, "TTL lost on restart")
    finally:
        await stop_process(proc2)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, help="test an already running server")
    args = parser.parse_args()

    if args.port:
        await run_checks(args.port)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            port = free_port()
            proc = await start_process(port, Path(tmp))
            await run_checks(port)
            try:
                await check_restart(port, Path(tmp), proc)
                _results.append(("Save + restart", True, ""))
            except Exception as exc:
                _results.append(("Save + restart", False, str(exc)))
                if proc.returncode is None:
                    proc.kill()

    width = max(len(name) for name, _, _ in _results)
    for name, ok, detail in _results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  {detail}")
    failed = sum(1 for _, ok, _ in _results if not ok)
    print(f"\n{len(_results) - failed}/{len(_results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
