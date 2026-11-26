"""End-to-end tests over real TCP connections."""

from __future__ import annotations

import asyncio
import json
import signal
import socket
import sys
from pathlib import Path

import pytest

from mini_redis.client import AsyncClient
from mini_redis.config import ServerConfig
from mini_redis.protocol import OK, PONG, ErrorReply, encode_command
from mini_redis.server import MiniRedisServer
from tests.conftest import ServerFactory


async def test_ping_set_get_over_tcp(client: AsyncClient) -> None:
    assert await client.execute("PING") == PONG
    assert await client.execute("SET", "k", "v") == OK
    assert await client.execute("GET", "k") == b"v"
    assert await client.execute("DEL", "k") == 1


async def test_pipelined_requests_get_ordered_replies(client: AsyncClient) -> None:
    batch = b"".join(encode_command("INCR", "n") for _ in range(500))
    await client.send_raw(batch + encode_command("GET", "n"))
    replies = [await client.read_reply() for _ in range(501)]
    assert replies[:500] == list(range(1, 501))
    assert replies[500] == b"500"


async def test_request_split_across_tcp_writes(client: AsyncClient) -> None:
    message = encode_command("SET", "split", "x" * 10_000)
    for i in range(0, len(message), 7):
        await client.send_raw(message[i : i + 7])
    assert await client.read_reply() == OK
    assert await client.execute("GET", "split") == b"x" * 10_000


async def test_inline_command(client: AsyncClient) -> None:
    await client.send_raw(b"PING\r\n\r\nECHO hi\r\n")
    assert await client.read_reply() == PONG
    assert await client.read_reply() == b"hi"


async def test_command_errors_keep_connection_open(client: AsyncClient) -> None:
    reply = await client.execute("NOPE")
    assert isinstance(reply, ErrorReply)
    assert await client.execute("GET") == ErrorReply(
        "ERR wrong number of arguments for 'get' command"
    )
    assert await client.execute("PING") == PONG


@pytest.mark.parametrize(
    "garbage",
    [b"*1\r\n$abc\r\n", b"*2\r\n:1\r\n:2\r\n", b"$3\r\nGET\r\n", b"*1\r\n$3\r\nGETXX"],
)
async def test_protocol_error_replies_and_closes(server: MiniRedisServer, garbage: bytes) -> None:
    async with await AsyncClient.connect(port=server.port) as c:
        await c.send_raw(garbage)
        reply = await c.read_reply()
        assert isinstance(reply, ErrorReply)
        assert reply.message.startswith("ERR Protocol error")
        assert await c.is_closed_by_server()
    assert server.stats.protocol_errors == 1
    async with await AsyncClient.connect(port=server.port) as c:  # server still fine
        assert await c.execute("PING") == PONG


async def test_oversized_request_rejected_before_payload(
    start_server: ServerFactory,
) -> None:
    server = await start_server(max_request_bytes=4096)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.send_raw(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5000\r\n")
        reply = await c.read_reply()
        assert isinstance(reply, ErrorReply)
        assert "invalid bulk length" in reply.message
        assert await c.is_closed_by_server()


async def test_oversized_multibulk_rejected(start_server: ServerFactory) -> None:
    server = await start_server(max_array_length=10)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.send_raw(b"*1000000\r\n")
        reply = await c.read_reply()
        assert isinstance(reply, ErrorReply)
        assert "multibulk length" in reply.message


async def test_large_value_roundtrip(client: AsyncClient) -> None:
    value = bytes(range(256)) * 8192  # 2 MiB binary
    assert await client.execute("SET", "big", value) == OK
    assert await client.execute("GET", "big") == value


async def test_quit_closes_connection(client: AsyncClient) -> None:
    assert await client.execute("QUIT") == OK
    assert await client.is_closed_by_server()


async def test_client_disconnect_mid_request_is_cleaned_up(server: MiniRedisServer) -> None:
    c = await AsyncClient.connect(port=server.port)
    await c.send_raw(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100\r\nonly-part")
    await c.close()
    for _ in range(100):
        if server.stats.connected_clients == 0:
            break
        await asyncio.sleep(0.01)
    assert server.stats.connected_clients == 0
    async with await AsyncClient.connect(port=server.port) as c2:
        assert await c2.execute("EXISTS", "k") == 0


async def test_max_clients_limit(start_server: ServerFactory) -> None:
    server = await start_server(max_clients=2)
    first = await AsyncClient.connect(port=server.port)
    second = await AsyncClient.connect(port=server.port)
    assert await first.execute("PING") == PONG
    assert await second.execute("PING") == PONG
    third = await AsyncClient.connect(port=server.port)
    assert await third.read_reply() == ErrorReply("ERR max number of clients reached")
    assert await third.is_closed_by_server()
    assert server.stats.rejected_connections == 1
    await first.close()
    await asyncio.sleep(0.05)
    async with await AsyncClient.connect(port=server.port) as fourth:
        assert await fourth.execute("PING") == PONG
    await second.close()
    await third.close()


async def test_idle_timeout_closes_connection(start_server: ServerFactory) -> None:
    server = await start_server(client_timeout_seconds=0.2)
    async with await AsyncClient.connect(port=server.port) as c:
        assert await c.is_closed_by_server(timeout=2)
    assert server.stats.timed_out_clients == 1


async def test_slowloris_partial_request_times_out(start_server: ServerFactory) -> None:
    server = await start_server(client_timeout_seconds=0.2)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.send_raw(b"*2\r\n$4\r\nECHO\r\n$10\r\nab")  # never completed
        assert await c.is_closed_by_server(timeout=2)


async def test_client_that_never_reads_replies_is_disconnected(
    start_server: ServerFactory,
) -> None:
    """Backpressure: replies pile up, drain() blocks, the idle reaper aborts it."""
    server = await start_server(client_timeout_seconds=0.3)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.execute("SET", "big", b"x" * (1024 * 1024))
        await c.send_raw(encode_command("GET", "big") * 200)  # ~200 MiB of replies
        for _ in range(100):
            if server.stats.connected_clients == 0:
                break
            await asyncio.sleep(0.05)
    assert server.stats.connected_clients == 0
    assert server.stats.timed_out_clients == 1


async def test_active_expiration_runs_in_background(server: MiniRedisServer) -> None:
    async with await AsyncClient.connect(port=server.port) as c:
        await c.execute("SET", "short", "v", "PX", "30")
        await c.execute("SET", "long", "v")
        await asyncio.sleep(0.3)
        # No read touched "short", so only the background task can remove it.
        assert server.storage.dbsize() == 1


async def test_info_reports_connections(server: MiniRedisServer, client: AsyncClient) -> None:
    info = await client.execute("INFO", "clients")
    assert isinstance(info, bytes)
    assert b"connected_clients:1" in info


async def test_graceful_shutdown_saves_and_closes_clients(start_server: ServerFactory) -> None:
    server = await start_server()
    port = server.port
    c = await AsyncClient.connect(port=port)
    await c.execute("SET", "k", "v")
    await server.stop()
    assert await c.is_closed_by_server()
    await c.close()
    snapshot = json.loads(server.config.snapshot_path.read_bytes())
    assert snapshot["entries"][0]["key"] == "k"
    with pytest.raises(OSError):
        await AsyncClient.connect(port=port, timeout=1)
    await server.stop()  # idempotent


async def test_port_property_requires_running_server(config: ServerConfig) -> None:
    with pytest.raises(RuntimeError):
        _ = MiniRedisServer(config).port


async def test_redis_py_client_compatibility(server: MiniRedisServer) -> None:
    """A real third-party Redis client library works against the server."""
    redis = pytest.importorskip("redis.asyncio")
    r = redis.Redis(host="127.0.0.1", port=server.port)
    try:
        assert await r.ping() is True
        assert await r.set("user:1", "Ada") is True
        assert await r.get("user:1") == b"Ada"
        assert await r.set("tmp", "x", ex=30) is True
        assert 0 < await r.ttl("tmp") <= 30
        assert await r.incr("visits") == 1
        assert await r.mget(["user:1", "missing"]) == [b"Ada", None]
        assert await r.exists("user:1", "tmp") == 2
        assert await r.delete("user:1") == 1
        assert await r.type("tmp") == b"string"
        async with r.pipeline(transaction=False) as pipe:
            pipe.set("p1", "1").incr("p1").get("p1")
            assert await pipe.execute() == [True, 2, b"2"]
    finally:
        await r.aclose()


async def test_process_shuts_down_gracefully_on_sigterm(tmp_path: Path) -> None:
    """Run the real entry point in a subprocess and stop it with SIGTERM."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "mini_redis", "--port", str(port), "--data-dir", str(tmp_path),
        stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip
    try:
        for _ in range(100):
            try:
                c = await AsyncClient.connect(port=port, timeout=0.5)
                break
            except OSError:
                await asyncio.sleep(0.05)
        else:
            pytest.fail("server subprocess did not start")
        assert await c.execute("SET", "survives", "restart") == OK
        proc.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(proc.wait(), timeout=10) == 0
        assert await c.is_closed_by_server()
        await c.close()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert b"survives" in (tmp_path / "dump.json").read_bytes()
    assert proc.stderr is not None
    assert b"shutdown complete" in await proc.stderr.read()
