"""Many simultaneous clients: isolation, atomicity and shared-state correctness."""

from __future__ import annotations

import asyncio

from mini_redis.client import AsyncClient
from mini_redis.protocol import OK, PONG, ErrorReply, encode_command
from mini_redis.server import MiniRedisServer
from tests.conftest import ServerFactory


async def test_concurrent_incr_loses_no_updates(server: MiniRedisServer) -> None:
    clients, per_client = 50, 200

    async def worker() -> None:
        async with await AsyncClient.connect(port=server.port) as c:
            for _ in range(per_client):
                await c.execute("INCR", "counter")

    await asyncio.gather(*(worker() for _ in range(clients)))
    async with await AsyncClient.connect(port=server.port) as c:
        assert await c.execute("GET", "counter") == str(clients * per_client).encode()


async def test_mset_is_atomic_for_concurrent_readers(server: MiniRedisServer) -> None:
    """A reader must never see a half-applied MSET (one key new, one old)."""
    stop = asyncio.Event()
    torn_reads = 0

    async def writer() -> None:
        async with await AsyncClient.connect(port=server.port) as c:
            for i in range(500):
                await c.execute("MSET", "x", str(i), "y", str(i))
        stop.set()

    async def reader() -> None:
        nonlocal torn_reads
        async with await AsyncClient.connect(port=server.port) as c:
            while not stop.is_set():
                x, y = await c.execute("MGET", "x", "y")  # type: ignore[misc]
                if x != y:
                    torn_reads += 1

    await asyncio.gather(writer(), *(reader() for _ in range(5)))
    assert torn_reads == 0


async def test_clients_are_isolated(server: MiniRedisServer) -> None:
    """A misbehaving client does not affect a well-behaved one."""
    good = await AsyncClient.connect(port=server.port)
    bad = await AsyncClient.connect(port=server.port)
    slow = await AsyncClient.connect(port=server.port)
    await slow.send_raw(b"*2\r\n$3\r\nGET\r\n")  # incomplete; waits for more bytes
    await bad.send_raw(b"*1\r\n$x\r\n")  # protocol error -> disconnected
    assert isinstance(await bad.read_reply(), ErrorReply)
    assert await bad.is_closed_by_server()
    assert await good.execute("SET", "k", "v") == OK
    await slow.send_raw(b"$1\r\nk\r\n")
    assert await slow.read_reply() == b"v"
    for c in (good, bad, slow):
        await c.close()


async def test_pipelines_from_many_clients_do_not_interleave(server: MiniRedisServer) -> None:
    async def worker(n: int) -> list[object]:
        async with await AsyncClient.connect(port=server.port) as c:
            key = f"list:{n}"
            batch = b"".join(encode_command("INCR", key) for _ in range(100))
            await c.send_raw(batch)
            return [await c.read_reply() for _ in range(100)]

    results = await asyncio.gather(*(worker(n) for n in range(20)))
    for replies in results:
        assert replies == list(range(1, 101))


async def test_save_while_clients_write(start_server: ServerFactory) -> None:
    server = await start_server(save_on_shutdown=False)

    async def writer(n: int) -> None:
        async with await AsyncClient.connect(port=server.port) as c:
            for i in range(200):
                await c.execute("SET", f"k{n}:{i}", "v")

    async def saver() -> None:
        async with await AsyncClient.connect(port=server.port) as c:
            for _ in range(5):
                assert await c.execute("SAVE") == OK

    await asyncio.gather(saver(), *(writer(n) for n in range(10)))
    async with await AsyncClient.connect(port=server.port) as c:
        assert await c.execute("SAVE") == OK
    await server.stop()
    restarted = await start_server()
    assert restarted.storage.dbsize() == 2000


async def test_abrupt_disconnects_under_load(server: MiniRedisServer) -> None:
    async def flaky() -> None:
        c = await AsyncClient.connect(port=server.port)
        await c.send_raw(encode_command("SET", "a", "1") * 50)
        await c.close()  # leave without reading replies

    async def steady() -> None:
        async with await AsyncClient.connect(port=server.port) as c:
            for _ in range(100):
                assert await c.execute("PING") == PONG

    await asyncio.gather(*(flaky() for _ in range(30)), steady(), steady())
    for _ in range(100):
        if server.stats.connected_clients == 0:
            break
        await asyncio.sleep(0.01)
    assert server.stats.connected_clients == 0


async def test_connection_limit_under_concurrent_connects(start_server: ServerFactory) -> None:
    server = await start_server(max_clients=10)
    clients = await asyncio.gather(*(AsyncClient.connect(port=server.port) for _ in range(30)))
    replies = await asyncio.gather(*(c.execute("PING") for c in clients), return_exceptions=True)
    accepted = sum(1 for r in replies if r == PONG)
    assert accepted == 10
    assert server.stats.rejected_connections == 20
    for c in clients:
        await c.close()
