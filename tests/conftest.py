"""Shared fixtures: fake clocks and real servers bound to random ports."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from pathlib import Path

import pytest

from mini_redis.client import AsyncClient
from mini_redis.config import ServerConfig
from mini_redis.server import MiniRedisServer


class FakeClock:
    """Manually advanced millisecond clock for deterministic TTL tests."""

    def __init__(self, start: int = 1_000_000) -> None:
        self.now = start

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def config(tmp_path: Path) -> ServerConfig:
    return ServerConfig(
        host="127.0.0.1",
        port=0,
        data_dir=tmp_path,
        save_interval_seconds=0,
        client_timeout_seconds=5,
        shutdown_grace_seconds=2,
        active_expire_interval_seconds=0.02,
    )


ServerFactory = Callable[..., Awaitable[MiniRedisServer]]


@pytest.fixture
async def start_server(config: ServerConfig) -> AsyncIterator[ServerFactory]:
    """Factory starting servers with config overrides; all stopped at teardown."""
    servers: list[MiniRedisServer] = []

    async def _start(**overrides: object) -> MiniRedisServer:
        server = MiniRedisServer(replace(config, **overrides))  # type: ignore[arg-type]
        await server.start()
        servers.append(server)
        return server

    yield _start
    for server in servers:
        await server.stop()


@pytest.fixture
async def server(start_server: ServerFactory) -> MiniRedisServer:
    return await start_server()


@pytest.fixture
async def client(server: MiniRedisServer) -> AsyncIterator[AsyncClient]:
    c = await AsyncClient.connect("127.0.0.1", server.port)
    yield c
    await c.close()
