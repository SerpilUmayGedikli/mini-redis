"""Minimal asyncio RESP client.

Used by the test-suite, the benchmark, the integration script and the Docker
health check. It sends one command at a time (or a raw pipeline) and parses
replies with the same :class:`RespParser` the server uses.
"""

from __future__ import annotations

import asyncio
import contextlib
from types import TracebackType

from mini_redis.protocol import RespParser, RespValue, encode_command


class AsyncClient:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._parser = RespParser(max_bulk_length=512 * 1024 * 1024, max_depth=32)
        self._pending: list[RespValue] = []

    @classmethod
    async def connect(
        cls, host: str = "127.0.0.1", port: int = 6379, timeout: float = 5.0
    ) -> AsyncClient:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(host, port)
        return cls(reader, writer)

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def send_raw(self, data: bytes) -> None:
        self._writer.write(data)
        await self._writer.drain()

    async def read_reply(self, timeout: float = 5.0) -> RespValue:
        """Read exactly one reply. Raises ConnectionError on EOF."""
        async with asyncio.timeout(timeout):
            while not self._pending:
                chunk = await self._reader.read(64 * 1024)
                if not chunk:
                    raise ConnectionError("server closed the connection")
                self._parser.feed(chunk)
                self._pending.extend(self._parser.frames())
        return self._pending.pop(0)

    async def execute(self, *parts: bytes | str | int) -> RespValue:
        await self.send_raw(encode_command(*parts))
        return await self.read_reply()

    async def is_closed_by_server(self, timeout: float = 2.0) -> bool:
        """True if the server closes the connection within ``timeout``."""
        try:
            async with asyncio.timeout(timeout):
                return await self._reader.read(1) == b""
        except (TimeoutError, ConnectionError):
            return False

    async def close(self) -> None:
        self._writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self._writer.wait_closed()
