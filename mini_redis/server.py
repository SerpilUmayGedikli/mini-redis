"""Asynchronous TCP server.

One asyncio task serves each client connection. A task loops:

1. ``await reader.read()`` some bytes (with an idle timeout),
2. feed them to that client's :class:`RespParser`,
3. execute every complete command, collecting replies (pipelining),
4. ``writer.write()`` the replies and ``await writer.drain()`` for
   backpressure.

All state lives on the server instance (no module-level mutable globals), so
tests can run several independent servers in one process.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from dataclasses import dataclass

from mini_redis.aof import AppendOnlyLog
from mini_redis.commands import CommandProcessor
from mini_redis.config import ServerConfig
from mini_redis.exceptions import PersistenceError, ProtocolError
from mini_redis.persistence import PersistenceManager
from mini_redis.protocol import OK, ErrorReply, RespParser, as_command, encode
from mini_redis.stats import ServerStats
from mini_redis.storage import Storage

log = logging.getLogger(__name__)

READ_SIZE = 64 * 1024
OUTPUT_FLUSH_BYTES = 1024 * 1024
MAX_CLIENTS_ERROR = b"-ERR max number of clients reached\r\n"


def _peer_name(writer: asyncio.StreamWriter) -> str:
    peer = writer.get_extra_info("peername")
    if isinstance(peer, tuple) and len(peer) >= 2:
        return f"{peer[0]}:{peer[1]}"
    return str(peer)


@dataclass(slots=True)
class _Client:
    """Per-connection bookkeeping used by the idle reaper."""

    writer: asyncio.StreamWriter
    peer: str
    last_activity: float
    timed_out: bool = False


class MiniRedisServer:
    """Owns the listening socket, client tasks, storage and background jobs."""

    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        self.storage = Storage()
        self.stats = ServerStats()
        self.persistence: PersistenceManager | None = None
        if config.persistence_enabled:
            aof = AppendOnlyLog(config.data_dir, config.aof_fsync) if config.aof_enabled else None
            self.persistence = PersistenceManager(self.storage, config, aof)
        self.processor = CommandProcessor(
            self.storage, persistence=self.persistence, stats=self.stats
        )
        self._server: asyncio.Server | None = None
        self._connections: dict[asyncio.Task[None], _Client] = {}
        self._background: list[asyncio.Task[None]] = []
        self._stopping = False

    @property
    def port(self) -> int:
        """The bound port (useful when configured with port 0)."""
        if self._server is None or not self._server.sockets:
            raise RuntimeError("server is not running")
        return int(self._server.sockets[0].getsockname()[1])

    # ------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        if self.persistence is not None:
            keys = self.persistence.load()
            log.info("data loaded", extra={"keys": keys})
            if self.persistence.aof is not None:
                # Compact the AOF into a fresh snapshot before serving clients.
                # If the disk is not writable, fail fast rather than run
                # without durability.
                await self.persistence.save()
        self._server = await asyncio.start_server(
            self._handle_client, self.config.host, self.config.port, reuse_address=True
        )
        self.processor.port = self.port
        self._start_background_tasks()
        log.info("listening", extra={"host": self.config.host, "port": self.port})

    def _start_background_tasks(self) -> None:
        jobs = [self._active_expire_loop()]
        if self.config.client_timeout_seconds > 0:
            jobs.append(self._idle_reaper())
        if self.persistence is not None:
            if self.config.save_interval_seconds > 0:
                jobs.append(self.persistence.run_autosave())
            if self.persistence.aof is not None:
                jobs.append(self.persistence.aof.run_fsync_loop())
        self._background = [asyncio.create_task(job) for job in jobs]

    async def stop(self) -> None:
        """Graceful shutdown: stop accepting, close clients, save, release files."""
        if self._stopping:
            return
        self._stopping = True
        log.info("shutting down", extra={"clients": len(self._connections)})
        if self._server is not None:
            self._server.close()
        for task in list(self._connections):
            task.cancel()
        if self._connections:
            await asyncio.wait(
                list(self._connections), timeout=self.config.shutdown_grace_seconds or None
            )
        if self._server is not None:
            await self._server.wait_closed()
        for task in self._background:
            task.cancel()
        await asyncio.gather(*self._background, return_exceptions=True)
        if self.persistence is not None:
            if self.config.save_on_shutdown:
                with contextlib.suppress(PersistenceError):  # already logged
                    await self.persistence.save()
            self.persistence.close()
        log.info("shutdown complete")

    # ------------------------------------------------------------ background
    async def _active_expire_loop(self) -> None:
        interval = self.config.active_expire_interval_seconds
        budget = self.config.active_expire_max_keys
        while True:
            removed = self.storage.expire_due_keys(budget)
            # If the budget was exhausted, more keys are probably due: yield to
            # other tasks, then continue immediately instead of sleeping.
            await asyncio.sleep(0 if removed >= budget else interval)

    async def _idle_reaper(self) -> None:
        """Close connections with no activity for ``client_timeout_seconds``.

        One periodic sweep (like Redis's ``clientsCron``) is much cheaper than
        arming a timer around every read: that cost ~10% of CPU in profiling.
        It also covers clients that stop reading replies: ``last_activity`` is
        not refreshed while a write is blocked on backpressure.
        """
        timeout = self.config.client_timeout_seconds
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(min(1.0, timeout / 4))
            idle_since = loop.time() - timeout
            for client in list(self._connections.values()):
                if client.last_activity < idle_since and not client.timed_out:
                    client.timed_out = True
                    self.stats.timed_out_clients += 1
                    log.info("closing idle client", extra={"client": client.peer})
                    # abort(), not close(): close() would wait for a client that
                    # is not reading to accept buffered replies.
                    client.writer.transport.abort()

    # ------------------------------------------------------------ clients
    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = _peer_name(writer)
        if self._stopping or len(self._connections) >= self.config.max_clients:
            self.stats.rejected_connections += 1
            log.warning("connection rejected", extra={"client": peer})
            await self._reject(writer)
            return
        task = asyncio.current_task()
        assert task is not None
        client = _Client(writer, peer, asyncio.get_running_loop().time())
        self._connections[task] = client
        self.stats.connected_clients += 1
        self.stats.total_connections_received += 1
        log.debug("client connected", extra={"client": peer})
        try:
            await self._serve(reader, client)
        except (ConnectionError, OSError) as exc:
            log.debug("client connection error", extra={"client": peer, "error": repr(exc)})
        except asyncio.CancelledError:
            log.debug("client task cancelled", extra={"client": peer})
        finally:
            self._connections.pop(task, None)
            self.stats.connected_clients -= 1
            await self._close_writer(writer)
            log.debug("client disconnected", extra={"client": peer})

    async def _reject(self, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(ConnectionError, OSError, TimeoutError):
            writer.write(MAX_CLIENTS_ERROR)
            async with asyncio.timeout(1.0):
                await writer.drain()
        await self._close_writer(writer)

    @staticmethod
    async def _close_writer(writer: asyncio.StreamWriter) -> None:
        writer.close()
        with contextlib.suppress(ConnectionError, OSError, TimeoutError):
            async with asyncio.timeout(1.0):
                await writer.wait_closed()

    def _new_parser(self) -> RespParser:
        cfg = self.config
        return RespParser(
            max_bulk_length=cfg.max_request_bytes,
            max_array_length=cfg.max_array_length,
            max_depth=cfg.max_nesting_depth,
            max_buffer=cfg.max_request_bytes + READ_SIZE,
            allow_inline=True,
        )

    async def _serve(self, reader: asyncio.StreamReader, client: _Client) -> None:
        parser = self._new_parser()
        loop = asyncio.get_running_loop()
        while True:
            data = await reader.read(READ_SIZE)
            if not data:
                return  # client closed the connection (or the reaper aborted it)
            client.last_activity = loop.time()
            parser.feed(data)
            if not await self._process_buffered(parser, client):
                return

    async def _process_buffered(self, parser: RespParser, client: _Client) -> bool:
        """Execute all complete commands; return False to close the connection."""
        out: list[bytes] = []
        size = 0
        keep_open = True
        try:
            for frame in parser.frames():
                args = as_command(frame)
                if not args:
                    continue  # empty inline line or empty array: ignored, like Redis
                if args[0].upper() == b"QUIT":
                    out.append(encode(OK))
                    keep_open = False
                    break
                reply = encode(await self.processor.execute(args))
                out.append(reply)
                size += len(reply)
                if size >= OUTPUT_FLUSH_BYTES:  # bound memory used by big replies
                    await self._flush(client, out)
                    out, size = [], 0
        except ProtocolError as exc:
            self.stats.protocol_errors += 1
            log.warning("protocol error", extra={"client": client.peer, "error": str(exc)})
            out.append(encode(ErrorReply(f"ERR Protocol error: {exc}")))
            keep_open = False
        await self._flush(client, out)
        return keep_open

    @staticmethod
    async def _flush(client: _Client, out: list[bytes]) -> None:
        if not out:
            return
        writer = client.writer
        writer.write(b"".join(out))
        # Fast path: if the kernel accepted every byte, drain() cannot block.
        if writer.transport.get_write_buffer_size() == 0:
            return
        # Backpressure: wait until the client reads. A client that never reads
        # is closed by the idle reaper, so this cannot wait forever.
        await writer.drain()
        client.last_activity = asyncio.get_running_loop().time()


async def run_server(config: ServerConfig) -> None:
    """Run until SIGINT/SIGTERM, then shut down gracefully."""
    server = MiniRedisServer(config)
    await server.start()
    stop_requested = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):  # e.g. Windows
            loop.add_signal_handler(sig, stop_requested.set)
    try:
        await stop_requested.wait()
        log.info("shutdown signal received")
    finally:
        await server.stop()
