"""Optional append-only log (AOF) used alongside snapshots.

Record format
-------------
Records are RESP arrays. Instead of logging the command the client sent
(``INCR counter``, ``EXPIRE k 10``), the log stores the **resulting state** of
every key a write touched::

    SET <key> <value> [PXAT <unix-ms>]     key exists afterwards
    DEL <key>                              key does not exist afterwards
    FLUSHDB                                everything was removed

State records are idempotent and use absolute wall-clock expiry times, so
replaying them later never extends a TTL or resurrects an expired counter.

Generations
-----------
The log is split into numbered files ``appendonly.<N>.aof``. When a snapshot
starts, the log *rotates* to generation N+1 in the same event-loop step that
copies the data, so the snapshot contains exactly the writes in generations
<= N. The snapshot records "replay from N+1". Old generations are deleted
only after the snapshot is safely on disk, so a failed snapshot never loses
logged writes.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import BinaryIO

from mini_redis.exceptions import PersistenceError, ProtocolError
from mini_redis.protocol import RespParser, encode
from mini_redis.storage import Storage

log = logging.getLogger(__name__)

WallClock = Callable[[], int]
_FILE_RE = re.compile(r"appendonly\.(\d+)\.aof")
_REPLAY_MAX_BULK = 512 * 1024 * 1024


def wall_ms() -> int:
    """Current Unix time in milliseconds (wall clock, for on-disk timestamps)."""
    return time.time_ns() // 1_000_000


class AppendOnlyLog:
    """Writes state records for each mutation and replays them on startup."""

    def __init__(
        self,
        directory: Path,
        fsync_policy: str = "everysec",
        wall_clock: WallClock = wall_ms,
    ) -> None:
        self._dir = directory
        self._fsync_policy = fsync_policy
        self._wall_clock = wall_clock
        self._file: BinaryIO | None = None
        self.generation = 0
        self.write_errors = 0

    # ------------------------------------------------------------- files
    def _path(self, generation: int) -> Path:
        return self._dir / f"appendonly.{generation}.aof"

    def generations(self) -> list[int]:
        if not self._dir.is_dir():
            return []
        found = (_FILE_RE.fullmatch(p.name) for p in self._dir.iterdir())
        return sorted(int(m.group(1)) for m in found if m)

    def open(self, min_generation: int = 1) -> None:
        """Start writing a fresh generation newer than every existing one."""
        self._dir.mkdir(parents=True, exist_ok=True)
        existing = self.generations()
        self.generation = max([min_generation - 1, *existing]) + 1
        self._file = open(self._path(self.generation), "ab")  # noqa: SIM115

    def rotate(self) -> int:
        """Close the current generation and start the next one."""
        self.close()
        self.generation += 1
        self._file = open(self._path(self.generation), "ab")  # noqa: SIM115
        return self.generation

    def delete_generations_below(self, generation: int) -> None:
        for gen in self.generations():
            if gen < generation:
                try:
                    self._path(gen).unlink()
                except OSError:
                    log.exception("failed to delete old AOF generation", extra={"gen": gen})

    def close(self) -> None:
        if self._file is not None:
            try:
                self._file.flush()
                os.fsync(self._file.fileno())
            except OSError:
                log.exception("failed to flush AOF on close")
            finally:
                self._file.close()
                self._file = None

    # ------------------------------------------------------------- writing
    def _append(self, record: bytes) -> None:
        if self._file is None:
            return
        try:
            self._file.write(record)
            if self._fsync_policy == "always":
                self._file.flush()
                os.fsync(self._file.fileno())
        except OSError:
            self.write_errors += 1
            log.exception("AOF write failed; data is in memory but not logged")

    def record_keys(self, storage: Storage, keys: Iterable[bytes]) -> None:
        """Append the current state of each key (called after a write command)."""
        mono_now = storage.now()
        wall_now = self._wall_clock()
        chunks: list[bytes] = []
        for key in dict.fromkeys(keys):  # dedupe, keep order
            value = storage.get(key)
            if value is None:
                chunks.append(encode([b"DEL", key]))
                continue
            deadline = storage.deadline_ms(key)
            if deadline is None:
                chunks.append(encode([b"SET", key, value]))
            else:
                expires_at = wall_now + (deadline - mono_now)
                chunks.append(encode([b"SET", key, value, b"PXAT", str(expires_at).encode()]))
        self._append(b"".join(chunks))

    def record_flush(self) -> None:
        self._append(encode([b"FLUSHDB"]))

    def flush_to_os(self) -> int | None:
        """Flush Python's buffer; return a duplicated fd for a background fsync."""
        if self._file is None:
            return None
        try:
            self._file.flush()
            return os.dup(self._file.fileno())
        except OSError:
            self.write_errors += 1
            log.exception("AOF flush failed")
            return None

    async def run_fsync_loop(self, interval: float = 1.0) -> None:
        """Periodically flush (and for ``everysec``, fsync) the log."""
        while True:
            await asyncio.sleep(interval)
            fd = self.flush_to_os()
            if fd is None:
                continue
            try:
                if self._fsync_policy == "everysec":
                    # fsync a duplicate fd in a thread: rotation may close the
                    # original fd meanwhile without affecting the duplicate.
                    await asyncio.to_thread(os.fsync, fd)
            except OSError:
                self.write_errors += 1
                log.exception("AOF fsync failed")
            finally:
                os.close(fd)

    # ------------------------------------------------------------- replay
    def replay(self, storage: Storage, from_generation: int) -> int:
        """Apply records from every generation >= ``from_generation``."""
        applied = 0
        for gen in self.generations():
            if gen >= from_generation:
                applied += self._replay_file(storage, self._path(gen))
        return applied

    def _replay_file(self, storage: Storage, path: Path) -> int:
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise PersistenceError(f"cannot read AOF file {path.name}") from exc
        parser = RespParser(
            max_bulk_length=_REPLAY_MAX_BULK,
            max_buffer=len(data) + 1,
            max_line_length=1024,
        )
        parser.feed(data)
        applied = 0
        try:
            for frame in parser.frames():
                if self._apply(storage, frame):
                    applied += 1
        except ProtocolError:
            log.error(
                "AOF file is corrupted; ignoring the rest of it",
                extra={"file": path.name, "records_applied": applied},
            )
            return applied
        if parser.buffered:
            log.warning(
                "AOF file ends with a truncated record (likely a crash); ignoring it",
                extra={"file": path.name, "bytes_ignored": parser.buffered},
            )
        return applied

    def _apply(self, storage: Storage, frame: object) -> bool:
        if (
            not isinstance(frame, list)
            or not frame
            or not all(isinstance(part, bytes) for part in frame)
        ):
            log.warning("skipping malformed AOF record")
            return False
        name = frame[0].upper()
        if name == b"SET" and len(frame) in (3, 5):
            return self._apply_set(storage, frame)
        if name == b"DEL" and len(frame) >= 2:
            for key in frame[1:]:
                storage.discard(key)
            return True
        if name == b"FLUSHDB" and len(frame) == 1:
            storage.clear_without_tracking()
            return True
        log.warning("skipping unknown AOF record", extra={"record": name[:32]})
        return False

    def _apply_set(self, storage: Storage, frame: list[bytes]) -> bool:
        key, value = frame[1], frame[2]
        if len(frame) == 3:
            storage.restore(key, value, None)
            return True
        if frame[3].upper() != b"PXAT" or not frame[4].isdigit():
            log.warning("skipping malformed AOF SET record")
            return False
        remaining = int(frame[4]) - self._wall_clock()
        if remaining <= 0:
            storage.discard(key)  # expired while the server was down
        else:
            storage.restore(key, value, storage.now() + remaining)
        return True
