"""JSON snapshot persistence.

Snapshot lifecycle
------------------
1. **Copy** (event loop, synchronous): :meth:`Storage.snapshot` shallow-copies
   the key and expiry dicts. Because no ``await`` happens during the copy, the
   snapshot is a consistent point-in-time view; the AOF (if enabled) rotates
   in the same step.
2. **Serialise + write** (worker thread via ``asyncio.to_thread``): the copy is
   streamed as JSON (entry by entry, see :class:`SnapshotEncoder`) into a
   temporary file in the same directory, which is flushed and ``fsync``-ed.
3. **Publish**: ``os.replace`` atomically swaps the temp file into place and the
   directory is fsynced. A crash at any point leaves either the old snapshot
   or the new one on disk, never a partial file.

Expiration times are stored as absolute Unix milliseconds, because monotonic
clock values are meaningless in another process. Keys whose deadline passed
while the server was down are dropped on load.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import json
import logging
import os
import tempfile
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mini_redis.aof import AppendOnlyLog, WallClock, wall_ms
from mini_redis.config import ServerConfig
from mini_redis.exceptions import PersistenceError, SnapshotCorruptedError
from mini_redis.storage import SnapshotEntry, Storage, StorageSnapshot

log = logging.getLogger(__name__)

SNAPSHOT_FORMAT = "mini-redis-snapshot"
SNAPSHOT_VERSION = 1


@dataclass(frozen=True, slots=True)
class LoadedEntry:
    key: bytes
    value: bytes
    expires_at_ms: int | None  # Unix ms


@dataclass(frozen=True, slots=True)
class LoadedSnapshot:
    entries: list[LoadedEntry]
    aof_generation: int | None
    created_at_ms: int


# --------------------------------------------------------------------------
# Encoding helpers
# --------------------------------------------------------------------------
def _encode_entry(entry: SnapshotEntry, mono_now: int, wall_now: int) -> dict[str, Any]:
    expires_at = None if entry.deadline_ms is None else wall_now + (entry.deadline_ms - mono_now)
    try:
        key, value = entry.key.decode("utf-8"), entry.value.decode("utf-8")
        encoding = "utf8"
    except UnicodeDecodeError:
        key = base64.b64encode(entry.key).decode("ascii")
        value = base64.b64encode(entry.value).decode("ascii")
        encoding = "base64"
    return {"key": key, "value": value, "encoding": encoding, "expires_at_ms": expires_at}


class SnapshotEncoder:
    """Streams the JSON snapshot document in chunks.

    Each entry is encoded with its own small ``json.dumps`` call instead of one
    call for the whole document. A single big call is one C function that
    holds the GIL until it finishes (measured: ~0.5 s for 1M keys, freezing the
    event loop even though it ran in a worker thread). Small calls let the GIL
    switch back to the event loop every few milliseconds, and the document is
    never fully materialised in memory.
    """

    _BATCH = 1000

    def __init__(
        self,
        entries: Iterable[SnapshotEntry],
        mono_now: int,
        wall_now: int,
        aof_generation: int | None,
    ) -> None:
        self._entries = entries
        self._mono_now = mono_now
        self._wall_now = wall_now
        self._aof_generation = aof_generation
        self.key_count = 0

    def chunks(self) -> Iterator[bytes]:
        header = {
            "format": SNAPSHOT_FORMAT,
            "version": SNAPSHOT_VERSION,
            "created_at_ms": self._wall_now,
            "aof_generation": self._aof_generation,
        }
        # Emit '{"format":...,"aof_generation":N,"entries":[' then the entries.
        yield json.dumps(header, separators=(",", ":"))[:-1].encode() + b',"entries":['
        batch: list[str] = []
        for entry in self._entries:
            encoded = _encode_entry(entry, self._mono_now, self._wall_now)
            batch.append(json.dumps(encoded, separators=(",", ":")))
            self.key_count += 1
            if len(batch) >= self._BATCH:
                yield self._join(batch)
                batch = []
        if batch:
            yield self._join(batch)
        # key_count goes last because it is only known after streaming.
        yield b'],"key_count":%d}' % self.key_count

    def _join(self, batch: list[str]) -> bytes:
        prefix = "" if self.key_count <= len(batch) else ","
        return (prefix + ",".join(batch)).encode("utf-8")


def build_document(
    entries: Iterable[SnapshotEntry],
    mono_now: int,
    wall_now: int,
    aof_generation: int | None,
) -> tuple[bytes, int]:
    """Serialise entries into one JSON document; returns (bytes, key count)."""
    encoder = SnapshotEncoder(entries, mono_now, wall_now, aof_generation)
    data = b"".join(encoder.chunks())
    return data, encoder.key_count


def _decode_field(raw: object, encoding: str) -> bytes:
    if not isinstance(raw, str):
        raise SnapshotCorruptedError("entry key/value must be a string")
    if encoding == "utf8":
        return raw.encode("utf-8")
    try:
        return base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise SnapshotCorruptedError("invalid base64 data") from exc


def parse_document(data: bytes) -> LoadedSnapshot:
    """Validate and decode a snapshot document; raises SnapshotCorruptedError."""
    try:
        doc = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SnapshotCorruptedError("snapshot is not valid JSON") from exc
    if not isinstance(doc, dict) or doc.get("format") != SNAPSHOT_FORMAT:
        raise SnapshotCorruptedError("not a mini-redis snapshot")
    if doc.get("version") != SNAPSHOT_VERSION:
        raise SnapshotCorruptedError(f"unsupported snapshot version {doc.get('version')!r}")
    raw_entries = doc.get("entries")
    if not isinstance(raw_entries, list) or doc.get("key_count") != len(raw_entries):
        raise SnapshotCorruptedError("entry list missing or key_count mismatch")
    aof_generation = doc.get("aof_generation")
    if aof_generation is not None and not isinstance(aof_generation, int):
        raise SnapshotCorruptedError("invalid aof_generation")
    created_at = doc.get("created_at_ms")
    if not isinstance(created_at, int):
        raise SnapshotCorruptedError("invalid created_at_ms")

    entries: list[LoadedEntry] = []
    for raw in raw_entries:
        if not isinstance(raw, dict):
            raise SnapshotCorruptedError("entry must be an object")
        encoding = raw.get("encoding")
        if encoding not in ("utf8", "base64"):
            raise SnapshotCorruptedError("invalid entry encoding")
        expires_at = raw.get("expires_at_ms")
        if expires_at is not None and (
            not isinstance(expires_at, int) or isinstance(expires_at, bool)
        ):
            raise SnapshotCorruptedError("invalid expires_at_ms")
        entries.append(
            LoadedEntry(
                key=_decode_field(raw.get("key"), encoding),
                value=_decode_field(raw.get("value"), encoding),
                expires_at_ms=expires_at,
            )
        )
    return LoadedSnapshot(entries, aof_generation, created_at)


# --------------------------------------------------------------------------
# File operations (blocking; run in a worker thread)
# --------------------------------------------------------------------------
def _fsync_directory(directory: Path) -> None:
    """Persist the rename itself (POSIX); a no-op where unsupported."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write(path: Path, chunks: Iterable[bytes]) -> None:
    """Write ``chunks`` to ``path`` so readers see the old or new file, never half."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb", buffering=1024 * 1024) as tmp:
            for chunk in chunks:
                tmp.write(chunk)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_name)
        raise
    _fsync_directory(path.parent)


class SnapshotStore:
    """Reads and writes one snapshot file."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def write(self, chunks: Iterable[bytes]) -> None:
        atomic_write(self.path, chunks)

    def read(self) -> LoadedSnapshot | None:
        """Return the parsed snapshot, or None if no snapshot exists."""
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise PersistenceError("cannot read snapshot file") from exc
        return parse_document(data)

    def quarantine(self) -> Path:
        """Move a corrupted snapshot aside so it is never overwritten or lost."""
        target = self.path.with_name(f"{self.path.name}.corrupt-{int(time.time())}")
        os.replace(self.path, target)
        return target

    def remove_stale_temp_files(self) -> None:
        for tmp in self.path.parent.glob(f".{self.path.name}.*.tmp"):
            log.warning("removing leftover temporary snapshot", extra={"file": tmp.name})
            with contextlib.suppress(OSError):
                tmp.unlink()


def _consume_exception(task: asyncio.Future[None]) -> None:
    """Mark a shielded task's exception as retrieved (avoids asyncio warnings)."""
    if not task.cancelled():
        task.exception()


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
class PersistenceManager:
    """Coordinates snapshot loading, SAVE, automatic saves and the AOF."""

    def __init__(
        self,
        storage: Storage,
        config: ServerConfig,
        aof: AppendOnlyLog | None = None,
        wall_clock: WallClock = wall_ms,
    ) -> None:
        self._storage = storage
        self._config = config
        self._store = SnapshotStore(config.snapshot_path)
        self._aof = aof
        self._wall_clock = wall_clock
        self._lock = asyncio.Lock()
        self.last_save_at_ms: int | None = None
        self.last_save_ok = True
        self.last_save_duration_ms = 0
        self._last_attempt_mono = time.monotonic()

    @property
    def aof(self) -> AppendOnlyLog | None:
        return self._aof

    # -------------------------------------------------------------- loading
    def load(self) -> int:
        """Load the snapshot (and replay the AOF) into storage at startup.

        AOF replay rule: with no snapshot, replay every generation; with a
        snapshot, replay generations from the one it references. A snapshot
        written while the AOF was disabled references none, so any AOF files
        found are older than it and are ignored (and deleted at the next save).
        """
        self._store.remove_stale_temp_files()
        try:
            snapshot = self._store.read()
        except SnapshotCorruptedError as exc:
            if self._config.strict_snapshot_load:
                raise
            moved = self._store.quarantine()
            log.error(
                "snapshot is corrupted; moved aside and starting without it",
                extra={"reason": str(exc), "quarantined_as": moved.name},
            )
            snapshot = None
        if snapshot is not None:
            loaded = self._restore(snapshot)
            log.info("snapshot loaded", extra={"keys": loaded})
        if self._aof is not None:
            self._replay_aof(snapshot)
        self._storage.dirty = 0
        return self._storage.dbsize()

    def _replay_aof(self, snapshot: LoadedSnapshot | None) -> None:
        assert self._aof is not None
        if snapshot is None:
            replay_from: int | None = 1
        else:
            replay_from = snapshot.aof_generation
        if replay_from is None:
            if self._aof.generations():
                log.warning("ignoring AOF files older than the snapshot")
        else:
            applied = self._aof.replay(self._storage, replay_from)
            if applied:
                log.info("AOF replayed", extra={"records": applied})
        self._aof.open(min_generation=replay_from or 1)

    def _restore(self, snapshot: LoadedSnapshot) -> int:
        mono_now = self._storage.now()
        wall_now = self._wall_clock()
        restored = 0
        for entry in snapshot.entries:
            if entry.expires_at_ms is None:
                self._storage.restore(entry.key, entry.value, None)
            elif entry.expires_at_ms > wall_now:
                deadline = mono_now + (entry.expires_at_ms - wall_now)
                self._storage.restore(entry.key, entry.value, deadline)
            else:
                continue  # expired while the server was offline
            restored += 1
        return restored

    # --------------------------------------------------------------- saving
    async def save(self) -> None:
        """Take a snapshot without blocking other clients.

        Raises :class:`PersistenceError` on failure; the previous snapshot file
        is left untouched in that case. The work is shielded from cancellation:
        if the requesting client disconnects (or the server shuts down) while a
        save is in progress, the save still finishes and releases its lock.
        """
        task = asyncio.ensure_future(self._save_locked())
        task.add_done_callback(_consume_exception)
        await asyncio.shield(task)

    async def _save_locked(self) -> None:
        async with self._lock:
            started = time.monotonic()
            snapshot = self._storage.snapshot()
            dirty_at_copy = self._storage.dirty
            wall_now = self._wall_clock()
            aof_generation = self._aof.rotate() if self._aof is not None else None
            try:
                key_count = await asyncio.to_thread(
                    self._serialise_and_write, snapshot, wall_now, aof_generation
                )
            except (OSError, ValueError) as exc:
                self.last_save_ok = False
                self._last_attempt_mono = time.monotonic()
                log.error("snapshot failed", exc_info=True)
                raise PersistenceError("snapshot failed") from exc
            self._storage.dirty = max(self._storage.dirty - dirty_at_copy, 0)
            self.last_save_ok = True
            self.last_save_at_ms = wall_now
            self._last_attempt_mono = time.monotonic()
            self.last_save_duration_ms = int((self._last_attempt_mono - started) * 1000)
            if self._aof is not None and aof_generation is not None:
                self._aof.delete_generations_below(aof_generation)
            log.info(
                "snapshot saved",
                extra={"keys": key_count, "duration_ms": self.last_save_duration_ms},
            )

    def _serialise_and_write(
        self, snapshot: StorageSnapshot, wall_now: int, aof_generation: int | None
    ) -> int:
        """Runs in a worker thread: build the JSON and write it atomically."""
        encoder = SnapshotEncoder(
            snapshot.entries(), snapshot.taken_at_ms, wall_now, aof_generation
        )
        self._store.write(encoder.chunks())
        return encoder.key_count

    def autosave_due(self) -> bool:
        interval = self._config.save_interval_seconds
        if interval <= 0 or self._storage.dirty < self._config.save_min_changes:
            return False
        return time.monotonic() - self._last_attempt_mono >= interval

    async def run_autosave(self, check_interval: float = 1.0) -> None:
        """Background task: snapshot when enough changes accumulated."""
        while True:
            await asyncio.sleep(check_interval)
            if self.autosave_due():
                with contextlib.suppress(PersistenceError):  # logged; retried later
                    await self.save()

    def close(self) -> None:
        if self._aof is not None:
            self._aof.close()
