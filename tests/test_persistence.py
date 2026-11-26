"""Snapshot and append-only-log persistence."""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import replace
from pathlib import Path

import pytest

from mini_redis.aof import AppendOnlyLog
from mini_redis.client import AsyncClient
from mini_redis.commands import CommandProcessor
from mini_redis.config import ServerConfig
from mini_redis.exceptions import PersistenceError, SnapshotCorruptedError
from mini_redis.persistence import (
    PersistenceManager,
    SnapshotStore,
    atomic_write,
    build_document,
    parse_document,
)
from mini_redis.protocol import OK, ErrorReply, encode
from mini_redis.storage import SnapshotEntry, Storage
from tests.conftest import FakeClock, ServerFactory


class WallClock(FakeClock):
    """Fake Unix-ms clock; restarts are simulated by advancing it."""


def make_manager(
    config: ServerConfig, wall: WallClock, *, aof: bool = False
) -> tuple[Storage, PersistenceManager]:
    storage = Storage(clock=FakeClock(start=5_000))  # monotonic clock of a "new process"
    log = AppendOnlyLog(config.data_dir, "always", wall_clock=wall) if aof else None
    return storage, PersistenceManager(storage, config, log, wall_clock=wall)


@pytest.fixture
def wall() -> WallClock:
    return WallClock(start=1_700_000_000_000)


# ------------------------------------------------------------- document format
@pytest.mark.parametrize("count", [0, 1, 999, 1000, 1001, 2500])
def test_streamed_document_is_valid_json_at_batch_boundaries(count: int) -> None:
    entries = [SnapshotEntry(b"k%d" % i, b"v", None) for i in range(count)]
    data, key_count = build_document(entries, 0, 0, None)
    assert key_count == count
    loaded = parse_document(data)
    assert [e.key for e in loaded.entries] == [e.key for e in entries]


def test_document_roundtrip_with_binary_and_unicode() -> None:
    entries = [
        SnapshotEntry(b"plain", b"value", None),
        SnapshotEntry("ключ".encode(), "значение 🚀".encode(), 2_000),
        SnapshotEntry(b"\xff\x00bin", b"\x80\x81", None),
    ]
    data, count = build_document(entries, mono_now=1_000, wall_now=50_000, aof_generation=3)
    assert count == 3
    doc = json.loads(data)
    assert doc["entries"][1]["key"] == "ключ"  # readable when valid UTF-8
    assert doc["entries"][2]["encoding"] == "base64"
    loaded = parse_document(data)
    assert loaded.aof_generation == 3
    assert [(e.key, e.value, e.expires_at_ms) for e in loaded.entries] == [
        (b"plain", b"value", None),
        ("ключ".encode(), "значение 🚀".encode(), 51_000),
        (b"\xff\x00bin", b"\x80\x81", None),
    ]


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"{not json",
        b'{"format": "mini-redis-snapshot", "version": 1, "entries": [',  # truncated
        b"[1, 2]",
        b'{"format": "other"}',
        b'{"format": "mini-redis-snapshot", "version": 99}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":1,"key_count":2,"entries":[]}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":1,"key_count":1,'
        b'"entries":[{"key":"k","value":"!!","encoding":"base64","expires_at_ms":null}]}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":1,"key_count":1,'
        b'"entries":[{"key":"k","value":"v","encoding":"rot13","expires_at_ms":null}]}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":1,"key_count":1,'
        b'"entries":[{"key":"k","value":"v","encoding":"utf8","expires_at_ms":"soon"}]}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":1,"key_count":1,'
        b'"entries":[{"key":5,"value":"v","encoding":"utf8","expires_at_ms":null}]}',
        b'{"format":"mini-redis-snapshot","version":1,"created_at_ms":"x","key_count":0,'
        b'"entries":[]}',
        b"\xff\xfe",
    ],
)
def test_corrupted_documents_are_rejected(data: bytes) -> None:
    with pytest.raises(SnapshotCorruptedError):
        parse_document(data)


# ------------------------------------------------------------- atomic writes
def test_atomic_write_failure_keeps_previous_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "dump.json"
    atomic_write(target, [b"old-", b"valid"])

    def failing_fsync(fd: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    with pytest.raises(OSError):
        atomic_write(target, [b"new-but-incomplete"])
    assert target.read_bytes() == b"old-valid"
    assert list(tmp_path.iterdir()) == [target]  # temp file cleaned up


async def test_save_failure_reports_generic_error_and_keeps_old_snapshot(
    config: ServerConfig, wall: WallClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage, manager = make_manager(config, wall)
    storage.set(b"k", b"v1")
    await manager.save()
    storage.set(b"k", b"v2")

    def broken_replace(src: str, dst: str) -> None:
        raise PermissionError(13, f"Permission denied: {dst}")

    monkeypatch.setattr(os, "replace", broken_replace)
    with pytest.raises(PersistenceError):
        await manager.save()
    assert not manager.last_save_ok
    assert storage.dirty == 1  # unsaved change still counted
    loaded = SnapshotStore(config.snapshot_path).read()
    assert loaded is not None
    assert loaded.entries[0].value == b"v1"


# ------------------------------------------------------------- save / reload
async def test_save_and_reload(config: ServerConfig, wall: WallClock) -> None:
    storage, manager = make_manager(config, wall)
    storage.set(b"a", b"1")
    storage.set(b"b", b"2", ttl_ms=60_000)
    await manager.save()
    assert storage.dirty == 0
    assert manager.last_save_at_ms == wall.now

    wall.advance(10_000)  # server is down for 10 seconds
    restored, manager2 = make_manager(config, wall)
    assert manager2.load() == 2
    assert restored.get(b"a") == b"1"
    assert restored.ttl_ms(b"b") == 50_000  # remaining time is preserved
    assert restored.dirty == 0


async def test_keys_expired_while_offline_are_not_restored(
    config: ServerConfig, wall: WallClock
) -> None:
    storage, manager = make_manager(config, wall)
    storage.set(b"short", b"v", ttl_ms=1_000)
    storage.set(b"long", b"v", ttl_ms=100_000)
    await manager.save()
    wall.advance(5_000)
    restored, manager2 = make_manager(config, wall)
    assert manager2.load() == 1
    assert restored.get(b"short") is None
    assert restored.get(b"long") == b"v"


def test_missing_snapshot_starts_empty(config: ServerConfig, wall: WallClock) -> None:
    _, manager = make_manager(config, wall)
    assert manager.load() == 0


def test_corrupted_snapshot_is_quarantined(config: ServerConfig, wall: WallClock) -> None:
    config.snapshot_path.write_bytes(b'{"format": "mini-redis-snap')
    _, manager = make_manager(config, wall)
    assert manager.load() == 0
    assert not config.snapshot_path.exists()
    quarantined = list(config.data_dir.glob("dump.json.corrupt-*"))
    assert len(quarantined) == 1
    assert quarantined[0].read_bytes() == b'{"format": "mini-redis-snap'  # preserved


def test_strict_mode_refuses_corrupted_snapshot(config: ServerConfig, wall: WallClock) -> None:
    config.snapshot_path.write_bytes(b"garbage")
    _, manager = make_manager(replace(config, strict_snapshot_load=True), wall)
    with pytest.raises(SnapshotCorruptedError):
        manager.load()
    assert config.snapshot_path.read_bytes() == b"garbage"


def test_unreadable_snapshot_raises_persistence_error(tmp_path: Path) -> None:
    (tmp_path / "dir.json").mkdir()
    with pytest.raises(PersistenceError):
        SnapshotStore(tmp_path / "dir.json").read()


def test_leftover_temp_files_are_removed(config: ServerConfig, wall: WallClock) -> None:
    leftover = config.data_dir / ".dump.json.abc123.tmp"
    leftover.write_bytes(b"partial")
    _, manager = make_manager(config, wall)
    manager.load()
    assert not leftover.exists()


async def test_autosave_policy(config: ServerConfig, wall: WallClock) -> None:
    cfg = replace(config, save_interval_seconds=0.01, save_min_changes=2)
    storage, manager = make_manager(cfg, wall)
    assert not manager.autosave_due()
    storage.set(b"a", b"1")
    assert not manager.autosave_due()  # only 1 change < 2
    storage.set(b"b", b"2")
    await asyncio.sleep(0.02)
    assert manager.autosave_due()
    disabled = replace(cfg, save_interval_seconds=0)
    _, manager_off = make_manager(disabled, wall)
    assert not manager_off.autosave_due()


async def test_autosave_runs_in_background(start_server: ServerFactory) -> None:
    server = await start_server(save_interval_seconds=0.05, save_on_shutdown=False)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.execute("SET", "auto", "saved")
    for _ in range(50):
        if server.config.snapshot_path.exists():
            break
        await asyncio.sleep(0.05)
    assert b"saved" in server.config.snapshot_path.read_bytes()


# ------------------------------------------------------------- end-to-end restart
async def test_save_command_and_restart(start_server: ServerFactory) -> None:
    first = await start_server(save_on_shutdown=False)
    async with await AsyncClient.connect(port=first.port) as c:
        await c.execute("MSET", "a", "1", "b", "2")
        await c.execute("SET", "ttl", "x", "EX", "100")
        assert await c.execute("SAVE") == OK
        await c.execute("SET", "unsaved", "lost")
    await first.stop()

    second = await start_server()
    async with await AsyncClient.connect(port=second.port) as c:
        assert await c.execute("MGET", "a", "b", "unsaved") == [b"1", b"2", None]
        ttl = await c.execute("TTL", "ttl")
        assert isinstance(ttl, int)
        assert 95 <= ttl <= 100


async def test_save_command_failure_hides_paths(
    start_server: ServerFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = await start_server(save_on_shutdown=False)

    def broken(*_: object) -> None:
        raise OSError(30, "Read-only file system: /secret/path/dump.json")

    monkeypatch.setattr("mini_redis.persistence.atomic_write", broken)
    async with await AsyncClient.connect(port=server.port) as c:
        reply = await c.execute("SAVE")
    assert isinstance(reply, ErrorReply)
    assert "/secret" not in reply.message
    assert reply.message == "ERR snapshot failed, check the server logs"


async def test_disabled_persistence(start_server: ServerFactory) -> None:
    server = await start_server(persistence_enabled=False)
    async with await AsyncClient.connect(port=server.port) as c:
        reply = await c.execute("SAVE")
    assert isinstance(reply, ErrorReply)
    await server.stop()
    assert not server.config.snapshot_path.exists()


# ------------------------------------------------------------- append-only log
def aof_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.glob("appendonly.*.aof"))


async def test_aof_recovers_writes_after_crash(start_server: ServerFactory) -> None:
    server = await start_server(aof_enabled=True, aof_fsync="always", save_on_shutdown=False)
    async with await AsyncClient.connect(port=server.port) as c:
        await c.execute("SET", "counter", "10", "EX", "1000")
        await c.execute("INCR", "counter")
        await c.execute("MSET", "a", "1", "b", "2")
        await c.execute("DEL", "a")
        await c.execute("SET", "gone", "x", "PX", "1")
    # save_on_shutdown=False: no snapshot is taken at stop, so everything below
    # must come from replaying the log (as after a crash with fsync=always).
    await server.stop()

    restarted = await start_server(aof_enabled=True, save_on_shutdown=False)
    async with await AsyncClient.connect(port=restarted.port) as c:
        assert await c.execute("MGET", "counter", "a", "b", "gone") == [b"11", None, b"2", None]
        ttl = await c.execute("TTL", "counter")
        assert isinstance(ttl, int)
        assert 990 <= ttl <= 1000  # TTL not extended by replay


async def test_snapshot_compacts_aof_generations(start_server: ServerFactory) -> None:
    server = await start_server(aof_enabled=True)
    data_dir = server.config.data_dir
    async with await AsyncClient.connect(port=server.port) as c:
        await c.execute("SET", "k", "v")
        assert await c.execute("SAVE") == OK
        await c.execute("SET", "k2", "v2")
    doc = json.loads(server.config.snapshot_path.read_bytes())
    current = server.persistence.aof.generation  # type: ignore[union-attr]
    assert doc["aof_generation"] == current
    assert aof_files(data_dir) == [f"appendonly.{current}.aof"]


async def test_flushdb_is_logged(config: ServerConfig, wall: WallClock) -> None:
    storage, manager = make_manager(replace(config, aof_enabled=True), wall, aof=True)
    manager.load()
    processor = CommandProcessor(storage, persistence=manager)
    await processor.execute([b"SET", b"x", b"1"])
    await processor.execute([b"FLUSHDB"])
    await processor.execute([b"SET", b"y", b"2"])
    manager.close()
    restored, manager2 = make_manager(config, wall, aof=True)
    manager2.load()
    assert restored.get(b"x") is None
    assert restored.get(b"y") == b"2"


def test_aof_truncated_tail_and_corruption_are_tolerated(
    config: ServerConfig, wall: WallClock
) -> None:
    good = encode([b"SET", b"a", b"1"]) + encode([b"SET", b"b", b"2"])
    (config.data_dir / "appendonly.1.aof").write_bytes(good + b"*3\r\n$3\r\nSET\r\n$1\r\nc")
    (config.data_dir / "appendonly.2.aof").write_bytes(
        encode([b"SET", b"d", b"4"]) + b"!!garbage!!" + encode([b"SET", b"e", b"5"])
    )
    (config.data_dir / "appendonly.3.aof").write_bytes(
        encode([b"UNKNOWN", b"x"])
        + encode([b"SET", b"exp", b"v", b"PXAT", str(wall.now - 1).encode()])
        + encode([b"SET", b"bad", b"v", b"EXAT", b"5"])
        + encode([1, 2])
        + encode([b"DEL", b"b"])
    )
    storage, manager = make_manager(config, wall, aof=True)
    manager.load()
    assert storage.get(b"a") == b"1"
    assert storage.get(b"b") is None  # deleted by generation 3
    assert storage.get(b"c") is None  # truncated record ignored
    assert storage.get(b"d") == b"4"
    assert storage.get(b"e") is None  # after the corruption point
    assert storage.get(b"exp") is None
    assert storage.get(b"bad") is None
    manager.close()


def test_aof_files_older_than_a_non_aof_snapshot_are_ignored(
    config: ServerConfig, wall: WallClock
) -> None:
    (config.data_dir / "appendonly.1.aof").write_bytes(encode([b"SET", b"k", b"stale"]))
    entries = [SnapshotEntry(b"k", b"fresh", None)]
    config.snapshot_path.write_bytes(build_document(entries, 0, wall.now, aof_generation=None)[0])
    storage, manager = make_manager(config, wall, aof=True)
    manager.load()
    assert storage.get(b"k") == b"fresh"
    manager.close()


async def test_aof_write_errors_are_counted(
    config: ServerConfig, wall: WallClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage, manager = make_manager(config, wall, aof=True)
    manager.load()
    log = manager.aof
    assert log is not None

    def failing_fsync(fd: int) -> None:
        raise OSError(5, "I/O error")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    storage.set(b"k", b"v")
    log.record_keys(storage, [b"k"])
    assert log.write_errors == 1
    monkeypatch.undo()
    manager.close()


async def test_aof_everysec_fsync_loop(config: ServerConfig, wall: WallClock) -> None:
    log = AppendOnlyLog(config.data_dir, "everysec", wall_clock=wall)
    log.open()
    storage = Storage()
    storage.set(b"k", b"v")
    log.record_keys(storage, [b"k"])
    task = asyncio.create_task(log.run_fsync_loop(interval=0.01))
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert b"SET" in (config.data_dir / f"appendonly.{log.generation}.aof").read_bytes()
    log.close()
    log.close()  # idempotent
