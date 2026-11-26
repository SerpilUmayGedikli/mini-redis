"""Storage engine semantics, using a fake clock for deterministic TTLs."""

from __future__ import annotations

import pytest

from mini_redis.exceptions import CommandError
from mini_redis.storage import INT64_MAX, INT64_MIN, Storage, monotonic_ms, parse_int64
from tests.conftest import FakeClock


@pytest.fixture
def store(clock: FakeClock) -> Storage:
    return Storage(clock=clock)


def test_set_and_get(store: Storage) -> None:
    assert store.get(b"k") is None
    assert store.set(b"k", b"v")
    assert store.get(b"k") == b"v"
    store.set(b"k", b"v2")
    assert store.get(b"k") == b"v2"


def test_delete_counts_only_existing_keys(store: Storage) -> None:
    store.set(b"a", b"1")
    store.set(b"b", b"2")
    assert store.delete([b"a", b"b", b"missing", b"a"]) == 2
    assert store.dbsize() == 0


def test_exists_counts_duplicates(store: Storage) -> None:
    store.set(b"a", b"1")
    assert store.exists([b"a", b"a", b"nope"]) == 2


def test_key_type(store: Storage) -> None:
    store.set(b"a", b"1")
    assert store.key_type(b"a") == "string"
    assert store.key_type(b"zz") == "none"


def test_ttl_semantics(store: Storage, clock: FakeClock) -> None:
    assert store.ttl_ms(b"missing") == -2
    store.set(b"k", b"v")
    assert store.ttl_ms(b"k") == -1
    store.set(b"t", b"v", ttl_ms=10_000)
    clock.advance(2_500)
    assert store.ttl_ms(b"t") == 7_500


def test_lazy_expiration_on_read(store: Storage, clock: FakeClock) -> None:
    store.set(b"k", b"v", ttl_ms=100)
    clock.advance(99)
    assert store.get(b"k") == b"v"
    clock.advance(1)  # deadline reached: expired (deadline is exclusive)
    assert store.get(b"k") is None
    assert store.ttl_ms(b"k") == -2
    assert store.expired_keys_total == 1
    assert store.dbsize() == 0


def test_dbsize_may_include_unreclaimed_expired_keys(store: Storage, clock: FakeClock) -> None:
    store.set(b"k", b"v", ttl_ms=10)
    clock.advance(20)
    assert store.dbsize() == 1  # documented Redis-like behaviour
    store.expire_due_keys()
    assert store.dbsize() == 0


def test_set_clears_ttl_unless_keepttl(store: Storage) -> None:
    store.set(b"k", b"v", ttl_ms=1000)
    store.set(b"k", b"v2", keep_ttl=True)
    assert store.ttl_ms(b"k") == 1000
    store.set(b"k", b"v3")
    assert store.ttl_ms(b"k") == -1


def test_nx_and_xx(store: Storage) -> None:
    assert not store.set(b"k", b"v", only_if_exists=True)
    assert store.set(b"k", b"v", only_if_missing=True)
    assert not store.set(b"k", b"other", only_if_missing=True)
    assert store.set(b"k", b"new", only_if_exists=True)
    assert store.get(b"k") == b"new"


def test_nx_treats_expired_key_as_missing(store: Storage, clock: FakeClock) -> None:
    store.set(b"lock", b"a", ttl_ms=50)
    clock.advance(50)
    assert store.set(b"lock", b"b", only_if_missing=True)


def test_expire_and_persist(store: Storage, clock: FakeClock) -> None:
    assert not store.expire(b"missing", 1000)
    store.set(b"k", b"v")
    assert not store.persist(b"k")  # no TTL to remove
    assert store.expire(b"k", 1000)
    assert store.persist(b"k")
    assert store.ttl_ms(b"k") == -1
    clock.advance(5000)
    assert store.get(b"k") == b"v"


def test_expire_with_non_positive_ttl_deletes(store: Storage) -> None:
    store.set(b"k", b"v")
    assert store.expire(b"k", 0)
    assert store.get(b"k") is None
    store.set(b"k", b"v")
    assert store.expire(b"k", -5)
    assert store.dbsize() == 0


def test_incr_by(store: Storage) -> None:
    assert store.incr_by(b"n", 1) == 1
    assert store.incr_by(b"n", 41) == 42
    assert store.incr_by(b"n", -50) == -8
    assert store.get(b"n") == b"-8"


def test_incr_preserves_ttl(store: Storage, clock: FakeClock) -> None:
    store.set(b"n", b"1", ttl_ms=1000)
    store.incr_by(b"n", 1)
    assert store.ttl_ms(b"n") == 1000


def test_incr_rejects_non_integers(store: Storage) -> None:
    for bad in (b"abc", b"1.5", b" 1", b"+1", b"01", b"", b"1_000"):
        store.set(b"n", bad)
        with pytest.raises(CommandError, match="not an integer"):
            store.incr_by(b"n", 1)
        assert store.get(b"n") == bad  # unchanged after the error


def test_incr_overflow(store: Storage) -> None:
    store.set(b"n", str(INT64_MAX).encode())
    with pytest.raises(CommandError, match="overflow"):
        store.incr_by(b"n", 1)
    store.set(b"n", str(INT64_MIN).encode())
    with pytest.raises(CommandError, match="overflow"):
        store.incr_by(b"n", -1)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b"0", 0),
        (b"-1", -1),
        (b"9223372036854775807", INT64_MAX),
        (b"-9223372036854775808", INT64_MIN),
    ],
)
def test_parse_int64_valid(raw: bytes, expected: int) -> None:
    assert parse_int64(raw) == expected


@pytest.mark.parametrize(
    "raw", [b"9223372036854775808", b"-9223372036854775809", b"-0x1", b"1e3", b"-", b"00"]
)
def test_parse_int64_invalid(raw: bytes) -> None:
    with pytest.raises(CommandError):
        parse_int64(raw)


def test_active_expiration_removes_due_keys(store: Storage, clock: FakeClock) -> None:
    for i in range(10):
        store.set(b"k%d" % i, b"v", ttl_ms=100 * (i + 1))
    store.set(b"forever", b"v")
    clock.advance(500)
    assert store.expire_due_keys() == 5
    assert store.dbsize() == 6
    assert store.expired_keys_total == 5


def test_active_expiration_is_bounded(store: Storage, clock: FakeClock) -> None:
    for i in range(50):
        store.set(b"k%d" % i, b"v", ttl_ms=1)
    clock.advance(10)
    assert store.expire_due_keys(max_keys=20) == 20
    assert store.expire_due_keys(max_keys=100) == 30


def test_active_expiration_skips_stale_heap_entries(store: Storage, clock: FakeClock) -> None:
    store.set(b"k", b"v", ttl_ms=100)
    store.expire(b"k", 10_000)  # old heap entry for deadline+100 is now stale
    store.set(b"p", b"v", ttl_ms=100)
    store.persist(b"p")
    clock.advance(200)
    assert store.expire_due_keys() == 0
    assert store.get(b"k") == b"v"
    assert store.get(b"p") == b"v"


def test_heap_is_compacted_when_mostly_stale(store: Storage) -> None:
    store.set(b"k", b"v", ttl_ms=1_000_000)
    for _ in range(3000):
        store.expire(b"k", 1_000_000)
    store.expire_due_keys()
    assert len(store._expiry_heap) == 1


def test_flush(store: Storage) -> None:
    store.set(b"a", b"1", ttl_ms=10)
    store.set(b"b", b"2")
    store.flush()
    assert store.dbsize() == 0
    assert store.expire_due_keys() == 0


def test_dirty_counter_tracks_changes(store: Storage) -> None:
    store.set(b"a", b"1")
    store.set_many([(b"b", b"2"), (b"c", b"3")])
    store.delete([b"a", b"zzz"])
    store.get(b"b")  # reads do not count
    assert store.dirty == 4


def test_snapshot_excludes_expired_keys(store: Storage, clock: FakeClock) -> None:
    store.set(b"a", b"1")
    store.set(b"b", b"2", ttl_ms=10)
    store.set(b"c", b"3", ttl_ms=1000)
    clock.advance(10)
    snap = {e.key: e for e in store.snapshot().entries()}
    assert set(snap) == {b"a", b"c"}
    assert snap[b"a"].deadline_ms is None
    assert snap[b"c"].deadline_ms == clock.now + 990


def test_restore_and_discard_do_not_mark_dirty(store: Storage, clock: FakeClock) -> None:
    store.restore(b"a", b"1", None)
    store.restore(b"b", b"2", clock.now + 100)
    store.discard(b"a")
    store.discard(b"never-existed")
    assert store.dirty == 0
    assert store.get(b"a") is None
    assert store.ttl_ms(b"b") == 100


def test_default_clock_is_monotonic_milliseconds() -> None:
    a = monotonic_ms()
    b = monotonic_ms()
    assert isinstance(a, int)
    assert b >= a
    assert Storage().now() >= a
