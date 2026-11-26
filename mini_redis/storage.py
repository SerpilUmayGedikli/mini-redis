"""In-memory storage engine with per-key expiration.

Design
------
* ``_data`` maps ``bytes`` keys to ``bytes`` values (binary safe).
* ``_expires`` maps a key to its deadline in **monotonic milliseconds**. The
  monotonic clock never jumps backwards when the wall clock is changed (NTP,
  daylight saving, manual changes), so TTLs stay correct inside the process.
* Expiration is **lazy** (every read checks the deadline) and **active**
  (:meth:`Storage.expire_due_keys` is called periodically by the server).
* Active expiration uses a min-heap of ``(deadline, key)``. Instead of
  removing heap entries when a TTL changes (O(n)), stale entries are skipped
  when popped ("lazy deletion") and the heap is rebuilt when stale entries
  dominate. Each call does bounded work so the event loop is never blocked
  for long.

The engine is deliberately synchronous and has no locks: all access happens on
the asyncio event loop thread, so each method runs to completion without
interleaving (see README, "Concurrency model").
"""

from __future__ import annotations

import heapq
import re
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

from mini_redis.exceptions import CommandError

Clock = Callable[[], int]

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
_INTEGER_RE = re.compile(rb"-?(?:0|[1-9][0-9]*)")

NOT_AN_INTEGER = "ERR value is not an integer or out of range"


def monotonic_ms() -> int:
    """Current monotonic time in integer milliseconds."""
    return time.monotonic_ns() // 1_000_000


def parse_int64(raw: bytes) -> int:
    """Parse a strict base-10 signed 64-bit integer, as Redis does.

    Rejects whitespace, ``+`` signs, leading zeros and underscores (all of
    which Python's ``int()`` would accept).
    """
    if len(raw) > 20 or not _INTEGER_RE.fullmatch(raw):
        raise CommandError(NOT_AN_INTEGER)
    value = int(raw)
    if not INT64_MIN <= value <= INT64_MAX:
        raise CommandError(NOT_AN_INTEGER)
    return value


@dataclass(frozen=True, slots=True)
class SnapshotEntry:
    """A point-in-time copy of one key, used by persistence."""

    key: bytes
    value: bytes
    deadline_ms: int | None  # monotonic deadline, None = no expiration


@dataclass(frozen=True, slots=True)
class StorageSnapshot:
    """Shallow copies of the key and expiry dicts taken at ``taken_at_ms``.

    Copying two dicts is a fast C-level operation, so it is done on the event
    loop; the slower per-key work (filtering expired keys, building entries)
    happens later in :meth:`entries`, typically in a worker thread. This is
    safe because the copies are private and ``bytes`` are immutable.
    """

    data: dict[bytes, bytes]
    expires: dict[bytes, int]
    taken_at_ms: int

    def entries(self) -> Iterator[SnapshotEntry]:
        for key, value in self.data.items():
            deadline = self.expires.get(key)
            if deadline is not None and deadline <= self.taken_at_ms:
                continue  # logically expired at snapshot time
            yield SnapshotEntry(key, value, deadline)


class Storage:
    """Dictionary-backed key-value store with TTL support."""

    _HEAP_COMPACT_MIN = 1024

    def __init__(self, clock: Clock = monotonic_ms) -> None:
        self._clock = clock
        self._data: dict[bytes, bytes] = {}
        self._expires: dict[bytes, int] = {}
        self._expiry_heap: list[tuple[int, bytes]] = []
        self.expired_keys_total = 0
        self.dirty = 0  # number of changes since the last successful snapshot

    # ------------------------------------------------------------------ helpers
    def now(self) -> int:
        return self._clock()

    def _is_expired(self, key: bytes, now: int) -> bool:
        deadline = self._expires.get(key)
        return deadline is not None and deadline <= now

    def _remove(self, key: bytes) -> None:
        del self._data[key]
        self._expires.pop(key, None)

    def _evict_if_expired(self, key: bytes) -> bool:
        """Lazy expiration: drop ``key`` if its deadline has passed."""
        if self._is_expired(key, self._clock()):
            self._remove(key)
            self.expired_keys_total += 1
            self.dirty += 1
            return True
        return False

    def _set_deadline(self, key: bytes, deadline_ms: int) -> None:
        self._expires[key] = deadline_ms
        heapq.heappush(self._expiry_heap, (deadline_ms, key))

    def _contains(self, key: bytes) -> bool:
        return key in self._data and not self._evict_if_expired(key)

    # --------------------------------------------------------------- reads
    def get(self, key: bytes) -> bytes | None:
        if not self._contains(key):
            return None
        return self._data[key]

    def exists(self, keys: Iterable[bytes]) -> int:
        """Count existing keys; duplicates are counted each time (Redis rule)."""
        return sum(1 for key in keys if self._contains(key))

    def key_type(self, key: bytes) -> str:
        return "string" if self._contains(key) else "none"

    def ttl_ms(self, key: bytes) -> int:
        """Remaining TTL in ms; -2 if the key is missing, -1 if no expiry."""
        if not self._contains(key):
            return -2
        deadline = self._expires.get(key)
        if deadline is None:
            return -1
        return max(deadline - self._clock(), 0)

    def deadline_ms(self, key: bytes) -> int | None:
        """Monotonic deadline of an existing key (None if none or missing)."""
        if not self._contains(key):
            return None
        return self._expires.get(key)

    def dbsize(self) -> int:
        """Number of stored keys.

        Like Redis, this may include keys that have logically expired but have
        not yet been reclaimed by lazy or active expiration.
        """
        return len(self._data)

    # -------------------------------------------------------------- writes
    def set(
        self,
        key: bytes,
        value: bytes,
        *,
        ttl_ms: int | None = None,
        only_if_missing: bool = False,
        only_if_exists: bool = False,
        keep_ttl: bool = False,
    ) -> bool:
        """Store ``value``; returns False if an NX/XX condition prevented it.

        A plain SET clears any previous TTL, matching Redis semantics.
        """
        exists = self._contains(key)
        if (only_if_missing and exists) or (only_if_exists and not exists):
            return False
        self._data[key] = value
        if ttl_ms is not None:
            self._set_deadline(key, self._clock() + ttl_ms)
        elif not keep_ttl:
            self._expires.pop(key, None)
        self.dirty += 1
        return True

    def set_many(self, pairs: Iterable[tuple[bytes, bytes]]) -> None:
        for key, value in pairs:
            self.set(key, value)

    def delete(self, keys: Iterable[bytes]) -> int:
        removed = 0
        for key in keys:
            if self._contains(key):
                self._remove(key)
                removed += 1
        self.dirty += removed
        return removed

    def expire(self, key: bytes, ttl_ms: int) -> bool:
        """Set a relative TTL. A non-positive TTL deletes the key immediately."""
        if not self._contains(key):
            return False
        if ttl_ms <= 0:
            self._remove(key)
        else:
            self._set_deadline(key, self._clock() + ttl_ms)
        self.dirty += 1
        return True

    def persist(self, key: bytes) -> bool:
        if not self._contains(key) or key not in self._expires:
            return False
        del self._expires[key]
        self.dirty += 1
        return True

    def incr_by(self, key: bytes, delta: int) -> int:
        """Add ``delta`` to an integer value, creating it as 0 if missing.

        The key's TTL is preserved, as in Redis.
        """
        current_raw = self.get(key)
        current = 0 if current_raw is None else parse_int64(current_raw)
        result = current + delta
        if not INT64_MIN <= result <= INT64_MAX:
            raise CommandError("ERR increment or decrement would overflow")
        self._data[key] = str(result).encode()
        self.dirty += 1
        return result

    def flush(self) -> None:
        self.dirty += len(self._data)
        self._data.clear()
        self._expires.clear()
        self._expiry_heap.clear()

    # ------------------------------------------------------ active expiration
    def expire_due_keys(self, max_keys: int = 1000) -> int:
        """Remove up to ``max_keys`` expired keys; returns how many were removed.

        Bounded work keeps each call short so other clients are not starved.
        """
        now = self._clock()
        heap = self._expiry_heap
        removed = 0
        examined = 0
        while heap and heap[0][0] <= now and examined < max_keys:
            deadline, key = heapq.heappop(heap)
            examined += 1
            # Skip stale heap entries whose TTL was changed or removed.
            if self._expires.get(key) == deadline:
                self._remove(key)
                removed += 1
        self.expired_keys_total += removed
        self.dirty += removed
        self._maybe_compact_heap()
        return removed

    def _maybe_compact_heap(self) -> None:
        if len(self._expiry_heap) > self._HEAP_COMPACT_MIN and len(self._expiry_heap) > 2 * len(
            self._expires
        ):
            self._expiry_heap = [(d, k) for k, d in self._expires.items()]
            heapq.heapify(self._expiry_heap)

    # ---------------------------------------------------------- persistence
    def snapshot(self) -> StorageSnapshot:
        """Consistent point-in-time copy of the dataset.

        Runs synchronously on the event loop, so no command can interleave.
        Only two shallow dict copies happen here (measured ~20x cheaper than
        building per-key objects on the loop); see :class:`StorageSnapshot`.
        """
        return StorageSnapshot(dict(self._data), dict(self._expires), self._clock())

    def restore(self, key: bytes, value: bytes, deadline_ms: int | None) -> None:
        """Insert a key loaded from disk without counting it as a change."""
        self._data[key] = value
        if deadline_ms is None:
            self._expires.pop(key, None)
        else:
            self._set_deadline(key, deadline_ms)

    def discard(self, key: bytes) -> None:
        """Remove a key during recovery without counting it as a change."""
        if key in self._data:
            self._remove(key)

    def clear_without_tracking(self) -> None:
        self._data.clear()
        self._expires.clear()
        self._expiry_heap.clear()
