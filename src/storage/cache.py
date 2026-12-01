"""Strict bounded L1 RAM caches with explicit eviction for open-chat discipline."""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Generic, TypeVar

_K = TypeVar("_K")
_V = TypeVar("_V")


class BoundedLRUCache(Generic[_K, _V]):
    """Strict capacity-bounded OrderedDict LRU cache with explicit evict hooks."""

    def __init__(
        self,
        max_entries: int,
        *,
        on_evict: Callable[[_K, _V], None] | None = None,
    ) -> None:
        if max_entries < 0:
            raise ValueError("max_entries must be >= 0")
        self._max_entries = max_entries
        self._on_evict = on_evict
        self._entries: OrderedDict[_K, _V] = OrderedDict()

    @property
    def max_entries(self) -> int:
        """Maximum number of retained entries."""
        return self._max_entries

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, key: _K) -> bool:
        return key in self._entries

    def get(self, key: _K) -> _V | None:
        """Fetch key and mark as most recently used."""
        if key not in self._entries:
            return None
        self._entries.move_to_end(key)
        return self._entries[key]

    def peek(self, key: _K) -> _V | None:
        """Fetch key without mutating LRU recency."""
        return self._entries.get(key)

    def put(self, key: _K, value: _V) -> list[tuple[_K, _V]]:
        """Insert or update key, evicting least recently used items if over capacity."""
        evicted: list[tuple[_K, _V]] = []
        if self._max_entries == 0:
            if self._on_evict is not None:
                self._on_evict(key, value)
            evicted.append((key, value))
            return evicted

        if key in self._entries:
            self._entries[key] = value
            self._entries.move_to_end(key)
        else:
            self._entries[key] = value
            while len(self._entries) > self._max_entries:
                old_key, old_value = self._entries.popitem(last=False)
                evicted.append((old_key, old_value))
                if self._on_evict is not None:
                    self._on_evict(old_key, old_value)
        return evicted

    def evict(self, key: _K) -> _V | None:
        """Explicitly remove an entry immediately (e.g., on tab/panel close)."""
        if key not in self._entries:
            return None
        value = self._entries.pop(key)
        if self._on_evict is not None:
            self._on_evict(key, value)
        return value

    def keys(self) -> tuple[_K, ...]:
        """Snapshot keys in LRU-to-MRU order."""
        return tuple(self._entries.keys())

    def clear(self) -> int:
        """Drop every entry and invoke eviction hooks."""
        count = len(self._entries)
        while self._entries:
            old_key, old_value = self._entries.popitem(last=False)
            if self._on_evict is not None:
                self._on_evict(old_key, old_value)
        return count


class TTLCache(Generic[_K, _V]):
    """Monotonic-clock TTL cache also bounded by max_entries."""

    def __init__(self, ttl_seconds: float, *, max_entries: int = 256) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be >= 1")
        self._ttl_seconds = max(0.0, float(ttl_seconds))
        self._max_entries = max_entries
        self._entries: OrderedDict[_K, tuple[float, _V]] = OrderedDict()

    def get(self, key: _K) -> _V | None:
        """Return cached value if present and unexpired; purge if expired."""
        entry = self._entries.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if time.monotonic() >= expires_at:
            self._entries.pop(key, None)
            return None
        self._entries.move_to_end(key)
        return value

    def put(self, key: _K, value: _V, *, ttl_seconds: float | None = None) -> None:
        """Store value with monotonic expiry and LRU cap enforcement."""
        ttl = self._ttl_seconds if ttl_seconds is None else max(0.0, float(ttl_seconds))
        expires_at = time.monotonic() + ttl
        self._entries[key] = (expires_at, value)
        self._entries.move_to_end(key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def invalidate(self, key: _K) -> bool:
        """Remove a cached entry if present."""
        return self._entries.pop(key, None) is not None

    def clear(self) -> None:
        """Drop all cached entries."""
        self._entries.clear()
