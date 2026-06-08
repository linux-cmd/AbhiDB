"""In-memory storage engine for AbhiDB."""

from __future__ import annotations

import fnmatch
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

__author__ = "Abhijay Panwar"


class StorageError(Exception):
    """Base class for all storage-level errors (mapped to protocol errors)."""


class WrongTypeError(StorageError):
    """Raised when an operation targets a key holding an incompatible type."""


class NotAnIntegerError(StorageError):
    """Raised when ``INCR`` is used on a value that is not an integer string."""


@dataclass
class Entry:
    """One stored key's value plus a little metadata."""

    value: Any
    version: int = 1
    expire_at: Optional[float] = None

    def is_expired(self, now: Optional[float] = None) -> bool:
        """Return whether this entry has passed its expiry instant."""
        if self.expire_at is None:
            return False
        return (now if now is not None else time.time()) >= self.expire_at


# Human-readable names for the supported value types, keyed by Python type.
_TYPE_NAMES = {str: "string", list: "list", set: "set", dict: "hash"}


def _estimate_size(value: Any) -> int:
    """Rough memory estimate for INFO; close enough without being expensive."""
    size = sys.getsizeof(value)
    if isinstance(value, (list, set)):
        size += sum(sys.getsizeof(item) for item in value)
    elif isinstance(value, dict):
        size += sum(
            sys.getsizeof(k) + sys.getsizeof(v) for k, v in value.items()
        )
    return size


@dataclass
class Store:
    """The actual in-memory database."""

    _data: Dict[str, Entry] = field(default_factory=dict)
    lock: threading.RLock = field(default_factory=threading.RLock)
    # Total expired keys since startup, shown by INFO.
    _expired_count: int = 0

    # ------------------------------------------------------------------ #
    # Internal helpers
    # ------------------------------------------------------------------ #
    def _live_entry(self, key: str) -> Optional[Entry]:
        """Get a key, deleting it first if its TTL has already passed."""
        entry = self._data.get(key)
        if entry is None:
            return None
        if entry.is_expired():
            del self._data[key]
            self._expired_count += 1
            return None
        return entry

    def _bump(self, key: str, entry: Entry) -> None:
        """Increment the version counter of an existing entry after a mutation."""
        entry.version += 1

    # ------------------------------------------------------------------ #
    # Generic key commands
    # ------------------------------------------------------------------ #
    def set(self, key: str, value: str, ttl: Optional[float] = None) -> None:
        """Set a string key, with an optional TTL in seconds."""
        with self.lock:
            expire_at = time.time() + ttl if ttl is not None else None
            existing = self._data.get(key)
            if existing is not None and not existing.is_expired():
                existing.value = value
                existing.expire_at = expire_at
                self._bump(key, existing)
            else:
                self._data[key] = Entry(value=value, version=1, expire_at=expire_at)

    def get(self, key: str) -> Optional[str]:
        """Return a string value, or None if the key is missing."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return None
            if not isinstance(entry.value, str):
                raise WrongTypeError(
                    "value is not a string (it is a "
                    f"{_TYPE_NAMES.get(type(entry.value), 'unknown')})"
                )
            return entry.value

    def delete(self, *keys: str) -> int:
        """Delete one or more keys, returning the number actually removed."""
        with self.lock:
            removed = 0
            for key in keys:
                # Honour lazy expiry so a stale key isn't double-counted.
                if self._live_entry(key) is not None:
                    del self._data[key]
                    removed += 1
            return removed

    def exists(self, *keys: str) -> int:
        """Return how many of the given keys currently exist (live)."""
        with self.lock:
            return sum(1 for key in keys if self._live_entry(key) is not None)

    def keys(self, pattern: str) -> List[str]:
        """Return live keys matching a glob pattern."""
        with self.lock:
            result: List[str] = []
            for key in list(self._data.keys()):
                if self._live_entry(key) is None:
                    continue
                if fnmatch.fnmatchcase(key, pattern):
                    result.append(key)
            return result

    def ttl(self, key: str) -> int:
        """Return Redis-style TTL: -2 missing, -1 no expiry, else seconds left."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return -2
            if entry.expire_at is None:
                return -1
            remaining = entry.expire_at - time.time()
            return max(1, int(round(remaining)))

    def expire(self, key: str, seconds: int) -> int:
        """Add or replace a TTL on an existing key."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return 0
            entry.expire_at = time.time() + seconds
            self._bump(key, entry)
            return 1

    def version(self, key: str) -> Optional[int]:
        """Return the current version counter of ``key`` (or ``None`` if absent)."""
        with self.lock:
            entry = self._live_entry(key)
            return None if entry is None else entry.version

    # ------------------------------------------------------------------ #
    # Numeric command
    # ------------------------------------------------------------------ #
    def incr(self, key: str) -> int:
        """Increment a string integer, creating it at 1 if it is missing."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                self._data[key] = Entry(value="1", version=1)
                return 1
            if not isinstance(entry.value, str):
                raise WrongTypeError("value is not a string")
            try:
                new_value = int(entry.value) + 1
            except ValueError:
                raise NotAnIntegerError("value is not an integer")
            entry.value = str(new_value)
            self._bump(key, entry)
            return new_value

    # ------------------------------------------------------------------ #
    # List commands
    # ------------------------------------------------------------------ #
    def lpush(self, key: str, *values: str) -> int:
        """Push values onto the front of a list and return its new length."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                entry = Entry(value=[], version=1)
                self._data[key] = entry
            elif not isinstance(entry.value, list):
                raise WrongTypeError("value is not a list")
            else:
                self._bump(key, entry)
            for value in values:
                entry.value.insert(0, value)
            return len(entry.value)

    def lpop(self, key: str) -> Optional[str]:
        """Pop from the front of a list, deleting the key when it becomes empty."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return None
            if not isinstance(entry.value, list):
                raise WrongTypeError("value is not a list")
            if not entry.value:
                del self._data[key]
                return None
            value = entry.value.pop(0)
            self._bump(key, entry)
            if not entry.value:
                del self._data[key]
            return value

    # ------------------------------------------------------------------ #
    # Set commands
    # ------------------------------------------------------------------ #
    def sadd(self, key: str, *members: str) -> int:
        """Add members to a set and return how many were new."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                entry = Entry(value=set(), version=1)
                self._data[key] = entry
            elif not isinstance(entry.value, set):
                raise WrongTypeError("value is not a set")
            else:
                self._bump(key, entry)
            added = 0
            for member in members:
                if member not in entry.value:
                    entry.value.add(member)
                    added += 1
            return added

    def smembers(self, key: str) -> List[str]:
        """Return all members of a set, sorted for stable output."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return []
            if not isinstance(entry.value, set):
                raise WrongTypeError("value is not a set")
            return sorted(entry.value)

    # ------------------------------------------------------------------ #
    # Hash commands
    # ------------------------------------------------------------------ #
    def hset(self, key: str, pairs: List[tuple]) -> int:
        """Set hash fields and return the number of newly created fields."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                entry = Entry(value={}, version=1)
                self._data[key] = entry
            elif not isinstance(entry.value, dict):
                raise WrongTypeError("value is not a hash")
            else:
                self._bump(key, entry)
            created = 0
            for field_name, field_value in pairs:
                if field_name not in entry.value:
                    created += 1
                entry.value[field_name] = field_value
            return created

    def hget(self, key: str, field_name: str) -> Optional[str]:
        """Return one hash field, or None if it is missing."""
        with self.lock:
            entry = self._live_entry(key)
            if entry is None:
                return None
            if not isinstance(entry.value, dict):
                raise WrongTypeError("value is not a hash")
            return entry.value.get(field_name)

    # ------------------------------------------------------------------ #
    # Administrative commands
    # ------------------------------------------------------------------ #
    def flush(self) -> None:
        """Remove every key from the store."""
        with self.lock:
            self._data.clear()

    def purge_expired(self) -> int:
        """Remove expired keys in one pass and return how many were removed."""
        with self.lock:
            now = time.time()
            expired = [k for k, e in self._data.items() if e.is_expired(now)]
            for key in expired:
                del self._data[key]
            self._expired_count += len(expired)
            return len(expired)

    def key_count(self) -> int:
        """Return the number of live keys (lazily purging anything expired)."""
        with self.lock:
            self.purge_expired()
            return len(self._data)

    def memory_usage(self) -> int:
        """Return an approximate total memory footprint of the dataset in bytes."""
        with self.lock:
            total = 0
            for key, entry in self._data.items():
                total += sys.getsizeof(key) + _estimate_size(entry.value)
            return total

    def stats(self) -> Dict[str, int]:
        """Return a small dict of dataset statistics for the ``INFO`` command."""
        with self.lock:
            return {
                "keys": self.key_count(),
                "memory_bytes": self.memory_usage(),
                "expired_keys": self._expired_count,
            }

    # ------------------------------------------------------------------ #
    # Snapshot import / export (used by the persistence layer)
    # ------------------------------------------------------------------ #
    def export_snapshot(self) -> Dict[str, Any]:
        """Turn the store into plain JSON-friendly data."""
        with self.lock:
            self.purge_expired()
            out: Dict[str, Any] = {}
            for key, entry in self._data.items():
                if isinstance(entry.value, set):
                    value: Any = sorted(entry.value)
                    type_name = "set"
                elif isinstance(entry.value, list):
                    value, type_name = list(entry.value), "list"
                elif isinstance(entry.value, dict):
                    value, type_name = dict(entry.value), "hash"
                else:
                    value, type_name = entry.value, "string"
                out[key] = {
                    "type": type_name,
                    "value": value,
                    "version": entry.version,
                    "expire_at": entry.expire_at,
                }
            return out

    def import_snapshot(self, data: Dict[str, Any]) -> None:
        """Load snapshot data, skipping keys that already expired."""
        with self.lock:
            self._data.clear()
            now = time.time()
            for key, record in data.items():
                expire_at = record.get("expire_at")
                if expire_at is not None and now >= expire_at:
                    continue
                type_name = record["type"]
                raw = record["value"]
                if type_name == "set":
                    value: Any = set(raw)
                elif type_name == "list":
                    value = list(raw)
                elif type_name == "hash":
                    value = dict(raw)
                else:
                    value = raw
                self._data[key] = Entry(
                    value=value,
                    version=record.get("version", 1),
                    expire_at=expire_at,
                )
