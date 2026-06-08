"""Write-ahead log, snapshots, and startup recovery for AbhiDB."""

from __future__ import annotations

import json
import os
import threading
from typing import List, Optional

from storage import Store

__author__ = "Abhijay Panwar"


class Persistence:
    """Small wrapper around the files that make the database survive restarts."""

    def __init__(
        self,
        store: Store,
        wal_path: str = "abhidb.wal",
        snapshot_path: str = "abhidb.snapshot.json",
        fsync: bool = False,
    ) -> None:
        self.store = store
        self.wal_path = wal_path
        self.snapshot_path = snapshot_path
        self.fsync = fsync
        # Keep appends and snapshot-time truncation from stepping on each other.
        self._wal_lock = threading.Lock()
        self._wal_file: Optional["os.PathLike"] = None
        self._wal_handle = None  # type: ignore[var-annotated]

    # ------------------------------------------------------------------ #
    # WAL
    # ------------------------------------------------------------------ #
    def open_wal(self) -> None:
        """Open (creating if needed) the WAL file for appending."""
        self._wal_handle = open(self.wal_path, "a", encoding="utf-8")

    def append_wal(self, tokens: List[str]) -> None:
        """Write one command record to the WAL."""
        if self._wal_handle is None:
            self.open_wal()
        record = json.dumps(tokens, ensure_ascii=False)
        with self._wal_lock:
            self._wal_handle.write(record + "\n")
            self._wal_handle.flush()
            if self.fsync:
                os.fsync(self._wal_handle.fileno())

    def _read_wal(self) -> List[List[str]]:
        """Read WAL records, skipping any half-written final line."""
        if not os.path.exists(self.wal_path):
            return []
        records: List[List[str]] = []
        with open(self.wal_path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    # Most likely a crash happened in the middle of this write.
                    continue
        return records

    def _truncate_wal(self) -> None:
        """Empty the WAL file, typically right after a successful snapshot."""
        with self._wal_lock:
            if self._wal_handle is not None:
                self._wal_handle.close()
            # Truncate by reopening in write mode, then resume appending.
            open(self.wal_path, "w", encoding="utf-8").close()
            self._wal_handle = open(self.wal_path, "a", encoding="utf-8")

    # ------------------------------------------------------------------ #
    # Snapshots
    # ------------------------------------------------------------------ #
    def save_snapshot(self) -> int:
        """Save the current store and clear the WAL covered by that snapshot."""
        with self.store.lock:
            data = self.store.export_snapshot()
            payload = {"version": 1, "data": data}
            tmp_path = self.snapshot_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.snapshot_path)
            self._truncate_wal()
            return len(data)

    def _load_snapshot(self) -> bool:
        """Load the last snapshot if one exists."""
        if not os.path.exists(self.snapshot_path):
            return False
        with open(self.snapshot_path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
        self.store.import_snapshot(payload.get("data", {}))
        return True

    # ------------------------------------------------------------------ #
    # Recovery
    # ------------------------------------------------------------------ #
    def recover(self) -> List[List[str]]:
        """Load the snapshot and hand the server the WAL commands to replay."""
        self._load_snapshot()
        return self._read_wal()

    def close(self) -> None:
        """Flush and close the WAL handle (called on graceful shutdown)."""
        with self._wal_lock:
            if self._wal_handle is not None:
                self._wal_handle.flush()
                self._wal_handle.close()
                self._wal_handle = None
