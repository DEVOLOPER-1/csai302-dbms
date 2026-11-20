"""In-memory sorted MemTable and write-ahead log for LSM durability."""

from __future__ import annotations

import functools
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO

from dbcore.indexing.lsm.codec import (
    Entry,
    compare_keys,
    decode_entry,
    encode_entry,
    key_in_bounds,
)
from dbcore.types import RecordId, Value


class MemTable:
    """Active mutable buffer holding recent puts and tombstones before SSTable flush."""

    def __init__(self) -> None:
        self._by_key: dict[Value, dict[RecordId | None, Entry]] = {}
        self._op_count = 0

    @property
    def size(self) -> int:
        """Number of operations buffered since the last flush."""
        return self._op_count

    def is_empty(self) -> bool:
        """Return True when no buffered entries are present."""
        return self._op_count == 0

    def put(self, entry: Entry) -> None:
        """Insert or update a buffered entry and count the write toward flush limit."""
        bucket = self._by_key.setdefault(entry.key, {})
        bucket[entry.record_id] = entry
        self._op_count += 1

    def get_entries(self, key: Value) -> list[Entry]:
        """Return all buffered entries currently held for an exact key."""
        bucket = self._by_key.get(key)
        if not bucket:
            return []
        return sorted(bucket.values())

    def iter_range(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[Entry]:
        """Yield buffered entries matching the bounds in (key, seq) order."""
        if not self._by_key:
            return
        for key in sorted(self._by_key, key=functools.cmp_to_key(compare_keys)):
            if not key_in_bounds(
                key,
                low,
                high,
                include_low=include_low,
                include_high=include_high,
            ):
                continue
            entries = sorted(self._by_key[key].values())
            yield from entries

    def sorted_entries(self) -> list[Entry]:
        """Return all buffered entries sorted by (key, seq) for flushing to an SSTable."""
        result: list[Entry] = []
        for key in sorted(self._by_key, key=functools.cmp_to_key(compare_keys)):
            result.extend(sorted(self._by_key[key].values()))
        return result

    def clear(self) -> None:
        """Discard all buffered entries after they are persisted to an SSTable."""
        self._by_key.clear()
        self._op_count = 0


class WriteAheadLog:
    """Append-only log preserving unflushed MemTable entries across restarts."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._handle: TextIO | None = None

    def append(self, entry: Entry) -> None:
        """Append a single entry and flush it to the OS file buffer."""
        handle = self._open_append()
        handle.write(encode_entry(entry) + "\n")
        handle.flush()

    def replay(self) -> list[Entry]:
        """Read all persisted entries from disk on startup."""
        if not self.path.exists():
            return []
        entries: list[Entry] = []
        with self.path.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                entries.append(decode_entry(line))
        return entries

    def truncate(self) -> None:
        """Reset the WAL file after its entries have been flushed to an SSTable."""
        self.close()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("", encoding="utf-8")

    def size_bytes(self) -> int:
        """Return current WAL size in bytes."""
        return self.path.stat().st_size if self.path.exists() else 0

    def close(self) -> None:
        """Close the open WAL file handle if active."""
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def _open_append(self) -> TextIO:
        if self._handle is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._handle = self.path.open("a", encoding="utf-8")
        return self._handle
