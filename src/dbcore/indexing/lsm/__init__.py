"""Log-Structured Merge (LSM) Tree index package for write-heavy workloads (Milestone M2)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

from dbcore.types import RecordId, Value


class LSMTreeIndex:
    """Write-oriented LSM Tree index matching Index (Milestone M2, not built yet)."""

    def __init__(self, data_dir: Path, *, memtable_limit: int = 1024) -> None:
        self.data_dir = data_dir
        self.memtable_limit = memtable_limit

    def insert(self, key: Value, record_id: RecordId) -> None:
        """Append a key-RecordId entry to the active memtable."""
        raise NotImplementedError("M2 LSM Tree index not built yet")

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        """Write a tombstone entry for the given key."""
        raise NotImplementedError("M2 LSM Tree index not built yet")

    def search(self, key: Value) -> list[RecordId]:
        """Lookup a key across the memtable and immutable SSTable levels."""
        raise NotImplementedError("M2 LSM Tree index not built yet")

    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        """Merge-scan entries across memtable and SSTables for a key range."""
        raise NotImplementedError("M2 LSM Tree index not built yet")


__all__ = ["LSMTreeIndex"]
