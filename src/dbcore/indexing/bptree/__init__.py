"""B+ Tree index package backed by the M1 storage engine (Milestone M2)."""

from __future__ import annotations

from collections.abc import Iterator

from dbcore.storage.buffer.pool import BufferPool
from dbcore.types import RecordId, Value


class BPlusTreeIndex:
    """Page-backed B+ Tree index matching Index (Milestone M2, not built yet)."""

    def __init__(self, buffer_pool: BufferPool, *, order: int = 64) -> None:
        self.buffer_pool = buffer_pool
        self.order = order

    def insert(self, key: Value, record_id: RecordId) -> None:
        """Insert a key and RecordId into the B+ Tree."""
        raise NotImplementedError("M2 B+ Tree index not built yet")

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        """Remove a key or specific entry from the B+ Tree."""
        raise NotImplementedError("M2 B+ Tree index not built yet")

    def search(self, key: Value) -> list[RecordId]:
        """Perform an equality lookup in the B+ Tree."""
        raise NotImplementedError("M2 B+ Tree index not built yet")

    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        """Scan leaf nodes in sorted key order across the specified range."""
        raise NotImplementedError("M2 B+ Tree index not built yet")


__all__ = ["BPlusTreeIndex"]
