"""Extension point protocol for index structures (Milestone M2)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Protocol, runtime_checkable

from dbcore.types import RecordId, Value


@runtime_checkable
class Index(Protocol):
    """Protocol for swappable secondary and primary index structures (Milestone M2)."""

    def insert(self, key: Value, record_id: RecordId) -> None:
        """Insert a key-to-RecordId mapping into the index."""
        ...

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        """Delete a key or specific key/RecordId pair from the index."""
        ...

    def search(self, key: Value) -> list[RecordId]:
        """Return all RecordIds matching the exact equality key."""
        ...

    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        """Yield (key, RecordId) pairs within the requested key bounds."""
        ...
