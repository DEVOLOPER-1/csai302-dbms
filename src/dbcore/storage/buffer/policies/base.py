"""Extension point protocol for buffer pool replacement policies (Milestone M1)."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from dbcore.types import PageId


@runtime_checkable
class ReplacementPolicy(Protocol):
    """Protocol for swappable page replacement policies in the buffer pool (Milestone M1)."""

    def record_access(self, page_id: PageId) -> None:
        """Record a buffer frame hit or insertion for the given page."""
        ...

    def pin(self, page_id: PageId) -> None:
        """Mark the page as pinned so it cannot be evicted."""
        ...

    def unpin(self, page_id: PageId) -> None:
        """Decrement or clear the pin count, making the page eligible for eviction."""
        ...

    def evict(self) -> PageId | None:
        """Select and remove a victim page identifier, or return None if none is evictable."""
        ...

    def remove(self, page_id: PageId) -> None:
        """Remove tracking state for a page evicted or dropped explicitly."""
        ...

    def size(self) -> int:
        """Return the number of currently tracked unpinned evictable pages."""
        ...
