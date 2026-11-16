"""Least-Recently-Used (LRU) buffer replacement policy stub (Milestone M1)."""

from __future__ import annotations

from dbcore.types import PageId


class LRUPolicy:
    """LRU replacement policy matching ReplacementPolicy (Milestone M1, not built yet)."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity

    def record_access(self, page_id: PageId) -> None:
        """Record an access to move the page to most-recently-used position."""
        raise NotImplementedError("M1 LRU policy not built yet")

    def pin(self, page_id: PageId) -> None:
        """Pin a page to prevent eviction."""
        raise NotImplementedError("M1 LRU policy not built yet")

    def unpin(self, page_id: PageId) -> None:
        """Unpin a page so it becomes eligible for eviction."""
        raise NotImplementedError("M1 LRU policy not built yet")

    def evict(self) -> PageId | None:
        """Evict the least-recently-used unpinned page."""
        raise NotImplementedError("M1 LRU policy not built yet")

    def remove(self, page_id: PageId) -> None:
        """Remove a page from policy tracking."""
        raise NotImplementedError("M1 LRU policy not built yet")

    def size(self) -> int:
        """Return the count of tracked unpinned pages."""
        raise NotImplementedError("M1 LRU policy not built yet")
