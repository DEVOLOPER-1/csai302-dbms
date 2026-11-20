"""Least-Recently-Used (LRU) buffer replacement policy (Milestone M1)."""

from __future__ import annotations

from collections import OrderedDict

from dbcore.types import PageId


class LRUPolicy:
    """Evict the least recently used page that is not pinned."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._unpinned: OrderedDict[PageId, None] = OrderedDict()
        self._pinned: set[PageId] = set()

    def record_access(self, page_id: PageId) -> None:
        """Move an unpinned page to the most-recently-used position."""
        if page_id not in self._pinned:
            self._unpinned[page_id] = None
            self._unpinned.move_to_end(page_id)

    def pin(self, page_id: PageId) -> None:
        """Exclude a pinned page from the eviction candidates."""
        self._pinned.add(page_id)
        self._unpinned.pop(page_id, None)

    def unpin(self, page_id: PageId) -> None:
        """Make the page evictable at the most-recently-used position."""
        self._pinned.discard(page_id)
        self._unpinned[page_id] = None
        self._unpinned.move_to_end(page_id)

    def evict(self) -> PageId | None:
        """Remove and return the oldest evictable page, if any."""
        if not self._unpinned:
            return None
        return self._unpinned.popitem(last=False)[0]

    def remove(self, page_id: PageId) -> None:
        """Forget a page, whether it is pinned or unpinned."""
        self._pinned.discard(page_id)
        self._unpinned.pop(page_id, None)

    def size(self) -> int:
        """Count pages currently eligible for eviction."""
        return len(self._unpinned)
