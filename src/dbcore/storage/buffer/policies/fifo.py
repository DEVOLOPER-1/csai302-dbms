"""First-In-First-Out (FIFO) buffer replacement policy (Milestone M1)."""

from __future__ import annotations

from collections import OrderedDict

from dbcore.types import PageId


class FIFOPolicy:
    """Evict the earliest admitted unpinned page, regardless of later accesses."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._queue: OrderedDict[PageId, None] = OrderedDict()
        self._pinned: set[PageId] = set()
        self._admitted_at: dict[PageId, int] = {}
        self._next_sequence = 0

    def _admit(self, page_id: PageId) -> None:
        """Remember a page's first admission, including when first seen pinned."""
        if page_id not in self._admitted_at:
            self._admitted_at[page_id] = self._next_sequence
            self._next_sequence += 1

    def record_access(self, page_id: PageId) -> None:
        """Admit an unseen page; hits never change its FIFO position."""
        if page_id not in self._admitted_at:
            self._admit(page_id)
            if page_id not in self._pinned:
                self._queue[page_id] = None

    def pin(self, page_id: PageId) -> None:
        """Protect a page without changing its original admission order."""
        self._admit(page_id)
        self._pinned.add(page_id)
        self._queue.pop(page_id, None)

    def unpin(self, page_id: PageId) -> None:
        """Restore eviction eligibility while keeping the original admission time."""
        self._admit(page_id)
        self._pinned.discard(page_id)
        self._queue[page_id] = None

    def evict(self) -> PageId | None:
        """Evict the unpinned page with the earliest admission sequence."""
        if not self._queue:
            return None
        victim = min(self._queue, key=self._admitted_at.__getitem__)
        self.remove(victim)
        return victim

    def remove(self, page_id: PageId) -> None:
        """Forget the page and its original admission sequence."""
        self._queue.pop(page_id, None)
        self._pinned.discard(page_id)
        self._admitted_at.pop(page_id, None)

    def size(self) -> int:
        """Count unpinned pages eligible for eviction."""
        return len(self._queue)
