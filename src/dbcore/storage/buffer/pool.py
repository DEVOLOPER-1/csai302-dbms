"""Fixed-size buffer pool that caches pages and writes back dirty frames."""

from __future__ import annotations

from dataclasses import dataclass

from dbcore.errors import BufferPoolFullError
from dbcore.storage.buffer.policies.base import ReplacementPolicy
from dbcore.storage.disk import DiskManager
from dbcore.types import PageId


@dataclass
class _Frame:
    """Cached page data and the metadata needed for safe eviction."""

    data: bytearray
    pin_count: int = 0
    is_dirty: bool = False


class BufferPool:
    """Cache at most ``capacity`` pages, using a pluggable eviction policy."""

    def __init__(
        self,
        disk_manager: DiskManager,
        policy: ReplacementPolicy,
        capacity: int = 256,
    ) -> None:
        if capacity <= 0:
            raise ValueError("buffer pool capacity must be positive")
        self.disk_manager = disk_manager
        self.policy = policy
        self.capacity = capacity
        self.frames: dict[PageId, _Frame] = {}
        self.cache_hits = 0
        self.cache_misses = 0
        self.evictions = 0

    @property
    def hit_ratio(self) -> float:
        """Fraction of page fetches served from RAM (zero before any fetches)."""
        total = self.cache_hits + self.cache_misses
        return self.cache_hits / total if total else 0.0

    def _make_room(self) -> None:
        """Evict one unpinned page if the buffer has reached capacity."""
        if len(self.frames) < self.capacity:
            return
        victim = self.policy.evict()
        if victim is None:
            raise BufferPoolFullError("all buffer frames are pinned")
        frame = self.frames[victim]
        if frame.is_dirty:
            try:
                self.disk_manager.write_page(victim, bytes(frame.data))
            except Exception:
                # Keep the page in memory and eligible for a later retry.
                self.policy.unpin(victim)
                raise
        del self.frames[victim]
        self.evictions += 1

    def fetch_page(self, page_id: PageId) -> bytearray:
        """Return a pinned mutable page, reading it from disk on cache miss."""
        if page_id in self.frames:
            self.cache_hits += 1
            frame = self.frames[page_id]
            frame.pin_count += 1
            self.policy.pin(page_id)
            self.policy.record_access(page_id)
            return frame.data

        self.cache_misses += 1
        self._make_room()
        raw = self.disk_manager.read_page(page_id)
        frame = _Frame(data=bytearray(raw), pin_count=1)
        self.frames[page_id] = frame
        self.policy.pin(page_id)
        self.policy.record_access(page_id)
        return frame.data

    def new_page(self) -> tuple[PageId, bytearray]:
        """Allocate and pin a new zero-filled dirty page in the buffer."""
        self._make_room()
        page_id = self.disk_manager.allocate_page()
        frame = _Frame(data=bytearray(self.disk_manager.page_size), pin_count=1, is_dirty=True)
        self.frames[page_id] = frame
        self.policy.pin(page_id)
        self.policy.record_access(page_id)
        return page_id, frame.data

    def unpin_page(self, page_id: PageId, *, is_dirty: bool = False) -> None:
        """Release one pin; once unpinned, the page can be evicted."""
        frame = self.frames[page_id]
        if frame.pin_count == 0:
            raise ValueError(f"page {page_id} is already unpinned")
        frame.pin_count -= 1
        if is_dirty:
            frame.is_dirty = True
        if frame.pin_count == 0:
            self.policy.unpin(page_id)

    def flush_page(self, page_id: PageId) -> None:
        """Write a dirty cached page to disk without removing it."""
        frame = self.frames[page_id]
        if frame.is_dirty:
            self.disk_manager.write_page(page_id, bytes(frame.data))
            frame.is_dirty = False

    def flush_all(self) -> None:
        """Write all dirty pages and synchronize the disk manager."""
        for page_id in self.frames:
            self.flush_page(page_id)
        self.disk_manager.sync()
