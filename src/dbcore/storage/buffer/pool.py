"""Buffer pool stub coordinating cached page frames and disk I/O (Milestone M1)."""

from __future__ import annotations

from dbcore.storage.buffer.policies.base import ReplacementPolicy
from dbcore.storage.disk import DiskManager
from dbcore.types import PageId


class BufferPool:
    """Fixed-capacity buffer pool managing page frames (Milestone M1, not built yet)."""

    def __init__(
        self,
        disk_manager: DiskManager,
        policy: ReplacementPolicy,
        capacity: int = 256,
    ) -> None:
        self.disk_manager = disk_manager
        self.policy = policy
        self.capacity = capacity

    def fetch_page(self, page_id: PageId) -> bytearray:
        """Fetch a page into the buffer pool, pinning it for caller use."""
        raise NotImplementedError("M1 buffer pool not built yet")

    def unpin_page(self, page_id: PageId, *, is_dirty: bool = False) -> None:
        """Unpin a page and record whether it was modified."""
        raise NotImplementedError("M1 buffer pool not built yet")

    def flush_page(self, page_id: PageId) -> None:
        """Write a dirty page back to disk."""
        raise NotImplementedError("M1 buffer pool not built yet")

    def flush_all(self) -> None:
        """Flush all dirty pages in the buffer pool to disk."""
        raise NotImplementedError("M1 buffer pool not built yet")
