"""Disk page manager stub for reading and writing persistent page files (Milestone M1)."""

from __future__ import annotations

from pathlib import Path

from dbcore.types import PageId


class DiskManager:
    """Manages page-level file I/O on disk (Milestone M1, not built yet)."""

    def __init__(self, file_path: Path, page_size: int = 4096) -> None:
        self.file_path = file_path
        self.page_size = page_size

    def read_page(self, page_id: PageId) -> bytes:
        """Read a single fixed-size page from disk."""
        raise NotImplementedError("M1 disk manager not built yet")

    def write_page(self, page_id: PageId, data: bytes) -> None:
        """Write a single fixed-size page to disk."""
        raise NotImplementedError("M1 disk manager not built yet")

    def allocate_page(self) -> PageId:
        """Allocate a new page identifier and extend backing storage."""
        raise NotImplementedError("M1 disk manager not built yet")

    def sync(self) -> None:
        """Flush buffered OS writes to durable storage."""
        raise NotImplementedError("M1 disk manager not built yet")
