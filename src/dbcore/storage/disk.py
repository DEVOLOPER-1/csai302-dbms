"""Disk page manager stub for reading and writing persistent page files (Milestone M1)."""

from __future__ import annotations

import os
from pathlib import Path

from dbcore.errors import StorageError
from dbcore.types import PageId


class DiskManager:
    """Manages page-level file I/O on disk (Milestone M1, not built yet)."""

    def __init__(self, file_path: Path, page_size: int = 4096) -> None:
        self.file_path = file_path
        self.page_size = page_size
        mode = "r+b" if os.path.exists(file_path) else "w+b"
        self.file = open(file_path, mode)  # noqa: SIM115 -- DiskManager owns its lifetime.

        self.num_pages = self.file_path.stat().st_size // self.page_size
        if mode == "r+b" and self.file_path.stat().st_size % self.page_size != 0:
            raise StorageError(
                "when opening an existing file, the file size is not a multiple of page_size"
            )
        self.pages_read: int = 0
        self.pages_written: int = 0

    def read_page(self, page_id: PageId) -> bytes:
        """Read a single fixed-size page from disk."""
        if page_id >= self.num_pages or page_id < 0:
            raise StorageError(f"page_id {page_id} is out of range")

        self.file.seek(page_id * self.page_size)
        page_data = self.file.read(self.page_size)

        self.pages_read += 1
        return page_data

    def write_page(self, page_id: PageId, data: bytes) -> None:
        """Write a single fixed-size page to disk."""
        if len(data) != self.page_size:
            raise StorageError("data size does not match page size")
        if page_id >= self.num_pages or page_id < 0:
            raise StorageError(f"page_id {page_id} is out of range")

        self.file.seek(page_id * self.page_size)
        self.file.write(data)
        self.file.flush()

        self.pages_written += 1

    def allocate_page(self) -> PageId:
        """Allocate a new page identifier and extend backing storage."""
        page_id = PageId(self.num_pages)

        offset = page_id * self.page_size
        self.file.seek(offset)
        self.file.write(b"\x00" * self.page_size)
        self.file.flush()

        self.num_pages += 1
        return page_id

    def sync(self) -> None:
        """Flush buffered OS writes to durable storage."""
        self.file.flush()
        os.fsync(self.file.fileno())

    def close(self) -> None:
        """Cleanly closes opened files"""
        self.file.close()

    def __enter__(self):
        """Context manager entry point."""
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        """Context manager exit point."""
        self.close()
