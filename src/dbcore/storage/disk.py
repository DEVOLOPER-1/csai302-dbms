"""Fixed-size persistent disk pages with an optional M2 encryption hook."""

from __future__ import annotations

import os
from pathlib import Path

from dbcore.errors import StorageError
from dbcore.security import EncryptionHook
from dbcore.types import PageId


class DiskManager:
    """Manage fixed-size disk pages, transforming bytes at the I/O boundary."""

    def __init__(
        self,
        file_path: Path,
        page_size: int = 4096,
        encryption_hook: EncryptionHook | None = None,
    ) -> None:
        self.file_path = file_path
        self.page_size = page_size
        self.encryption_hook = encryption_hook
        mode = "r+b" if os.path.exists(file_path) else "w+b"
        self.file = open(file_path, mode)  # noqa: SIM115 -- DiskManager owns its lifetime.

        self.num_pages = self.file_path.stat().st_size // self.page_size
        if mode == "r+b" and self.file_path.stat().st_size % self.page_size != 0:
            raise StorageError(
                "when opening an existing file, the file size is not a multiple of page_size"
            )
        self.pages_read: int = 0
        self.pages_written: int = 0

    def _encrypt(self, page_id: PageId, data: bytes) -> bytes:
        if self.encryption_hook is None:
            return data
        encrypted = self.encryption_hook.encrypt_page(page_id, data)
        if len(encrypted) != self.page_size:
            raise StorageError("Encryption hook must preserve page size")
        return encrypted

    def _decrypt(self, page_id: PageId, data: bytes) -> bytes:
        if self.encryption_hook is None:
            return data
        decrypted = self.encryption_hook.decrypt_page(page_id, data)
        if len(decrypted) != self.page_size:
            raise StorageError("Decryption hook must preserve page size")
        return decrypted

    def read_page(self, page_id: PageId) -> bytes:
        """Read and optionally decrypt one fixed-size page."""
        if page_id >= self.num_pages or page_id < 0:
            raise StorageError(f"page_id {page_id} is out of range")

        self.file.seek(page_id * self.page_size)
        page_data = self.file.read(self.page_size)
        if len(page_data) != self.page_size:
            raise StorageError(f"Could not read full page {page_id}")
        plaintext = self._decrypt(page_id, page_data)
        self.pages_read += 1
        return plaintext

    def write_page(self, page_id: PageId, data: bytes) -> None:
        """Validate, optionally encrypt, then write one fixed-size page."""
        if len(data) != self.page_size:
            raise StorageError("data size does not match page size")
        if page_id >= self.num_pages or page_id < 0:
            raise StorageError(f"page_id {page_id} is out of range")

        stored_data = self._encrypt(page_id, data)
        self.file.seek(page_id * self.page_size)
        self.file.write(stored_data)
        self.file.flush()
        self.pages_written += 1

    def allocate_page(self) -> PageId:
        """Allocate a page; encrypt its initial zero bytes when a hook is set."""
        page_id = PageId(self.num_pages)
        initial_data = self._encrypt(page_id, bytes(self.page_size))
        self.file.seek(page_id * self.page_size)
        self.file.write(initial_data)
        self.file.flush()
        self.num_pages += 1
        return page_id

    def sync(self) -> None:
        """Flush buffered OS writes to durable storage."""
        self.file.flush()
        os.fsync(self.file.fileno())

    def close(self) -> None:
        """Cleanly close the backing page file."""
        self.file.close()

    def __enter__(self) -> DiskManager:
        """Return this manager for a with statement."""
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        """Close the backing file on leaving a with statement."""
        self.close()
