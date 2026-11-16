"""Security package providing page-level encryption extension hooks (Milestone M2)."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from dbcore.types import PageId


@runtime_checkable
class EncryptionHook(Protocol):
    """Hook interface invoked when pages leave or enter disk storage (Milestone M2)."""

    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        """Transform plaintext page bytes before writing to disk."""
        ...

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        """Transform ciphertext page bytes after reading from disk."""
        ...


class NoOpEncryptionHook:
    """Default identity encryption hook placeholder (Milestone M2, not built yet)."""

    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        """Pass-through placeholder for page encryption."""
        raise NotImplementedError("M2 encryption hook not built yet")

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        """Pass-through placeholder for page decryption."""
        raise NotImplementedError("M2 encryption hook not built yet")


__all__ = ["EncryptionHook", "NoOpEncryptionHook"]
