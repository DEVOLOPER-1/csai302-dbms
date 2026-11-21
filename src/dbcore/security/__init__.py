"""Optional byte-transformation hooks for persistent storage (Milestone M2)."""

from __future__ import annotations

import hashlib
from typing import Protocol, runtime_checkable

from dbcore.types import PageId


@runtime_checkable
class EncryptionHook(Protocol):
    """Transform page bytes at the storage boundary without changing their length."""

    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        """Transform bytes immediately before they are written to disk."""
        ...

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        """Reverse a transformation immediately after reading from disk."""
        ...


class NoOpEncryptionHook:
    """Identity hook that preserves normal unencrypted storage behavior."""

    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        """Return the original bytes unchanged."""
        return plaintext

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        """Return the original bytes unchanged."""
        return ciphertext


class XorMaskEncryptionHook:
    """Length-preserving reversible XOR mask for demonstrations only.

    This is NOT secure encryption. In particular, reusing the same page_id and
    secret_key repeats the mask. Production systems must use an authenticated,
    reviewed encryption scheme and manage keys/nonces separately.
    """

    def __init__(self, secret_key: bytes) -> None:
        if not isinstance(secret_key, bytes) or not secret_key:
            raise ValueError("secret_key must be non-empty bytes")
        self._secret_key = secret_key

    def _transform(self, page_id: PageId, data: bytes) -> bytes:
        seed = hashlib.sha256(self._secret_key + int(page_id).to_bytes(8, "little")).digest()
        masked = bytearray(len(data))
        for offset in range(0, len(data), 32):
            block_index = offset // 32
            mask = hashlib.sha256(seed + block_index.to_bytes(8, "little")).digest()
            chunk = data[offset : offset + 32]
            masked[offset : offset + len(chunk)] = bytes(
                value ^ mask[index] for index, value in enumerate(chunk)
            )
        return bytes(masked)

    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        """Mask page bytes using a deterministic page-specific byte stream."""
        return self._transform(page_id, plaintext)

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        """Unmask bytes (XOR is its own inverse)."""
        return self._transform(page_id, ciphertext)


__all__ = ["EncryptionHook", "NoOpEncryptionHook", "XorMaskEncryptionHook"]
