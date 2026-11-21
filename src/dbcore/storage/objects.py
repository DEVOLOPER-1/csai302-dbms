"""Persistent storage for variable-length binary objects (Milestone M2)."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from pathlib import Path

from dbcore.errors import ObjectNotFoundError, StorageError
from dbcore.security import EncryptionHook
from dbcore.types import ObjectId, PageId


class ObjectStore:
    """Store blobs separately from fixed-size database pages.

    Every put() receives a fresh UUID4 ObjectId, including duplicate content.
    As a result, deleting one uploaded copy cannot delete another copy. The
    metadata stores a SHA-256 digest of the original plaintext for integrity
    checking. The optional hook uses PageId(0) for all object payloads because
    it is the page-oriented interface required by the M2 extension contract.
    The provided XOR demonstration hook is NOT suitable for protecting secrets.
    """

    def __init__(self, root_dir: Path, encryption_hook: EncryptionHook | None = None) -> None:
        self.root_dir = Path(root_dir)
        self.blob_dir = self.root_dir / "blobs"
        self.meta_dir = self.root_dir / "meta"
        self.blob_dir.mkdir(parents=True, exist_ok=True)
        self.meta_dir.mkdir(parents=True, exist_ok=True)
        self.encryption_hook = encryption_hook

    @staticmethod
    def _object_name(object_id: ObjectId) -> str:
        """Accept only UUID hex IDs, never arbitrary filesystem paths."""
        name = str(object_id)
        if len(name) != 32 or any(char not in "0123456789abcdef" for char in name):
            raise ObjectNotFoundError(f"Invalid or unknown object ID: {name!r}")
        return name

    def _paths(self, object_id: ObjectId) -> tuple[Path, Path]:
        name = self._object_name(object_id)
        return self.blob_dir / f"{name}.bin", self.meta_dir / f"{name}.json"

    @staticmethod
    def _write_atomic(path: Path, data: bytes) -> None:
        """Write complete bytes to a temporary file, then atomically replace."""
        temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            with temp.open("wb") as file:
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)

    def put(
        self,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> ObjectId:
        """Persist arbitrary-length bytes and return a unique identifier."""
        object_id = ObjectId(uuid.uuid4().hex)
        blob_path, meta_path = self._paths(object_id)
        plaintext_digest = hashlib.sha256(data).hexdigest()
        stored_data = (
            self.encryption_hook.encrypt_page(PageId(0), data)
            if self.encryption_hook is not None
            else data
        )
        if len(stored_data) != len(data):
            raise StorageError("Encryption hook changed object byte length")

        metadata = {
            "object_id": str(object_id),
            "content_type": content_type,
            "byte_length": len(data),
            "sha256": plaintext_digest,
        }
        metadata_bytes = (json.dumps(metadata, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        self._write_atomic(blob_path, stored_data)
        try:
            self._write_atomic(meta_path, metadata_bytes)
        except OSError:
            blob_path.unlink(missing_ok=True)
            raise
        return object_id

    def head(self, object_id: ObjectId) -> dict[str, object]:
        """Read the stored content type, original byte length and SHA-256 digest."""
        blob_path, meta_path = self._paths(object_id)
        if not blob_path.is_file() or not meta_path.is_file():
            raise ObjectNotFoundError(f"Object {object_id} does not exist")
        try:
            loaded: object = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise StorageError(f"Invalid metadata for object {object_id}") from exc
        if not isinstance(loaded, dict):
            raise StorageError(f"Invalid metadata for object {object_id}")
        metadata: dict[str, object] = loaded
        if (
            metadata.get("object_id") != str(object_id)
            or not isinstance(metadata.get("content_type"), str)
            or type(metadata.get("byte_length")) is not int
            or not isinstance(metadata.get("sha256"), str)
        ):
            raise StorageError(f"Invalid metadata fields for object {object_id}")
        return metadata

    def get(self, object_id: ObjectId) -> bytes:
        """Read, optionally unmask, and integrity-check the original payload."""
        metadata = self.head(object_id)
        blob_path, _ = self._paths(object_id)
        raw = blob_path.read_bytes()
        data = (
            self.encryption_hook.decrypt_page(PageId(0), raw)
            if self.encryption_hook is not None
            else raw
        )
        if (
            len(data) != metadata["byte_length"]
            or hashlib.sha256(data).hexdigest() != metadata["sha256"]
        ):
            raise StorageError(f"Object {object_id} is corrupted or was decrypted incorrectly")
        return data

    def delete(self, object_id: ObjectId) -> bool:
        """Delete the blob and metadata; return False if neither existed."""
        blob_path, meta_path = self._paths(object_id)
        existed = blob_path.exists() or meta_path.exists()
        blob_path.unlink(missing_ok=True)
        meta_path.unlink(missing_ok=True)
        return existed
