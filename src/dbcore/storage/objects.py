"""Object/blob storage stub for large documents and attachments (Milestone M2)."""

from __future__ import annotations

from pathlib import Path

from dbcore.types import ObjectId


class ObjectStore:
    """Stores binary blobs outside fixed-size pages (Milestone M2, not built yet)."""

    def __init__(self, root_dir: Path) -> None:
        self.root_dir = root_dir

    def put(
        self,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> ObjectId:
        """Persist a binary blob and return its assigned ObjectId."""
        raise NotImplementedError("M2 object store not built yet")

    def get(self, object_id: ObjectId) -> bytes:
        """Retrieve the binary payload for a stored object."""
        raise NotImplementedError("M2 object store not built yet")

    def delete(self, object_id: ObjectId) -> bool:
        """Delete a stored object and return whether it existed."""
        raise NotImplementedError("M2 object store not built yet")
