"""Slotted page and page header stubs for persistent storage (Milestone M1)."""

from __future__ import annotations

from dataclasses import dataclass

from dbcore.types import PageId, SlotId


@dataclass(frozen=True)
class PageHeader:
    """Metadata header stored at the start of a fixed-size page."""

    page_id: PageId
    slot_count: int = 0
    free_space_offset: int = 0
    checksum: int = 0


class SlottedPage:
    """Fixed-size slotted page interface stub (Milestone M1, not built yet)."""

    def __init__(self, page_id: PageId, page_size: int = 4096) -> None:
        self.page_id = page_id
        self.page_size = page_size

    @classmethod
    def read(cls, raw_bytes: bytes) -> SlottedPage:
        """Deserialize a slotted page from raw page bytes."""
        raise NotImplementedError("M1 page implementation not built yet")

    def write(self) -> bytes:
        """Serialize this slotted page into fixed-size bytes."""
        raise NotImplementedError("M1 page implementation not built yet")

    def insert_slot(self, record_bytes: bytes) -> SlotId:
        """Insert serialized record bytes and return its slot identifier."""
        raise NotImplementedError("M1 page implementation not built yet")

    def get_slot(self, slot_id: SlotId) -> bytes:
        """Return the raw bytes stored at the given slot identifier."""
        raise NotImplementedError("M1 page implementation not built yet")
