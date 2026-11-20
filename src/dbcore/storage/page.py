"""Slotted page and page header stubs for persistent storage (Milestone M1)."""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

from dbcore.errors import PageCorruptedError, StorageError
from dbcore.types import PageId, SlotId

MAGIC = b"DBP1"
HEADER_STRUCT = struct.Struct("<4sIIII")
SLOT_STRUCT = struct.Struct("<HH")

HEADER_SIZE = HEADER_STRUCT.size          # 20 bytes
SLOT_ENTRY_SIZE = SLOT_STRUCT.size      # 4 bytes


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
        self.slots = list()
        self.free_space_offset = page_size
        self._buffer = bytearray(page_size)


    @classmethod
    def read(cls, raw_bytes: bytes) -> SlottedPage:
        """Deserialize a slotted page from raw page bytes."""
        if len(raw_bytes) < HEADER_SIZE:
            raise PageCorruptedError(
                f"Page buffer too small ({len(raw_bytes)} bytes) to contain header"
            )

        magic, page_id, slot_count, free_space_offset, stored_checksum = (
            HEADER_STRUCT.unpack_from(raw_bytes, 0)
        )

        if magic != MAGIC:
            raise PageCorruptedError(
                f"Invalid page magic bytes: expected {MAGIC!r}, got {magic!r}"
            )

        # Verify CRC32 over the page with the checksum field (bytes 16..20) zeroed
        verify_buf = bytearray(raw_bytes)
        HEADER_STRUCT.pack_into(
            verify_buf, 0, magic, page_id, slot_count, free_space_offset, 0
        )
        computed_checksum = zlib.crc32(verify_buf) & 0xFFFFFFFF

        if computed_checksum != stored_checksum:
            raise PageCorruptedError(
                f"Page {page_id} checksum mismatch: expected {stored_checksum:#010x}, "
                f"computed {computed_checksum:#010x}"
            )

        header = PageHeader(
            page_id=PageId(page_id),
            slot_count=slot_count,
            free_space_offset=free_space_offset,
            checksum=stored_checksum,
        )

        page_size = len(raw_bytes)
        directory_end = HEADER_SIZE + header.slot_count * SLOT_ENTRY_SIZE
        if (directory_end > page_size or header.free_space_offset < directory_end
                or header.free_space_offset > page_size):
            raise PageCorruptedError(
                f"Page {page_id} header offsets out of bounds"
            )

        slots: list[tuple[int, int]] = []
        for i in range(header.slot_count):
            entry_offset = HEADER_SIZE + i * SLOT_ENTRY_SIZE
            offset, length = SLOT_STRUCT.unpack_from(raw_bytes, entry_offset)
            if length > 0 and (offset < header.free_space_offset or offset + length > page_size):
                raise PageCorruptedError(
                    f"Page {page_id} slot {i} points outside valid record area"
                )
            slots.append((offset, length))

        page = cls(page_id=header.page_id, page_size=page_size)
        page.slots = slots
        page.free_space_offset = header.free_space_offset
        page._buffer = bytearray(raw_bytes)
        return page

    def write(self) -> bytes:
        """Serialize this slotted page into fixed-size bytes."""
        out = bytearray(self._buffer)

        # 1. Pack header with checksum zeroed
        HEADER_STRUCT.pack_into(
            out,
            0,
            MAGIC,
            self.page_id,
            len(self.slots),
            self.free_space_offset,
            0,
        )

        # 2. Pack slot directory right after the header
        for i, (offset, length) in enumerate(self.slots):
            SLOT_STRUCT.pack_into(
                out,
                HEADER_SIZE + i * SLOT_ENTRY_SIZE,
                offset,
                length,
            )

        # 3. Compute CRC32 over the assembled page and pack the real checksum
        checksum = zlib.crc32(out) & 0xFFFFFFFF
        HEADER_STRUCT.pack_into(
            out,
            0,
            MAGIC,
            self.page_id,
            len(self.slots),
            self.free_space_offset,
            checksum,
        )

        return bytes(out)

    def insert_slot(self, record_bytes: bytes) -> SlotId:
        """Insert serialized record bytes and return its slot identifier."""
        if not self.has_space(record_bytes):
            raise StorageError("Page out of free space")
        new_offset = self.free_space_offset - len(record_bytes)
        self._buffer[new_offset: self.free_space_offset] = record_bytes
        self.slots.append( (new_offset, len(record_bytes)) )

        self.free_space_offset = new_offset
        return SlotId(len(self.slots) - 1)

    def get_slot(self, slot_id: SlotId) -> bytes:
        """Return the raw bytes stored at the given slot identifier."""
        if slot_id < 0 or slot_id >= len(self.slots):
            raise StorageError("Invalid slot identifier")
        offset, length = self.slots[slot_id]
        if length == 0:
            raise StorageError(f"Slot {slot_id} has been deleted")
        return bytes(self._buffer[offset: offset + length])

    @property
    def free_space(self) -> int:
        """Return the amount of free space available on the page."""
        return self.free_space_offset - (HEADER_SIZE + len(self.slots) * SLOT_ENTRY_SIZE)

    def has_space(self, record_bytes: bytes) -> bool:
        """Return True if the page has enough free space to store the given record."""
        return len(record_bytes) + SLOT_ENTRY_SIZE <= self.free_space

    def delete_slot(self, slot_id: SlotId) -> None:
        """Delete the slot at the given slot identifier."""
        if slot_id < 0 or slot_id >= len(self.slots):
            raise StorageError("Invalid slot identifier")
        offset, length = self.slots[slot_id]
        self._buffer[offset: offset + length] = b'\x00' * length
        self.slots[slot_id] = (0, 0)