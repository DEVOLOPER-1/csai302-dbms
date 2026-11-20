"""Unit tests for DiskManager and SlottedPage (Milestone M1)."""

from __future__ import annotations

from pathlib import Path

import pytest

from dbcore.errors import PageCorruptedError, StorageError
from dbcore.storage.disk import DiskManager
from dbcore.storage.page import HEADER_SIZE, SLOT_ENTRY_SIZE, SlottedPage
from dbcore.types import PageId, SlotId


class TestDiskManager:
    """Tests for page-level persistent disk I/O."""

    def test_allocate_write_close_reopen_durability(self, tmp_path: Path) -> None:
        """Write 5 pages, close DiskManager, reopen on same path, and verify contents."""
        db_file = tmp_path / "test_durability.db"
        page_size = 4096
        expected_pages: dict[PageId, bytes] = {}

        # 1. Allocate and write 5 distinct pages, then close
        dm = DiskManager(db_file, page_size=page_size)
        for i in range(5):
            pid = dm.allocate_page()
            assert pid == PageId(i)
            payload = f"page-{i}-header:".encode() + bytes([i + 1]) * (
                page_size - len(f"page-{i}-header:")
            )
            dm.write_page(pid, payload)
            expected_pages[pid] = payload

        dm.sync()
        dm.close()

        # 2. Reopen on the same path and verify byte-for-byte equality
        reopened = DiskManager(db_file, page_size=page_size)
        try:
            assert reopened.num_pages == 5
            for pid, expected_data in expected_pages.items():
                actual_data = reopened.read_page(pid)
                assert actual_data == expected_data
        finally:
            reopened.close()

    def test_out_of_bounds_and_wrong_size_guards(self, tmp_path: Path) -> None:
        """Reading invalid page_id or writing wrong byte length raises StorageError."""
        db_file = tmp_path / "test_guards.db"
        page_size = 4096

        with DiskManager(db_file, page_size=page_size) as dm:
            # Reading from an empty file (no pages allocated yet)
            with pytest.raises(StorageError):
                dm.read_page(PageId(0))

            with pytest.raises(StorageError):
                dm.read_page(PageId(-1))

            pid = dm.allocate_page()
            assert pid == PageId(0)

            # Reading past num_pages
            with pytest.raises(StorageError):
                dm.read_page(PageId(1))

            # Writing to out-of-bounds page_id
            valid_buf = b"\xab" * page_size
            with pytest.raises(StorageError):
                dm.write_page(PageId(1), valid_buf)

            with pytest.raises(StorageError):
                dm.write_page(PageId(-1), valid_buf)

            # Writing wrong data sizes (too short and too long)
            with pytest.raises(StorageError):
                dm.write_page(pid, b"\xab" * (page_size - 1))

            with pytest.raises(StorageError):
                dm.write_page(pid, b"\xab" * (page_size + 1))

            with pytest.raises(StorageError):
                dm.write_page(pid, b"")

    def test_io_counters_increment_on_read_and_write(self, tmp_path: Path) -> None:
        """Verify pages_read and pages_written increment accurately on every operation."""
        db_file = tmp_path / "test_counters.db"
        page_size = 4096

        with DiskManager(db_file, page_size=page_size) as dm:
            assert dm.pages_read == 0
            assert dm.pages_written == 0

            p0 = dm.allocate_page()
            p1 = dm.allocate_page()

            # Write twice
            dm.write_page(p0, b"\x01" * page_size)
            assert dm.pages_written == 1
            assert dm.pages_read == 0

            dm.write_page(p1, b"\x02" * page_size)
            assert dm.pages_written == 2
            assert dm.pages_read == 0

            # Read three times
            _ = dm.read_page(p0)
            assert dm.pages_read == 1
            assert dm.pages_written == 2

            _ = dm.read_page(p1)
            _ = dm.read_page(p0)
            assert dm.pages_read == 3
            assert dm.pages_written == 2


class TestSlottedPage:
    """Tests for in-page slot layout, capacity bounds, and CRC32 corruption detection."""

    def test_pack_and_unpack_varying_record_sizes(self) -> None:
        """Insert records of varying sizes, serialize, deserialize, and verify slot bytes."""
        page = SlottedPage(PageId(7), page_size=4096)
        records = [
            b"a",
            b"hello world",
            b"\x00\xff\x10\x20" * 32,
            b"variable-length payload #4 with unicode-safe utf8 bytes",
            b"X" * 1024,
        ]

        slot_ids: list[SlotId] = []
        for rec in records:
            sid = page.insert_slot(rec)
            slot_ids.append(sid)

        assert slot_ids == [SlotId(i) for i in range(len(records))]

        # Serialize to 4096-byte page and deserialize into a fresh SlottedPage
        raw_page = page.write()
        assert len(raw_page) == 4096

        restored = SlottedPage.read(raw_page)
        assert restored.page_id == PageId(7)
        assert restored.page_size == 4096
        assert len(restored.slots) == len(records)

        for sid, expected_bytes in zip(slot_ids, records, strict=True):
            assert restored.get_slot(sid) == expected_bytes

    def test_delete_slot_tombstone_preserves_other_slot_ids(self) -> None:
        """Deleting a slot raises StorageError on read while keeping later slot IDs valid."""
        page = SlottedPage(PageId(1), page_size=4096)
        s0 = page.insert_slot(b"first")
        s1 = page.insert_slot(b"second")
        s2 = page.insert_slot(b"third")

        page.delete_slot(s1)

        with pytest.raises(StorageError):
            page.get_slot(s1)

        assert page.get_slot(s0) == b"first"
        assert page.get_slot(s2) == b"third"

        # Round-trip through write/read preserves tombstone behavior
        restored = SlottedPage.read(page.write())
        with pytest.raises(StorageError):
            restored.get_slot(s1)
        assert restored.get_slot(s0) == b"first"
        assert restored.get_slot(s2) == b"third"

    def test_page_full_raises_storage_error_without_corrupting_directory(self) -> None:
        """Filling a 4096-byte page raises StorageError before overlapping slot directory."""
        page = SlottedPage(PageId(0), page_size=4096)
        record = b"R" * 100  # Each insertion consumes 100 + 4 = 104 bytes

        inserted_records: list[tuple[SlotId, bytes]] = []
        while page.has_space(record):
            sid = page.insert_slot(record)
            inserted_records.append((sid, record))

        # 4096 - 20 (header) = 4076 usable bytes; 4076 // 104 = 39 records
        # (4056 bytes used, 20 bytes free)
        assert len(inserted_records) == (4096 - HEADER_SIZE) // (
            len(record) + SLOT_ENTRY_SIZE
        )
        assert page.free_space < len(record) + SLOT_ENTRY_SIZE

        # Next insert must fail with StorageError
        with pytest.raises(StorageError):
            page.insert_slot(record)

        # Verify slot directory and previously inserted records remain intact
        restored = SlottedPage.read(page.write())
        for sid, expected in inserted_records:
            assert restored.get_slot(sid) == expected

    @pytest.mark.parametrize(
        "corrupt_index",
        [
            0,     # Magic bytes ('DBP1')
            4,     # page_id field in header
            16,    # Stored CRC32 checksum field in header
            20,    # First slot directory entry
            2048,  # Unallocated middle gap
            4090,  # Stored record payload bytes near end of page
        ],
    )
    def test_corruption_detection_raises_page_corrupted_error(
        self, corrupt_index: int
    ) -> None:
        """Flipping any single byte in serialized page bytes raises PageCorruptedError."""
        page = SlottedPage(PageId(3), page_size=4096)
        page.insert_slot(b"important record payload")
        raw = page.write()

        tampered = bytearray(raw)
        tampered[corrupt_index] ^= 0xFF  # Flip all bits in that byte

        with pytest.raises(PageCorruptedError):
            SlottedPage.read(bytes(tampered))