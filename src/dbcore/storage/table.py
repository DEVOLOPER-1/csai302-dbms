"""Persistent, page-batched record storage over DiskManager and BufferPool."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path

from dbcore.catalog import Catalog, TableSchema
from dbcore.errors import CatalogError, StorageError
from dbcore.storage.buffer import BufferPool
from dbcore.storage.layouts import ColumnLayout, Layout, RowLayout
from dbcore.storage.page import HEADER_SIZE, SLOT_ENTRY_SIZE, SlottedPage
from dbcore.types import PageId, Record, RecordId, SlotId, Value


class TableStore:
    """Persist page-sized batches in either row- or column-oriented layout.

    Each physical ``SlottedPage`` contains *one slot (slot 0)* holding an encoded
    batch of rows. Both layouts receive that entire batch, so ColumnLayout can
    keep each column's values contiguous within a page. A ``RecordId`` uses
    ``page_id`` to find the physical page and ``slot_id`` as a *zero-based row
    index inside that page's batch*, not as the physical SlottedPage slot index.
    This stable logical row index is shared by point lookups and page scans.

    ``insert_records`` fills pages with as many records as each layout can encode;
    ``insert_record`` is a convenience wrapper and allocates a fresh batch page.
    Flush stores page data before saving the corresponding catalog page IDs.
    """

    def __init__(
        self,
        schema: TableSchema,
        buffer_pool: BufferPool,
        layout: Layout,
        page_ids: list[PageId] | None = None,
    ) -> None:
        self.schema = schema
        self.buffer_pool = buffer_pool
        self.layout = layout
        # A Layout is a structural protocol, so test doubles need not inherit
        # the concrete classes. Treat a generic layout as row-oriented unless
        # it explicitly identifies itself as column-oriented.
        declared_name = getattr(layout, "layout_name", None)
        if isinstance(layout, ColumnLayout) or declared_name == "column":
            self.layout_name = "column"
        elif isinstance(layout, RowLayout) or declared_name in {None, "row"}:
            self.layout_name = "row"
        else:
            raise ValueError(f"unsupported layout name: {declared_name!r}")

        # Keep catalog.json alongside the file owned by DiskManager, typically .dbdata/.
        disk_path = getattr(buffer_pool.disk_manager, "file_path", None)
        self.catalog_path: Path | None = (
            Path(disk_path).parent / "catalog.json" if disk_path is not None else None
        )
        self.catalog = (
            Catalog.load(self.catalog_path) if self.catalog_path is not None else Catalog()
        )
        saved = self.catalog.tables.get(schema.name)
        if saved is not None:
            if saved.schema != schema or saved.layout_name != self.layout_name:
                raise CatalogError(
                    f"existing table {schema.name!r} has a different schema or layout"
                )
            self.page_ids = list(saved.page_ids if page_ids is None else page_ids)
        else:
            self.page_ids = list(page_ids or [])
        self.catalog.register_table(self.schema, self.layout_name, self.page_ids)

    @property
    def _max_payload_size(self) -> int:
        return self.buffer_pool.disk_manager.page_size - HEADER_SIZE - SLOT_ENTRY_SIZE

    def _write_batch(self, payload: bytes, record_count: int) -> list[RecordId]:
        """Allocate and fill one slotted page with a fully encoded batch."""
        page_id, frame = self.buffer_pool.new_page()
        written = False
        try:
            page = SlottedPage(page_id, page_size=len(frame))
            page.insert_slot(payload)
            frame[:] = page.write()
            written = True
        finally:
            self.buffer_pool.unpin_page(page_id, is_dirty=written)

        self.page_ids.append(page_id)
        return [RecordId(page_id=page_id, slot_id=SlotId(index)) for index in range(record_count)]

    def insert_records(self, records: Sequence[Mapping[str, Value]]) -> list[RecordId]:
        """Pack input rows into as few page-sized layout batches as will fit."""
        inserted: list[RecordId] = []
        batch: list[Mapping[str, Value]] = []
        payload = b""

        for record in records:
            candidate = self.layout.encode_records(self.schema, [*batch, record])
            if not candidate:
                raise StorageError("layout produced an empty record payload")
            if len(candidate) > self._max_payload_size:
                if not batch:
                    raise StorageError("record is too large to fit in one slotted page")
                inserted.extend(self._write_batch(payload, len(batch)))
                batch = [record]
                payload = self.layout.encode_records(self.schema, batch)
                if not payload or len(payload) > self._max_payload_size:
                    raise StorageError("record is too large to fit in one slotted page")
            else:
                batch.append(record)
                payload = candidate

        if batch:
            inserted.extend(self._write_batch(payload, len(batch)))
        return inserted

    def insert_record(self, record: Mapping[str, Value]) -> RecordId:
        """Insert a single record and return its stable page-and-row identifier."""
        return self.insert_records([record])[0]

    def _read_page_records(self, page_id: PageId, columns: Sequence[str] | None) -> list[Record]:
        """Decode one page batch, releasing the buffer pin even if decoding fails."""
        frame = self.buffer_pool.fetch_page(page_id)
        try:
            page = SlottedPage.read(bytes(frame))
            if page.page_id != page_id or len(page.slots) != 1:
                raise StorageError(f"table page {page_id} is not a single-batch slotted page")
            return self.layout.decode_records(self.schema, page.get_slot(SlotId(0)), columns)
        finally:
            self.buffer_pool.unpin_page(page_id)

    def get_record(self, record_id: RecordId, columns: Sequence[str] | None = None) -> Record:
        """Fetch a record by its page and logical row index within the page."""
        if record_id.page_id not in self.page_ids:
            raise StorageError(
                f"page {record_id.page_id} is not part of table {self.schema.name!r}"
            )
        decoded = self._read_page_records(record_id.page_id, columns)
        index = int(record_id.slot_id)
        if not 0 <= index < len(decoded):
            raise StorageError(f"row index {index} is out of range on page {record_id.page_id}")
        return decoded[index]

    def scan(self, columns: Sequence[str] | None = None) -> Iterator[tuple[RecordId, Record]]:
        """Stream records one page at a time; never hold a pin across yields."""
        for page_id in self.page_ids:
            records = self._read_page_records(page_id, columns)
            for index, record in enumerate(records):
                yield RecordId(page_id=page_id, slot_id=SlotId(index)), record

    def flush(self) -> None:
        """Durably write dirty pages before updating the atomic catalog file."""
        self.buffer_pool.flush_all()
        if self.catalog_path is not None:
            # Merge with the latest on-disk catalog so other tables are retained.
            self.catalog = Catalog.load(self.catalog_path)
        self.catalog.register_table(self.schema, self.layout_name, self.page_ids)
        if self.catalog_path is not None:
            self.catalog.save(self.catalog_path)
