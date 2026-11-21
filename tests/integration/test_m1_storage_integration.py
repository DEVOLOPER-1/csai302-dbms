"""M1 TableStore persistence, catalog, and EVA layout-policy integration tests.

The four EVA cases automatically run once Issue #3 implements both layouts.
Until then they are explicitly skipped, not reported as successful tests.
"""

from __future__ import annotations

import csv
import json
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest

from dbcore.catalog import Catalog, ColumnDef, TableSchema
from dbcore.errors import CatalogError, StorageError
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies.fifo import FIFOPolicy
from dbcore.storage.buffer.policies.lru import LRUPolicy
from dbcore.types import ColumnType, PageId, Record, SlotId, Value
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "data" / "samples"


def _tickets() -> list[Record]:
    with (SAMPLES_DIR / "tickets.csv").open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))  # type: ignore[return-value]


def _labels() -> list[Record]:
    with (SAMPLES_DIR / "tickets_labeled.csv").open(encoding="utf-8", newline="") as stream:
        return [
            {
                **row,
                "resolution_time_hours": float(row["resolution_time_hours"]),
                "is_escalated": row["is_escalated"] in {"1", "true", "True"},
            }
            for row in csv.DictReader(stream)
        ]


def _require_real_layout(layout: RowLayout | ColumnLayout, schema: TableSchema) -> None:
    """Skip a missing teammate dependency instead of masking a real layout failure."""
    example: Record = {name: "example" for name in schema.column_names()}
    if schema is TICKET_LABELS_SCHEMA:
        example["resolution_time_hours"] = 1.25
        example["is_escalated"] = False
    try:
        layout.encode_records(schema, [example])
    except NotImplementedError:
        pytest.skip("Issue #3 RowLayout/ColumnLayout is not yet implemented")


@pytest.mark.parametrize("layout_cls", [RowLayout, ColumnLayout], ids=["row", "column"])
@pytest.mark.parametrize("policy_cls", [LRUPolicy, FIFOPolicy], ids=["lru", "fifo"])
def test_all_eva_data_survives_restart_with_both_layouts_and_policies(
    tmp_path: Path,
    layout_cls: type[RowLayout] | type[ColumnLayout],
    policy_cls: type,
) -> None:
    """Insert all 3,000 tickets and 900 labels, reopen, scan, and point-lookup."""
    layout = layout_cls()
    _require_real_layout(layout, TICKETS_SCHEMA)
    tickets = _tickets()
    labels = _labels()
    assert len(tickets) == 3000
    assert len(labels) == 900

    data_dir = tmp_path / ".dbdata"
    data_dir.mkdir()
    page_file = data_dir / "pages.db"
    catalog_file = data_dir / "catalog.json"

    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, policy_cls(8), capacity=8)
        ticket_store = TableStore(TICKETS_SCHEMA, pool, layout)
        ticket_ids = ticket_store.insert_records(tickets)
        assert len(ticket_ids) == len(tickets)
        ticket_store.flush()

        label_store = TableStore(TICKET_LABELS_SCHEMA, pool, layout_cls())
        label_ids = label_store.insert_records(labels)
        assert len(label_ids) == len(labels)
        label_store.flush()

    catalog = Catalog.load(catalog_file)
    expected_layout = "row" if layout_cls is RowLayout else "column"
    assert catalog.get_table("tickets").layout_name == expected_layout
    assert catalog.get_table("ticket_labels").page_ids

    # A new DiskManager and BufferPool must reconstruct both tables from disk metadata.
    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, policy_cls(8), capacity=8)
        ticket_store = TableStore(TICKETS_SCHEMA, pool, layout_cls())
        label_store = TableStore(TICKET_LABELS_SCHEMA, pool, layout_cls())

        actual_tickets = [record for _, record in ticket_store.scan()]
        assert actual_tickets == tickets
        for index in [0, 25, 731, 1529, 2999]:
            assert ticket_store.get_record(ticket_ids[index]) == tickets[index]

        assert [record for _, record in label_store.scan()] == labels
        selected = ["ticket_id", "category", "resolution_time_hours"]
        projected = [record for _, record in label_store.scan(columns=selected)]
        assert len(projected) == 900
        assert projected == [{column: row[column] for column in selected} for row in labels]
        for index in [0, 67, 333, 899]:
            assert label_store.get_record(label_ids[index], columns=selected) == projected[index]


def test_catalog_round_trip_with_two_schemas(tmp_path: Path) -> None:
    """Catalog files preserve column types, nullability, PK, layout and pages."""
    catalog_path = tmp_path / ".dbdata" / "catalog.json"
    catalog = Catalog()
    catalog.register_table(TICKETS_SCHEMA, "row", [PageId(0), PageId(3), PageId(7)])
    catalog.register_table(TICKET_LABELS_SCHEMA, "column", [PageId(8), PageId(9)])
    catalog.save(catalog_path)

    result = Catalog.load(catalog_path)
    assert result.get_schema("tickets") == TICKETS_SCHEMA
    assert result.get_schema("ticket_labels") == TICKET_LABELS_SCHEMA
    assert result.get_table("tickets").page_ids == [0, 3, 7]
    assert result.get_table("ticket_labels").layout_name == "column"
    assert result.get_table("ticket_labels").page_ids == [8, 9]
    assert Catalog.load(tmp_path / "missing.json").tables == {}


def test_catalog_rejects_conflicting_schema_or_corrupt_json(tmp_path: Path) -> None:
    catalog = Catalog()
    catalog.register_table(TICKETS_SCHEMA, "row")
    with pytest.raises(CatalogError):
        catalog.register_table(TICKETS_SCHEMA, "column")
    with pytest.raises(CatalogError):
        catalog.get_table("does_not_exist")

    bad_path = tmp_path / "catalog.json"
    bad_path.write_text("{bad json", encoding="utf-8")
    with pytest.raises(CatalogError):
        Catalog.load(bad_path)


class _JsonRowLayout(RowLayout):
    """Small test-only stand-in for Issue #3; NOT used by EVA integration cases."""

    def encode_records(self, schema: TableSchema, records: Sequence[Mapping[str, Value]]) -> bytes:
        return json.dumps(list(records), ensure_ascii=False).encode("utf-8")

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        decoded: list[Record] = json.loads(payload)
        if columns is None:
            return decoded
        return [{column: record[column] for column in columns} for record in decoded]

    def read_field(
        self, schema: TableSchema, payload: bytes, slot_id: SlotId, column: str
    ) -> Value:
        return self.decode_records(schema, payload)[slot_id][column]


@pytest.mark.parametrize("policy_cls", [LRUPolicy, FIFOPolicy], ids=["lru", "fifo"])
def test_page_eviction_and_catalog_restart_with_standin_layout(
    tmp_path: Path, policy_cls: type
) -> None:
    """Exercise the real DiskManager, SlottedPage and BufferPool before Issue #3."""
    schema = TableSchema(
        name="sample",
        columns=(ColumnDef("id", ColumnType.INT), ColumnDef("message", ColumnType.TEXT)),
        primary_key="id",
    )
    records: list[Record] = [
        {"id": index, "message": "Arabic رسالة sample " + str(index) * 12} for index in range(150)
    ]
    page_file = tmp_path / ".dbdata" / "pages.db"
    page_file.parent.mkdir()

    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, policy_cls(2), capacity=2)
        table = TableStore(schema, pool, _JsonRowLayout())
        ids = table.insert_records(records)
        assert len({record_id.page_id for record_id in ids}) > 2
        assert pool.evictions > 0
        table.flush()

    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, policy_cls(2), capacity=2)
        table = TableStore(schema, pool, _JsonRowLayout())
        assert [row for _, row in table.scan()] == records
        assert table.get_record(ids[78]) == records[78]
        assert table.get_record(ids[149], columns=["id"]) == {"id": 149}
        assert pool.frames
        assert all(frame.pin_count == 0 for frame in pool.frames.values())


def test_single_record_and_oversized_page_rejection(tmp_path: Path) -> None:
    schema = TableSchema(name="notes", columns=(ColumnDef("text", ColumnType.TEXT),))
    file_path = tmp_path / "pages.db"
    with DiskManager(file_path) as disk:
        pool = BufferPool(disk, LRUPolicy(1), capacity=1)
        table = TableStore(schema, pool, _JsonRowLayout())
        rid = table.insert_record({"text": "hello"})
        assert table.get_record(rid) == {"text": "hello"}
        before = disk.num_pages
        with pytest.raises(StorageError, match="too large"):
            table.insert_record({"text": "x" * 6000})
        assert disk.num_pages == before


def test_domain_import_boundary() -> None:
    """The dbcore storage implementation must never depend on ticketdesk."""
    source_dir = Path(__file__).resolve().parents[2] / "src" / "dbcore"
    for file_path in source_dir.rglob("*.py"):
        assert "import ticketdesk" not in file_path.read_text(encoding="utf-8")
        assert "from ticketdesk" not in file_path.read_text(encoding="utf-8")
