"""Independent binary-layout tests; no TableStore, disk, or buffer pool required."""

from __future__ import annotations

import csv
import math
from collections.abc import Iterator
from itertools import islice
from pathlib import Path
from unittest.mock import patch

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.errors import CatalogError, PageCorruptedError
from dbcore.storage.layouts import ColumnLayout, Layout, RowLayout
from dbcore.storage.layouts._codec import U32
from dbcore.types import ColumnType, Record, SlotId, Value
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

REPO_ROOT = Path(__file__).resolve().parents[3]
KINDS = tuple(ColumnType)
ALL_TYPES = TableSchema(
    "all_types", tuple(ColumnDef(kind.value, kind, nullable=True) for kind in KINDS)
)
ALL_RECORDS: list[Record] = [
    {
        "int": -(1 << 63),
        "float": -2.75,
        "text": "طلب استرجاع 🧾",
        "bytes": b"\x00\xff\x80",
        "bool": True,
        "timestamp": "2025-11-01T12:30:00+02:00",
    },
    dict.fromkeys(ALL_TYPES.column_names()),
    {
        "int": (1 << 63) - 1,
        "float": 0.0,
        "text": "",
        "bytes": b"",
        "bool": False,
        "timestamp": "2025-11-15T23:59:59",
    },
]


@pytest.fixture(params=[RowLayout, ColumnLayout], ids=["row", "column"])
def layout(request: pytest.FixtureRequest) -> Layout:
    return request.param()


def test_protocol_and_all_types_round_trip(layout: Layout) -> None:
    assert isinstance(layout, Layout)
    payload = layout.encode_records(ALL_TYPES, ALL_RECORDS)
    assert isinstance(payload, bytes)
    assert payload == layout.encode_records(ALL_TYPES, ALL_RECORDS)
    assert layout.decode_records(ALL_TYPES, payload) == ALL_RECORDS
    for slot, record in enumerate(ALL_RECORDS):
        for name, value in record.items():
            assert layout.read_field(ALL_TYPES, payload, SlotId(slot), name) == value


def test_projection_preserves_requested_order_and_empty_projection(layout: Layout) -> None:
    payload = layout.encode_records(ALL_TYPES, ALL_RECORDS)
    names = ["timestamp", "int", "text"]
    projected = layout.decode_records(ALL_TYPES, payload, columns=names)
    assert projected == [{name: record[name] for name in names} for record in ALL_RECORDS]
    assert all(tuple(record) == tuple(names) for record in projected)
    assert layout.decode_records(ALL_TYPES, payload, columns=[]) == [{}] * len(ALL_RECORDS)


@pytest.mark.parametrize("kind", KINDS)
def test_required_columns_reject_null_and_missing_values(layout: Layout, kind: ColumnType) -> None:
    schema = TableSchema("required", (ColumnDef("value", kind),))
    for record in [{"value": None}, {}]:
        with pytest.raises(CatalogError, match="not nullable"):
            layout.encode_records(schema, [record])


def test_omitted_nullable_field_becomes_null(layout: Layout) -> None:
    schema = TableSchema("optional", (ColumnDef("value", ColumnType.INT, nullable=True),))
    assert layout.decode_records(schema, layout.encode_records(schema, [{}])) == [{"value": None}]


@pytest.mark.parametrize("records", [[], ALL_RECORDS])
def test_unknown_columns_are_validated_even_for_empty_batches(
    layout: Layout, records: list[Record]
) -> None:
    payload = layout.encode_records(ALL_TYPES, records)
    with pytest.raises(CatalogError, match="unknown column"):
        layout.decode_records(ALL_TYPES, payload, ["unknown_col"])
    with pytest.raises(CatalogError, match="unknown column"):
        layout.read_field(ALL_TYPES, payload, SlotId(0), "unknown_col")


@pytest.mark.parametrize("slot", [-1, 3, 100])
def test_invalid_slot(layout: Layout, slot: int) -> None:
    payload = layout.encode_records(ALL_TYPES, ALL_RECORDS)
    with pytest.raises(IndexError):
        layout.read_field(ALL_TYPES, payload, SlotId(slot), "text")


def test_empty_batch(layout: Layout) -> None:
    payload = layout.encode_records(ALL_TYPES, [])
    assert layout.decode_records(ALL_TYPES, payload) == []
    assert layout.decode_records(ALL_TYPES, payload, ["text"]) == []
    with pytest.raises(IndexError):
        layout.read_field(ALL_TYPES, payload, SlotId(0), "int")


def test_null_bitmaps_span_multiple_bytes(layout: Layout) -> None:
    schema = TableSchema(
        "wide", tuple(ColumnDef(f"col_{i}", ColumnType.INT, nullable=True) for i in range(19))
    )
    records: list[Record] = [
        {
            column.name: None if (r + c) % 3 == 0 else r * 100 + c
            for c, column in enumerate(schema.columns)
        }
        for r in range(23)
    ]
    payload = layout.encode_records(schema, records)
    assert layout.decode_records(schema, payload) == records
    for slot, record in enumerate(records):
        for name, value in record.items():
            assert layout.read_field(schema, payload, SlotId(slot), name) == value


def _csv_records(schema: TableSchema, filename: str) -> list[Record]:
    with (REPO_ROOT / "data" / "samples" / filename).open(encoding="utf-8", newline="") as file:
        rows = list(islice(csv.DictReader(file), 50))
    records: list[Record] = []
    for row in rows:
        record: Record = {}
        for column in schema.columns:
            raw = row[column.name]
            if column.col_type == ColumnType.FLOAT:
                record[column.name] = float(raw)
            elif column.col_type == ColumnType.BOOL:
                assert raw.lower() in ("true", "false", "1", "0")
                record[column.name] = raw.lower() in ("true", "1")
            else:
                record[column.name] = raw
        records.append(record)
    assert len(records) == 50
    return records


@pytest.mark.parametrize(
    ("schema", "filename"),
    [(TICKETS_SCHEMA, "tickets.csv"), (TICKET_LABELS_SCHEMA, "tickets_labeled.csv")],
)
def test_real_eva_dataset_round_trip(layout: Layout, schema: TableSchema, filename: str) -> None:
    records = _csv_records(schema, filename)
    payload = layout.encode_records(schema, records)
    assert layout.decode_records(schema, payload) == records
    for slot in (0, 24, 49):
        for column in schema.columns:
            assert (
                layout.read_field(schema, payload, SlotId(slot), column.name)
                == records[slot][column.name]
            )


def test_ticket_projection(layout: Layout) -> None:
    records = _csv_records(TICKETS_SCHEMA, "tickets.csv")
    payload = layout.encode_records(TICKETS_SCHEMA, records)
    assert layout.decode_records(TICKETS_SCHEMA, payload, ["ticket_id", "priority"]) == [
        {"ticket_id": record["ticket_id"], "priority": record["priority"]} for record in records
    ]


def test_column_projection_never_reads_unselected_column_data() -> None:
    layout = ColumnLayout()
    schema = TableSchema(
        "projected", (ColumnDef("id", ColumnType.INT), ColumnDef("unused", ColumnType.TEXT))
    )
    payload = bytearray(layout.encode_records(schema, [{"id": 4, "unused": "unused"}]))
    unused_start = U32.unpack_from(payload, 12)[0]
    # Corrupt the unused UTF-8 value. Reading only id must still work.
    payload[unused_start + 1 + U32.size + U32.size] = 0xFF
    assert layout.decode_records(schema, bytes(payload), ["id"]) == [{"id": 4}]
    assert layout.read_field(schema, bytes(payload), SlotId(0), "id") == 4
    with pytest.raises(PageCorruptedError, match="UTF-8"):
        layout.decode_records(schema, bytes(payload))
    # Even an invalid unused directory must not be inspected during projection.
    U32.pack_into(payload, 12, len(payload) + 100)
    assert layout.decode_records(schema, bytes(payload), ["id"]) == [{"id": 4}]


def test_column_read_field_skips_preceding_variable_values() -> None:
    schema = TableSchema("direct", (ColumnDef("text", ColumnType.TEXT, nullable=True),))
    layout = ColumnLayout()
    records: list[Record] = [{"text": None}, {"text": "first"}, {"text": "last"}]
    payload = bytearray(layout.encode_records(schema, records))
    start = U32.unpack_from(payload, 4)[0]
    first_offset = U32.unpack_from(payload, start + 1 + U32.size)[0]
    payload[start + first_offset + U32.size] = 0xFF
    assert layout.read_field(schema, bytes(payload), SlotId(2), "text") == "last"
    assert layout.read_field(schema, bytes(payload), SlotId(0), "text") is None
    with pytest.raises(PageCorruptedError):
        layout.read_field(schema, bytes(payload), SlotId(1), "text")


def test_row_read_field_skips_preceding_text_without_decoding() -> None:
    schema = TableSchema(
        "direct", (ColumnDef("unused", ColumnType.TEXT), ColumnDef("id", ColumnType.INT))
    )
    layout = RowLayout()
    payload = bytearray(layout.encode_records(schema, [{"unused": "first", "id": 7}]))
    row_start = U32.unpack_from(payload, 4)[0]
    payload[row_start + 1 + U32.size] = 0xFF
    assert layout.read_field(schema, bytes(payload), SlotId(0), "id") == 7


def test_column_read_decodes_only_one_scalar() -> None:
    from dbcore.storage.layouts import column as column_module

    layout = ColumnLayout()
    records: list[Record] = [{"int": row} for row in range(1000)]
    schema = TableSchema("direct", (ColumnDef("int", ColumnType.INT),))
    payload = layout.encode_records(schema, records)
    with patch.object(column_module, "decode_value", wraps=column_module.decode_value) as decode:
        assert layout.read_field(schema, payload, SlotId(999), "int") == 999
    assert decode.call_count == 1


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        (ColumnType.INT, True),
        (ColumnType.INT, "1"),
        (ColumnType.INT, 1 << 63),
        (ColumnType.INT, -(1 << 63) - 1),
        (ColumnType.FLOAT, True),
        (ColumnType.TEXT, b"text"),
        (ColumnType.BYTES, "bytes"),
        (ColumnType.BOOL, 1),
        (ColumnType.TIMESTAMP, 123),
    ],
)
def test_invalid_value_types(layout: Layout, kind: ColumnType, value: Value) -> None:
    schema = TableSchema("typed", (ColumnDef("value", kind),))
    with pytest.raises(CatalogError):
        layout.encode_records(schema, [{"value": value}])


@pytest.mark.parametrize("payload", [b"", b"\x01", b"\xff\xff\xff\xff"])
def test_truncated_headers(layout: Layout, payload: bytes) -> None:
    with pytest.raises(PageCorruptedError):
        layout.decode_records(ALL_TYPES, payload)


def test_truncated_values(layout: Layout) -> None:
    payload = layout.encode_records(ALL_TYPES, [ALL_RECORDS[0]])
    with pytest.raises(PageCorruptedError):
        layout.decode_records(ALL_TYPES, payload[:-1])


def test_nonfinite_floats_round_trip(layout: Layout) -> None:
    schema = TableSchema("floats", (ColumnDef("value", ColumnType.FLOAT),))
    values = [float("inf"), float("-inf"), float("nan"), -0.0]
    decoded = layout.decode_records(
        schema, layout.encode_records(schema, [{"value": v} for v in values])
    )
    assert decoded[0]["value"] == float("inf")
    assert decoded[1]["value"] == float("-inf")
    nan_value, negative_zero = decoded[2]["value"], decoded[3]["value"]
    assert isinstance(nan_value, float) and math.isnan(nan_value)
    assert isinstance(negative_zero, float) and math.copysign(1, negative_zero) == -1


def test_empty_schema_round_trip(layout: Layout) -> None:
    schema = TableSchema("empty", ())
    for records in ([], [{}], [{}, {}]):
        assert layout.decode_records(schema, layout.encode_records(schema, records)) == records


@st.composite
def generated_records(draw: st.DrawFn) -> list[Record]:
    row = st.fixed_dictionaries(
        {
            "int": st.one_of(st.none(), st.integers(min_value=-(1 << 63), max_value=(1 << 63) - 1)),
            "float": st.one_of(st.none(), st.floats(allow_nan=False, allow_infinity=False)),
            "text": st.one_of(st.none(), st.text()),
            "bytes": st.one_of(st.none(), st.binary(max_size=40)),
            "bool": st.one_of(st.none(), st.booleans()),
            "timestamp": st.one_of(st.none(), st.sampled_from(["", "2025-11-01T00:00:00"])),
        }
    )
    return draw(st.lists(row, max_size=25))


def _positions(records: list[Record]) -> Iterator[int]:
    if records:
        yield 0
        yield len(records) - 1


@settings(max_examples=100, deadline=None)
@given(
    records=generated_records(),
    names=st.lists(st.sampled_from(ALL_TYPES.column_names()), unique=True),
)
def test_generated_round_trips_and_projection(records: list[Record], names: list[str]) -> None:
    for layout in (RowLayout(), ColumnLayout()):
        payload = layout.encode_records(ALL_TYPES, records)
        assert layout.decode_records(ALL_TYPES, payload) == records
        assert layout.decode_records(ALL_TYPES, payload, names) == [
            {name: record[name] for name in names} for record in records
        ]
        for slot in _positions(records):
            for name in ALL_TYPES.column_names():
                assert (
                    layout.read_field(ALL_TYPES, payload, SlotId(slot), name) == records[slot][name]
                )
