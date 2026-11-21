"""Column layout with direct row access within each independently stored column.

The directory holds absolute (offset, length) pairs. Each column starts with a
NULL bitmap. Fixed-width columns reserve a stride for every row, including NULL
rows, so reads never need to count earlier NULLs. Variable-width columns store
one relative offset per row before their length-prefixed non-null values.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.errors import PageCorruptedError
from dbcore.storage.layouts._codec import (
    FIXED_SIZES,
    U32,
    decode_value,
    encode_value,
    read_u32,
    record_value,
    require_bytes,
    selected_columns,
    validate_null,
    validate_slot,
)
from dbcore.types import Record, SlotId, Value


class ColumnLayout:
    """Decode only selected column slices; field access is independent of row count."""

    def encode_records(
        self,
        schema: TableSchema,
        records: Sequence[Mapping[str, Value]],
    ) -> bytes:
        """Encode each column vector contiguously within the page payload."""
        row_count = len(records)
        bitmap_size = (row_count + 7) // 8
        header_size = U32.size * (1 + 2 * len(schema.columns))
        directory = bytearray(U32.pack(row_count))
        body = bytearray()
        for column in schema.columns:
            bitmap = bytearray(bitmap_size)
            offsets = bytearray()
            values = bytearray()
            stride = FIXED_SIZES.get(column.col_type)
            value_start = bitmap_size + (row_count * U32.size if stride is None else 0)
            for row, record in enumerate(records):
                value = record_value(column, record)
                if stride is None:
                    offsets.extend(U32.pack(value_start + len(values)))
                if value is None:
                    bitmap[row // 8] |= 1 << (row % 8)
                    if stride is not None:
                        values.extend(bytes(stride))
                else:
                    values.extend(encode_value(column, value))
            column_payload = bitmap + offsets + values
            directory.extend(U32.pack(header_size + len(body)))
            directory.extend(U32.pack(len(column_payload)))
            body.extend(column_payload)
        return bytes(directory + body)

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        """Decode selected columns from a columnar page payload."""
        selected = selected_columns(schema, columns)
        row_count = self._row_count(schema, payload)
        records: list[Record] = [{} for _ in range(row_count)]
        for index, column in selected:
            start, end = self._column_bounds(schema, payload, row_count, index, column)
            for row, record in enumerate(records):
                record[column.name] = self._read_value(payload, row_count, start, end, row, column)
        return records

    def read_field(
        self,
        schema: TableSchema,
        payload: bytes,
        slot_id: SlotId,
        column: str,
    ) -> Value:
        """Read a single field directly from its column slice."""
        ((index, definition),) = selected_columns(schema, [column])
        row_count = self._row_count(schema, payload)
        validate_slot(row_count, slot_id)
        start, end = self._column_bounds(schema, payload, row_count, index, definition)
        return self._read_value(payload, row_count, start, end, slot_id, definition)

    @staticmethod
    def _row_count(schema: TableSchema, payload: bytes) -> int:
        row_count = read_u32(payload, 0)
        require_bytes(payload, U32.size, len(schema.columns) * 2 * U32.size, len(payload))
        return row_count

    @staticmethod
    def _column_bounds(
        schema: TableSchema, payload: bytes, row_count: int, index: int, column: ColumnDef
    ) -> tuple[int, int]:
        entry = U32.size * (1 + 2 * index)
        start = read_u32(payload, entry)
        length = read_u32(payload, entry + U32.size)
        header_size = U32.size * (1 + 2 * len(schema.columns))
        if start < header_size:
            raise PageCorruptedError("column starts inside the payload header")
        end = start + length
        require_bytes(payload, start, length, len(payload))
        bitmap_size = (row_count + 7) // 8
        stride = FIXED_SIZES.get(column.col_type)
        required = bitmap_size + row_count * (U32.size if stride is None else stride)
        require_bytes(payload, start, required, end)
        if stride is not None and required != length:
            raise PageCorruptedError("fixed-width column has an invalid length")
        return start, end

    @staticmethod
    def _read_value(
        payload: bytes, row_count: int, start: int, end: int, row: int, column: ColumnDef
    ) -> Value:
        if payload[start + row // 8] & (1 << (row % 8)):
            validate_null(column)
            return None
        bitmap_size = (row_count + 7) // 8
        stride = FIXED_SIZES.get(column.col_type)
        if stride is not None:
            offset = start + bitmap_size + row * stride
            value_end = offset + stride
        else:
            relative_offset = read_u32(payload, start + bitmap_size + row * U32.size, end)
            if relative_offset < bitmap_size + row_count * U32.size:
                raise PageCorruptedError("value starts inside the column directory")
            offset = start + relative_offset
            value_end = end
        return decode_value(column, payload, offset, value_end)[0]
