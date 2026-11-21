"""Row layout: row count, absolute row offsets, then bitmap-prefixed tuples."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from dbcore.catalog import TableSchema
from dbcore.errors import PageCorruptedError
from dbcore.storage.layouts._codec import (
    U32,
    decode_value,
    encode_value,
    read_u32,
    record_value,
    require_bytes,
    selected_columns,
    skip_value,
    validate_null,
    validate_slot,
)
from dbcore.types import Record, SlotId, Value


class RowLayout:
    """Keep complete rows contiguous; NULL fields occupy only bitmap bits."""

    def encode_records(
        self,
        schema: TableSchema,
        records: Sequence[Mapping[str, Value]],
    ) -> bytes:
        """Encode records contiguously tuple-by-tuple."""
        header_size = U32.size * (1 + len(records))
        directory = bytearray(U32.pack(len(records)))
        body = bytearray()
        bitmap_size = (len(schema.columns) + 7) // 8
        for record in records:
            directory.extend(U32.pack(header_size + len(body)))
            bitmap = bytearray(bitmap_size)
            values = bytearray()
            for index, column in enumerate(schema.columns):
                value = record_value(column, record)
                if value is None:
                    bitmap[index // 8] |= 1 << (index % 8)
                else:
                    values.extend(encode_value(column, value))
            body.extend(bitmap)
            body.extend(values)
        return bytes(directory + body)

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        """Decode row-oriented records from page payload bytes."""
        selected = selected_columns(schema, columns)
        wanted = {index for index, _ in selected}
        row_count = self._row_count(payload)
        records: list[Record] = []
        bitmap_size = (len(schema.columns) + 7) // 8
        for slot in range(row_count):
            start, end = self._row_bounds(payload, row_count, slot)
            require_bytes(payload, start, bitmap_size, end)
            offset = start + bitmap_size
            record: Record = {}
            for index, column in enumerate(schema.columns):
                if payload[start + index // 8] & (1 << (index % 8)):
                    validate_null(column)
                    if index in wanted:
                        record[column.name] = None
                elif index in wanted:
                    record[column.name], offset = decode_value(column, payload, offset, end)
                else:
                    offset = skip_value(column, payload, offset, end)
            if offset != end:
                raise PageCorruptedError("row contains unexpected trailing bytes")
            records.append({column.name: record[column.name] for _, column in selected})
        return records

    def read_field(
        self,
        schema: TableSchema,
        payload: bytes,
        slot_id: SlotId,
        column: str,
    ) -> Value:
        """Read a single field from a row-oriented page payload."""
        ((target_index, target),) = selected_columns(schema, [column])
        row_count = self._row_count(payload)
        validate_slot(row_count, slot_id)
        start, end = self._row_bounds(payload, row_count, slot_id)
        bitmap_size = (len(schema.columns) + 7) // 8
        require_bytes(payload, start, bitmap_size, end)
        offset = start + bitmap_size
        for index, preceding in enumerate(schema.columns[:target_index]):
            if payload[start + index // 8] & (1 << (index % 8)):
                validate_null(preceding)
            else:
                offset = skip_value(preceding, payload, offset, end)
        if payload[start + target_index // 8] & (1 << (target_index % 8)):
            validate_null(target)
            return None
        return decode_value(target, payload, offset, end)[0]

    @staticmethod
    def _row_count(payload: bytes) -> int:
        row_count = read_u32(payload, 0)
        require_bytes(payload, U32.size, row_count * U32.size, len(payload))
        if row_count == 0 and len(payload) != U32.size:
            raise PageCorruptedError("empty row batch has unexpected trailing bytes")
        return row_count

    @staticmethod
    def _row_bounds(payload: bytes, row_count: int, slot: int) -> tuple[int, int]:
        header_size = U32.size * (row_count + 1)
        start = read_u32(payload, U32.size * (slot + 1))
        end = read_u32(payload, U32.size * (slot + 2)) if slot + 1 < row_count else len(payload)
        if start < header_size or end < start or end > len(payload):
            raise PageCorruptedError("invalid row directory")
        if slot == 0 and start != header_size:
            raise PageCorruptedError("invalid first row offset")
        return start, end
