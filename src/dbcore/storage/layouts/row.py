"""Row-oriented record layout stub (Milestone M1)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from dbcore.catalog import TableSchema
from dbcore.types import Record, SlotId, Value


class RowLayout:
    """Row-oriented page layout matching Layout (Milestone M1, not built yet)."""

    def encode_records(
        self,
        schema: TableSchema,
        records: Sequence[Mapping[str, Value]],
    ) -> bytes:
        """Encode records contiguously tuple-by-tuple."""
        raise NotImplementedError("M1 row layout not built yet")

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        """Decode row-oriented records from page payload bytes."""
        raise NotImplementedError("M1 row layout not built yet")

    def read_field(
        self,
        schema: TableSchema,
        payload: bytes,
        slot_id: SlotId,
        column: str,
    ) -> Value:
        """Read a single field from a row-oriented page payload."""
        raise NotImplementedError("M1 row layout not built yet")
