"""Column-oriented record layout stub (Milestone M1)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from dbcore.catalog import TableSchema
from dbcore.types import Record, SlotId, Value


class ColumnLayout:
    """Columnar page layout matching Layout (Milestone M1, not built yet)."""

    def encode_records(
        self,
        schema: TableSchema,
        records: Sequence[Mapping[str, Value]],
    ) -> bytes:
        """Encode each column vector contiguously within the page payload."""
        raise NotImplementedError("M1 column layout not built yet")

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        """Decode selected columns from a columnar page payload."""
        raise NotImplementedError("M1 column layout not built yet")

    def read_field(
        self,
        schema: TableSchema,
        payload: bytes,
        slot_id: SlotId,
        column: str,
    ) -> Value:
        """Read a single field directly from its column slice."""
        raise NotImplementedError("M1 column layout not built yet")
