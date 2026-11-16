"""Extension point protocol for row and columnar record layouts (Milestone M1)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol, runtime_checkable

from dbcore.catalog import TableSchema
from dbcore.types import Record, SlotId, Value


@runtime_checkable
class Layout(Protocol):
    """Protocol for swappable physical page record layouts (Milestone M1)."""

    def encode_records(
        self,
        schema: TableSchema,
        records: Sequence[Mapping[str, Value]],
    ) -> bytes:
        """Encode a batch of records into a page payload byte sequence."""
        ...

    def decode_records(
        self,
        schema: TableSchema,
        payload: bytes,
        columns: Sequence[str] | None = None,
    ) -> list[Record]:
        """Decode records from a page payload, optionally projecting columns."""
        ...

    def read_field(
        self,
        schema: TableSchema,
        payload: bytes,
        slot_id: SlotId,
        column: str,
    ) -> Value:
        """Read a single column value for a record slot from a page payload."""
        ...
