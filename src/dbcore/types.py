"""Core primitive type aliases, record identifiers, and enums for dbcore."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import NewType

PageId = NewType("PageId", int)
FrameId = NewType("FrameId", int)
SlotId = NewType("SlotId", int)
ObjectId = NewType("ObjectId", str)

type Value = int | float | str | bytes | bool | None
type Record = dict[str, Value]


@dataclass(frozen=True)
class RecordId:
    """Physical address of a stored record within a page."""

    page_id: PageId
    slot_id: SlotId


class ColumnType(StrEnum):
    """Supported scalar column storage types."""

    INT = "int"
    FLOAT = "float"
    TEXT = "text"
    BYTES = "bytes"
    BOOL = "bool"
    TIMESTAMP = "timestamp"


class WorkloadHint(StrEnum):
    """Workload hint passed to the M2 index selector."""

    READ_HEAVY = "read_heavy"
    WRITE_HEAVY = "write_heavy"
    MIXED = "mixed"
    RANGE_SCAN = "range_scan"
