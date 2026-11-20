"""Serialization, key validation, and sequence resolution helpers for LSM entries."""

from __future__ import annotations

import base64
import heapq
import json
import math
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Literal, cast

from dbcore.errors import IndexKeyError
from dbcore.types import PageId, RecordId, SlotId, Value

OpKind = Literal["P", "D", "K"]


def key_family(key: Value) -> str:
    """Validate an index key and return its comparison family."""
    if key is None:
        raise IndexKeyError("Index keys cannot be None")
    if isinstance(key, bool):
        return "bool"
    if isinstance(key, int):
        return "num"
    if isinstance(key, float):
        if math.isnan(key):
            raise IndexKeyError("Index keys cannot be NaN")
        return "num"
    if isinstance(key, str):
        return "str"
    if isinstance(key, bytes):
        return "bytes"
    raise IndexKeyError(f"Unsupported index key type: {type(key).__name__}")


def compare_keys(left: Value, right: Value) -> int:
    """Compare two validated keys of the same family, returning -1, 0, or 1."""
    if isinstance(left, bool) and isinstance(right, bool):
        return (left > right) - (left < right)
    if (
        isinstance(left, (int, float))
        and not isinstance(left, bool)
        and isinstance(right, (int, float))
        and not isinstance(right, bool)
    ):
        return (left > right) - (left < right)
    if isinstance(left, str) and isinstance(right, str):
        return (left > right) - (left < right)
    if isinstance(left, bytes) and isinstance(right, bytes):
        return (left > right) - (left < right)
    raise IndexKeyError(
        f"Cannot compare keys of types {type(left).__name__} and {type(right).__name__}"
    )


def key_in_bounds(
    key: Value,
    low: Value | None,
    high: Value | None,
    *,
    include_low: bool,
    include_high: bool,
) -> bool:
    """Return True when key falls inside the configured lower and upper bounds."""
    if low is not None:
        cmp_low = compare_keys(key, low)
        if cmp_low < 0 or (cmp_low == 0 and not include_low):
            return False
    if high is not None:
        cmp_high = compare_keys(key, high)
        if cmp_high > 0 or (cmp_high == 0 and not include_high):
            return False
    return True


def range_is_empty(
    low: Value | None,
    high: Value | None,
    *,
    include_low: bool,
    include_high: bool,
) -> bool:
    """Return True when the requested range cannot match any key."""
    if low is None or high is None:
        return False
    cmp_bounds = compare_keys(low, high)
    return cmp_bounds > 0 or (cmp_bounds == 0 and not (include_low and include_high))


@dataclass(frozen=True)
class Entry:
    """Single versioned put or tombstone record in the LSM tree."""

    key: Value
    record_id: RecordId | None
    op: OpKind
    seq: int

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Entry):
            return NotImplemented
        cmp = compare_keys(self.key, other.key)
        if cmp != 0:
            return cmp < 0
        return self.seq < other.seq


def encode_value(value: Value) -> list[str | int | float | bool | None]:
    """Encode a Value into a type-tagged JSON-safe list."""
    if value is None:
        return ["n", None]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["i", value]
    if isinstance(value, float):
        return ["f", value]
    if isinstance(value, str):
        return ["s", value]
    if isinstance(value, bytes):
        return ["b", base64.b64encode(value).decode("ascii")]
    raise IndexKeyError(f"Unsupported value type: {type(value).__name__}")


def decode_value(raw: list[object]) -> Value:
    """Decode a type-tagged list produced by encode_value back into a Value."""
    tag = raw[0]
    payload = raw[1]
    if tag == "n":
        return None
    if tag == "bool" and isinstance(payload, bool):
        return payload
    if tag == "i" and isinstance(payload, int) and not isinstance(payload, bool):
        return payload
    if tag == "f" and isinstance(payload, (int, float)) and not isinstance(payload, bool):
        return float(payload)
    if tag == "s" and isinstance(payload, str):
        return payload
    if tag == "b" and isinstance(payload, str):
        return base64.b64decode(payload.encode("ascii"))
    raise IndexKeyError(f"Corrupt encoded index value: {raw!r}")


def encode_entry(entry: Entry) -> str:
    """Serialize an Entry to a single compact JSON line."""
    rid_payload: list[int] | None = (
        [int(entry.record_id.page_id), int(entry.record_id.slot_id)]
        if entry.record_id is not None
        else None
    )
    record = [encode_value(entry.key), rid_payload, entry.op, entry.seq]
    return json.dumps(record, separators=(",", ":"))


def decode_entry(line: str) -> Entry:
    """Deserialize a compact JSON line produced by encode_entry."""
    raw_key, raw_rid, raw_op, raw_seq = json.loads(line)
    rid = (
        RecordId(page_id=PageId(int(raw_rid[0])), slot_id=SlotId(int(raw_rid[1])))
        if raw_rid is not None
        else None
    )
    return Entry(
        key=decode_value(raw_key),
        record_id=rid,
        op=cast(OpKind, raw_op),
        seq=int(raw_seq),
    )


def resolve_entries_for_key(entries: Iterable[Entry]) -> list[Entry]:
    """Return surviving put entries for one key ordered by sequence number.

    A key-level tombstone ('K') shadows every older entry whose seq <= max_key_del.
    Among newer entries, only the highest-seq operation per RecordId matters.
    """
    collected = list(entries)
    max_key_del = max((entry.seq for entry in collected if entry.op == "K"), default=-1)
    latest: dict[RecordId, Entry] = {}
    for entry in collected:
        if entry.op == "K" or entry.seq <= max_key_del or entry.record_id is None:
            continue
        prev = latest.get(entry.record_id)
        if prev is None or entry.seq > prev.seq:
            latest[entry.record_id] = entry

    live = [entry for entry in latest.values() if entry.op == "P" and entry.record_id is not None]
    live.sort(key=lambda entry: entry.seq)
    return live


def resolve_key_record_ids(entries: Iterable[Entry]) -> list[RecordId]:
    """Return live RecordIds for a single key in deterministic physical order."""
    rids = [
        entry.record_id for entry in resolve_entries_for_key(entries) if entry.record_id is not None
    ]
    rids.sort(key=lambda rid: (int(rid.page_id), int(rid.slot_id)))
    return rids


def iter_merged_key_groups(
    streams: Iterable[Iterator[Entry]],
) -> Iterator[tuple[Value, list[Entry]]]:
    """Merge sorted Entry streams and yield (key, entries) groups in key order."""
    current_key: Value | None = None
    group: list[Entry] = []

    for entry in heapq.merge(*streams):
        if current_key is None:
            current_key = entry.key
            group.append(entry)
        elif compare_keys(entry.key, current_key) == 0:
            group.append(entry)
        else:
            yield (current_key, group)
            current_key = entry.key
            group = [entry]

    if group and current_key is not None:
        yield (current_key, group)
