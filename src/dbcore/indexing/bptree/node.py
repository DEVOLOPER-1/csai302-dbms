"""Versioned binary B+ Tree pages and scalar keys; no application dependencies."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from struct import Struct

from dbcore.errors import IndexKeyError, PageCorruptedError
from dbcore.types import PageId, RecordId, SlotId, Value

type Key = int | float | str | bytes | bool

HEADER = Struct("<4sBqI")
U32 = Struct("<I")
POINTER = Struct("<q")
RID = Struct("<QQ")
FLOAT = Struct("<d")
MAGIC = b"BPT1"
INTERNAL, LEAF, POSTING, FREE = range(4)


def key_family(key: Value) -> str:
    """Match the index contract: comparable numeric, bool, string, or byte keys."""
    if isinstance(key, bool):
        return "bool"
    if isinstance(key, (int, float)):
        if isinstance(key, float) and math.isnan(key):
            raise IndexKeyError("NaN cannot be an index key")
        return "num"
    if isinstance(key, str):
        return "str"
    if isinstance(key, bytes):
        return "bytes"
    raise IndexKeyError("Index keys must be non-null comparable scalar values")


def compare(left: Key, right: Key) -> int:
    """Compare compatible keys without coercing bool to a numeric key."""
    if key_family(left) != key_family(right):
        raise IndexKeyError("Index keys must belong to the same comparison family")
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return (left > right) - (left < right)
    if isinstance(left, str) and isinstance(right, str):
        return (left > right) - (left < right)
    if isinstance(left, bytes) and isinstance(right, bytes):
        return (left > right) - (left < right)
    raise IndexKeyError("Incomparable keys")


def position(keys: list[Key], key: Key, *, right: bool = False) -> int:
    """Binary-search a node, choosing the right child for equal separators."""
    low, high = 0, len(keys)
    while low < high:
        mid = (low + high) // 2
        comparison = compare(keys[mid], key)
        if comparison < 0 or (right and comparison == 0):
            low = mid + 1
        else:
            high = mid
    return low


def encode_key(key: Key) -> bytes:
    """Encode typed keys, including arbitrary signed integers and raw bytes."""
    if isinstance(key, bool):
        return b"t" + bytes([key])
    if isinstance(key, int):
        raw = key.to_bytes(max(1, (key.bit_length() + 8) // 8), "little", signed=True)
        return b"i" + U32.pack(len(raw)) + raw
    if isinstance(key, float):
        return b"f" + FLOAT.pack(key)
    if isinstance(key, str):
        try:
            raw = key.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise IndexKeyError("String keys must be valid UTF-8") from exc
        return b"s" + U32.pack(len(raw)) + raw
    return b"b" + U32.pack(len(key)) + key


class Reader:
    """Bounded reader for a single fixed-size page."""

    def __init__(self, data: bytes, offset: int = HEADER.size) -> None:
        self.data = data
        self.offset = offset

    def take(self, size: int) -> bytes:
        if size < 0 or self.offset + size > len(self.data):
            raise PageCorruptedError("Truncated B+ Tree page")
        result = self.data[self.offset : self.offset + size]
        self.offset += size
        return result

    def key(self) -> Key:
        tag = self.take(1)
        if tag == b"t":
            raw = self.take(1)[0]
            if raw not in (0, 1):
                raise PageCorruptedError("Invalid boolean key")
            return bool(raw)
        if tag == b"f":
            value = FLOAT.unpack(self.take(FLOAT.size))[0]
            if math.isnan(value):
                raise PageCorruptedError("NaN key in B+ Tree page")
            return value
        if tag not in (b"i", b"s", b"b"):
            raise PageCorruptedError("Invalid B+ Tree key tag")
        size = U32.unpack(self.take(U32.size))[0]
        raw = self.take(size)
        if tag == b"i":
            if not raw:
                raise PageCorruptedError("Empty integer key")
            return int.from_bytes(raw, "little", signed=True)
        if tag == b"b":
            return raw
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PageCorruptedError("Invalid UTF-8 key") from exc

    def pointer(self) -> PageId | None:
        value = POINTER.unpack(self.take(POINTER.size))[0]
        if value < -1:
            raise PageCorruptedError("Invalid B+ Tree page pointer")
        return None if value == -1 else PageId(value)

    def rid(self) -> RecordId:
        page, slot = RID.unpack(self.take(RID.size))
        return RecordId(PageId(page), SlotId(slot))


@dataclass
class Node:
    """One detached page image; the buffer pool holds the authoritative bytes."""

    is_leaf: bool
    keys: list[Key] = field(default_factory=list)
    children: list[PageId] = field(default_factory=list)
    values: list[RecordId] = field(default_factory=list)
    overflow: list[PageId | None] = field(default_factory=list)
    next_leaf: PageId | None = None

    def encode(self) -> bytes:
        data = bytearray(
            HEADER.pack(
                MAGIC,
                LEAF if self.is_leaf else INTERNAL,
                -1 if self.next_leaf is None else self.next_leaf,
                len(self.keys),
            )
        )
        if self.is_leaf:
            if len(self.values) != len(self.keys) or len(self.overflow) != len(self.keys):
                raise PageCorruptedError("Invalid leaf entry counts")
            for key, rid, head in zip(self.keys, self.values, self.overflow, strict=True):
                data.extend(encode_key(key))
                data.extend(RID.pack(rid.page_id, rid.slot_id))
                data.extend(POINTER.pack(-1 if head is None else head))
        else:
            if len(self.children) != len(self.keys) + 1:
                raise PageCorruptedError("Invalid internal child count")
            for key in self.keys:
                data.extend(encode_key(key))
            for child in self.children:
                data.extend(POINTER.pack(child))
        return bytes(data)

    @classmethod
    def decode(cls, data: bytes) -> Node:
        kind, next_page, count = header(data)
        if kind not in (INTERNAL, LEAF):
            raise PageCorruptedError("Expected a B+ Tree node page")
        if count > len(data):
            raise PageCorruptedError("Invalid B+ Tree key count")
        node = cls(kind == LEAF, next_leaf=next_page)
        reader = Reader(data)
        for _ in range(count):
            node.keys.append(reader.key())
            if node.is_leaf:
                node.values.append(reader.rid())
                node.overflow.append(reader.pointer())
        if not node.is_leaf:
            for _ in range(count + 1):
                child = reader.pointer()
                if child is None:
                    raise PageCorruptedError("Internal child pointer is missing")
                node.children.append(child)
        try:
            if any(compare(a, b) >= 0 for a, b in zip(node.keys, node.keys[1:], strict=False)):
                raise PageCorruptedError("Unsorted B+ Tree keys")
        except IndexKeyError as exc:
            raise PageCorruptedError("Incompatible B+ Tree keys") from exc
        return node


def header(data: bytes) -> tuple[int, PageId | None, int]:
    if len(data) < HEADER.size:
        raise PageCorruptedError("Truncated B+ Tree page header")
    magic, kind, next_page, count = HEADER.unpack_from(data)
    if magic != MAGIC or next_page < -1:
        raise PageCorruptedError("Invalid B+ Tree page header")
    return kind, None if next_page == -1 else PageId(next_page), count


def encode_postings(records: list[RecordId], next_page: PageId | None) -> bytes:
    return HEADER.pack(
        MAGIC, POSTING, -1 if next_page is None else next_page, len(records)
    ) + b"".join(RID.pack(rid.page_id, rid.slot_id) for rid in records)


def decode_postings(data: bytes) -> tuple[list[RecordId], PageId | None]:
    kind, next_page, count = header(data)
    if kind != POSTING or count > (len(data) - HEADER.size) // RID.size:
        raise PageCorruptedError("Invalid posting-list page")
    reader = Reader(data)
    return [reader.rid() for _ in range(count)], next_page
