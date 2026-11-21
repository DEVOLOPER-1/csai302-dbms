"""Immutable sorted string table (SSTable) reader, writer, and compaction merge."""

from __future__ import annotations

import json
import os
import struct
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from dbcore.indexing.lsm.codec import (
    Entry,
    compare_keys,
    decode_entry,
    decode_value,
    encode_entry,
    encode_value,
    iter_merged_key_groups,
    key_in_bounds,
    resolve_entries_for_key,
)
from dbcore.types import Value

FOOTER_OFFSET_STRUCT = struct.Struct("<Q")
SPARSE_STRIDE = 16


@dataclass(frozen=True)
class SSTableMeta:
    """Metadata stored in an SSTable footer."""

    table_id: int
    min_key: Value
    max_key: Value
    entry_count: int
    data_end: int
    sparse_index: tuple[tuple[Value, int], ...]


class SSTable:
    """Immutable on-disk sorted index segment with a sparse key offset index."""

    def __init__(self, path: Path, meta: SSTableMeta) -> None:
        self.path = path
        self.meta = meta

    @property
    def table_id(self) -> int:
        """Numeric SSTable identifier assigned monotonically at write time."""
        return self.meta.table_id

    @classmethod
    def write(cls, path: Path, table_id: int, entries: Sequence[Entry]) -> SSTable:
        """Write sorted entries atomically to disk and return an opened SSTable."""
        if not entries:
            raise ValueError("Cannot write an empty SSTable")

        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = path.with_suffix(".sst.tmp")
        sparse_raw: list[tuple[Value, int]] = []
        sparse_encoded: list[list[object]] = []

        with tmp_path.open("wb") as handle:
            for idx, entry in enumerate(entries):
                offset = handle.tell()
                if idx % SPARSE_STRIDE == 0:
                    sparse_raw.append((entry.key, offset))
                    sparse_encoded.append([encode_value(entry.key), offset])
                handle.write((encode_entry(entry) + "\n").encode("utf-8"))

            data_end = handle.tell()
            footer_obj = {
                "table_id": table_id,
                "min_key": encode_value(entries[0].key),
                "max_key": encode_value(entries[-1].key),
                "entry_count": len(entries),
                "data_end": data_end,
                "sparse_index": sparse_encoded,
            }
            footer_bytes = json.dumps(footer_obj, separators=(",", ":")).encode("utf-8")
            handle.write(footer_bytes)
            handle.write(FOOTER_OFFSET_STRUCT.pack(data_end))
            handle.flush()

        os.replace(tmp_path, path)
        meta = SSTableMeta(
            table_id=table_id,
            min_key=entries[0].key,
            max_key=entries[-1].key,
            entry_count=len(entries),
            data_end=data_end,
            sparse_index=tuple(sparse_raw),
        )
        return cls(path=path, meta=meta)

    @classmethod
    def open(cls, path: Path) -> SSTable:
        """Load footer metadata and sparse offsets without reading data rows."""
        file_size = path.stat().st_size
        with path.open("rb") as handle:
            handle.seek(file_size - FOOTER_OFFSET_STRUCT.size)
            (data_end,) = FOOTER_OFFSET_STRUCT.unpack(handle.read(FOOTER_OFFSET_STRUCT.size))
            handle.seek(data_end)
            footer_len = file_size - FOOTER_OFFSET_STRUCT.size - data_end
            footer = json.loads(handle.read(footer_len).decode("utf-8"))

        sparse = tuple(
            (decode_value(pair[0]), int(pair[1])) for pair in footer.get("sparse_index", [])
        )
        meta = SSTableMeta(
            table_id=int(footer["table_id"]),
            min_key=decode_value(footer["min_key"]),
            max_key=decode_value(footer["max_key"]),
            entry_count=int(footer["entry_count"]),
            data_end=int(footer["data_end"]),
            sparse_index=sparse,
        )
        return cls(path=path, meta=meta)

    def size_bytes(self) -> int:
        """Return total SSTable file size on disk in bytes."""
        return self.path.stat().st_size if self.path.exists() else 0

    def get_entries(self, key: Value) -> list[Entry]:
        """Return all entries matching an exact key by seeking via the sparse index."""
        if compare_keys(key, self.meta.min_key) < 0 or compare_keys(key, self.meta.max_key) > 0:
            return []

        start_offset = self._seek_offset_for_key(key)
        matches: list[Entry] = []
        with self.path.open("rb") as handle:
            handle.seek(start_offset)
            while handle.tell() < self.meta.data_end:
                raw_line = handle.readline()
                if not raw_line:
                    break
                entry = decode_entry(raw_line.decode("utf-8"))
                cmp = compare_keys(entry.key, key)
                if cmp < 0:
                    continue
                if cmp > 0:
                    break
                matches.append(entry)
        return matches

    def iter_range(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[Entry]:
        """Stream entries inside [low, high], skipping this SSTable when disjoint."""
        if high is not None:
            cmp_min = compare_keys(self.meta.min_key, high)
            if cmp_min > 0 or (cmp_min == 0 and not include_high):
                return
        if low is not None:
            cmp_max = compare_keys(self.meta.max_key, low)
            if cmp_max < 0 or (cmp_max == 0 and not include_low):
                return

        start_offset = self._seek_offset_for_key(low) if low is not None else 0
        with self.path.open("rb") as handle:
            handle.seek(start_offset)
            while handle.tell() < self.meta.data_end:
                raw_line = handle.readline()
                if not raw_line:
                    break
                entry = decode_entry(raw_line.decode("utf-8"))
                if high is not None:
                    cmp_high = compare_keys(entry.key, high)
                    if cmp_high > 0 or (cmp_high == 0 and not include_high):
                        break
                if key_in_bounds(
                    entry.key,
                    low,
                    high,
                    include_low=include_low,
                    include_high=include_high,
                ):
                    yield entry

    def iter_all(self) -> Iterator[Entry]:
        """Stream every entry in sorted (key, seq) order."""
        return self.iter_range()

    def _seek_offset_for_key(self, target: Value) -> int:
        if not self.meta.sparse_index:
            return 0
        lo = 0
        hi = len(self.meta.sparse_index) - 1
        best = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            mid_key, mid_offset = self.meta.sparse_index[mid]
            # Start strictly before the target so a duplicate run is never skipped.
            if compare_keys(mid_key, target) < 0:
                best = mid_offset
                lo = mid + 1
            else:
                hi = mid - 1
        return best


def merge_sstables_for_compaction(tables: Sequence[SSTable]) -> list[Entry]:
    """Merge sorted SSTables into compacted live put entries without tombstones."""
    result: list[Entry] = []
    for _, group in iter_merged_key_groups(table.iter_all() for table in tables):
        result.extend(resolve_entries_for_key(group))
    return result
