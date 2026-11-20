"""Log-Structured Merge (LSM) Tree index package for write-heavy workloads (Milestone M2)."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path
from types import TracebackType

from dbcore.errors import IndexKeyError
from dbcore.indexing.lsm.codec import (
    Entry,
    iter_merged_key_groups,
    key_family,
    range_is_empty,
    resolve_key_record_ids,
)
from dbcore.indexing.lsm.memtable import MemTable, WriteAheadLog
from dbcore.indexing.lsm.sstable import SSTable, merge_sstables_for_compaction
from dbcore.types import RecordId, Value

MANIFEST_NAME = "manifest.json"
WAL_NAME = "memtable.wal"


class LSMTreeIndex:
    """Write-oriented LSM Tree index matching Index (Milestone M2)."""

    def __init__(
        self,
        data_dir: Path,
        *,
        memtable_limit: int = 1024,
        compaction_threshold: int = 4,
    ) -> None:
        if memtable_limit < 1:
            raise ValueError("memtable_limit must be at least 1")
        if compaction_threshold < 2:
            raise ValueError("compaction_threshold must be at least 2")

        self.data_dir = Path(data_dir)
        self.memtable_limit = memtable_limit
        self.compaction_threshold = compaction_threshold
        self.data_dir.mkdir(parents=True, exist_ok=True)

        self._memtable = MemTable()
        self._wal = WriteAheadLog(self.data_dir / WAL_NAME)
        self._sstables: list[SSTable] = []
        self._next_table_id = 1
        self._next_seq = 1
        self._max_flushed_seq = 0
        self._key_family: str | None = None

        self._load_state()

    @property
    def sstable_count(self) -> int:
        """Number of immutable SSTables currently active on disk."""
        return len(self._sstables)

    def insert(self, key: Value, record_id: RecordId) -> None:
        """Append a key-RecordId entry to the WAL and active MemTable."""
        self._check_key_family(key, bind=True)

        entry = Entry(key=key, record_id=record_id, op="P", seq=self._allocate_seq())
        self._wal.append(entry)
        self._memtable.put(entry)
        if self._memtable.size >= self.memtable_limit:
            self.flush()

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        """Write a tombstone entry for a key or key/RecordId pair."""
        self._check_key_family(key)
        live = self.search(key)
        if not live:
            return False
        if record_id is not None and record_id not in live:
            return False

        op = "K" if record_id is None else "D"
        entry = Entry(key=key, record_id=record_id, op=op, seq=self._allocate_seq())
        self._wal.append(entry)
        self._memtable.put(entry)
        if self._memtable.size >= self.memtable_limit:
            self.flush()
        return True

    def search(self, key: Value) -> list[RecordId]:
        """Lookup a key across the active MemTable and all immutable SSTables."""
        self._check_key_family(key)
        if self._key_family is None:
            return []

        entries = self._memtable.get_entries(key)
        for table in self._sstables:
            entries.extend(table.get_entries(key))
        return resolve_key_record_ids(entries)

    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        """Merge-scan entries across MemTable and SSTables for a key range."""
        low_family = self._check_key_family(low) if low is not None else None
        high_family = self._check_key_family(high) if high is not None else None
        if low_family is not None and high_family is not None and low_family != high_family:
            raise IndexKeyError(
                f"Range bounds must share key family, got {low_family!r} and {high_family!r}"
            )
        if self._key_family is None or range_is_empty(
            low, high, include_low=include_low, include_high=include_high
        ):
            return iter(())
        return self._scan_stream(low, high, include_low=include_low, include_high=include_high)

    def flush(self) -> None:
        """Persist the active MemTable into a sorted SSTable and truncate the WAL."""
        if self._memtable.is_empty():
            return

        entries = self._memtable.sorted_entries()
        table_id = self._next_table_id
        self._next_table_id += 1

        sst_path = self.data_dir / f"sst_{table_id:06d}.sst"
        sst = SSTable.write(sst_path, table_id, entries)
        # Keep SSTables ordered newest-first for searches.
        self._sstables.insert(0, sst)
        self._max_flushed_seq = max(self._max_flushed_seq, *(entry.seq for entry in entries))

        self._write_manifest()
        self._memtable.clear()
        self._wal.truncate()

        if len(self._sstables) >= self.compaction_threshold:
            self.compact()

    def compact(self) -> None:
        """Merge all current SSTables into one clean SSTable without tombstones."""
        if not self._sstables:
            return

        old_tables = list(self._sstables)
        surviving = merge_sstables_for_compaction(old_tables)
        if surviving:
            table_id = self._next_table_id
            self._next_table_id += 1
            compacted = SSTable.write(
                self.data_dir / f"sst_{table_id:06d}.sst",
                table_id,
                surviving,
            )
            self._sstables = [compacted]
        else:
            self._sstables = []

        # Persist the new manifest before unlinking superseded SSTables.
        self._write_manifest()
        live_paths = {table.path for table in self._sstables}
        for old in old_tables:
            if old.path not in live_paths and old.path.exists():
                old.path.unlink()

    def disk_size_bytes(self) -> int:
        """Return total byte footprint of manifest, WAL, and active SSTables on disk."""
        manifest_path = self.data_dir / MANIFEST_NAME
        manifest_bytes = manifest_path.stat().st_size if manifest_path.exists() else 0
        sst_bytes = sum(table.size_bytes() for table in self._sstables)
        return manifest_bytes + self._wal.size_bytes() + sst_bytes

    def close(self) -> None:
        """Close the WAL file handle without discarding durable state."""
        self._wal.close()

    def __enter__(self) -> LSMTreeIndex:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def _scan_stream(
        self,
        low: Value | None,
        high: Value | None,
        *,
        include_low: bool,
        include_high: bool,
    ) -> Iterator[tuple[Value, RecordId]]:
        iterators: list[Iterator[Entry]] = [
            self._memtable.iter_range(low, high, include_low=include_low, include_high=include_high)
        ]
        for table in self._sstables:
            iterators.append(
                table.iter_range(low, high, include_low=include_low, include_high=include_high)
            )

        for key, group in iter_merged_key_groups(iterators):
            for rid in resolve_key_record_ids(group):
                yield (key, rid)

    def _allocate_seq(self) -> int:
        seq = self._next_seq
        self._next_seq += 1
        return seq

    def _check_key_family(self, key: Value, *, bind: bool = False) -> str:
        family = key_family(key)
        if self._key_family is None:
            if bind:
                self._key_family = family
        elif self._key_family != family:
            raise IndexKeyError(
                f"Key family mismatch: expected {self._key_family!r}, got {family!r}"
            )
        return family

    def _manifest_path(self) -> Path:
        return self.data_dir / MANIFEST_NAME

    def _write_manifest(self) -> None:
        manifest_path = self._manifest_path()
        tmp_path = manifest_path.with_suffix(".json.tmp")
        payload = {
            "next_table_id": self._next_table_id,
            "next_seq": self._next_seq,
            "max_flushed_seq": self._max_flushed_seq,
            "key_family": self._key_family,
            "sstables": [table.path.name for table in self._sstables],
        }
        tmp_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, manifest_path)

    def _load_state(self) -> None:
        manifest_path = self._manifest_path()
        if manifest_path.exists():
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))
            self._next_table_id = int(payload.get("next_table_id", 1))
            self._next_seq = int(payload.get("next_seq", 1))
            self._max_flushed_seq = int(payload.get("max_flushed_seq", 0))
            raw_family = payload.get("key_family")
            self._key_family = str(raw_family) if raw_family is not None else None
            for name in payload.get("sstables", []):
                self._sstables.append(SSTable.open(self.data_dir / str(name)))

        for entry in self._wal.replay():
            if entry.seq <= self._max_flushed_seq:
                continue
            self._check_key_family(entry.key, bind=True)
            self._memtable.put(entry)
            if entry.seq >= self._next_seq:
                self._next_seq = entry.seq + 1


__all__ = ["LSMTreeIndex"]
