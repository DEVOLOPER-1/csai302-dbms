"""ARIES-style restart recovery: Analysis, Redo, Undo.

Run it after opening the log and tables, and before creating a ``TransactionManager``,
which copies the table contents when a table is registered::

    wal = WALManager(data_dir / "wal.log")
    ARIESRecoveryManager(wal, tables).recover()
    manager = TransactionManager(tables, wal=wal)

Log records are logical, so redo and undo set or remove whole rows by primary key.
Repeating that is harmless, which makes page LSNs unnecessary. The recovered tables are
written to new pages and published by one atomic catalog replacement; a crash before
that point leaves the previous files intact, and recovery starts over.
"""

from __future__ import annotations

import heapq
import time
from collections.abc import Mapping
from dataclasses import dataclass

from dbcore.catalog import Catalog
from dbcore.storage.table import TableStore
from dbcore.tx import TxnId
from dbcore.tx.wal import CHANGES, LSN, LogRecord, LogRecordType, WALError, WALManager
from dbcore.types import Record, Value


@dataclass(frozen=True)
class RecoveryReport:
    """What one recovery did.

    ``analysis_txns`` counts the transactions examined since the last checkpoint.
    ``winners`` committed and ``losers`` were rolled back by this run.
    """

    analysis_txns: int
    redo_applied: int
    undo_applied: int
    clrs_written: int
    duration_ms: float
    winners: tuple[TxnId, ...] = ()
    losers: tuple[TxnId, ...] = ()


@dataclass
class _Analysis:
    active: dict[TxnId, LSN]
    dirty: dict[str, LSN]
    winners: list[TxnId]
    seen: set[TxnId]


class ARIESRecoveryManager:
    """Restore tables to exactly the committed transactions in the log.

    ``tables`` maps logged names to stores that share one buffer pool and catalog.
    ``key_columns`` overrides a table's primary key, as ``register_table`` allows.
    """

    def __init__(
        self,
        wal: WALManager,
        tables: Mapping[str, TableStore],
        *,
        key_columns: Mapping[str, str] | None = None,
    ) -> None:
        self.wal = wal
        self.tables = dict(tables)
        self.key_columns: dict[str, str] = {}
        for name, table in self.tables.items():
            key = (key_columns or {}).get(name) or table.schema.primary_key
            if key is None or key not in table.schema.column_names():
                raise WALError(f"table {name!r} needs a primary key")
            self.key_columns[name] = key
        stores = list(self.tables.values())
        if any(
            store.buffer_pool is not stores[0].buffer_pool
            or store.catalog_path != stores[0].catalog_path
            for store in stores
        ):
            raise WALError("recovered tables must share one buffer pool and catalog")
        self._rows: dict[str, dict[Value, Record]] = {}

    def recover(self) -> RecoveryReport:
        """Run all three phases; safe to repeat after a crash at any point."""
        started = time.perf_counter()
        if not self.wal.recovery_required:  # A new log, or one that is already in use.
            return RecoveryReport(0, 0, 0, 0, (time.perf_counter() - started) * 1000)
        records = self.wal.read_all()
        analysis = self._analyze(records)
        missing = set(analysis.dirty) - set(self.tables)
        if missing:
            raise WALError(f"recovery needs table {min(missing)!r}")
        stored = {name: self._load(name) for name in analysis.dirty}
        self._rows = {name: dict(rows) for name, rows in stored.items()}
        redone = self._redo(records, analysis.dirty)
        undone = self._undo(records, analysis.active)
        self.wal.flush()  # Write-ahead: the CLRs must precede the pages they explain.
        self._publish({name for name, rows in stored.items() if rows != self._rows[name]})
        self.wal.finish_recovery()
        self._rows = {}
        return RecoveryReport(
            len(analysis.seen),
            redone,
            undone,
            undone,
            (time.perf_counter() - started) * 1000,
            tuple(analysis.winners),
            tuple(sorted(analysis.active)),
        )

    def _analyze(self, records: list[LogRecord]) -> _Analysis:
        """Find unfinished transactions and possibly stale tables from the last checkpoint."""
        result = _Analysis({}, {}, [], set())
        start = 0
        for index, record in enumerate(records):
            if record.record_type == LogRecordType.CHECKPOINT:
                start = index + 1
                result.active = dict(record.active_txns)
                result.dirty = dict(record.dirty_pages)
        result.seen = set(result.active)
        for record in records[start:]:
            result.seen.add(record.txn_id)
            if record.record_type in (LogRecordType.COMMIT, LogRecordType.ABORT):
                result.active.pop(record.txn_id, None)
                if record.record_type == LogRecordType.COMMIT:
                    result.winners.append(record.txn_id)
                continue
            result.active[record.txn_id] = record.lsn
            if record.table_name is not None:
                result.dirty.setdefault(record.table_name, record.lsn)
        return result

    def _load(self, name: str) -> dict[Value, Record]:
        key = self.key_columns[name]
        return {row[key]: row for _, row in self.tables[name].scan()}

    def _set(self, table: str, key: Value, image: Record | None) -> bool:
        """Make a row equal to ``image``; return whether that changed anything."""
        rows = self._rows[table]
        if rows.get(key) == image:
            return False
        if image is None:
            del rows[key]
        else:
            # Omitted nullable columns read back as NULL, so store them that way.
            names = self.tables[table].schema.column_names()
            row = {name: image.get(name) for name in names}
            if rows.get(key) == row:
                return False
            rows[key] = row
        return True

    def _redo(self, records: list[LogRecord], dirty: Mapping[str, LSN]) -> int:
        """Repeat history, including the changes and CLRs of losers, in log order."""
        applied = 0
        for record in records:
            table = record.table_name
            if (
                table is not None
                and (record.record_type in CHANGES or record.record_type == LogRecordType.CLR)
                and table in dirty
                and record.lsn >= dirty[table]
            ):
                applied += self._set(table, record.key, record.after_image)
        return applied

    def _undo(self, records: list[LogRecord], losers: Mapping[TxnId, LSN]) -> int:
        """Reverse losers' changes, newest first, logging a CLR for each."""
        by_lsn = {record.lsn: record for record in records}
        queue = [-lsn for lsn in losers.values()]
        heapq.heapify(queue)
        undone = 0
        while queue:
            lsn = LSN(-heapq.heappop(queue))
            record = by_lsn.get(lsn)
            if record is None:
                raise WALError(f"log record {lsn} is missing")
            if record.record_type == LogRecordType.CLR:
                following = record.undo_next_lsn  # Skip what was already undone.
            else:
                following = record.prev_lsn
                if record.record_type in CHANGES:
                    assert record.table_name is not None
                    self._set(record.table_name, record.key, record.before_image)
                    self.wal.append_clr(record)
                    undone += 1
            if following is None:
                self.wal.end_undo(record.txn_id)
            else:
                heapq.heappush(queue, -following)
        return undone

    def _publish(self, changed: set[str]) -> None:
        """Write changed tables to new pages and switch to them atomically."""
        if not self.tables:
            return
        previous = {name: list(self.tables[name].page_ids) for name in changed}
        first = next(iter(self.tables.values()))
        try:
            for name in changed:
                table = self.tables[name]
                table.page_ids = []
                table.insert_records(list(self._rows[name].values()))
            first.buffer_pool.flush_all()
            path = first.catalog_path
            catalog = Catalog.load(path) if path is not None else Catalog()
            for table in self.tables.values():
                catalog.register_table(table.schema, table.layout_name, table.page_ids)
            if path is not None:
                catalog.save(path)
        except BaseException:
            for name, page_ids in previous.items():
                self.tables[name].page_ids = page_ids
            raise
        for table in self.tables.values():
            table.catalog = catalog


__all__ = ["ARIESRecoveryManager", "RecoveryReport"]
