"""Durable write-ahead log implementing ``WALProtocol`` from ``dbcore.tx``.

Records are logical: they hold a row's primary key and its full before and after
images. Each line of the file is ``<crc32> <json>``. ``append`` only buffers, and
``flush_to`` writes and fsyncs, so a transaction is durable once its COMMIT is flushed.

Rolling back logs one compensation record (CLR) per change *before* the ABORT record.
Recovery can then replay the log in order without undoing an aborted change over the
top of a later committed one.
"""

from __future__ import annotations

import base64
import json
import os
import threading
import zlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, NewType, Self

from dbcore.errors import StorageError
from dbcore.security import EncryptionHook
from dbcore.storage.disk import DiskManager
from dbcore.tx import TxnId
from dbcore.types import PageId, Record, Value

LSN = NewType("LSN", int)


class WALError(StorageError):
    """The log is damaged, failed to reach disk, or is used out of order."""


class LogRecordType(StrEnum):
    BEGIN = "BEGIN"
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    COMMIT = "COMMIT"
    ABORT = "ABORT"
    CLR = "CLR"
    CHECKPOINT = "CHECKPOINT"


CHANGES = frozenset({LogRecordType.INSERT, LogRecordType.UPDATE, LogRecordType.DELETE})


def _pack(value: Value) -> Any:
    return {"base64": base64.b64encode(value).decode()} if isinstance(value, bytes) else value


def _unpack(value: Any) -> Value:
    return base64.b64decode(value["base64"]) if isinstance(value, dict) else value


def _pack_row(row: Record | None) -> Any:
    return None if row is None else {name: _pack(value) for name, value in row.items()}


def _unpack_row(row: Any) -> Record | None:
    return None if row is None else {name: _unpack(value) for name, value in row.items()}


@dataclass(frozen=True)
class LogRecord:
    """One log entry.

    ``prev_lsn`` links a transaction's records backwards. A CLR's ``after_image`` is the
    restored row and its ``undo_next_lsn`` is the next record still to be undone.
    ``durable_lsn`` is how much of the log was already synced when this was appended.
    ``active_txns`` (transaction -> last LSN) and ``dirty_pages`` (table -> first LSN
    whose change can be missing on disk) are set on checkpoints.
    """

    lsn: LSN
    txn_id: TxnId
    record_type: LogRecordType
    prev_lsn: LSN | None = None
    table_name: str | None = None
    key: Value = None
    page_id: int | None = None
    before_image: Record | None = None
    after_image: Record | None = None
    undo_next_lsn: LSN | None = None
    durable_lsn: LSN = LSN(0)
    active_txns: dict[TxnId, LSN] = field(default_factory=dict)
    dirty_pages: dict[str, LSN] = field(default_factory=dict)

    def _payload(self) -> bytes:
        document = {
            "lsn": self.lsn,
            "txn": self.txn_id,
            "type": self.record_type.value,
            "prev": self.prev_lsn,
            "table": self.table_name,
            "key": _pack(self.key),
            "page": self.page_id,
            "before": _pack_row(self.before_image),
            "after": _pack_row(self.after_image),
            "undo_next": self.undo_next_lsn,
            "durable": self.durable_lsn,
        }
        if self.record_type == LogRecordType.CHECKPOINT:
            document["active"] = list(self.active_txns.items())
            document["dirty"] = self.dirty_pages
        return json.dumps(document, separators=(",", ":")).encode()

    @property
    def checksum(self) -> int:
        """CRC32 of the serialized record."""
        return zlib.crc32(self._payload())

    def encode(self) -> bytes:
        """Serialize to one checksummed line."""
        payload = self._payload()
        return b"%08x %b\n" % (zlib.crc32(payload), payload)

    @classmethod
    def decode(cls, line: bytes) -> LogRecord | None:
        """Parse a line without its newline; None means it is torn or corrupt."""
        try:
            if line[8:9] != b" " or int(line[:8], 16) != zlib.crc32(line[9:]):
                return None
            item = json.loads(line[9:])
            return cls(
                item["lsn"],
                item["txn"],
                LogRecordType(item["type"]),
                item["prev"],
                item["table"],
                _unpack(item["key"]),
                item["page"],
                _unpack_row(item["before"]),
                _unpack_row(item["after"]),
                item["undo_next"],
                item["durable"],
                {txn: lsn for txn, lsn in item.get("active", [])},
                item.get("dirty", {}),
            )
        except ValueError, KeyError, TypeError:
            return None


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@dataclass
class _Active:
    """An unfinished transaction and its changes that are not yet undone."""

    first_lsn: LSN
    last_lsn: LSN
    changes: list[LogRecord] = field(default_factory=list)


class WALManager:
    """Append-only log shared by one ``TransactionManager``. Thread-safe.

    Reopening a log that has records sets ``recovery_required``; until
    ``ARIESRecoveryManager.recover`` has run, new transactions are refused. A failed
    write or fsync also stops the log for good, because the state of the file is then
    unknown: reopen it and recover.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._lock = threading.RLock()
        self._pending: list[tuple[LogRecord, bytes]] = []
        self._active: dict[TxnId, _Active] = {}
        self._dirty: dict[str, LSN] = {}
        self._failed = False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        records, self.discarded_bytes = self._read_file()
        if self.discarded_bytes:
            with open(self.path, "r+b") as stream:
                stream.truncate(self.path.stat().st_size - self.discarded_bytes)
                os.fsync(stream.fileno())
        self._last = records[-1].lsn if records else LSN(0)
        self._flushed = self._last
        self.recovery_required = bool(records)
        for record in records:
            self._track(record)
        self._file = open(self.path, "ab", buffering=0)  # noqa: SIM115 -- owned until close().
        _sync_directory(self.path.parent)

    @property
    def last_lsn(self) -> LSN:
        """The newest record, buffered or not."""
        return self._last

    @property
    def flushed_lsn(self) -> LSN:
        """The newest record known to be on disk."""
        return self._flushed

    def _read_file(self) -> tuple[list[LogRecord], int]:
        """Return the intact records and the size of the torn tail.

        A crash can only damage records that were never confirmed as synced. If a later
        intact record says the damaged one had been synced, the file is corrupt.
        """
        if not self.path.exists():
            return [], 0
        *lines, tail = self.path.read_bytes().split(b"\n")
        records: list[LogRecord] = []
        for number, line in enumerate(lines):
            record = LogRecord.decode(line)
            if record is None or (records and record.lsn != records[-1].lsn + 1):
                lost = records[-1].lsn + 1 if records else 1
                for later in map(LogRecord.decode, lines[number:]):
                    if later is not None and later.durable_lsn >= lost:
                        raise WALError(f"log {self.path} is corrupt at LSN {lost}")
                return records, sum(len(rest) + 1 for rest in lines[number:]) + len(tail)
            records.append(record)
        return records, len(tail)

    def _track(self, record: LogRecord) -> None:
        """Update the active-transaction and dirty tables for one record."""
        kind = record.record_type
        if kind == LogRecordType.CHECKPOINT:
            self._dirty = dict(record.dirty_pages)
            return
        if kind in (LogRecordType.COMMIT, LogRecordType.ABORT):
            self._active.pop(record.txn_id, None)
            return
        if kind == LogRecordType.BEGIN or record.txn_id not in self._active:
            self._active[record.txn_id] = _Active(record.lsn, record.lsn)
        active = self._active[record.txn_id]
        active.last_lsn = record.lsn
        if record.table_name is not None:
            self._dirty.setdefault(record.table_name, record.lsn)
        if kind in CHANGES:
            active.changes.append(record)
        elif kind == LogRecordType.CLR:
            while active.changes and active.changes[-1].lsn > (record.undo_next_lsn or 0):
                active.changes.pop()

    def _usable(self) -> None:
        if self._failed:
            raise WALError("the log failed to reach disk; reopen it and run recovery")

    def _add(self, txn_id: TxnId, kind: LogRecordType, **fields: Any) -> LogRecord:
        self._usable()
        active = self._active.get(txn_id)
        record = LogRecord(
            LSN(self._last + 1),
            txn_id,
            kind,
            active.last_lsn if active is not None else None,
            durable_lsn=self._flushed,
            **fields,
        )
        self._pending.append((record, record.encode()))
        self._last = record.lsn
        self._track(record)
        return record

    def append(
        self,
        *,
        txn_id: TxnId,
        record_type: str,
        table_name: str | None = None,
        key: Value = None,
        before_image: Record | None = None,
        after_image: Record | None = None,
        page_id: int | None = None,
    ) -> int:
        """Buffer one record and return its LSN; ABORT first logs the rollback's CLRs."""
        kind = LogRecordType(record_type)
        with self._lock:
            self._usable()
            if self.recovery_required:
                raise WALError("run ARIESRecoveryManager.recover() before new transactions")
            if kind in (LogRecordType.CLR, LogRecordType.CHECKPOINT):
                raise WALError(f"{kind} records are written by the log itself")
            if (kind == LogRecordType.BEGIN) == (txn_id in self._active):
                raise WALError(f"{kind} is out of order for transaction {txn_id}")
            if kind in CHANGES and (
                table_name is None
                or key is None
                or (before_image is None) != (kind == LogRecordType.INSERT)
                or (after_image is None) != (kind == LogRecordType.DELETE)
            ):
                raise WALError(f"{kind} needs a table, a key, and matching row images")
            if kind == LogRecordType.ABORT:
                for change in reversed(list(self._active[txn_id].changes)):
                    self.append_clr(change)
            return self._add(
                txn_id,
                kind,
                table_name=table_name,
                key=key,
                page_id=page_id,
                before_image=None if before_image is None else dict(before_image),
                after_image=None if after_image is None else dict(after_image),
            ).lsn

    def append_clr(self, undone: LogRecord) -> LSN:
        """Log that ``undone`` was reversed, so it is never undone again."""
        with self._lock:
            return self._add(
                undone.txn_id,
                LogRecordType.CLR,
                table_name=undone.table_name,
                key=undone.key,
                page_id=undone.page_id,
                after_image=undone.before_image,
                undo_next_lsn=undone.prev_lsn,
            ).lsn

    def end_undo(self, txn_id: TxnId) -> LSN:
        """Log ABORT for a transaction that recovery has completely undone."""
        with self._lock:
            return self._add(txn_id, LogRecordType.ABORT).lsn

    def flush_to(self, lsn: int) -> None:
        """Return once every record up to ``lsn`` is on disk."""
        with self._lock:
            if lsn > self._last:
                raise WALError(f"LSN {lsn} has not been written")
            if lsn <= self._flushed:
                return
            self._usable()
            data = memoryview(b"".join(line for _, line in self._pending))
            try:
                while data:
                    data = data[self._file.write(data) :]
                os.fsync(self._file.fileno())
            except BaseException:
                self._failed = True
                raise
            self._pending.clear()
            self._flushed = self._last

    def flush(self) -> None:
        """Sync every buffered record."""
        self.flush_to(self._last)

    def checkpoint(
        self,
        active_txns: Mapping[TxnId, LSN] | None = None,
        dirty_pages: Mapping[str, LSN] | None = None,
    ) -> LSN:
        """Durably record where recovery may start.

        By default both tables come from the log itself, and every table changed since
        the last checkpoint counts as dirty. Pass ``dirty_pages={}`` only when all
        finished transactions are known to be on disk. Transactions the log knows to be
        unfinished are always included, whatever is passed.
        """
        with self._lock:
            self._usable()
            if self.recovery_required:
                raise WALError("run ARIESRecoveryManager.recover() before a checkpoint")
            dirty = dict(self._dirty if dirty_pages is None else dirty_pages)
            active = dict(active_txns or {})
            for txn_id, transaction in self._active.items():
                active[txn_id] = transaction.last_lsn
                for change in transaction.changes:
                    table = change.table_name
                    assert table is not None
                    dirty[table] = min(dirty.get(table, change.lsn), change.lsn)
            record = self._add(
                TxnId(0), LogRecordType.CHECKPOINT, active_txns=active, dirty_pages=dirty
            )
            self.flush()
            return record.lsn

    def finish_recovery(self) -> LSN:
        """Accept new transactions, now that every table is on disk."""
        with self._lock:
            if self._active:
                raise WALError("recovery left unfinished transactions")
            self.recovery_required = False
            return self.checkpoint(dirty_pages={})

    def read_all(self) -> list[LogRecord]:
        """Return every record in order, including buffered ones."""
        with self._lock:
            self._usable()
            return self._read_file()[0] + [record for record, _ in self._pending]

    def truncate_safe(self) -> int:
        """Drop records that recovery can no longer need; return how many."""
        with self._lock:
            self.flush()
            records = self.read_all()
            checkpoint = next(
                (r for r in reversed(records) if r.record_type == LogRecordType.CHECKPOINT), None
            )
            if checkpoint is None:
                return 0
            first = min(
                [
                    checkpoint.lsn,
                    *checkpoint.dirty_pages.values(),
                    *(transaction.first_lsn for transaction in self._active.values()),
                ]
            )
            kept = [record for record in records if record.lsn >= first]
            if len(kept) == len(records):
                return 0
            temporary = self.path.with_name(self.path.name + ".tmp")
            with open(temporary, "wb") as stream:
                stream.writelines(record.encode() for record in kept)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.replace(temporary, self.path)
                self._file.close()
                self._file = open(self.path, "ab", buffering=0)  # noqa: SIM115
                _sync_directory(self.path.parent)
            except BaseException:
                self._failed = True
                raise
            return len(records) - len(kept)

    def close(self) -> None:
        """Sync buffered records, unless the log has failed, and close the file."""
        with self._lock:
            if self._file.closed:
                return
            try:
                if not self._failed:
                    self.flush()
            finally:
                self._failed = True
                self._file.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


class WALDiskManager(DiskManager):
    """A page file that syncs the whole log before writing any page.

    This enforces the write-ahead rule for every page write, evictions included, no
    matter which component caused it.
    """

    def __init__(
        self,
        file_path: Path,
        wal: WALManager,
        page_size: int = 4096,
        encryption_hook: EncryptionHook | None = None,
    ) -> None:
        super().__init__(file_path, page_size, encryption_hook)
        self.wal = wal

    def write_page(self, page_id: PageId, data: bytes) -> None:
        self.wal.flush()
        super().write_page(page_id, data)


__all__ = [
    "LSN",
    "LogRecord",
    "LogRecordType",
    "WALDiskManager",
    "WALError",
    "WALManager",
]
