"""Thread-safe MVCC with conservative serializable validation and COW checkpoints.

One manager owns the registered stores. Direct out-of-manager writes and multiple
process writers are unsupported. Optional WAL provides the durable decision for
#30 recovery; WAL errors after a durable decision poison the manager, never abort
an already committed transaction. Old versions are retained while this manager
lives. Copy-on-write snapshots favor clear correctness over write throughput.
"""

from __future__ import annotations

import os
import tempfile
import threading
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from dbcore.catalog import Catalog
from dbcore.storage.table import TableStore
from dbcore.tx import (
    IsolationLevel,
    LockManagerProtocol,
    SerializationError,
    TransactionError,
    TxnId,
    TxnState,
    WALProtocol,
)
from dbcore.types import Record, Value


@dataclass
class VersionedRecord:
    xmin: TxnId
    xmax: TxnId | None
    payload: Record | None
    prev_version: VersionedRecord | None = None

    @property
    def data(self) -> Record | None:
        return self.payload


@dataclass(frozen=True)
class Snapshot:
    txn_id: TxnId
    active_txns: frozenset[TxnId]
    next_txn_id: int
    commit_sequence: int = 0


def is_visible(
    version: VersionedRecord,
    snapshot: Snapshot,
    committed_set: set[TxnId],
) -> bool:
    """Snapshot visibility by transaction boundary and captured active IDs."""

    def visible_id(tid: TxnId) -> bool:
        return tid == snapshot.txn_id or (
            tid in committed_set and tid < snapshot.next_txn_id and tid not in snapshot.active_txns
        )

    return visible_id(version.xmin) and (version.xmax is None or not visible_id(version.xmax))


@dataclass
class Transaction:
    id: TxnId
    isolation: IsolationLevel
    snapshot: Snapshot
    state: TxnState = TxnState.ACTIVE
    reads: set[tuple[str, Value]] = field(default_factory=set)
    scans: set[str] = field(default_factory=set)
    writes: set[tuple[str, Value]] = field(default_factory=set)


class MVCCStore:
    """Version chains indexed by logical (table, primary-key) addresses."""

    def __init__(self) -> None:
        self.versions: dict[tuple[str, Value], VersionedRecord] = {}

    def visible(
        self,
        address: tuple[str, Value],
        snapshot: Snapshot,
        committed: set[TxnId],
    ) -> VersionedRecord | None:
        version = self.versions.get(address)
        while version is not None:
            if is_visible(version, snapshot, committed):
                return version
            version = version.prev_version
        return None


class TransactionManager:
    def __init__(
        self,
        tables: Mapping[str, TableStore] | None = None,
        *,
        wal: WALProtocol | None = None,
        lock_manager: LockManagerProtocol | None = None,
    ) -> None:
        self.store = MVCCStore()
        self.wal, self.lock_manager = wal, lock_manager
        self.tables: dict[str, TableStore] = {}
        self.key_columns: dict[str, str] = {}
        self._mutex = threading.RLock()
        self._next = 1
        self._counter_path: Path | None = None
        self._sequence = 0
        self._committed: set[TxnId] = {TxnId(0)}
        self._transactions: dict[TxnId, Transaction] = {}
        self._last_change: dict[tuple[str, Value], int] = {}
        self._table_change: dict[str, int] = {}
        self._poisoned = False
        for name, table in (tables or {}).items():
            self.register_table(name, table)

    def register_table(self, name: str, table: TableStore, key_column: str | None = None) -> None:
        with self._mutex:
            if any(t.state == TxnState.ACTIVE for t in self._transactions.values()):
                raise TransactionError("Register tables before beginning transactions")
            if name in self.tables:
                raise TransactionError("Table already registered")
            key = key_column or table.schema.primary_key
            if key is None or key not in table.schema.column_names():
                raise TransactionError("A valid logical primary key is required")
            if self.tables:
                first = next(iter(self.tables.values()))
                if (
                    first.buffer_pool is not table.buffer_pool
                    or first.catalog_path != table.catalog_path
                ):
                    raise TransactionError("Atomic checkpoint requires one shared pool and catalog")
            initial: dict[tuple[str, Value], VersionedRecord] = {}
            for _, row in table.scan():
                value = row[key]
                self._validate_key(value)
                address = (name, value)
                if address in initial:
                    raise TransactionError("Duplicate primary key in stored table")
                initial[address] = VersionedRecord(TxnId(0), None, dict(row))
            self.store.versions.update(initial)
            self.tables[name], self.key_columns[name] = table, key
            if table.catalog_path is not None:
                self._counter_path = table.catalog_path.parent / "mvcc-next-txn-id"
                if self._counter_path.exists():
                    self._next = max(self._next, int(self._counter_path.read_text()))

    @staticmethod
    def _validate_key(key: Value) -> None:
        if key is None or isinstance(key, (bool, float)):
            raise TransactionError("Logical key must be a non-NULL integer, string, or bytes")

    def _active(self, txn: Transaction) -> None:
        if self._poisoned:
            raise TransactionError("Durable commit needs recovery; reopen after WAL recovery")
        if self._transactions.get(txn.id) is not txn or txn.state != TxnState.ACTIVE:
            raise TransactionError("Transaction is not active on this manager")

    def _snapshot(self, tid: TxnId) -> Snapshot:
        return Snapshot(
            tid,
            frozenset(
                t.id
                for t in self._transactions.values()
                if t.state == TxnState.ACTIVE and t.id != tid
            ),
            self._next,
            self._sequence,
        )

    def begin(self, isolation: IsolationLevel = IsolationLevel.READ_COMMITTED) -> Transaction:
        with self._mutex:
            if self._poisoned:
                raise TransactionError("Recovery required")
            isolation = IsolationLevel(isolation)
            tid = TxnId(self._next)
            self._next += 1
            self._reserve_id()
            txn = Transaction(tid, isolation, self._snapshot(tid))
            self._log(txn, "BEGIN")
            self._transactions[tid] = txn
            return txn

    def _reserve_id(self) -> None:
        # IDs must not be reused by a new process attaching the same WAL.
        if self._counter_path is None:
            return
        path = self._counter_path
        temporary: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(str(self._next))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _read_snapshot(self, txn: Transaction) -> Snapshot:
        return (
            self._snapshot(txn.id)
            if txn.isolation == IsolationLevel.READ_COMMITTED
            else txn.snapshot
        )

    def _address(self, table: str, key: Value) -> tuple[str, Value]:
        if table not in self.tables:
            raise TransactionError(f"Unknown table {table}")
        self._validate_key(key)
        return table, key

    def read(self, txn: Transaction, table: str, key: Value) -> Record | None:
        with self._mutex:
            self._active(txn)
            address = self._address(table, key)
            txn.reads.add(address)
            v = self.store.visible(address, self._read_snapshot(txn), self._committed)
            return None if v is None or v.payload is None else dict(v.payload)

    def scan(self, txn: Transaction, table: str) -> list[Record]:
        """One fresh RC snapshot per entire scan, with phantom validation for SERIALIZABLE."""
        with self._mutex:
            self._active(txn)
            if table not in self.tables:
                raise TransactionError("Unknown table")
            txn.scans.add(table)
            snapshot = self._read_snapshot(txn)
            rows = []
            for address in self.store.versions:
                if address[0] == table:
                    v = self.store.visible(address, snapshot, self._committed)
                    if v is not None and v.payload is not None:
                        rows.append(dict(v.payload))
            return rows

    def _log(
        self,
        txn: Transaction,
        kind: str,
        table: str | None = None,
        key: Value = None,
        before: Record | None = None,
        after: Record | None = None,
    ) -> int | None:
        if self.wal is None:
            return None
        return self.wal.append(
            txn_id=txn.id,
            record_type=kind,
            table_name=table,
            key=key,
            before_image=before,
            after_image=after,
        )

    def _write(
        self,
        txn: Transaction,
        table: str,
        key: Value,
        payload: Record | None,
        kind: str,
    ) -> None:
        address = self._address(table, key)
        # Never wait in the lock manager while holding the MVCC mutex.
        with self._mutex:
            self._active(txn)
        try:
            if self.lock_manager is not None:
                self.lock_manager.acquire(txn.id, address, "X")
            with self._mutex:
                self._active(txn)
                snapshot = self._read_snapshot(txn)
                head = self.store.versions.get(address)
                version = head
                while version is not None:
                    for owner in (version.xmin, version.xmax):
                        other = self._transactions.get(owner) if owner is not None else None
                        if other is not None and owner != txn.id and other.state == TxnState.ACTIVE:
                            raise SerializationError("Concurrent writer owns this record")
                    version = version.prev_version
                if self._last_change.get(address, 0) > snapshot.commit_sequence:
                    raise SerializationError("Record changed after the write snapshot")
                visible = self.store.visible(address, snapshot, self._committed)
                before = None if visible is None else visible.payload
                if kind == "INSERT" and before is not None:
                    raise TransactionError("Duplicate primary key")
                if kind != "INSERT" and before is None:
                    raise TransactionError("Record not found")
                if payload is not None:
                    if payload.get(self.key_columns[table]) != key:
                        raise TransactionError("Primary key mutation is unsupported")
                    # Validate storage types and sizes before publishing any version.
                    self.tables[table].layout.encode_records(self.tables[table].schema, [payload])
                self._log(txn, kind, table, key, before, payload)
                if visible is not None:
                    visible.xmax = txn.id
                self.store.versions[address] = VersionedRecord(
                    txn.id,
                    None,
                    None if payload is None else dict(payload),
                    head,
                )
                txn.writes.add(address)
        except Exception:
            self.abort(txn)
            raise

    def insert(self, txn: Transaction, table: str, record: Record) -> Value:
        key = record.get(self.key_columns[table])
        self._write(txn, table, key, record, "INSERT")
        return key

    def update(self, txn: Transaction, table: str, key: Value, record: Record) -> None:
        """Replace a logical row; explicit full records keep WAL after-images unambiguous."""
        self._write(txn, table, key, record, "UPDATE")

    def delete(self, txn: Transaction, table: str, key: Value) -> None:
        self._write(txn, table, key, None, "DELETE")

    def _checkpoint(self, txn: Transaction) -> None:
        if not txn.writes:
            return
        first = next(iter(self.tables.values()))
        old = {name: list(table.page_ids) for name, table in self.tables.items()}
        dirty = {name for name, _ in txn.writes}
        committed = self._committed | {txn.id}
        snapshot = self._snapshot(txn.id)
        try:
            for name in dirty:
                table = self.tables[name]
                rows = []
                for address in self.store.versions:
                    if address[0] == name:
                        v = self.store.visible(address, snapshot, committed)
                        if v is not None and v.payload is not None:
                            rows.append(v.payload)
                table.page_ids = []
                table.insert_records(rows)
            first.buffer_pool.flush_all()
            # One atomic catalog switch publishes ALL affected table snapshots.
            catalog = Catalog.load(first.catalog_path) if first.catalog_path else Catalog()
            for table in self.tables.values():
                catalog.register_table(table.schema, table.layout_name, table.page_ids)
            if first.catalog_path is not None:
                catalog.save(first.catalog_path)
            for table in self.tables.values():
                table.catalog = catalog
        except Exception:
            for name, ids in old.items():
                self.tables[name].page_ids = ids
            raise

    def commit(self, txn: Transaction) -> None:
        with self._mutex:
            self._active(txn)
            durable = False
            try:
                if txn.isolation == IsolationLevel.SERIALIZABLE:
                    if any(
                        self._last_change.get(a, 0) > txn.snapshot.commit_sequence
                        for a in txn.reads
                    ):
                        raise SerializationError("Serializable point read changed")
                    if any(
                        self._table_change.get(t, 0) > txn.snapshot.commit_sequence
                        for t in txn.scans
                    ):
                        raise SerializationError("Serializable scan changed (including phantom)")
                lsn = self._log(txn, "COMMIT")
                if self.wal is not None and lsn is not None:
                    self.wal.flush_to(lsn)
                    durable = True
                self._checkpoint(txn)
            except Exception:
                if durable:
                    txn.state = TxnState.COMMITTED
                    self._committed.add(txn.id)
                    self._poisoned = True
                    if self.lock_manager is not None:
                        self.lock_manager.release_all(txn.id)
                else:
                    self.abort(txn)
                raise
            self._sequence += 1
            self._committed.add(txn.id)
            txn.state = TxnState.COMMITTED
            for a in txn.writes:
                self._last_change[a] = self._sequence
                self._table_change[a[0]] = self._sequence
            if self.lock_manager is not None:
                self.lock_manager.release_all(txn.id)

    def abort(self, txn: Transaction) -> None:
        with self._mutex:
            if self._transactions.get(txn.id) is not txn or txn.state != TxnState.ACTIVE:
                return
            for address in txn.writes:
                head = self.store.versions.get(address)
                while head is not None and head.xmin == txn.id:
                    head = head.prev_version
                if head is None:
                    self.store.versions.pop(address, None)
                else:
                    self.store.versions[address] = head
                while head is not None:
                    if head.xmax == txn.id:
                        head.xmax = None
                    head = head.prev_version
            txn.state = TxnState.ABORTED
            try:
                self._log(txn, "ABORT")
            finally:
                if self.lock_manager is not None:
                    self.lock_manager.release_all(txn.id)

    @contextmanager
    def transaction(
        self,
        isolation: IsolationLevel = IsolationLevel.READ_COMMITTED,
    ) -> Generator[Transaction]:
        txn = self.begin(isolation)
        try:
            yield txn
            self.commit(txn)
        except BaseException:
            self.abort(txn)
            raise
