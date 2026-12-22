"""Deterministic MVCC schedules, real persistent tables, threaded conflicts and hooks."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.tx import IsolationLevel, SerializationError, TransactionError, TxnState
from dbcore.tx.mvcc import TransactionManager
from dbcore.types import ColumnType

SCHEMA = TableSchema(
    "accounts", (ColumnDef("id", ColumnType.INT), ColumnDef("value", ColumnType.INT)), "id"
)


@pytest.fixture
def manager(tmp_path: Path):
    with DiskManager(tmp_path / "pages.db") as disk:
        pool = BufferPool(disk, LRUPolicy(3), capacity=3)
        table = TableStore(SCHEMA, pool, RowLayout())
        table.insert_records([{"id": 1, "value": 10}, {"id": 2, "value": 10}])
        table.flush()
        yield TransactionManager({"accounts": table})


@pytest.mark.parametrize("isolation", list(IsolationLevel))
def test_dirty_reads_and_own_writes(manager, isolation) -> None:
    a, b = manager.begin(), manager.begin(isolation)
    manager.update(a, "accounts", 1, {"id": 1, "value": 99})
    assert manager.read(a, "accounts", 1)["value"] == 99
    assert manager.read(b, "accounts", 1)["value"] == 10
    manager.abort(a)
    assert manager.read(b, "accounts", 1)["value"] == 10
    manager.commit(b)


@pytest.mark.parametrize(
    "isolation,expected",
    [
        (IsolationLevel.READ_COMMITTED, 99),
        (IsolationLevel.REPEATABLE_READ, 10),
        (IsolationLevel.SERIALIZABLE, 10),
    ],
)
def test_read_committed_vs_snapshot(manager, isolation, expected) -> None:
    b = manager.begin(isolation)
    assert manager.read(b, "accounts", 1)["value"] == 10
    with manager.transaction() as a:
        manager.update(a, "accounts", 1, {"id": 1, "value": 99})
    assert manager.read(b, "accounts", 1)["value"] == expected
    manager.abort(b)


def test_atomic_abort_and_context_exception(manager) -> None:
    with pytest.raises(RuntimeError), manager.transaction() as a:
        manager.update(a, "accounts", 1, {"id": 1, "value": 99})
        manager.delete(a, "accounts", 2)
        manager.insert(a, "accounts", {"id": 3, "value": 3})
        raise RuntimeError("injected")
    with manager.transaction() as b:
        assert manager.scan(b, "accounts") == [{"id": 1, "value": 10}, {"id": 2, "value": 10}]
    assert a.state == TxnState.ABORTED


def test_stale_writer_and_write_skew(manager) -> None:
    a, b = manager.begin(IsolationLevel.SERIALIZABLE), manager.begin(IsolationLevel.SERIALIZABLE)
    manager.read(a, "accounts", 2)
    manager.read(b, "accounts", 1)
    manager.update(a, "accounts", 1, {"id": 1, "value": 0})
    manager.update(b, "accounts", 2, {"id": 2, "value": 0})
    manager.commit(a)
    with pytest.raises(SerializationError):
        manager.commit(b)
    assert b.state == TxnState.ABORTED
    stale = manager.begin(IsolationLevel.REPEATABLE_READ)
    with manager.transaction() as writer:
        manager.update(writer, "accounts", 1, {"id": 1, "value": 55})
    with pytest.raises(SerializationError):
        manager.delete(stale, "accounts", 1)
    with manager.transaction() as reader:
        assert manager.read(reader, "accounts", 2)["value"] == 10


def test_phantom_and_missing_point_read_validation(manager) -> None:
    a, b = manager.begin(IsolationLevel.SERIALIZABLE), manager.begin(IsolationLevel.SERIALIZABLE)
    manager.scan(a, "accounts")
    assert manager.read(b, "accounts", 3) is None
    with manager.transaction() as c:
        manager.insert(c, "accounts", {"id": 3, "value": 30})
    for txn in (a, b):
        with pytest.raises(SerializationError):
            manager.commit(txn)


def test_threaded_overlapping_writers(manager) -> None:
    start, written = Barrier(2), Barrier(2)

    def writer(number):
        txn = manager.begin(IsolationLevel.REPEATABLE_READ)
        start.wait(timeout=5)
        result = "committed"
        try:
            manager.update(txn, "accounts", 1, {"id": 1, "value": number})
        except SerializationError:
            result = "aborted"
        written.wait(timeout=5)
        if result == "committed":
            manager.commit(txn)
        return result

    with ThreadPoolExecutor(2) as executor:
        a, b = executor.submit(writer, 20), executor.submit(writer, 30)
        assert sorted([a.result(timeout=10), b.result(timeout=10)]) == ["aborted", "committed"]


@pytest.mark.parametrize("layout", [RowLayout, ColumnLayout])
def test_committed_updates_deletes_and_restart(tmp_path: Path, layout: type) -> None:
    path = tmp_path / "pages.db"
    with DiskManager(path) as disk:
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        table = TableStore(SCHEMA, pool, layout())
        tm = TransactionManager({"accounts": table})
        with tm.transaction() as txn:
            tm.insert(txn, "accounts", {"id": 1, "value": 12})
            tm.insert(txn, "accounts", {"id": 2, "value": 20})
        with tm.transaction() as txn:
            tm.update(txn, "accounts", 1, {"id": 1, "value": 13})
            tm.delete(txn, "accounts", 2)
        # Commit already forced pages/catalog; no explicit TableStore.flush here.
    with DiskManager(path) as disk:
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        table = TableStore(SCHEMA, pool, layout())
        tm = TransactionManager({"accounts": table})
        with tm.transaction() as txn:
            assert tm.scan(txn, "accounts") == [{"id": 1, "value": 13}]
        assert [r for _, r in table.scan()] == [{"id": 1, "value": 13}]


def test_repeated_update_abort_and_immutable_reads(manager) -> None:
    txn = manager.begin()
    row = manager.read(txn, "accounts", 1)
    row["value"] = -1
    for v in [11, 12, 13]:
        manager.update(txn, "accounts", 1, {"id": 1, "value": v})
    manager.abort(txn)
    with manager.transaction() as reader:
        assert manager.read(reader, "accounts", 1)["value"] == 10
    with pytest.raises(TransactionError):
        manager.commit(txn)


def test_wal_and_lock_hooks(manager) -> None:
    events = []

    class WAL:
        def append(self, **record):
            events.append(record["record_type"])
            return len(events)

        def flush_to(self, lsn):
            events.append("FORCE")

    class Locks:
        def acquire(self, tid, resource, mode):
            events.append(mode)

        def release_all(self, tid):
            events.append("RELEASE")

    manager.wal, manager.lock_manager = WAL(), Locks()
    with manager.transaction() as txn:
        manager.update(txn, "accounts", 1, {"id": 1, "value": 50})
    assert events == ["BEGIN", "X", "UPDATE", "COMMIT", "FORCE", "RELEASE"]


def test_snapshot_isolation_allows_write_skew(manager) -> None:
    a, b = (
        manager.begin(IsolationLevel.REPEATABLE_READ),
        manager.begin(IsolationLevel.REPEATABLE_READ),
    )
    manager.read(a, "accounts", 2)
    manager.read(b, "accounts", 1)
    manager.update(a, "accounts", 1, {"id": 1, "value": 0})
    manager.update(b, "accounts", 2, {"id": 2, "value": 0})
    manager.commit(a)
    manager.commit(b)
    with manager.transaction() as reader:
        assert all(r["value"] == 0 for r in manager.scan(reader, "accounts"))


def test_atomic_multi_table_checkpoint_and_id_restart(tmp_path: Path) -> None:
    other_schema = TableSchema("other", SCHEMA.columns, "id")
    path = tmp_path / "pages.db"
    with DiskManager(path) as disk:
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        a, b = TableStore(SCHEMA, pool, RowLayout()), TableStore(other_schema, pool, ColumnLayout())
        tm = TransactionManager({"accounts": a, "other": b})
        with tm.transaction() as txn:
            tm.insert(txn, "accounts", {"id": 1, "value": 11})
            tm.insert(txn, "other", {"id": 2, "value": 22})
        old_id = txn.id
    with DiskManager(path) as disk:
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        a, b = TableStore(SCHEMA, pool, RowLayout()), TableStore(other_schema, pool, ColumnLayout())
        tm = TransactionManager({"accounts": a, "other": b})
        with tm.transaction() as txn:
            assert txn.id > old_id
            assert tm.read(txn, "accounts", 1) == {"id": 1, "value": 11}
            assert tm.read(txn, "other", 2) == {"id": 2, "value": 22}


def test_checkpoint_failure_rolls_back_without_wal(manager, monkeypatch) -> None:
    from dbcore.catalog import Catalog

    txn = manager.begin()
    manager.update(txn, "accounts", 1, {"id": 1, "value": 200})
    old_ids = list(manager.tables["accounts"].page_ids)

    def fail(*args):
        raise OSError("catalog publication failed")

    monkeypatch.setattr(Catalog, "save", fail)
    with pytest.raises(OSError):
        manager.commit(txn)
    assert txn.state == TxnState.ABORTED
    assert manager.tables["accounts"].page_ids == old_ids
    with manager.transaction() as reader:
        assert manager.read(reader, "accounts", 1)["value"] == 10


def test_durable_decision_failure_requires_recovery(manager, monkeypatch) -> None:
    from dbcore.catalog import Catalog

    class WAL:
        def append(self, **record):
            return 1

        def flush_to(self, lsn):
            pass

    manager.wal = WAL()
    txn = manager.begin()
    manager.update(txn, "accounts", 1, {"id": 1, "value": 200})

    def fail(*args):
        raise OSError("catalog publication failed after WAL commit")

    monkeypatch.setattr(Catalog, "save", fail)
    with pytest.raises(OSError):
        manager.commit(txn)
    assert txn.state == TxnState.COMMITTED
    with pytest.raises(TransactionError, match="Recovery"):
        manager.begin()
