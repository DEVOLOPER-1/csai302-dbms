"""Write-ahead log and ARIES recovery under injected crashes (issue #30)."""

from __future__ import annotations

import contextlib
import os
import random
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.catalog import Catalog, ColumnDef, TableSchema
from dbcore.storage.buffer import BufferPool, LRUPolicy
from dbcore.storage.layouts import RowLayout
from dbcore.storage.table import TableStore
from dbcore.tx import SerializationError, TxnId
from dbcore.tx.mvcc import TransactionManager
from dbcore.tx.recovery import ARIESRecoveryManager, RecoveryReport
from dbcore.tx.wal import LogRecord, LogRecordType, WALDiskManager, WALError, WALManager
from dbcore.types import ColumnType, Record
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKET_LABELS_SCHEMA

NOTES = TableSchema(
    "notes",
    (
        ColumnDef("id", ColumnType.INT),
        ColumnDef("text", ColumnType.TEXT, nullable=True),
        ColumnDef("data", ColumnType.BYTES, nullable=True),
    ),
    "id",
)
OTHER = TableSchema("other", NOTES.columns, "id")
EVA = (TICKET_LABELS_SCHEMA, AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA)


class Crash(BaseException):
    """Stands in for sudden process death."""


class Database:
    """One process lifetime. ``crash`` drops everything that was not on disk."""

    def __init__(self, path: Path, *schemas: TableSchema) -> None:
        self.wal = WALManager(path / "wal.log")
        self.disk = WALDiskManager(path / "pages.db", self.wal)
        pool = BufferPool(self.disk, LRUPolicy(64), 64)
        self.tables = {
            schema.name: TableStore(schema, pool, RowLayout()) for schema in schemas or (NOTES,)
        }
        self.recovery = ARIESRecoveryManager(self.wal, self.tables)

    def recover(self) -> RecoveryReport:
        return self.recovery.recover()

    def manager(self) -> TransactionManager:
        return TransactionManager(self.tables, wal=self.wal)

    def crash(self) -> None:
        self.wal._file.close()
        self.disk.close()

    def rows(self, table: str = "notes") -> dict[object, Record]:
        return {row["id"]: row for _, row in self.tables[table].scan()}

    def texts(self) -> dict[object, object]:
        return {key: row["text"] for key, row in self.rows().items()}


def _note(key: int, text: str | None = None) -> Record:
    return {"id": key, "text": text, "data": None}


def _kinds(wal: WALManager) -> list[str]:
    return [record.record_type.value for record in wal.read_all()]


def _fail_publication(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_: object) -> None:
        raise Crash

    monkeypatch.setattr(Catalog, "save", fail)


# The log


def test_records_round_trip_and_link_backwards(tmp_path: Path) -> None:
    wal = WALManager(tmp_path / "wal.log")
    one, two = TxnId(1), TxnId(2)
    row: Record = {"id": 1, "text": "سطر\n'\u2028", "data": b"\x00\xff\n"}
    wal.append(txn_id=one, record_type="BEGIN")
    wal.append(txn_id=two, record_type="BEGIN")
    wal.append(
        txn_id=one, record_type="INSERT", table_name="notes", key=1, after_image=row, page_id=7
    )
    wal.append(txn_id=two, record_type="DELETE", table_name="notes", key=b"\x00k", before_image=row)
    row["text"] = "changed after logging"
    last = wal.append(txn_id=one, record_type="COMMIT")
    assert (wal.last_lsn, wal.flushed_lsn) == (last, 0)
    assert (tmp_path / "wal.log").read_bytes() == b""
    before = wal.read_all()
    wal.flush_to(last)
    assert wal.flushed_lsn == last
    wal.close()
    wal = WALManager(tmp_path / "wal.log")
    records = wal.read_all()
    assert records == before
    assert [record.lsn for record in records] == [1, 2, 3, 4, 5]
    assert [record.prev_lsn for record in records] == [None, None, 1, 2, 3]
    assert records[2].after_image == {"id": 1, "text": "سطر\n'\u2028", "data": b"\x00\xff\n"}
    assert (records[2].page_id, records[3].key) == (7, b"\x00k")
    assert LogRecord.decode(records[2].encode()[:-1]) == records[2]
    assert int(records[2].encode()[:8], 16) == records[2].checksum
    wal.close()


def test_misuse_is_rejected(tmp_path: Path) -> None:
    wal = WALManager(tmp_path / "wal.log")
    one = TxnId(1)
    with pytest.raises(WALError, match="out of order"):
        wal.append(txn_id=one, record_type="COMMIT")
    wal.append(txn_id=one, record_type="BEGIN")
    with pytest.raises(WALError, match="out of order"):
        wal.append(txn_id=one, record_type="BEGIN")
    with pytest.raises(WALError, match="row images"):
        wal.append(txn_id=one, record_type="UPDATE", table_name="t", key=1, after_image={})
    with pytest.raises(WALError, match="by the log itself"):
        wal.append(txn_id=one, record_type="CLR")
    with pytest.raises(ValueError):
        wal.append(txn_id=one, record_type="NONSENSE")
    with pytest.raises(WALError, match="has not been written"):
        wal.flush_to(99)
    assert wal.last_lsn == 1
    wal.close()
    wal.close()
    wal = WALManager(tmp_path / "wal.log")
    with pytest.raises(WALError, match="recover"):
        wal.append(txn_id=TxnId(2), record_type="BEGIN")
    with pytest.raises(WALError, match="recover"):
        wal.checkpoint()
    wal.close()


def test_page_writes_force_the_log_first(tmp_path: Path) -> None:
    database = Database(tmp_path)
    database.wal.append(txn_id=TxnId(1), record_type="BEGIN")
    page = database.disk.allocate_page()
    assert database.wal.flushed_lsn == 0
    database.disk.write_page(page, bytes(4096))
    assert database.wal.flushed_lsn == 1
    database.crash()


def test_commit_is_synced_before_it_returns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    txn = manager.begin()
    manager.insert(txn, "notes", _note(1))
    synced: list[int] = []
    real = os.fsync
    log = database.wal._file.fileno()
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real(fd))[1])
    manager.commit(txn)
    assert synced[0] == log
    assert database.wal.flushed_lsn == database.wal.last_lsn
    database.crash()


def test_failed_sync_stops_the_log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    txn = manager.begin()
    manager.insert(txn, "notes", _note(1))

    def fail(_: int) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail)
        with pytest.raises((OSError, WALError)):
            manager.commit(txn)
    for action in (manager.begin, database.wal.checkpoint, database.wal.read_all):
        with pytest.raises((OSError, WALError)):
            action()
    database.crash()


# The five crash scenarios from the issue


def test_crash_before_commit_rolls_back_every_table(tmp_path: Path) -> None:
    database = Database(tmp_path, *EVA)
    manager = database.manager()
    label: Record = {
        "ticket_id": "T002701",
        "intent": "i",
        "sentiment": "neg",
        "category": "billing",
        "resolution_time_hours": 2.0,
        "is_escalated": False,
    }
    with manager.transaction() as txn:
        manager.insert(txn, "ticket_labels", label)
    txn = manager.begin()
    manager.update(txn, "ticket_labels", "T002701", label | {"is_escalated": True})
    manager.insert(
        txn,
        "agent_actions",
        {
            "action_id": "A1",
            "ticket_id": "T002701",
            "action_type": "escalate",
            "category": "billing",
            "cited_article_id": "A0016",
            "confidence": 0.9,
            "needs_human_review": True,
            "rationale": "r",
            "created_at": "2025-11-11T13:41:00",
        },
    )
    manager.insert(
        txn,
        "ticket_events",
        {
            "event_id": "E1",
            "ticket_id": "T002701",
            "stage": "triage",
            "actor": "agent",
            "payload_summary": "p",
            "created_at": "2025-11-11T13:41:00",
        },
    )
    database.wal.flush()
    database.crash()

    database = Database(tmp_path, *EVA)
    report = database.recover()
    assert (report.undo_applied, report.clrs_written, report.losers) == (3, 3, (txn.id,))
    assert report.duration_ms > 0
    assert [row for _, row in database.tables["ticket_labels"].scan()] == [label]
    assert list(database.tables["agent_actions"].scan()) == []
    assert list(database.tables["ticket_events"].scan()) == []
    assert _kinds(database.wal)[-5:] == ["CLR", "CLR", "CLR", "ABORT", "CHECKPOINT"]
    database.crash()


def test_crash_after_commit_before_pages_are_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(1, "old"))
        manager.insert(txn, "notes", _note(2, "gone"))
    txn = manager.begin()
    manager.update(txn, "notes", 1, _note(1, "new"))
    manager.delete(txn, "notes", 2)
    manager.insert(txn, "notes", {"id": 3})  # Omits its nullable columns.
    with monkeypatch.context() as patch:
        _fail_publication(patch)
        with pytest.raises(Crash):
            manager.commit(txn)
    database.crash()

    database = Database(tmp_path)
    assert database.texts() == {1: "old", 2: "gone"}
    report = database.recover()
    assert report.redo_applied == 3
    assert (report.undo_applied, report.losers, report.winners) == (0, (), (1, 2))
    assert database.texts() == {1: "new", 3: None}
    database.crash()
    assert Database(tmp_path).texts() == {1: "new", 3: None}


def test_mixed_crash_keeps_winners_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    loser = manager.begin()
    manager.insert(loser, "notes", _note(1, "loser"))
    winner = manager.begin()
    manager.insert(winner, "notes", _note(2, "winner"))
    manager.insert(loser, "notes", _note(3, "loser"))
    with monkeypatch.context() as patch:
        _fail_publication(patch)
        with pytest.raises(Crash):
            manager.commit(winner)
    database.crash()
    database = Database(tmp_path)
    report = database.recover()
    assert (report.winners, report.losers) == ((winner.id,), (loser.id,))
    assert report.analysis_txns == 2
    assert database.texts() == {2: "winner"}
    # The recovered database accepts work, and its transaction ids continue.
    manager = database.manager()
    with manager.transaction() as txn:
        assert txn.id > winner.id
        manager.insert(txn, "notes", _note(1, "again"))
    assert database.texts() == {2: "winner", 1: "again"}
    database.crash()


@pytest.mark.parametrize("survivors", range(6))
def test_crash_during_undo_never_undoes_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, survivors: int
) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(1, "v0"))
    loser = manager.begin()
    for version in range(1, 6):
        manager.update(loser, "notes", 1, _note(1, f"v{version}"))
    database.wal.flush()
    database.crash()

    database = Database(tmp_path)
    real, written = database.wal.append_clr, []

    def crash_after(record: LogRecord) -> int:
        if len(written) == survivors:
            database.wal.flush()
            raise Crash
        written.append(real(record))
        return written[-1]

    with monkeypatch.context() as patch:
        if survivors == 5:  # Every CLR is durable, but the tables are not published.
            _fail_publication(patch)
        else:
            patch.setattr(database.wal, "append_clr", crash_after)
        with pytest.raises(Crash):
            database.recover()
    database.crash()

    database = Database(tmp_path)
    report = database.recover()
    assert report.clrs_written == 5 - survivors
    assert database.texts() == {1: "v0"}
    assert _kinds(database.wal).count("CLR") == 5
    assert _kinds(database.wal).count("ABORT") == 1
    database.crash()
    database = Database(tmp_path)
    report = database.recover()
    assert (report.analysis_txns, report.redo_applied, report.undo_applied) == (0, 0, 0)
    assert database.texts() == {1: "v0"}
    database.crash()


@pytest.mark.parametrize("cut", ["half", "newline", "garbage", "bad checksum"])
def test_torn_tail_is_discarded(tmp_path: Path, cut: str) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(1, "kept"))
    txn = manager.begin()
    manager.insert(txn, "notes", _note(2, "torn"))
    line = database.wal._pending[-1][1]
    database.crash()
    path = tmp_path / "wal.log"
    intact = path.read_bytes()
    torn = {
        "half": line[: len(line) // 2],
        "newline": line[:-1],
        "garbage": b"\x00\xff\n\n\x00",
        "bad checksum": b"00000000" + line[8:],
    }[cut]
    path.write_bytes(intact + torn)
    database = Database(tmp_path)
    assert database.wal.discarded_bytes == len(torn)
    assert path.read_bytes() == intact
    database.recover()
    assert database.texts() == {1: "kept"}
    database.crash()


# Cases beyond the issue


def test_damage_to_synced_records_is_an_error_not_a_torn_tail(tmp_path: Path) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    for key in range(3):
        with manager.transaction() as txn:
            manager.insert(txn, "notes", _note(key))
    database.crash()
    path = tmp_path / "wal.log"
    lines = path.read_bytes().split(b"\n")
    lines[1] = lines[1][:-3] + b"xyz"
    path.write_bytes(b"\n".join(lines))
    with pytest.raises(WALError, match="corrupt at LSN 2"):
        WALManager(path)
    assert path.read_bytes() == b"\n".join(lines)


def test_later_commit_survives_an_earlier_abort_of_the_same_row(tmp_path: Path) -> None:
    """The abort's CLRs come before the later commit, so undo cannot overwrite it."""
    database = Database(tmp_path)
    manager = database.manager()
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(1, "first"))
    aborted = manager.begin()
    manager.update(aborted, "notes", 1, _note(1, "aborted"))
    manager.insert(aborted, "notes", _note(2, "aborted"))
    manager.abort(aborted)
    with manager.transaction() as txn:
        manager.update(txn, "notes", 1, _note(1, "second"))
    clrs = [r for r in database.wal.read_all() if r.record_type == LogRecordType.CLR]
    assert [(r.key, r.after_image) for r in clrs] == [(2, None), (1, _note(1, "first"))]
    database.crash()
    database = Database(tmp_path)
    report = database.recover()
    assert (report.undo_applied, report.losers) == (0, ())
    assert database.texts() == {1: "second"}
    database.crash()


def test_uncommitted_rows_already_on_disk_are_removed(tmp_path: Path) -> None:
    """Recovery also covers engines that write pages before commit."""
    database = Database(tmp_path)
    one = TxnId(1)
    row = _note(1, "stolen")
    database.wal.append(txn_id=one, record_type="BEGIN")
    database.wal.append(
        txn_id=one, record_type="INSERT", table_name="notes", key=1, after_image=row
    )
    database.tables["notes"].insert_record(row)
    database.tables["notes"].flush()
    database.crash()
    database = Database(tmp_path)
    assert database.texts() == {1: "stolen"}
    assert database.recover().undo_applied == 1
    assert database.texts() == {}
    database.crash()


def test_checkpoint_bounds_recovery_and_truncation_keeps_what_is_needed(tmp_path: Path) -> None:
    database = Database(tmp_path, NOTES, OTHER)
    manager = database.manager()
    for key in range(5):
        with manager.transaction() as txn:
            manager.insert(txn, "notes", _note(key))
    loser = manager.begin()
    manager.insert(loser, "other", _note(1, "loser"))
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(5))
    # Every commit has been published, so only the open transaction needs the log.
    checkpoint = database.wal.checkpoint(dirty_pages={})
    record = database.wal.read_all()[-1]
    assert record.lsn == checkpoint == database.wal.flushed_lsn
    assert list(record.active_txns) == [loser.id]
    assert list(record.dirty_pages) == ["other"]
    assert database.wal.truncate_safe() == 15
    assert database.wal.truncate_safe() == 0
    assert database.wal.read_all()[0].txn_id == loser.id
    with manager.transaction() as txn:
        manager.insert(txn, "notes", _note(6))
    database.crash()

    database = Database(tmp_path, NOTES, OTHER)
    report = database.recover()
    assert (report.analysis_txns, report.undo_applied) == (2, 1)
    assert sorted(database.texts()) == list(range(7))  # ty: ignore[invalid-argument-type]
    assert database.rows("other") == {}
    last = database.wal.last_lsn
    assert database.wal.truncate_safe() > 0
    assert _kinds(database.wal) == ["CHECKPOINT"]
    database.crash()
    database = Database(tmp_path, NOTES, OTHER)
    assert database.recover().analysis_txns == 0
    assert database.wal.last_lsn == last + 1
    database.crash()


def test_default_checkpoint_assumes_tables_are_dirty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = Database(tmp_path)
    manager = database.manager()
    txn = manager.begin()
    manager.insert(txn, "notes", _note(1, "committed"))
    with monkeypatch.context() as patch:
        _fail_publication(patch)
        with pytest.raises(Crash):
            manager.commit(txn)
    database.wal.checkpoint()
    assert database.wal.truncate_safe() == 1  # Only BEGIN is not needed for redo.
    database.crash()
    database = Database(tmp_path)
    assert database.recover().redo_applied == 1
    assert database.texts() == {1: "committed"}
    database.crash()


def test_recovery_needs_every_logged_table(tmp_path: Path) -> None:
    database = Database(tmp_path, NOTES, OTHER)
    manager = database.manager()
    with manager.transaction() as txn:
        manager.insert(txn, "other", _note(1))
    database.crash()
    database = Database(tmp_path)
    with pytest.raises(WALError, match="'other'"):
        database.recover()
    assert database.wal.recovery_required
    database.crash()
    assert Database(tmp_path, NOTES, OTHER).recover().winners == (txn.id,)


def test_new_database_needs_no_recovery(tmp_path: Path) -> None:
    database = Database(tmp_path)
    report = database.recover()
    assert (report.analysis_txns, report.redo_applied, report.clrs_written) == (0, 0, 0)
    assert database.wal.read_all() == []
    database.crash()


def test_real_process_death(tmp_path: Path) -> None:
    script = """
import os, sys
from pathlib import Path
sys.path[:0] = [sys.argv[2]]
from test_wal_and_aries import Database, _note
from dbcore.catalog import Catalog
database = Database(Path(sys.argv[1]))
manager = database.manager()
loser = manager.begin()
manager.insert(loser, "notes", _note(1, "loser"))
winner = manager.begin()
manager.insert(winner, "notes", _note(2, "winner"))
Catalog.save = lambda *_: os._exit(42)
manager.commit(winner)
"""
    here = str(Path(__file__).parent)
    result = subprocess.run([sys.executable, "-c", script, str(tmp_path), here])
    assert result.returncode == 42
    database = Database(tmp_path)
    assert database.texts() == {}
    report = database.recover()
    assert (report.redo_applied, report.undo_applied) == (2, 1)
    assert database.texts() == {2: "winner"}
    database.crash()


@settings(max_examples=60, deadline=None)
@given(seed=st.integers(0, 2**32))
def test_random_crashes_preserve_exactly_the_committed_state(seed: int) -> None:
    rng = random.Random(seed)
    expected: dict[str, dict[object, object]] = {"notes": {}, "other": {}}
    with tempfile.TemporaryDirectory() as directory, pytest.MonkeyPatch.context() as patch:
        path = Path(directory)
        for _ in range(4):
            expected = _run_until_crash(path, rng, patch, expected)
            for _ in range(rng.randrange(3)):
                _crash_in_recovery(path, rng, patch)
            database = Database(path, NOTES, OTHER)
            database.recover()
            for name, rows in expected.items():
                actual = {key: row["text"] for key, row in database.rows(name).items()}
                assert actual == rows
            if rng.random() < 0.5:
                database.wal.truncate_safe()
            database.crash()


def _run_until_crash(
    path: Path,
    rng: random.Random,
    patch: pytest.MonkeyPatch,
    committed: dict[str, dict[object, object]],
) -> dict[str, dict[object, object]]:
    """Run interleaved transactions, crash, and return the state that must survive."""
    database = Database(path, NOTES, OTHER)
    database.recover()
    manager = database.manager()
    committed = {name: dict(rows) for name, rows in committed.items()}
    open_txns: dict[int, tuple] = {}
    for step in range(rng.randrange(1, 40)):
        action = rng.random()
        if not open_txns or action < 0.15:
            txn = manager.begin()
            open_txns[txn.id] = (txn, {})
            continue
        number = rng.choice(list(open_txns))
        txn, changes = open_txns[number]
        if action < 0.3:
            del open_txns[number]
            in_commit = rng.random() < 0.2
            with patch.context() as inner:
                if in_commit:
                    _fail_publication(inner)
                with contextlib.suppress(Crash):
                    manager.commit(txn)
            for (name, key), text in changes.items():
                if text is None:
                    committed[name].pop(key, None)
                else:
                    committed[name][key] = text
            if in_commit and changes:
                break  # The process died after the durable COMMIT.
        elif action < 0.4:
            del open_txns[number]
            manager.abort(txn)
        elif action < 0.45:
            database.wal.checkpoint(dirty_pages=rng.choice([None, {}]))
            if rng.random() < 0.5:
                database.wal.truncate_safe()
        else:
            name, key = rng.choice(["notes", "other"]), rng.randrange(6)
            current = manager.read(txn, name, key)
            text = f"{number}-{step}"
            try:
                if current is None:
                    manager.insert(txn, name, _note(key, text))
                elif rng.random() < 0.3:
                    manager.delete(txn, name, key)
                    text = None
                else:
                    manager.update(txn, name, key, _note(key, text))
                changes[name, key] = text
            except SerializationError:
                del open_txns[number]
    unsynced = b"".join(line for _, line in database.wal._pending)
    database.crash()
    with open(path / "wal.log", "ab") as stream:  # Any prefix may have reached the disk.
        stream.write(unsynced[: rng.randint(0, len(unsynced))])
    return committed


def _crash_in_recovery(path: Path, rng: random.Random, patch: pytest.MonkeyPatch) -> None:
    database = Database(path, NOTES, OTHER)
    remaining = rng.randrange(6)
    real = database.wal.append_clr

    def append_clr(record: LogRecord) -> int:
        nonlocal remaining
        if not remaining:
            if rng.random() < 0.7:
                database.wal.flush()
            raise Crash
        remaining -= 1
        return real(record)

    with patch.context() as inner:
        inner.setattr(database.wal, "append_clr", append_clr)
        if rng.random() < 0.5:
            _fail_publication(inner)
        with contextlib.suppress(Crash):
            database.recover()
    database.crash()
