"""End-to-end EVA transaction tests for MVCC, Strict 2PL, WAL, and ARIES."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from dbcore.catalog import Catalog
from dbcore.storage import BufferPool, RowLayout, TableStore
from dbcore.tx import IsolationLevel, SerializationError, TransactionError
from dbcore.tx.locks import LockManager
from dbcore.tx.mvcc import TransactionManager
from dbcore.tx.recovery import ARIESRecoveryManager
from dbcore.tx.wal import WALDiskManager, WALManager
from dbcore.types import Record
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKET_LABELS_SCHEMA


class Crash(BaseException):
    pass


class EVADatabase:
    def __init__(self, path: Path) -> None:
        self.wal = WALManager(path / "wal.log")
        self.disk = WALDiskManager(path / "pages.db", self.wal)
        self.pool = BufferPool(self.disk, LRU_POLICY(), 64)
        self.tables = {
            schema.name: TableStore(schema, self.pool, RowLayout())
            for schema in (
                TICKET_LABELS_SCHEMA,
                AGENT_ACTIONS_SCHEMA,
                TICKET_EVENTS_SCHEMA,
            )
        }
        self.recovery = ARIESRecoveryManager(self.wal, self.tables)

    def crash(self) -> None:
        self.wal.close()
        self.disk.close()

    def manager(self) -> TransactionManager:
        return TransactionManager(
            self.tables,
            wal=self.wal,
            lock_manager=LockManager(lock_timeout_sec=2.0),
        )


def LRU_POLICY():  # noqa: N802 - mirrors storage policy factory usage
    from dbcore.storage.buffer.policies import LRUPolicy

    return LRUPolicy(64)


def seed_eva(database: EVADatabase) -> Record:
    label: Record = {
        "ticket_id": "T002701",
        "intent": "complaint_quality",
        "sentiment": "neutral",
        "category": "billing",
        "resolution_time_hours": 17.59,
        "is_escalated": False,
    }
    database.tables["ticket_labels"].insert_record(label)
    database.pool.flush_all()
    database.tables["ticket_labels"].flush()
    return label


def escalate(
    manager: TransactionManager,
    ticket_id: str,
    label: Record,
    action_id: str,
    event_id: str,
) -> None:
    with manager.transaction(IsolationLevel.REPEATABLE_READ) as txn:
        manager.update(
            txn,
            "ticket_labels",
            ticket_id,
            dict(label) | {"is_escalated": True},
        )
        manager.insert(
            txn,
            "agent_actions",
            {
                "action_id": action_id,
                "ticket_id": ticket_id,
                "action_type": "escalate",
                "category": label["category"],
                "cited_article_id": "A0016",
                "confidence": 0.95,
                "needs_human_review": True,
                "rationale": "Refund policy cited for EVA escalation.",
                "created_at": "2025-11-16T13:13:00",
            },
        )
        manager.insert(
            txn,
            "ticket_events",
            {
                "event_id": event_id,
                "ticket_id": ticket_id,
                "stage": "scholar",
                "actor": "agent",
                "payload_summary": "Escalated with citation A0016",
                "created_at": "2025-11-16T13:13:00",
            },
        )


def assert_committed(database: EVADatabase) -> None:
    label = next(database.tables["ticket_labels"].scan())[1]
    assert label["is_escalated"] is True
    actions = [row for _, row in database.tables["agent_actions"].scan()]
    events = [row for _, row in database.tables["ticket_events"].scan()]
    assert any(row["cited_article_id"] == "A0016" for row in actions)
    assert any(row["payload_summary"] == "Escalated with citation A0016" for row in events)


def test_normal_commit_persists_three_tables_across_restart(tmp_path: Path) -> None:
    database = EVADatabase(tmp_path)
    label = seed_eva(database)
    manager = database.manager()
    escalate(manager, "T002701", label, "A1", "E1")
    database.crash()

    reopened = EVADatabase(tmp_path)
    reopened.recovery.recover()
    assert_committed(reopened)
    reopened.crash()


def test_crash_before_commit_rolls_back_three_tables(tmp_path: Path) -> None:
    database = EVADatabase(tmp_path)
    label = seed_eva(database)
    manager = database.manager()
    txn = manager.begin(IsolationLevel.REPEATABLE_READ)
    manager.update(
        txn,
        "ticket_labels",
        "T002701",
        dict(label) | {"is_escalated": True},
    )
    manager.insert(
        txn,
        "agent_actions",
        {
            "action_id": "A1",
            "ticket_id": "T002701",
            "action_type": "escalate",
            "category": "billing",
            "cited_article_id": "A0016",
            "confidence": 0.95,
            "needs_human_review": True,
            "rationale": "Refund policy cited.",
            "created_at": "2025-11-16T13:13:00",
        },
    )
    manager.insert(
        txn,
        "ticket_events",
        {
            "event_id": "E1",
            "ticket_id": "T002701",
            "stage": "scholar",
            "actor": "agent",
            "payload_summary": "Escalated with citation A0016",
            "created_at": "2025-11-16T13:13:00",
        },
    )
    database.wal.flush()
    database.crash()

    reopened = EVADatabase(tmp_path)
    report = reopened.recovery.recover()
    assert report.undo_applied == 3
    assert [row["is_escalated"] for _, row in reopened.tables["ticket_labels"].scan()] == [False]
    assert list(reopened.tables["agent_actions"].scan()) == []
    assert list(reopened.tables["ticket_events"].scan()) == []
    reopened.crash()


def test_crash_after_commit_before_catalog_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = EVADatabase(tmp_path)
    label = seed_eva(database)
    manager = database.manager()

    def fail_catalog_save(*args: object, **kwargs: object) -> None:
        raise Crash

    txn = manager.begin(IsolationLevel.REPEATABLE_READ)
    manager.update(
        txn,
        "ticket_labels",
        "T002701",
        dict(label) | {"is_escalated": True},
    )
    manager.insert(
        txn,
        "agent_actions",
        {
            "action_id": "A1",
            "ticket_id": "T002701",
            "action_type": "escalate",
            "category": "billing",
            "cited_article_id": "A0016",
            "confidence": 0.95,
            "needs_human_review": True,
            "rationale": "Refund policy cited.",
            "created_at": "2025-11-16T13:13:00",
        },
    )
    manager.insert(
        txn,
        "ticket_events",
        {
            "event_id": "E1",
            "ticket_id": "T002701",
            "stage": "scholar",
            "actor": "agent",
            "payload_summary": "Escalated with citation A0016",
            "created_at": "2025-11-16T13:13:00",
        },
    )
    with monkeypatch.context() as patch:
        patch.setattr(Catalog, "save", fail_catalog_save)
        with pytest.raises(Crash):
            manager.commit(txn)
    database.crash()

    reopened = EVADatabase(tmp_path)
    reopened.recovery.recover()
    assert_committed(reopened)
    reopened.crash()


@pytest.mark.parametrize("ticket_ids", [("T002701", "T002702"), ("T002701", "T002701")])
def test_concurrent_escalations_keep_exactly_one_action_per_commit(
    tmp_path: Path,
    ticket_ids: tuple[str, str],
) -> None:
    database = EVADatabase(tmp_path)
    label = seed_eva(database)
    if ticket_ids[1] != "T002701":
        database.tables["ticket_labels"].insert_record(dict(label) | {"ticket_id": "T002702"})
        database.pool.flush_all()
        database.tables["ticket_labels"].flush()
    manager = database.manager()

    def worker(index: int) -> str:
        row = dict(label) | {"ticket_id": ticket_ids[index]}
        try:
            escalate(
                manager,
                ticket_ids[index],
                row,
                f"A{index}",
                f"E{index}",
            )
            return "committed"
        except SerializationError, TransactionError:
            return "aborted"

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(worker, (0, 1)))

    committed = outcomes.count("committed")
    actions = [row for _, row in database.tables["agent_actions"].scan()]
    events = [row for _, row in database.tables["ticket_events"].scan()]
    assert len(actions) == committed
    assert len(events) == committed
    assert all(row["is_escalated"] is True for _, row in database.tables["ticket_labels"].scan())
    database.crash()
