"""M6 full-stack integration across storage, SQL, transactions, vectors, and Raft."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from dbcore.distributed import RaftCluster
from dbcore.query import QueryExecutor
from dbcore.query.joins import HashJoin
from dbcore.query.parser import parse_extended
from dbcore.security import XorMaskEncryptionHook
from dbcore.storage import BufferPool, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.tx import IsolationLevel
from dbcore.tx.locks import LockManager
from dbcore.tx.mvcc import TransactionManager
from dbcore.tx.recovery import ARIESRecoveryManager
from dbcore.tx.wal import WALDiskManager, WALManager
from dbcore.vector import DistanceMetric, ExactVectorIndex, VectorStore
from ticketdesk.knowledge import hashed_bow_vector
from ticketdesk.schema import (
    AGENT_ACTIONS_SCHEMA,
    KB_DOCUMENTS_SCHEMA,
    TICKET_EVENTS_SCHEMA,
    TICKET_LABELS_SCHEMA,
    TICKETS_SCHEMA,
)

ROOT = Path(__file__).resolve().parents[2]


def _load_eva() -> tuple[list[dict[str, str]], list[dict[str, str]], list[dict[str, object]]]:
    with (ROOT / "data/samples/tickets.csv").open(encoding="utf-8", newline="") as stream:
        tickets = [dict(row) for row in csv.DictReader(stream)]
    with (ROOT / "data/samples/tickets_labeled.csv").open(encoding="utf-8", newline="") as stream:
        labels = [dict(row) for row in csv.DictReader(stream)]
    with (ROOT / "data/samples/kb_articles.jsonl").open(encoding="utf-8") as stream:
        articles = [json.loads(line) for line in stream if line.strip()]
    return tickets, labels, articles


def test_m6_full_stack(tmp_path: Path) -> None:
    tickets, labels, articles = _load_eva()
    ticket = next(row for row in tickets if row["ticket_id"] == "T002701")
    label = next(row for row in labels if row["ticket_id"] == "T002701")
    assert label["is_escalated"] == "1"

    hook = XorMaskEncryptionHook(b"m6-e2e-test-key")
    wal = WALManager(tmp_path / "wal.log")
    disk = WALDiskManager(tmp_path / "pages.db", wal, encryption_hook=hook)
    pool = BufferPool(disk, LRUPolicy(128), 128)

    stores = {
        schema.name: TableStore(schema, pool, RowLayout())
        for schema in (
            TICKETS_SCHEMA,
            TICKET_LABELS_SCHEMA,
            AGENT_ACTIONS_SCHEMA,
            TICKET_EVENTS_SCHEMA,
            KB_DOCUMENTS_SCHEMA,
        )
    }
    stores["tickets"].insert_records(tickets)
    stores["ticket_labels"].insert_records(
        [
            row
            | {
                "resolution_time_hours": float(row["resolution_time_hours"]),
                "is_escalated": row["is_escalated"] == "1",
            }
            for row in labels
        ]
    )
    for table in stores.values():
        table.flush()

    executor = QueryExecutor()
    executor.register_table("tickets", stores["tickets"])
    executor.register_table("ticket_labels", stores["ticket_labels"])
    statement = (
        "SELECT ticket_id FROM tickets "
        "JOIN ticket_labels ON tickets.ticket_id = ticket_labels.ticket_id"
    )
    query = parse_extended(statement)
    plan = executor.explain(query)
    assert "Join" in plan
    joined = HashJoin(
        [dict(row) for _, row in stores["tickets"].scan()],
        [dict(row) for _, row in stores["ticket_labels"].scan()],
        "ticket_id",
    ).execute()
    assert len(joined) == 900

    vector_store = VectorStore(tmp_path / "vectors", 64)
    for article in articles:
        tags = article["tags"]
        assert isinstance(tags, list)
        text = " ".join(
            (
                str(article["title"]),
                str(article["content"]),
                " ".join(str(tag) for tag in tags),
            )
        )
        vector_store.upsert(
            str(article["article_id"]),
            hashed_bow_vector(text),
            {"category": str(tags[0])},
        )
    query_text = " ".join(
        str(ticket.get(name, "")) for name in ("subject", "message", "product", "priority")
    )
    kb_hits = ExactVectorIndex(vector_store).search(
        hashed_bow_vector(query_text),
        k=5,
        metric=DistanceMetric.COSINE,
    )
    assert kb_hits

    locks = LockManager(lock_timeout_sec=2.0)
    manager = TransactionManager(
        stores,
        wal=wal,
        lock_manager=locks,
    )
    txn = manager.begin(IsolationLevel.REPEATABLE_READ)
    current = manager.read(txn, "ticket_labels", "T002701")
    assert current is not None
    manager.update(
        txn,
        "ticket_labels",
        "T002701",
        dict(current) | {"is_escalated": True},
    )
    manager.insert(
        txn,
        "agent_actions",
        {
            "action_id": "M6-A001",
            "ticket_id": "T002701",
            "action_type": "escalate",
            "category": "billing",
            "cited_article_id": kb_hits[0].item_id,
            "confidence": 0.95,
            "needs_human_review": True,
            "rationale": "M6 full-stack triage.",
            "created_at": ticket["created_at"],
        },
    )
    manager.insert(
        txn,
        "ticket_events",
        {
            "event_id": "M6-E001",
            "ticket_id": "T002701",
            "stage": "scholar",
            "actor": "agent",
            "payload_summary": f"Escalated with citation {kb_hits[0].item_id}",
            "created_at": ticket["created_at"],
        },
    )
    wal.flush()
    wal.close()
    disk.close()

    reopened_wal = WALManager(tmp_path / "wal.log")
    reopened_disk = WALDiskManager(
        tmp_path / "pages.db",
        reopened_wal,
        encryption_hook=hook,
    )
    reopened_pool = BufferPool(reopened_disk, LRUPolicy(128), 128)
    reopened_stores = {
        schema.name: TableStore(schema, reopened_pool, RowLayout())
        for schema in (
            TICKETS_SCHEMA,
            TICKET_LABELS_SCHEMA,
            AGENT_ACTIONS_SCHEMA,
            TICKET_EVENTS_SCHEMA,
            KB_DOCUMENTS_SCHEMA,
        )
    }
    report = ARIESRecoveryManager(reopened_wal, reopened_stores).recover()
    assert report.undo_applied == 3
    assert (
        reopened_stores["ticket_labels"].get_record(
            next(
                record_id
                for record_id, row in reopened_stores["ticket_labels"].scan()
                if row["ticket_id"] == "T002701"
            )
        )["is_escalated"]
        is True
    )
    assert list(reopened_stores["agent_actions"].scan()) == []
    assert list(reopened_stores["ticket_events"].scan()) == []

    raft = RaftCluster(tmp_path / "raft", ("n0", "n1", "n2"), seed=302)
    assert raft.elect()
    crashed = raft.leaders()[0].node_id
    raft.kill_node(crashed)
    raft.elect()
    assert raft.leaders()[0].node_id != crashed

    reopened_wal.close()
    reopened_disk.close()
