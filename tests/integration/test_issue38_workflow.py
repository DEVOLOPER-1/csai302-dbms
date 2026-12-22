"""Issue #38 application tests; keep #39's independent M6 test untouched."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from dbcore.cli import main as core_main
from dbcore.types import ObjectId
from ticketdesk.agent.triage import TicketDeskRuntime, mask_pii
from ticketdesk.knowledge import hashed_bow_vector, load_knowledge_base

ROOT = Path(__file__).resolve().parents[2]


def _rows(runtime, name):
    return [row for _, row in runtime.stores[name].scan()]


@pytest.mark.parametrize("layout", ["row", "column"])
def test_real_eva_import_triage_restart_and_sqlalchemy(tmp_path, layout, capsys):
    with TicketDeskRuntime(tmp_path, layout=layout) as runtime:
        expected = {"tickets": 3000, "labels": 900, "kb_documents": 164}
        assert runtime.load_eva(ROOT / "data") == expected
        assert runtime.load_eva(ROOT / "data") == expected
        assert len(_rows(runtime, "tickets")) == 3000
        assert len(_rows(runtime, "ticket_labels")) == 900
        assert len(_rows(runtime, "kb_documents")) == 164
        assert runtime.ticket_vectors.count() == 3000
        assert runtime.kb_vectors.count() == 164
        for row in _rows(runtime, "kb_documents"):
            assert runtime.objects.get(ObjectId(str(row["body_object_id"])))

    with TicketDeskRuntime(tmp_path) as runtime:
        pipeline = runtime.pipeline()
        assert runtime.pipeline() is pipeline
        result = pipeline.process_ticket("T002701")
        _, stats = pipeline.executor.execute_with_stats(
            pipeline.executor.parse("SELECT * FROM tickets WHERE ticket_id = 'T002701'")
        )
        assert stats.used_index == "bptree"
        assert result.category == "billing"
        assert result.action_type == "escalate"
        assert result.cited_article_id is not None
        assert result.needs_human_review
        assert len(_rows(runtime, "agent_actions")) == 1
        assert {row["stage"] for row in _rows(runtime, "ticket_events")} == {
            "input",
            "supervisor",
            "detective",
            "scholar",
        }

    with TicketDeskRuntime(tmp_path) as runtime:
        assert len(_rows(runtime, "agent_actions")) == 1
        assert len(_rows(runtime, "ticket_events")) == 4
        assert runtime.kb_vectors.count() == 164
        assert runtime.ticket_vectors.count() == 3000

    statement = "SELECT category FROM ticket_labels WHERE ticket_id = 'T002701'"
    assert core_main(["query", "--data-dir", str(tmp_path), statement]) == 0
    assert json.loads(capsys.readouterr().out) == [{"category": "billing"}]
    assert core_main(["query", "--data-dir", str(tmp_path), statement, "--explain"]) == 0
    assert "Scan" in capsys.readouterr().out
    engine = create_engine("dbcore:///" + str(tmp_path))
    try:
        with engine.connect() as connection:
            assert connection.execute(text(statement)).scalar_one() == "billing"
    finally:
        engine.dispose()


@pytest.fixture
def small_runtime(tmp_path):
    with TicketDeskRuntime(tmp_path) as runtime:
        load_knowledge_base(
            ROOT / "data", runtime.stores["kb_documents"], runtime.objects, runtime.kb_vectors
        )
        base = {
            "ticket_id": "new",
            "created_at": "2026-01-20T12:00:00",
            "channel": "email",
            "customer_id": "customer",
            "language": "en",
            "subject": "Refund question",
            "message": "Please explain the refund policy",
            "product": "shampoo",
            "priority": "normal",
        }
        tickets = [
            base,
            dict(base, ticket_id="bad", message=""),
            dict(base, ticket_id="duplicate", created_at="2026-01-21T12:00:00"),
            dict(base, ticket_id="other", customer_id="different"),
            dict(base, ticket_id="invalid-date", created_at="not-a-date"),
        ]
        runtime.stores["tickets"].insert_records(tickets)
        for table in runtime.stores.values():
            table.flush()
        yield runtime


def test_reply_duplicate_filters_and_invalid_input(small_runtime):
    runtime = small_runtime
    pipeline = runtime.pipeline()
    assert pipeline.process_ticket("new").action_type == "reply"
    vector = hashed_bow_vector("refund question please explain the refund policy")
    for identifier, customer, timestamp in [
        ("other-customer", "different", "2026-01-20T12:00:00"),
        ("old", "customer", "2025-01-01T12:00:00"),
        ("future", "customer", "2027-01-01T12:00:00"),
    ]:
        runtime.ticket_vectors.upsert(
            identifier,
            vector,
            {"ticket_id": identifier, "customer_id": customer, "created_at": timestamp},
        )
    assert pipeline.process_ticket("duplicate").action_type == "reply"
    runtime.ticket_vectors.upsert(
        "new",
        vector,
        {"ticket_id": "new", "customer_id": "customer", "created_at": "2026-01-20T12:00:00"},
    )
    result = pipeline.process_ticket("duplicate")
    assert result.action_type == "duplicate_skip"
    assert result.duplicate_ticket_id == "new"
    assert pipeline.process_ticket("bad").action_type == "terminate"
    assert pipeline.process_ticket("invalid-date").action_type == "terminate"
    before = len(_rows(runtime, "agent_actions"))
    with pytest.raises(ValueError, match="not found"):
        pipeline.process_ticket("missing' OR '1' = '1")
    assert len(_rows(runtime, "agent_actions")) == before


def test_failure_rolls_back_all_three_tables_and_survives_restart(small_runtime):
    runtime = small_runtime
    pipeline = runtime.pipeline()
    pipeline.process_ticket("new")
    before = {
        name: _rows(runtime, name) for name in ("ticket_labels", "agent_actions", "ticket_events")
    }
    original = pipeline.transactions.insert

    def failing_insert(txn, name, record):
        if name == "ticket_events":
            raise RuntimeError("injected event failure")
        return original(txn, name, record)

    with (
        patch.object(pipeline.transactions, "insert", side_effect=failing_insert),
        pytest.raises(RuntimeError, match="injected"),
    ):
        pipeline.process_ticket("other")
    assert {name: _rows(runtime, name) for name in before} == before
    assert runtime.ticket_vectors.count() == 0
    directory = runtime.data_dir
    runtime.resources.close()
    with TicketDeskRuntime(directory) as reopened:
        assert {name: _rows(reopened, name) for name in before} == before


def test_missing_kb_escalates(small_runtime):
    for record in list(small_runtime.kb_vectors.iter_vectors()):
        small_runtime.kb_vectors.delete(record.item_id)
    result = small_runtime.pipeline().process_ticket("new")
    assert result.action_type == "escalate"
    assert result.cited_article_id is None


def test_masking_determinism_and_bad_configuration(tmp_path):
    masked = mask_pii("Email hady@example.com or call +20 100 123 4567")
    assert "hady@example.com" not in masked and "4567" not in masked
    assert "[EMAIL]" in masked and "[NUMBER]" in masked
    assert hashed_bow_vector(masked) == hashed_bow_vector(masked)
    assert len(hashed_bow_vector("مرحبا refund")) == 64
    with pytest.raises(ValueError):
        hashed_bow_vector("test", 0)
    with pytest.raises(ValueError):
        TicketDeskRuntime(tmp_path, layout="invalid")


@pytest.mark.parametrize("command", ["demo-crash-recovery", "demo-failover"])
def test_demos_verify_actual_state_and_preserve_application(tmp_path, command, capsys):
    marker = tmp_path / "keep.txt"
    marker.write_text("application data")
    assert core_main([command, "--data-dir", str(tmp_path)]) == 0
    result = json.loads(capsys.readouterr().out)
    if command == "demo-crash-recovery":
        assert result["rows"] == [{"id": "committed"}]
        assert result["recovery"]["undo_applied"] >= 1
    else:
        assert result["verified"] is True
        assert result["old_leader"] != result["new_leader"]
        assert all(len(rows) == 2 for rows in result["replicas"].values())
    assert marker.read_text() == "application data"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["keep.txt"]
