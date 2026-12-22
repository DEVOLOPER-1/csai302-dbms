"""M6 full-stack integration across storage, SQL, transactions, vectors, and Raft."""

from __future__ import annotations

import csv
from pathlib import Path
from unittest.mock import patch

import pytest

from dbcore.distributed import RaftCluster
from dbcore.query.joins import HashJoin
from ticketdesk.agent.triage import TicketDeskRuntime

ROOT = Path(__file__).resolve().parents[2]


def _load_eva() -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    with (ROOT / "data/samples/tickets.csv").open(encoding="utf-8", newline="") as stream:
        tickets = [dict(row) for row in csv.DictReader(stream)]
    with (ROOT / "data/samples/tickets_labeled.csv").open(encoding="utf-8", newline="") as stream:
        labels = [dict(row) for row in csv.DictReader(stream)]
    return tickets, labels


def test_m6_full_stack(tmp_path: Path) -> None:
    _tickets, labels = _load_eva()
    label = next(row for row in labels if row["ticket_id"] == "T002701")
    assert label["is_escalated"] == "1"

    with TicketDeskRuntime(tmp_path) as runtime:
        loaded = runtime.load_eva(ROOT / "data")
        assert loaded == {"tickets": 3000, "labels": 900, "kb_documents": 164}
        pipeline = runtime.pipeline()

        _, stats = pipeline.executor.execute_with_stats(
            pipeline.executor.parse("SELECT * FROM tickets WHERE ticket_id = 'T002701'")
        )
        assert stats.used_index == "bptree"

        joined = HashJoin(
            [dict(row) for _, row in runtime.stores["tickets"].scan()],
            [dict(row) for _, row in runtime.stores["ticket_labels"].scan()],
            "ticket_id",
        ).execute()
        assert len(joined) == 900

        before = {
            name: [dict(row) for _, row in runtime.stores[name].scan()]
            for name in ("ticket_labels", "agent_actions", "ticket_events")
        }
        original_insert = pipeline.transactions.insert

        def failing_insert(txn, name, record):
            if name == "ticket_events":
                raise RuntimeError("M6 injected crash")
            return original_insert(txn, name, record)

        with (
            patch.object(pipeline.transactions, "insert", side_effect=failing_insert),
            pytest.raises(RuntimeError, match="injected"),
        ):
            pipeline.process_ticket("T002701")

        after = {
            name: [dict(row) for _, row in runtime.stores[name].scan()]
            for name in ("ticket_labels", "agent_actions", "ticket_events")
        }
        assert after == before

        result = pipeline.process_ticket("T002701")
        assert result.category == "billing"
        assert result.action_type == "escalate"
        assert result.cited_article_id is not None
        assert len([row for _, row in runtime.stores["agent_actions"].scan()]) == 1
        assert {row["stage"] for _, row in runtime.stores["ticket_events"].scan()} == {
            "input",
            "supervisor",
            "detective",
            "scholar",
        }

    with TicketDeskRuntime(tmp_path) as reopened:
        assert len([row for _, row in reopened.stores["agent_actions"].scan()]) == 1
        assert reopened.ticket_vectors.count() == 3000
        assert reopened.kb_vectors.count() == 164

    raft = RaftCluster(tmp_path / "raft", ("n0", "n1", "n2"), seed=302)
    assert raft.elect()
    crashed = raft.leaders()[0].node_id
    raft.kill_node(crashed)
    raft.elect()
    assert raft.leaders()[0].node_id != crashed
