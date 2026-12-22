"""Unit tests for durable Two-Phase Commit (2PC) coordinator and participants."""

from __future__ import annotations

import time
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import pytest

from dbcore.catalog import TableSchema
from dbcore.distributed.twopc import (
    DTxState,
    ShardOperation,
    TwoPCParticipant,
    TwoPCParticipantProtocol,
    TwoPhaseCoordinator,
    Vote,
)
from dbcore.storage import BufferPool, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import Record
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKETS_SCHEMA


def _open_shard(
    base_dir: Path,
    shard_id: str,
    schema: TableSchema,
) -> tuple[DiskManager, TableStore, TwoPCParticipant]:
    shard_dir = base_dir / shard_id
    shard_dir.mkdir(parents=True, exist_ok=True)
    disk = DiskManager(shard_dir / f"{schema.name}.db")
    pool = BufferPool(disk, LRUPolicy(capacity=16), capacity=16)
    store = TableStore(schema, pool, RowLayout())
    participant = TwoPCParticipant(shard_id, shard_dir / "2pc.log", {schema.name: store})
    return disk, store, participant


def _sample_ops() -> dict[str, list[ShardOperation]]:
    return {
        "shard-0": [
            ShardOperation(
                table_name="tickets",
                op="insert",
                key="T002701",
                record={
                    "ticket_id": "T002701",
                    "created_at": "2025-11-11T13:41:00",
                    "channel": "email",
                    "customer_id": "CU00719",
                    "language": "ar",
                    "subject": "Order problem",
                    "message": "Order delayed and I need update.",
                    "product": "shampoo",
                    "priority": "high",
                },
            )
        ],
        "shard-1": [
            ShardOperation(
                table_name="agent_actions",
                op="insert",
                key="ACT-001",
                record={
                    "action_id": "ACT-001",
                    "ticket_id": "T002701",
                    "action_type": "escalate",
                    "category": "billing",
                    "cited_article_id": "A0016",
                    "confidence": 0.92,
                    "needs_human_review": True,
                    "rationale": "High priority escalation",
                    "created_at": "2025-11-11T13:45:00",
                },
            )
        ],
        "shard-2": [
            ShardOperation(
                table_name="ticket_events",
                op="insert",
                key="EVT-001",
                record={
                    "event_id": "EVT-001",
                    "ticket_id": "T002701",
                    "stage": "guardrail",
                    "actor": "hmas-moe",
                    "payload_summary": "Escalated with citation A0016",
                    "created_at": "2025-11-11T13:45:01",
                },
            )
        ],
    }


class _UnreachableParticipant:
    """Test double simulating a dead or hung shard during Phase 1."""

    def __init__(self, shard_id: str, *, delay_sec: float = 0.0) -> None:
        self.shard_id = shard_id
        self.delay_sec = delay_sec
        self.aborted: list[str] = []

    def prepare(self, dtx_id: str, operations: Sequence[ShardOperation]) -> Vote:
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)
            return Vote.COMMIT
        raise ConnectionError(f"Shard {self.shard_id} unreachable")

    def commit(self, dtx_id: str) -> None:
        raise AssertionError("commit must not be called on unreachable shard")

    def abort(self, dtx_id: str) -> None:
        self.aborted.append(dtx_id)


def test_atomic_cross_shard_commit_survives_restart(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d1, s1, p1 = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    d2, s2, p2 = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    assert isinstance(p0, TwoPCParticipantProtocol)

    coord = TwoPhaseCoordinator(
        tmp_path / "coordinator.log",
        {"shard-0": p0, "shard-1": p1, "shard-2": p2},
    )
    state = coord.execute_distributed_tx(_sample_ops(), dtx_id="dtx-atomic-1")
    assert state == DTxState.COMMITTED
    assert len(list(s0.scan())) == 1
    assert len(list(s1.scan())) == 1
    assert len(list(s2.scan())) == 1
    for disk in (d0, d1, d2):
        disk.close()

    # Reopen all 3 shards from disk and verify rows survived restart.
    r0_d, r0_s, _ = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    r1_d, r1_s, _ = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    r2_d, r2_s, _ = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    try:
        assert [row["ticket_id"] for _, row in r0_s.scan()] == ["T002701"]
        assert [row["action_id"] for _, row in r1_s.scan()] == ["ACT-001"]
        assert [row["event_id"] for _, row in r2_s.scan()] == ["EVT-001"]
    finally:
        for disk in (r0_d, r1_d, r2_d):
            disk.close()


def test_participant_vote_abort_rolls_back_all_shards(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d1, s1, p1 = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    d2, s2, p2 = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    try:
        ops = _sample_ops()
        # Missing required non-nullable column on shard-2 forces Vote.ABORT.
        ops["shard-2"] = [
            ShardOperation(
                table_name="ticket_events",
                op="insert",
                key="EVT-BAD",
                record={"event_id": "EVT-BAD"},
            )
        ]
        coord = TwoPhaseCoordinator(
            tmp_path / "coordinator.log",
            {"shard-0": p0, "shard-1": p1, "shard-2": p2},
        )
        state = coord.execute_distributed_tx(ops, dtx_id="dtx-vote-abort")
        assert state == DTxState.ABORTED
        assert list(s0.scan()) == []
        assert list(s1.scan()) == []
        assert list(s2.scan()) == []
        assert p0.prepared_dtx_ids == set()
        assert p1.prepared_dtx_ids == set()
    finally:
        for disk in (d0, d1, d2):
            disk.close()


def test_unreachable_or_timed_out_participant_aborts_cleanly(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d2, s2, p2 = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    try:
        dead_p1 = _UnreachableParticipant("shard-1")
        coord = TwoPhaseCoordinator(
            tmp_path / "coordinator.log",
            {"shard-0": p0, "shard-1": dead_p1, "shard-2": p2},
            prepare_timeout_sec=0.1,
        )
        state = coord.execute_distributed_tx(_sample_ops(), dtx_id="dtx-unreachable")
        assert state == DTxState.ABORTED
        assert list(s0.scan()) == []
        assert list(s2.scan()) == []
        assert dead_p1.aborted == ["dtx-unreachable"]

        # Slow participant exceeding prepare_timeout_sec also aborts.
        slow_p1 = _UnreachableParticipant("shard-1", delay_sec=0.25)
        coord_timeout = TwoPhaseCoordinator(
            tmp_path / "coordinator.log",
            {"shard-0": p0, "shard-1": slow_p1, "shard-2": p2},
            prepare_timeout_sec=0.05,
        )
        assert coord_timeout.execute_distributed_tx(_sample_ops(), dtx_id="dtx-timeout") == (
            DTxState.ABORTED
        )
        assert list(s0.scan()) == []
    finally:
        for disk in (d0, d2):
            disk.close()


def test_coordinator_crash_after_decision_commit_recovers_idempotently(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d1, s1, p1 = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    d2, s2, p2 = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    try:
        log_path = tmp_path / "coordinator.log"
        participants = {"shard-0": p0, "shard-1": p1, "shard-2": p2}
        coord = TwoPhaseCoordinator(log_path, participants)

        with pytest.raises(RuntimeError, match="Simulated coordinator crash"):
            coord.execute_distributed_tx(
                _sample_ops(),
                dtx_id="dtx-crash-commit",
                crash_after_decision=True,
            )

        # Before recovery, shards are still PREPARED and nothing is committed.
        assert list(s0.scan()) == []
        assert "dtx-crash-commit" in p0.prepared_dtx_ids

        # Restart a fresh coordinator from the durable CoordinatorLog.
        restarted_coord = TwoPhaseCoordinator(log_path, participants)
        recovered = restarted_coord.recover_pending()
        assert recovered == {"dtx-crash-commit": DTxState.COMMITTED}
        assert len(list(s0.scan())) == 1
        assert len(list(s1.scan())) == 1
        assert len(list(s2.scan())) == 1

        # Second recovery pass and duplicate commit calls are idempotent.
        assert restarted_coord.recover_pending() == {}
        p0.commit("dtx-crash-commit")
        assert len(list(s0.scan())) == 1
    finally:
        for disk in (d0, d1, d2):
            disk.close()


def test_participant_crash_after_prepared_recovers_on_retry(tmp_path: Path) -> None:
    d0, _, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    ops = _sample_ops()["shard-0"]

    assert p0.prepare("dtx-p-crash", ops) == Vote.COMMIT
    # Concurrent conflicting prepare on same key must vote ABORT while locked.
    assert p0.prepare("dtx-conflict", ops) == Vote.ABORT
    d0.close()

    # Restart participant from its durable 2pc.log while still PREPARED.
    reopened_d0, reopened_s0, reopened_p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    try:
        assert "dtx-p-crash" in reopened_p0.prepared_dtx_ids
        assert reopened_p0.prepare("dtx-conflict-2", ops) == Vote.ABORT

        reopened_p0.commit("dtx-p-crash")
        reopened_p0.commit("dtx-p-crash")  # idempotent retry
        assert reopened_p0.prepared_dtx_ids == set()
        assert [row["ticket_id"] for _, row in reopened_s0.scan()] == ["T002701"]
    finally:
        reopened_d0.close()


def _ticket(number: int, **changes: str) -> Record:
    record = dict(_sample_ops()["shard-0"][0].record)
    return {**record, "ticket_id": f"T{number:06}", **changes}


def _ticket_op(op: Literal["insert", "update"], record: Record) -> ShardOperation:
    return ShardOperation("tickets", op, str(record["ticket_id"]), record)


def _rows(store: TableStore) -> list[Record]:
    return [row for _, row in store.scan()]


def test_update_commits_with_inserts_on_other_shards_and_survives_restart(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d1, _, p1 = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    d2, _, p2 = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    s0.insert_records([_ticket(1), _ticket(2701), _ticket(3)])
    s0.flush()
    updated = _ticket(2701, priority="low")
    coord = TwoPhaseCoordinator(
        tmp_path / "coordinator.log", {"shard-0": p0, "shard-1": p1, "shard-2": p2}
    )
    ops = {**_sample_ops(), "shard-0": [_ticket_op("update", updated)]}
    assert coord.execute_distributed_tx(ops) == DTxState.COMMITTED
    assert _rows(s0) == [_ticket(1), updated, _ticket(3)]
    for disk in (d0, d1, d2):
        disk.close()

    d0, s0, _ = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    d1, s1, _ = _open_shard(tmp_path, "shard-1", AGENT_ACTIONS_SCHEMA)
    d2, s2, _ = _open_shard(tmp_path, "shard-2", TICKET_EVENTS_SCHEMA)
    try:
        assert _rows(s0) == [_ticket(1), updated, _ticket(3)]
        assert len(_rows(s1)) == len(_rows(s2)) == 1
    finally:
        for disk in (d0, d1, d2):
            disk.close()


def test_aborted_update_keeps_the_old_row(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    try:
        s0.insert_record(_ticket(1))
        coord = TwoPhaseCoordinator(
            tmp_path / "coordinator.log",
            {"shard-0": p0, "shard-1": _UnreachableParticipant("shard-1")},
        )
        ops = {"shard-0": [_ticket_op("update", _ticket(1, priority="low"))], "shard-1": []}
        assert coord.execute_distributed_tx(ops) == DTxState.ABORTED
        assert _rows(s0) == [_ticket(1)]
    finally:
        d0.close()


def test_update_that_outgrows_its_page_keeps_every_row(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    try:
        rows = [_ticket(number) for number in range(40)]
        s0.insert_records(rows)
        rows[5] = _ticket(5, message="x" * 3000)
        assert p0.prepare("grow", [_ticket_op("update", rows[5])]) == Vote.COMMIT
        p0.commit("grow")
        assert _rows(s0) == rows
    finally:
        d0.close()


def test_update_needs_an_existing_row_and_a_matching_key(tmp_path: Path) -> None:
    d0, s0, p0 = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    try:
        s0.insert_record(_ticket(1))
        wrong_key = ShardOperation("tickets", "update", "T000009", _ticket(1))
        assert p0.prepare("missing", [_ticket_op("update", _ticket(2))]) == Vote.ABORT
        assert p0.prepare("wrong-key", [wrong_key]) == Vote.ABORT

        # An update can target a row inserted earlier in the same transaction.
        final = _ticket(2, priority="low")
        ops = [_ticket_op("insert", _ticket(2)), _ticket_op("update", final)]
        assert p0.prepare("insert-update", ops) == Vote.COMMIT
        p0.commit("insert-update")
        assert _rows(s0) == [_ticket(1), final]
    finally:
        d0.close()


@pytest.mark.parametrize("restart", [False, True])
def test_commit_retried_after_a_failed_commit_record_applies_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restart: bool
) -> None:
    disk, store, participant = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    store.insert_record(_ticket(1))
    store.flush()
    updated = _ticket(1, priority="low")
    ops = [_ticket_op("insert", _ticket(2)), _ticket_op("update", updated)]
    assert participant.prepare("retry", ops) == Vote.COMMIT

    def fail(entry: object) -> None:
        raise OSError("crash before COMMITTED is logged")

    # The rows are already on disk when writing the COMMITTED record fails.
    with monkeypatch.context() as patch:
        patch.setattr(participant, "_append_log", fail)
        with pytest.raises(OSError, match="crash before"):
            participant.commit("retry")
    if restart:
        disk.close()
        disk, store, participant = _open_shard(tmp_path, "shard-0", TICKETS_SCHEMA)
    try:
        assert participant.prepared_dtx_ids == {"retry"}
        participant.commit("retry")
        assert _rows(store) == [updated, _ticket(2)]
    finally:
        disk.close()
