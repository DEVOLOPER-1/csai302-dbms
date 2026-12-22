"""End-to-end M5 test: a sharded EVA cluster with Raft replicas and two-phase commit.

Three nodes each hold a replica of three shards. A shard is a Raft group whose replicated
commands drive one ``TwoPCParticipant`` per replica, so prepared and committed state
survives the loss of any single node. Every node also stores the knowledge-base vectors.
"""

from __future__ import annotations

import csv
import math
import struct
from collections.abc import Callable, Iterable, Iterator, Sequence
from itertools import islice
from pathlib import Path
from typing import Any, Literal, cast

import pytest

from dbcore.distributed import (
    ClusterNode,
    DTxState,
    HashShardRouter,
    NetworkError,
    RaftCluster,
    RaftNode,
    ShardOperation,
    TwoPCParticipant,
    TwoPhaseCoordinator,
    Vote,
)
from dbcore.types import Record
from dbcore.vector import DistanceMetric, ExactVectorIndex, VectorStore
from ticketdesk.knowledge import hashed_bow_vector, load_kb_jsonl
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKETS_SCHEMA

SAMPLES = Path(__file__).resolve().parents[2] / "data" / "samples"
TICKETS_PATH = SAMPLES / "tickets.csv"
SCHEMAS = {
    schema.name: schema for schema in (TICKETS_SCHEMA, AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA)
}
NODES = ("n0", "n1", "n2")
SHARDS = 3
NUM_TICKETS = 90
DIMENSION = 64


class RaftShard:
    """One shard replicated by Raft; it acts as a single two-phase commit participant."""

    def __init__(self, root: Path, index: int) -> None:
        self.shard_id = f"shard-{index}"
        self.root = root / self.shard_id
        self.raft = RaftCluster(self.root / "raft", NODES, seed=302 + index)
        self.stores: dict[str, ClusterNode] = {}
        self.participants: dict[str, TwoPCParticipant] = {}
        self.votes: dict[tuple[str, str], Vote] = {}
        for name in NODES:
            self._attach(name)

    def _attach(self, name: str) -> None:
        """Connect a replica's tables to its Raft log; replayed commands are idempotent."""
        node = self.stores[name] = ClusterNode(name, self.root / "tables")
        participant = self.participants[name] = TwoPCParticipant(
            self.shard_id,
            node.path / "2pc.log",
            {table: node.create_table(schema) for table, schema in SCHEMAS.items()},
        )

        def apply(command: Any) -> None:
            dtx_id = command["dtx_id"]
            if command["event"] == "prepare":
                ops = [ShardOperation.from_dict(raw) for raw in command["operations"]]
                self.votes[name, dtx_id] = participant.prepare(dtx_id, ops)
            elif command["event"] == "commit":
                participant.commit(dtx_id)
            else:
                participant.abort(dtx_id)

        for command in self.raft.applied[name]:
            apply(command)
        self.raft.nodes[name].apply_fn = apply

    def leader(self) -> RaftNode:
        """Return the newest leader, electing one if the last one crashed."""
        if not self.raft.leaders():
            self.raft.elect()
        return max(self.raft.leaders(), key=lambda node: node.current_term)

    def _replicate(self, event: str, dtx_id: str, **extra: object) -> str:
        leader = self.leader()
        committed, _ = leader.propose(cast(Any, {"event": event, "dtx_id": dtx_id, **extra}))
        if not committed:
            raise NetworkError(f"{self.shard_id} has no quorum")
        return leader.node_id

    def prepare(self, dtx_id: str, operations: Sequence[ShardOperation]) -> Vote:
        raw = [op.to_dict() for op in operations]
        return self.votes[self._replicate("prepare", dtx_id, operations=raw), dtx_id]

    def commit(self, dtx_id: str) -> None:
        self._replicate("commit", dtx_id)

    def abort(self, dtx_id: str) -> None:
        self._replicate("abort", dtx_id)

    def kill(self, name: str) -> None:
        self.raft.kill_node(name)
        self.stores[name].kill()

    def restart(self, name: str) -> None:
        self.raft.restart_node(name)
        self._attach(name)

    def rows(self, name: str, table: str) -> list[Record]:
        return [row for _, row in self.stores[name].table(table).scan()]


class EvaCluster:
    """Three nodes, three Raft-replicated shards, and one transaction coordinator."""

    def __init__(self, root: Path) -> None:
        self.router = HashShardRouter(SHARDS)
        self.shards = [RaftShard(root, index) for index in range(SHARDS)]
        self.log_path = root / "coordinator.log"
        self.alive = set(NODES)
        self.restart_coordinator()

    def restart_coordinator(self) -> None:
        self.coordinator = TwoPhaseCoordinator(
            self.log_path,
            {shard.shard_id: shard for shard in self.shards},
            prepare_timeout_sec=60,
        )

    def shard_of(self, key: str) -> RaftShard:
        return self.shards[self.router.shard_for(key)]

    def execute(self, ops: Iterable[ShardOperation], **options: Any) -> DTxState:
        """Route each operation by its key and run them as one transaction."""
        routed: dict[str, list[ShardOperation]] = {}
        for op in ops:
            routed.setdefault(self.shard_of(op.key).shard_id, []).append(op)
        return self.coordinator.execute_distributed_tx(routed, **options)

    def kill(self, name: str) -> None:
        self.alive.remove(name)
        for shard in self.shards:
            shard.kill(name)

    def restart(self, name: str) -> None:
        self.alive.add(name)
        for shard in self.shards:
            shard.restart(name)

    def settle(self) -> None:
        """Let heartbeats bring every reachable replica up to date."""
        for shard in self.shards:
            shard.leader()
            shard.raft.tick(40)

    def contents(self) -> dict[str, dict[str, Record]]:
        """Return all rows by table and key, after checking placement and replicas."""
        self.settle()
        found: dict[str, dict[str, Record]] = {table: {} for table in SCHEMAS}
        for shard in self.shards:
            for table, schema in SCHEMAS.items():
                copies = [shard.rows(name, table) for name in sorted(self.alive)]
                assert all(copy == copies[0] for copy in copies)
                for row in copies[0]:
                    key = str(row[cast(str, schema.primary_key)])
                    assert self.shard_of(key) is shard
                    assert key not in found[table], f"{table} {key} is stored twice"
                    found[table][key] = row
        return found


def _op(table: str, record: Record, op: Literal["insert", "update"] = "insert") -> ShardOperation:
    return ShardOperation(table, op, str(record[cast(str, SCHEMAS[table].primary_key)]), record)


@pytest.fixture(scope="module")
def tickets() -> dict[str, Record]:
    with TICKETS_PATH.open(encoding="utf-8", newline="") as handle:
        return {row["ticket_id"]: dict(row) for row in islice(csv.DictReader(handle), NUM_TICKETS)}


@pytest.fixture
def cluster(tmp_path: Path, tickets: dict[str, Record]) -> Iterator[EvaCluster]:
    """A cluster loaded with EVA tickets through one cross-shard transaction."""
    eva = EvaCluster(tmp_path)
    assert eva.execute(_op("tickets", row) for row in tickets.values()) == DTxState.COMMITTED
    yield eva
    for shard in eva.shards:
        for node in shard.stores.values():
            node.kill()


def _escalation(
    cluster: EvaCluster, ticket: Record, article_id: str = "A0016"
) -> list[ShardOperation]:
    """Escalate a ticket: its update, action, and event are on three different shards."""
    ticket_id = str(ticket["ticket_id"])
    used = {cluster.shard_of(ticket_id).shard_id}

    def key_on_new_shard(prefix: str) -> str:
        keys = (f"{prefix}-{ticket_id}-{number}" for number in range(1000))
        key = next(key for key in keys if cluster.shard_of(key).shard_id not in used)
        used.add(cluster.shard_of(key).shard_id)
        return key

    action: Record = {
        "action_id": key_on_new_shard("ACT"),
        "ticket_id": ticket_id,
        "action_type": "escalate",
        "category": "billing",
        "cited_article_id": article_id,
        "confidence": 0.92,
        "needs_human_review": True,
        "rationale": "High priority escalation",
        "created_at": ticket["created_at"],
    }
    event: Record = {
        "event_id": key_on_new_shard("EVT"),
        "ticket_id": ticket_id,
        "stage": "guardrail",
        "actor": "hmas-moe",
        "payload_summary": f"Escalated with citation {article_id}",
        "created_at": ticket["created_at"],
    }
    return [
        _op("tickets", {**ticket, "priority": "escalated"}, "update"),
        _op("agent_actions", action),
        _op("ticket_events", event),
    ]


def _apply(state: dict[str, dict[str, Record]], ops: Iterable[ShardOperation]) -> None:
    for op in ops:
        state[op.table_name][op.key] = op.record


def _initial(tickets: dict[str, Record]) -> dict[str, dict[str, Record]]:
    return {"tickets": dict(tickets), "agent_actions": {}, "ticket_events": {}}


def test_cross_shard_commits_survive_leader_failover_and_rejoin(
    cluster: EvaCluster, tickets: dict[str, Record]
) -> None:
    expected = _initial(tickets)
    assert cluster.contents() == expected
    assert all(shard.rows("n0", "tickets") for shard in cluster.shards)

    first, second = list(tickets.values())[:2]
    ops = _escalation(cluster, first)
    assert cluster.execute(ops) == DTxState.COMMITTED
    _apply(expected, ops)

    # Crash the node that leads the ticket's shard, together with all its replicas.
    shard = cluster.shard_of(str(first["ticket_id"]))
    crashed, old_term = shard.leader().node_id, shard.leader().current_term
    cluster.kill(crashed)
    assert shard.leader().node_id != crashed
    assert shard.leader().current_term > old_term
    assert cluster.contents() == expected

    # Two of three nodes still commit across shards.
    ops = _escalation(cluster, second)
    assert cluster.execute(ops) == DTxState.COMMITTED
    _apply(expected, ops)
    assert cluster.contents() == expected

    # The crashed node returns with its old files and copies what it missed.
    cluster.restart(crashed)
    assert cluster.contents() == expected


def test_rejected_transaction_changes_no_shard(
    cluster: EvaCluster, tickets: dict[str, Record]
) -> None:
    ticket = next(iter(tickets.values()))
    update, action, event = _escalation(cluster, ticket)
    incomplete = ShardOperation("ticket_events", "insert", event.key, {"event_id": event.key})
    assert cluster.execute([update, action, incomplete]) == DTxState.ABORTED
    assert cluster.contents() == _initial(tickets)

    # The abort released its locks, so the corrected transaction commits.
    assert cluster.execute([update, action, event]) == DTxState.COMMITTED


def test_prepared_transaction_survives_coordinator_and_leader_crash(
    cluster: EvaCluster, tickets: dict[str, Record]
) -> None:
    ticket = next(iter(tickets.values()))
    ops = _escalation(cluster, ticket)
    with pytest.raises(RuntimeError, match="Simulated coordinator crash"):
        cluster.execute(ops, dtx_id="decided", crash_after_decision=True)
    assert cluster.contents() == _initial(tickets)

    crashed = cluster.shard_of(str(ticket["ticket_id"])).leader().node_id
    cluster.kill(crashed)
    cluster.restart_coordinator()
    assert cluster.coordinator.recover_pending() == {"decided": DTxState.COMMITTED}
    assert cluster.coordinator.recover_pending() == {}

    cluster.restart(crashed)
    expected = _initial(tickets)
    _apply(expected, ops)
    assert cluster.contents() == expected


@pytest.mark.parametrize("break_shard", ["partition", "majority_down"])
def test_shard_without_quorum_aborts_the_whole_transaction(
    cluster: EvaCluster, tickets: dict[str, Record], break_shard: str
) -> None:
    ticket = next(iter(tickets.values()))
    ops = _escalation(cluster, ticket)
    shard = cluster.shard_of(ops[1].key)
    leader = shard.leader().node_id
    others = [name for name in NODES if name != leader]
    repair: Callable[[], None]
    if break_shard == "partition":
        shard.raft.partition([leader], others)
        repair = shard.raft.heal_partitions
    else:
        for name in others:
            shard.kill(name)

        def repair() -> None:
            for name in others:
                shard.restart(name)

    assert cluster.execute(ops, dtx_id="no-quorum") == DTxState.ABORTED

    # The abort reaches the broken shard once it has a quorum again.
    repair()
    cluster.settle()
    assert cluster.coordinator.recover_pending() == {"no-quorum": DTxState.ABORTED}
    assert cluster.contents() == _initial(tickets)
    assert cluster.execute(ops) == DTxState.COMMITTED


def _nearest(
    vectors: dict[str, tuple[float, ...]],
    query: Sequence[float],
    k: int,
    metric: DistanceMetric,
) -> list[tuple[str, float]]:
    """Rank every article without the engine: best score first, then by article id."""
    size = f"<{DIMENSION}f"
    ranked = []
    for article_id, source in vectors.items():
        vector = struct.unpack(size, struct.pack(size, *source))  # Stored as float32.
        score = math.dist(query, vector)
        if metric == DistanceMetric.COSINE:
            dot = math.fsum(a * b for a, b in zip(query, vector, strict=True))
            score = dot / (math.hypot(*query) * math.hypot(*vector))
        ranked.append((article_id, score))
    sign = -1 if metric == DistanceMetric.COSINE else 1
    # Rounding keeps equal scores equal when they are computed in a different way.
    return sorted(ranked, key=lambda item: (sign * round(item[1], 12), item[0]))[:k]


def test_escalation_cites_the_nearest_article_and_search_survives_a_crash(
    cluster: EvaCluster, tickets: dict[str, Record], tmp_path: Path
) -> None:
    vectors = {
        article.doc_id: hashed_bow_vector(
            " ".join((article.title, article.body_markdown, *article.tags)), DIMENSION
        )
        for article in load_kb_jsonl(SAMPLES / "kb_articles.jsonl")
    }
    assert len(vectors) == 160
    for name in NODES:
        store = VectorStore(tmp_path / "vectors" / name, DIMENSION)
        for article_id, vector in vectors.items():
            store.upsert(article_id, vector)

    ticket = next(iter(tickets.values()))
    query = hashed_bow_vector(f"{ticket['subject']} {ticket['message']}", DIMENSION)

    def search_live_nodes(k: int, metric: DistanceMetric) -> list[str]:
        """Search each live node's reopened store and require the exact answer from all."""
        expected = _nearest(vectors, query, k, metric)
        for name in sorted(cluster.alive):
            index = ExactVectorIndex(VectorStore(tmp_path / "vectors" / name, DIMENSION))
            hits = index.search(query, k=k, metric=metric)
            assert [hit.item_id for hit in hits] == [article_id for article_id, _ in expected]
            assert [hit.score for hit in hits] == pytest.approx([score for _, score in expected])
        return [article_id for article_id, _ in expected]

    cited = search_live_nodes(5, DistanceMetric.COSINE)[0]
    ops = _escalation(cluster, ticket, cited)
    assert cluster.execute(ops) == DTxState.COMMITTED
    cluster.kill(cluster.shard_of(ops[1].key).leader().node_id)

    assert search_live_nodes(5, DistanceMetric.COSINE)[0] == cited
    for metric in DistanceMetric:
        search_live_nodes(10, metric)
    assert cluster.contents()["agent_actions"][ops[1].key]["cited_article_id"] == cited
