"""Reproducible M5 distributed benchmarks over the EVA tickets.

Suite 1 (``scaling``) measures the cost of sharding and replication. Suite 2
(``consensus``) compares one durable node, Raft, and two-phase commit on the same
three-row transaction, and measures Raft failover and catch-up. Suite 3 (``vector``)
measures exact top-k search over knowledge-base articles and tickets.

Every node runs in one process and is visited in turn, without network delay. The
numbers therefore show protocol and disk overhead, not parallel speed-up. Raft elections
wait for logical ticks, so failover results also record how many ticks passed.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import shutil
import struct
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast

from dbcore.distributed import (
    ClusterNode,
    DTxState,
    HashShardRouter,
    PartitionedCluster,
    RaftCluster,
    RaftNode,
    ShardOperation,
    TwoPCParticipant,
    TwoPhaseCoordinator,
)
from dbcore.types import Record
from dbcore.vector import DistanceMetric, ExactVectorIndex, SearchHit, VectorStore
from ticketdesk.knowledge import hashed_bow_vector, load_kb_jsonl
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKETS_SCHEMA

try:
    from benchmarks.harness import (  # ty: ignore[import-not-found]
        BenchmarkResult,
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )
except ModuleNotFoundError:
    from harness import (  # ty: ignore[import-not-found]
        BenchmarkResult,
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )

ROOT = Path(__file__).resolve().parents[1]
TICKETS_SOURCE = "data/samples/tickets.csv"
EXECUTION = "one process, nodes visited sequentially, no network delay"

# Suite 1: (shards, replication factor); a cluster has one node per shard.
SCALING_LAYOUTS = ((1, 1), (3, 1), (5, 1), (3, 3), (5, 3))
SINGLE_WRITES = 500

# Suite 2: each transaction inserts one ticket, one agent action, and one event.
TX_SCHEMAS = (TICKETS_SCHEMA, AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA)
TRANSACTIONS = 100
LONG_LOG = 500
LONG_LOG_TRANSACTIONS = 20
FAILOVER_LOG = 100

# Suite 3: a query is the text of one ticket.
KB_SOURCE = "data/samples/kb_articles.jsonl"
TICKET_COUNTS = (1000, 3000)
DIMENSIONS = (32, 64, 128)
TOP_K = (5, 10)
QUERIES = 3

type Transaction = dict[str, Record]


@dataclass(frozen=True)
class Settings:
    """Run parameters shared by every scenario."""

    seed: int
    warmup: int
    runs: int
    command: tuple[str, ...]

    @property
    def total(self) -> int:
        return self.warmup + self.runs


def _load_tickets() -> list[Record]:
    with (ROOT / TICKETS_SOURCE).open(encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def _combine(runs: Sequence[Sequence[CorrectnessCheck]]) -> list[CorrectnessCheck]:
    """Merge the same checks from several runs; one failing run fails the check."""
    merged = []
    for checks in zip(*runs, strict=True):
        shown = next((check for check in checks if not check.passed), checks[0])
        merged.append(replace(shown, detail=f"{shown.detail}; {len(checks)} run(s) verified"))
    return merged


def _measure[T](
    settings: Settings,
    name: str,
    subjects: Sequence[T],
    action: Callable[[T], bool],
    verify: Callable[[T], list[CorrectnessCheck]],
    *,
    operations: int,
    dataset_size: int,
    config: Mapping[str, object],
    dataset_source: str = TICKETS_SOURCE,
) -> BenchmarkResult:
    """Time ``action`` alone; the prepared subjects are verified afterwards.

    Pass one subject per run when the action changes it, or a single shared one.
    """
    outcomes: list[bool] = []

    def run_once() -> list[CorrectnessCheck]:
        outcomes.append(action(subjects[len(outcomes) % len(subjects)]))
        return []

    result = run_benchmark(
        name=name,
        fn=run_once,
        operations_per_run=operations,
        dataset_source=dataset_source,
        dataset_size=dataset_size,
        config={"execution": EXECUTION, **config, "operations_per_run": operations},
        seed=settings.seed,
        command=settings.command,
        warmup_runs=settings.warmup,
        measured_runs=settings.runs,
    )
    checks = _combine([verify(subject) for subject in subjects])
    checks.append(
        CorrectnessCheck("operation_results", all(outcomes), f"{len(outcomes)} run(s) as expected")
    )
    return replace(result, correctness=checks)


# Suite 1: sharding and replication


def _by_id(rows: Sequence[Record]) -> list[Record]:
    return sorted(rows, key=lambda row: str(row["ticket_id"]))


def _open_cluster(
    path: Path, shards: int, replication: int, rows: Sequence[Record]
) -> PartitionedCluster:
    cluster = PartitionedCluster.open(
        path,
        HashShardRouter(shards),
        "ticket_id",
        num_nodes=shards,
        replication_factor=replication,
    )
    cluster.create_table(TICKETS_SCHEMA)
    if rows:
        cluster.insert_many("tickets", rows)
    return cluster


def _verify_cluster(
    cluster: PartitionedCluster, expected: Sequence[Record]
) -> list[CorrectnessCheck]:
    """Compare every replica with the source data."""
    rows = list(cluster.scan("tickets"))
    copies = [[member.scan("tickets") for member in group.members] for group in cluster.groups]
    placed = all(
        cluster.router.shard_for(row["ticket_id"]) == group.shard_id
        for group, replicas in zip(cluster.groups, copies, strict=True)
        for row in replicas[0]
    )
    return [
        CorrectnessCheck(
            "scan_matches_source",
            _by_id(rows) == _by_id(expected),
            f"{len(rows)} rows gathered, {len(expected)} expected",
        ),
        CorrectnessCheck(
            "replicas_identical",
            all(replica == replicas[0] for replicas in copies for replica in replicas),
            f"{sum(len(replicas) for replicas in copies)} replicas compared",
        ),
        CorrectnessCheck("rows_on_routed_shard", placed, "every row is on the shard it hashes to"),
    ]


def _measure_layout(
    settings: Settings, tickets: Sequence[Record], shards: int, replication: int
) -> list[BenchmarkResult]:
    """Time batch writes, single writes, point reads, and full scans for one layout."""
    lookups = list(tickets)
    random.Random(settings.seed).shuffle(lookups)

    def write_batch(cluster: PartitionedCluster) -> bool:
        return sum(cluster.insert_many("tickets", tickets).values()) == len(tickets)

    def write_singles(cluster: PartitionedCluster) -> bool:
        for row in tickets[-SINGLE_WRITES:]:
            cluster.insert("tickets", row)
        return True

    def read_points(cluster: PartitionedCluster) -> bool:
        return lookups == [
            cluster.get("tickets", row["ticket_id"], row["ticket_id"]) for row in lookups
        ]

    def scan_all(cluster: PartitionedCluster) -> bool:
        return sum(1 for _ in cluster.scan("tickets")) == len(tickets)

    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:

        def prepare(label: str, rows: Sequence[Record], count: int) -> list[PartitionedCluster]:
            return [
                stack.enter_context(
                    _open_cluster(Path(directory) / f"{label}_{run}", shards, replication, rows)
                )
                for run in range(count)
            ]

        def measure(
            operation: str,
            operations: int,
            clusters: list[PartitionedCluster],
            action: Callable[[PartitionedCluster], bool],
        ) -> BenchmarkResult:
            before = sum(cluster.network.messages_sent for cluster in clusters)
            result = _measure(
                settings,
                f"m5_scaling_{operation}_s{shards}_rf{replication}",
                clusters,
                action,
                lambda cluster: _verify_cluster(cluster, tickets),
                operations=operations,
                dataset_size=len(tickets),
                config={
                    "suite": "1_scaling",
                    "operation": operation,
                    "shards": shards,
                    "nodes": shards,
                    "replication_factor": replication,
                    "write_quorum": clusters[0].groups[0].write_quorum,
                },
            )
            sent = sum(cluster.network.messages_sent for cluster in clusters) - before
            result.config["network_messages_per_run"] = sent // settings.total
            result.config["rows_per_shard"] = [
                len(group.scan("tickets")) for group in clusters[0].groups
            ]
            return result

        batch = prepare("batch", [], settings.total)
        single = prepare("single", tickets[:-SINGLE_WRITES], settings.total)
        loaded = prepare("read", tickets, 1)
        return [
            measure("batch_write", len(tickets), batch, write_batch),
            measure("single_write", SINGLE_WRITES, single, write_singles),
            measure("point_read", len(tickets), loaded, read_points),
            measure("full_scan", len(tickets), loaded, scan_all),
        ]


def run_scaling_suite(settings: Settings, tickets: Sequence[Record]) -> list[BenchmarkResult]:
    """Measure every shard count and replication factor."""
    return [
        result
        for shards, replication in SCALING_LAYOUTS
        for result in _measure_layout(settings, tickets, shards, replication)
    ]


# Suite 2: one node, Raft, and two-phase commit


def _transaction(ticket: Record) -> Transaction:
    """Build the EVA escalation rows for one ticket."""
    ticket_id, created_at = ticket["ticket_id"], ticket["created_at"]
    return {
        "tickets": ticket,
        "agent_actions": {
            "action_id": f"ACT-{ticket_id}",
            "ticket_id": ticket_id,
            "action_type": "escalate",
            "category": "billing",
            "cited_article_id": "A0016",
            "confidence": 0.92,
            "needs_human_review": True,
            "rationale": "High priority escalation",
            "created_at": created_at,
        },
        "ticket_events": {
            "event_id": f"EVT-{ticket_id}",
            "ticket_id": ticket_id,
            "stage": "guardrail",
            "actor": "hmas-moe",
            "payload_summary": "Escalated with citation A0016",
            "created_at": created_at,
        },
    }


def _open_node(path: Path, name: str) -> ClusterNode:
    node = ClusterNode(name, path)
    for schema in TX_SCHEMAS:
        node.create_table(schema)
    return node


def _rows(node: ClusterNode, table: str) -> list[Record]:
    return [row for _, row in node.table(table).scan()]


def _holds(node: ClusterNode, tables: Sequence[str], expected: Sequence[Transaction]) -> bool:
    return all(_rows(node, table) == [item[table] for item in expected] for table in tables)


class RaftDatabase:
    """A Raft cluster whose nodes apply committed transactions to their own tables.

    The Raft log is the durable copy, so tables are written but not flushed per commit.
    """

    def __init__(self, path: Path, size: int, seed: int) -> None:
        self.path = path
        self.cluster = RaftCluster(path / "raft", [f"n{i}" for i in range(size)], seed=seed)
        self.tables: dict[str, ClusterNode] = {}
        for name in self.cluster.ids:
            self.attach(name)
        self.leader: RaftNode = self.cluster.elect()
        self.crashed = ""
        self.election_ticks = 0
        self.catch_up_ticks = 0

    def attach(self, name: str) -> None:
        """Give a node empty tables and replay what its log already holds."""
        old = self.tables.pop(name, None)
        if old is not None:
            old.kill()
        shutil.rmtree(self.path / "tables" / name, ignore_errors=True)
        node = self.tables[name] = _open_node(self.path / "tables", name)

        def apply(command: Any) -> None:
            for table, row in command.items():
                node.table(table).insert_record(row)

        for command in self.cluster.applied[name]:
            apply(command)
        self.cluster.nodes[name].apply_fn = apply

    def commit(self, transactions: Sequence[Transaction]) -> bool:
        return all(self.leader.propose(cast(Any, item))[0] for item in transactions)

    def fail_over(self, transaction: Transaction) -> bool:
        """Crash the leader, elect another, and commit one transaction through it."""
        self.crashed = self.leader.node_id
        self.cluster.kill_node(self.crashed)
        while not (leaders := self.cluster.leaders()):
            self.cluster.tick()
            self.election_ticks += 1
        self.leader = leaders[0]
        return self.commit([transaction])

    def rejoin(self) -> bool:
        """Restart the crashed node and wait until it has applied everything."""
        self.cluster.restart_node(self.crashed)
        self.attach(self.crashed)
        returned = self.cluster.nodes[self.crashed]
        while returned.last_applied < self.leader.last_applied:
            self.cluster.tick()
            self.catch_up_ticks += 1
        return True

    def close(self) -> None:
        for node in self.tables.values():
            node.kill()


def _write_raft_history(path: Path, size: int, seed: int, items: Sequence[Transaction]) -> None:
    """Store a committed log directly; committing it normally rewrites the file every time."""
    cluster = RaftCluster(path / "raft", [f"n{i}" for i in range(size)], seed=seed)
    cluster.elect()
    for node in cluster.nodes.values():
        state = json.loads(node.path.read_text(encoding="utf-8"))
        state["log"] = state["log"][:1] + [
            {"term": 1, "index": index, "command": item, "internal": False}
            for index, item in enumerate(items, 2)
        ]
        state["commit_index"] = len(state["log"])
        node.path.write_text(json.dumps(state), encoding="utf-8")


def _verify_raft(
    database: RaftDatabase, expected: Sequence[Transaction], names: Sequence[str] = ()
) -> list[CorrectnessCheck]:
    names = names or database.cluster.ids
    names_text = ", ".join(names)
    logs = [database.cluster.nodes[name].log for name in names]
    tables = [schema.name for schema in TX_SCHEMAS]
    return [
        CorrectnessCheck(
            "one_leader", len(database.cluster.leaders()) == 1, "exactly one live leader"
        ),
        CorrectnessCheck("logs_identical", all(log == logs[0] for log in logs), names_text),
        CorrectnessCheck(
            "tables_match_transactions",
            all(_holds(database.tables[name], tables, expected) for name in names),
            f"{len(expected)} transactions of 3 rows on {names_text}",
        ),
    ]


class TwoPhaseDatabase:
    """Three shards holding one table each, joined by a two-phase commit coordinator."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.nodes = {schema.name: _open_node(path, schema.name) for schema in TX_SCHEMAS}
        self.coordinator = TwoPhaseCoordinator(
            path / "coordinator.log",
            {
                name: TwoPCParticipant(name, node.path / "2pc.log", {name: node.table(name)})
                for name, node in self.nodes.items()
            },
        )

    def execute(self, item: Transaction) -> DTxState:
        return self.coordinator.execute_distributed_tx(
            {
                name: [ShardOperation(name, "insert", str(next(iter(row.values()))), row)]
                for name, row in item.items()
            }
        )

    def commit(self, transactions: Sequence[Transaction]) -> bool:
        return all(self.execute(item) == DTxState.COMMITTED for item in transactions)

    def close(self) -> None:
        for node in self.nodes.values():
            node.kill()


def _verify_two_phase(
    database: TwoPhaseDatabase, expected: Sequence[Transaction], spare: Transaction
) -> list[CorrectnessCheck]:
    """Also try a transaction that the last shard must reject, then crash every shard."""
    invalid: Transaction = {**spare, "ticket_events": {"event_id": "incomplete"}}
    aborted = database.execute(invalid) == DTxState.ABORTED
    for node in database.nodes.values():
        node.kill()
        node.restart()
    intact = all(_holds(node, [name], expected) for name, node in database.nodes.items())
    return [
        CorrectnessCheck(
            "committed_rows_survive_crash", intact, f"{len(expected)} transactions on 3 shards"
        ),
        CorrectnessCheck(
            "rejected_transaction_leaves_no_rows",
            aborted and intact,
            "one shard voted ABORT and no shard kept a row",
        ),
    ]


def _write_single_node(node: ClusterNode, transactions: Sequence[Transaction]) -> bool:
    """Insert and flush each table, the same durable work as a 2PC shard does."""
    for item in transactions:
        for table, row in item.items():
            store = node.table(table)
            store.insert_record(row)
            store.flush()
    return True


def _verify_single_node(
    node: ClusterNode, expected: Sequence[Transaction]
) -> list[CorrectnessCheck]:
    node.kill()
    node.restart()
    return [
        CorrectnessCheck(
            "committed_rows_survive_crash",
            _holds(node, [schema.name for schema in TX_SCHEMAS], expected),
            f"{len(expected)} transactions of 3 rows",
        )
    ]


def run_consensus_suite(settings: Settings, tickets: Sequence[Record]) -> list[BenchmarkResult]:
    """Compare commit protocols, then measure Raft failover and catch-up."""
    items = [_transaction(ticket) for ticket in tickets[: LONG_LOG + LONG_LOG_TRANSACTIONS]]
    batch = items[:TRANSACTIONS]
    results = []

    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)

        def config(protocol: str, nodes: int, **extra: object) -> dict[str, object]:
            return {"suite": "2_consensus", "protocol": protocol, "nodes": nodes, **extra}

        def raft(label: str, size: int, seed: int) -> RaftDatabase:
            database = RaftDatabase(root / label, size, seed)
            stack.callback(database.close)
            return database

        singles = [_open_node(root / "single", f"run_{run}") for run in range(settings.total)]
        for node in singles:
            stack.callback(node.kill)
        results.append(
            _measure(
                settings,
                "m5_commit_single_node",
                singles,
                lambda node: _write_single_node(node, batch),
                lambda node: _verify_single_node(node, batch),
                operations=len(batch),
                dataset_size=len(batch),
                config=config("single_node", 1, rows_per_transaction=3),
            )
        )

        for size in (1, 3):
            results.append(
                _measure(
                    settings,
                    f"m5_commit_raft_n{size}",
                    [
                        raft(f"raft{size}_{run}", size, settings.seed)
                        for run in range(settings.total)
                    ],
                    lambda database: database.commit(batch),
                    lambda database: _verify_raft(database, batch),
                    operations=len(batch),
                    dataset_size=len(batch),
                    config=config("raft", size, rows_per_transaction=3, initial_log_entries=0),
                )
            )

        history, following = items[:LONG_LOG], items[LONG_LOG:]
        copies = []
        for run in range(settings.total):
            _write_raft_history(root / f"long_{run}", 3, settings.seed, history)
            copies.append(raft(f"long_{run}", 3, settings.seed))
        results.append(
            _measure(
                settings,
                "m5_commit_raft_n3_long_log",
                copies,
                lambda database: database.commit(following),
                lambda database: _verify_raft(database, items),
                operations=len(following),
                dataset_size=len(items),
                config=config("raft", 3, rows_per_transaction=3, initial_log_entries=LONG_LOG),
            )
        )

        shards = [TwoPhaseDatabase(root / f"2pc_{run}") for run in range(settings.total)]
        for database in shards:
            stack.callback(database.close)
        results.append(
            _measure(
                settings,
                "m5_commit_2pc_3_shards",
                shards,
                lambda database: database.commit(batch),
                lambda database: _verify_two_phase(database, batch, items[TRANSACTIONS]),
                operations=len(batch),
                dataset_size=len(batch),
                config=config("2pc", 3, rows_per_transaction=3),
            )
        )

        # A different seed per run varies the randomized election timeouts.
        history, extra = items[:FAILOVER_LOG], items[FAILOVER_LOG]
        groups = [raft(f"fail_{run}", 3, settings.seed + run) for run in range(settings.total)]
        for database in groups:
            database.commit(history)
        failover = config("raft", 3, initial_log_entries=FAILOVER_LOG)
        result = _measure(
            settings,
            "m5_raft_failover",
            groups,
            lambda database: database.fail_over(extra),
            lambda database: _verify_raft(
                database, items[: FAILOVER_LOG + 1], sorted(database.cluster.alive)
            ),
            operations=1,
            dataset_size=FAILOVER_LOG + 1,
            config={**failover, "measures": "leader crash to first commit by the new leader"},
        )
        result.config["election_ticks_per_run"] = [
            database.election_ticks for database in groups[settings.warmup :]
        ]
        results.append(result)
        result = _measure(
            settings,
            "m5_raft_catch_up",
            groups,
            lambda database: database.rejoin(),
            lambda database: _verify_raft(database, items[: FAILOVER_LOG + 1]),
            operations=1,
            dataset_size=FAILOVER_LOG + 1,
            config={**failover, "measures": "crashed leader restarts and applies every entry"},
        )
        result.config["catch_up_ticks_per_run"] = [
            database.catch_up_ticks for database in groups[settings.warmup :]
        ]
        results.append(result)
    return results


# Suite 3: exact top-k vector search


def _ticket_text(ticket: Record) -> str:
    return " ".join(str(ticket[name]) for name in ("subject", "message", "product"))


def _full_sort(
    vectors: Mapping[str, Sequence[float]],
    query: Sequence[float],
    k: int,
    metric: DistanceMetric,
) -> list[tuple[str, float]]:
    """Score every source vector and sort them all, without using the engine."""
    size = f"<{len(query)}f"
    norm = math.sqrt(math.fsum(value * value for value in query))
    ranked = []
    for item_id, source in vectors.items():
        vector = struct.unpack(size, struct.pack(size, *source))  # Stored as float32.
        if metric == DistanceMetric.COSINE:
            length = norm * math.sqrt(math.fsum(value * value for value in vector))
            dot = math.fsum(a * b for a, b in zip(query, vector, strict=True))
            score = dot / length if length else 0.0
            ranked.append((-score, item_id, score))
        else:
            score = math.sqrt(math.fsum((a - b) ** 2 for a, b in zip(query, vector, strict=True)))
            ranked.append((score, item_id, score))
    return [(item_id, score) for _, item_id, score in sorted(ranked)[:k]]


def _measure_search(
    settings: Settings,
    index: ExactVectorIndex,
    vectors: Mapping[str, Sequence[float]],
    queries: Sequence[Sequence[float]],
    metric: DistanceMetric,
    k: int,
    *,
    source: str,
    config: Mapping[str, object],
) -> BenchmarkResult:
    """Time all queries, then compare every run with a full sort of the source vectors."""
    answers: list[list[list[SearchHit]]] = []

    def search_all(index: ExactVectorIndex) -> bool:
        answers.append([index.search(query, k=k, metric=metric) for query in queries])
        return True

    def verify(index: ExactVectorIndex) -> list[CorrectnessCheck]:
        expected = [_full_sort(vectors, query, k, metric) for query in queries]
        found = [[[(hit.item_id, hit.score) for hit in hits] for hits in run] for run in answers]
        return [
            CorrectnessCheck(
                "top_k_matches_full_sort",
                all(run == expected for run in found),
                f"{len(queries)} queries, top {k} of {len(vectors)}: same ids, order, and scores",
            ),
            CorrectnessCheck(
                "all_vectors_stored",
                index.store.count() == len(vectors),
                f"{index.store.count()} vectors stored",
            ),
        ]

    return _measure(
        settings,
        f"m5_vector_{metric.value}_k{k}_n{len(vectors)}_d{index.store.dimension}",
        [index],
        search_all,
        verify,
        operations=len(queries),
        dataset_size=len(vectors),
        dataset_source=source,
        config={
            "suite": "3_vector_search",
            "execution": "one process, full scan of vectors read from disk",
            "metric": metric.value,
            "k": k,
            "vectors": len(vectors),
            "dimension": index.store.dimension,
            **config,
        },
    )


def run_vector_suite(settings: Settings, tickets: Sequence[Record]) -> list[BenchmarkResult]:
    """Measure search latency by vector count, dimension, metric, and k."""
    articles = {
        article.doc_id: " ".join((article.title, article.body_markdown, *article.tags))
        for article in load_kb_jsonl(ROOT / KB_SOURCE)
    }
    texts = {str(ticket["ticket_id"]): _ticket_text(ticket) for ticket in tickets}
    datasets = [(KB_SOURCE, articles)] + [
        (TICKETS_SOURCE, dict(list(texts.items())[:count])) for count in TICKET_COUNTS
    ]
    asked = random.Random(settings.seed).sample(list(texts.values()), QUERIES)
    results = []
    for dimension in DIMENSIONS:
        queries = [hashed_bow_vector(text, dimension) for text in asked]
        for source, items in datasets:
            start = time.perf_counter()
            vectors = {key: hashed_bow_vector(text, dimension) for key, text in items.items()}
            embedded = time.perf_counter()
            with tempfile.TemporaryDirectory() as directory:
                store = VectorStore(Path(directory), dimension)
                for key, vector in vectors.items():
                    store.upsert(key, vector)
                # Setup costs are recorded once and are not part of the search timing.
                setup = {
                    "embedding_ms_excluded": round((embedded - start) * 1000, 1),
                    "store_build_ms_excluded": round((time.perf_counter() - embedded) * 1000, 1),
                }
                index = ExactVectorIndex(VectorStore(Path(directory), dimension))
                results += [
                    _measure_search(
                        settings, index, vectors, queries, metric, k, source=source, config=setup
                    )
                    for metric in DistanceMetric
                    for k in TOP_K
                ]
    return results


SUITES = {
    "scaling": run_scaling_suite,
    "consensus": run_consensus_suite,
    "vector": run_vector_suite,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Run the suites, save one JSON file per scenario, and print a summary."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--seed", type=int, default=302)
    parser.add_argument("--warmup", type=int, default=1, help="Warm-up runs")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs")
    parser.add_argument("--suite", choices=["all", *SUITES], default="all")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "benchmarks" / "results")
    args = parser.parse_args(argv)
    if args.warmup < 0 or args.runs < 1:
        parser.error("--warmup must be >= 0 and --runs >= 1")

    command = ("uv", "run", "python", "benchmarks/m5_distributed_bench.py")
    settings = Settings(
        args.seed, args.warmup, args.runs, (*command, *(sys.argv[1:] if argv is None else argv))
    )
    tickets = _load_tickets()
    passed = True
    print(f"{'scenario':<34}{'mean ms':>10}{'stdev':>9}{'ms/op':>10}{'ops/sec':>11}  ok")
    for name, suite in SUITES.items():
        if args.suite not in ("all", name):
            continue
        for result in suite(settings, tickets):
            save_result(result, args.output_dir / f"{result.name}.json")
            operations = int(str(result.config["operations_per_run"]))
            correct = all(check.passed for check in result.correctness)
            passed = passed and correct
            print(
                f"{result.name:<34}{result.mean_ms:>10.1f}{result.stdev_ms:>9.1f}"
                f"{result.mean_ms / operations:>10.3f}{result.throughput_ops_per_sec:>11.0f}"
                f"  {'yes' if correct else 'NO'}"
            )
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
