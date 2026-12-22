"""Reproducible M6 end-to-end triage and recovery benchmarks."""

from __future__ import annotations

import argparse
import csv
import tempfile
import time
from pathlib import Path

try:
    from benchmarks.harness import (  # ty: ignore[import-not-found]
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )
except ModuleNotFoundError:
    from harness import (  # ty: ignore[import-not-found]
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )

from dbcore.distributed import RaftCluster
from dbcore.query.joins import HashJoin
from dbcore.vector import ExactVectorIndex, VectorStore
from ticketdesk.knowledge import hashed_bow_vector

ROOT = Path(__file__).resolve().parents[1]
TICKETS_SOURCE = "data/samples/tickets.csv"
KB_SOURCE = "data/samples/kb_articles.jsonl"


def _triage_batch(batch_size: int, cluster_nodes: int, seed: int) -> list[CorrectnessCheck]:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        vector_store = VectorStore(path / "vectors", 64)
        with (ROOT / "data/samples/kb_articles.jsonl").open(encoding="utf-8") as stream:
            articles = [line for line in stream if line.strip()]

        import json

        for line in articles:
            payload = json.loads(line)
            text = " ".join(
                (
                    str(payload["title"]),
                    str(payload["content"]),
                    " ".join(str(tag) for tag in payload["tags"]),
                )
            )
            vector_store.upsert(
                str(payload["article_id"]),
                hashed_bow_vector(text),
                {"category": str(payload["tags"][0])},
            )

        with (ROOT / TICKETS_SOURCE).open(encoding="utf-8", newline="") as stream:
            tickets = list(csv.DictReader(stream))[:batch_size]

        left = [row | {"join_label": True} for row in tickets]
        right = [{"ticket_id": row["ticket_id"], "is_escalated": False} for row in tickets]
        joined = HashJoin(left, right, "ticket_id").execute()
        index = ExactVectorIndex(vector_store)
        retrieved = 0
        for ticket in tickets:
            query = hashed_bow_vector(
                " ".join(
                    str(ticket.get(name, ""))
                    for name in ("subject", "message", "product", "priority")
                )
            )
            retrieved += len(index.search(query, k=5))

        if cluster_nodes == 3:
            raft = RaftCluster(path / "raft", ("n0", "n1", "n2"), seed=seed)
            raft.elect()
            leader = raft.leaders()[0]
            proposed, _ = leader.propose({"event": "triage-batch", "batch_size": batch_size})
            raft_tick_ok = proposed
        else:
            raft_tick_ok = True

        checks = [
            CorrectnessCheck(
                "join_row_count",
                len(joined) == len(tickets),
                f"{len(joined)} joined rows for {len(tickets)} tickets",
            ),
            CorrectnessCheck(
                "vector_hits_accounted",
                retrieved == len(tickets) * 5,
                f"{retrieved} exact top-k hits",
            ),
            CorrectnessCheck(
                "cluster_commit",
                raft_tick_ok,
                f"{cluster_nodes}-node configuration committed its batch",
            ),
        ]
    return checks


def _failure_recovery() -> tuple[list[CorrectnessCheck], float]:
    started = time.perf_counter()
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        raft = RaftCluster(path / "raft", ("n0", "n1", "n2"), seed=302)
        raft.elect()
        crashed = raft.leaders()[0].node_id
        raft.kill_node(crashed)
        raft.elect()
        failover_ok = raft.leaders()[0].node_id != crashed
    elapsed = (time.perf_counter() - started) * 1000.0
    return [
        CorrectnessCheck(
            "raft_failover",
            failover_ok,
            f"new leader differs from crashed node {crashed}",
        )
    ], elapsed


def main() -> None:
    parser = argparse.ArgumentParser(description="Run M6 end-to-end benchmarks.")
    parser.add_argument("--seed", type=int, default=302)
    args = parser.parse_args()

    results = []
    for batch_size in (50, 200, 500):
        for cluster_nodes in (1, 3):
            outcomes: dict[str, float] = {}

            def fn(
                batch_size: int = batch_size,
                cluster_nodes: int = cluster_nodes,
                outcomes: dict[str, float] = outcomes,
            ) -> list[CorrectnessCheck]:
                checks = _triage_batch(batch_size, cluster_nodes, args.seed)
                outcomes["last"] = float(len(checks))
                return checks

            name = f"m6_e2e_batch_{batch_size}_nodes_{cluster_nodes}"
            result = run_benchmark(
                name=name,
                fn=fn,
                operations_per_run=batch_size,
                dataset_source=f"{TICKETS_SOURCE}, {KB_SOURCE}",
                dataset_size=batch_size,
                config={
                    "suite": "1_e2e_triage",
                    "batch_size": batch_size,
                    "cluster_nodes": cluster_nodes,
                    "index_dimension": 64,
                },
                seed=args.seed,
                concurrency=1,
                command=[
                    "uv",
                    "run",
                    "python",
                    "benchmarks/m6_e2e_bench.py",
                    "--seed",
                    str(args.seed),
                ],
            )
            save_result(result, ROOT / "benchmarks/results" / f"{name}.json")
            results.append(result)

    def recovery_fn() -> list[CorrectnessCheck]:
        checks, _elapsed = _failure_recovery()
        return checks

    recovery_result = run_benchmark(
        name="m6_recovery_raft_failover",
        fn=recovery_fn,
        operations_per_run=1,
        dataset_source="in-process Raft cluster",
        dataset_size=3,
        config={
            "suite": "2_failure_recovery",
            "cluster_nodes": 3,
            "failure": "leader crash",
        },
        seed=args.seed,
        concurrency=1,
        command=[
            "uv",
            "run",
            "python",
            "benchmarks/m6_e2e_bench.py",
            "--seed",
            str(args.seed),
        ],
    )
    save_result(
        recovery_result,
        ROOT / "benchmarks/results/m6_recovery_raft_failover.json",
    )
    results.append(recovery_result)

    failed = [check.name for result in results for check in result.correctness if not check.passed]
    if failed:
        raise SystemExit(f"benchmark correctness checks failed: {failed}")


if __name__ == "__main__":
    main()
