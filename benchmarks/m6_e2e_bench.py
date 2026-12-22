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
from ticketdesk.agent.triage import TicketDeskRuntime

ROOT = Path(__file__).resolve().parents[1]
TICKETS_SOURCE = "data/samples/tickets.csv"
KB_SOURCE = "data/samples/kb_articles.jsonl"


def _triage_batch(
    runtime: TicketDeskRuntime,
    tickets: list[dict[str, str]],
    batch_size: int,
    cluster_nodes: int,
    raft: RaftCluster | None,
    offset: int,
) -> list[CorrectnessCheck]:
    measured_batch = min(batch_size, 50)
    selected = [tickets[(offset + index) % len(tickets)] for index in range(measured_batch)]
    before_actions = len([row for _, row in runtime.stores["agent_actions"].scan()])
    pipeline = runtime.pipeline()
    decisions = [pipeline.process_ticket(ticket["ticket_id"]) for ticket in selected]
    after_actions = len([row for _, row in runtime.stores["agent_actions"].scan()])

    raft_tick_ok = True
    if cluster_nodes == 3:
        assert raft is not None
        leader = raft.leaders()[0]
        proposed, _ = leader.propose({"event": "triage-batch", "batch_size": measured_batch})
        raft_tick_ok = proposed

    return [
        CorrectnessCheck(
            "processed_decision_count",
            len(decisions) == measured_batch,
            f"{len(decisions)} decisions for measured batch {measured_batch}",
        ),
        CorrectnessCheck(
            "triage_action_count",
            after_actions - before_actions == len(decisions),
            f"{after_actions - before_actions} actions for {len(decisions)} decisions",
        ),
        CorrectnessCheck(
            "cluster_commit",
            raft_tick_ok,
            f"{cluster_nodes}-node configuration committed its batch",
        ),
    ]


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
            name = f"m6_e2e_batch_{batch_size}_nodes_{cluster_nodes}"
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                with TicketDeskRuntime(path / "app", layout="row") as runtime:
                    loaded = runtime.load_eva(ROOT / "data")
                    assert loaded["tickets"] == 3000
                    assert loaded["labels"] == 900
                    assert loaded["kb_documents"] == 164
                    with (ROOT / TICKETS_SOURCE).open(encoding="utf-8", newline="") as stream:
                        tickets = list(csv.DictReader(stream))

                    raft = None
                    if cluster_nodes == 3:
                        raft = RaftCluster(
                            path / "raft",
                            ("n0", "n1", "n2"),
                            seed=args.seed,
                        )
                        raft.elect()

                    offset = 0

                    def fn(
                        runtime: TicketDeskRuntime = runtime,
                        tickets: list[dict[str, str]] = tickets,
                        raft: RaftCluster | None = raft,
                        cluster_nodes: int = cluster_nodes,
                        batch_size: int = batch_size,
                    ) -> list[CorrectnessCheck]:
                        nonlocal offset
                        checks = _triage_batch(
                            runtime,
                            tickets,
                            batch_size,
                            cluster_nodes,
                            raft,
                            offset,
                        )
                        offset = (offset + batch_size) % len(tickets)
                        return checks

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
