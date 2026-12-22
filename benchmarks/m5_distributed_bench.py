"""Reproducible M5 distributed benchmarks.

Suite 1 measures the cost of sharding and replication over the 3,000 EVA tickets.
Every node runs in one process and shards are visited one after another, so the numbers
show routing, scatter-gather, and replication overhead, not parallel speed-up.
"""

from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
from collections.abc import Callable, Sequence
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path

from dbcore.distributed import HashShardRouter, PartitionedCluster
from dbcore.types import Record
from ticketdesk.schema import TICKETS_SCHEMA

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
# (shards, replication factor); a cluster has one node per shard.
SCALING_LAYOUTS = ((1, 1), (3, 1), (5, 1), (3, 3), (5, 3))
SINGLE_WRITES = 500


def _load_tickets() -> list[Record]:
    with (ROOT / TICKETS_SOURCE).open(encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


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


def _verify(cluster: PartitionedCluster, expected: Sequence[Record]) -> list[CorrectnessCheck]:
    """Compare every replica with the source data; run outside the timed region."""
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


def _combine(runs: Sequence[Sequence[CorrectnessCheck]]) -> list[CorrectnessCheck]:
    """Merge the same checks from several runs; one failing run fails the check."""
    merged = []
    for checks in zip(*runs, strict=True):
        shown = next((check for check in checks if not check.passed), checks[0])
        merged.append(replace(shown, detail=f"{shown.detail}; {len(checks)} run(s) verified"))
    return merged


def run_scaling_suite(
    tickets: Sequence[Record],
    *,
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    command: Sequence[str],
) -> list[BenchmarkResult]:
    """Time batch writes, single writes, point reads, and full scans for each layout."""
    results = []
    runs = warmup_runs + measured_runs
    lookups = list(tickets)
    random.Random(seed).shuffle(lookups)

    for shards, replication in SCALING_LAYOUTS:
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            root = Path(directory)

            def prepare(
                label: str,
                rows: Sequence[Record],
                count: int,
                *,
                shards: int = shards,
                replication: int = replication,
                root: Path = root,
                stack: ExitStack = stack,
            ) -> list[PartitionedCluster]:
                return [
                    stack.enter_context(
                        _open_cluster(root / f"{label}_{run}", shards, replication, rows)
                    )
                    for run in range(count)
                ]

            def measure(
                operation: str,
                operations: int,
                clusters: list[PartitionedCluster],
                action: Callable[[PartitionedCluster], bool],
                *,
                shards: int = shards,
                replication: int = replication,
            ) -> None:
                """Use one cluster per run for writes, or a single shared one for reads."""
                position = 0
                outcomes: list[bool] = []
                messages = [cluster.network.messages_sent for cluster in clusters]

                def run_once() -> list[CorrectnessCheck]:
                    nonlocal position
                    cluster = clusters[position % len(clusters)]
                    position += 1
                    outcomes.append(action(cluster))
                    return []

                config: dict[str, object] = {
                    "suite": "1_scaling",
                    "operation": operation,
                    "operations_per_run": operations,
                    "shards": shards,
                    "nodes": shards,
                    "replication_factor": replication,
                    "write_quorum": clusters[0].groups[0].write_quorum,
                    "execution": "one process, shards visited sequentially",
                }
                result = run_benchmark(
                    name=f"m5_scaling_{operation}_s{shards}_rf{replication}",
                    fn=run_once,
                    operations_per_run=operations,
                    dataset_source=TICKETS_SOURCE,
                    dataset_size=len(tickets),
                    config=config,
                    seed=seed,
                    command=command,
                    warmup_runs=warmup_runs,
                    measured_runs=measured_runs,
                )
                sent = sum(cluster.network.messages_sent for cluster in clusters) - sum(messages)
                config["network_messages_per_run"] = sent // runs
                config["rows_per_shard"] = [
                    len(group.scan("tickets")) for group in clusters[0].groups
                ]
                checks = _combine([_verify(cluster, tickets) for cluster in clusters])
                checks.append(
                    CorrectnessCheck(
                        "operation_results", all(outcomes), f"{len(outcomes)} run(s) as expected"
                    )
                )
                results.append(replace(result, config=config, correctness=checks))

            def write_batch(cluster: PartitionedCluster) -> bool:
                return sum(cluster.insert_many("tickets", tickets).values()) == len(tickets)

            def write_singles(cluster: PartitionedCluster) -> bool:
                for row in tickets[-SINGLE_WRITES:]:
                    cluster.insert("tickets", row)
                return True

            def read_points(cluster: PartitionedCluster) -> bool:
                found = [
                    cluster.get("tickets", row["ticket_id"], row["ticket_id"]) for row in lookups
                ]
                return found == lookups

            def scan_all(cluster: PartitionedCluster) -> bool:
                return sum(1 for _ in cluster.scan("tickets")) == len(tickets)

            measure("batch_write", len(tickets), prepare("batch", [], runs), write_batch)
            measure(
                "single_write",
                SINGLE_WRITES,
                prepare("single", tickets[:-SINGLE_WRITES], runs),
                write_singles,
            )
            loaded = prepare("read", tickets, 1)
            measure("point_read", len(tickets), loaded, read_points)
            measure("full_scan", len(tickets), loaded, scan_all)
    return results


def main(argv: Sequence[str] | None = None) -> int:
    """Run the suites, save one JSON file per scenario, and print a summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=302)
    parser.add_argument("--warmup", type=int, default=1, help="Warm-up runs")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "benchmarks" / "results")
    args = parser.parse_args(argv)
    if args.warmup < 0 or args.runs < 1:
        parser.error("--warmup must be >= 0 and --runs >= 1")

    command = ["uv", "run", "python", "benchmarks/m5_distributed_bench.py"]
    command += list(sys.argv[1:] if argv is None else argv)
    results = run_scaling_suite(
        _load_tickets(),
        seed=args.seed,
        warmup_runs=args.warmup,
        measured_runs=args.runs,
        command=command,
    )
    print(f"{'scenario':<34}{'mean ms':>10}{'stdev':>9}{'ms/op':>9}{'ops/sec':>11}{'msgs':>7}  ok")
    for result in results:
        save_result(result, args.output_dir / f"{result.name}.json")
        operations = int(str(result.config["operations_per_run"]))
        passed = all(check.passed for check in result.correctness)
        print(
            f"{result.name:<34}{result.mean_ms:>10.1f}{result.stdev_ms:>9.1f}"
            f"{result.mean_ms / operations:>9.3f}{result.throughput_ops_per_sec:>11.0f}"
            f"{result.config['network_messages_per_run']:>7}  {'yes' if passed else 'NO'}"
        )
    return 0 if all(check.passed for r in results for check in r.correctness) else 1


if __name__ == "__main__":
    raise SystemExit(main())
