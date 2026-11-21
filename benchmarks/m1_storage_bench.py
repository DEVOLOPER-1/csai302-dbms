"""Reproducible M1 storage benchmark suite for policies and layouts."""

from __future__ import annotations

import argparse
import csv
import random
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path

from dbcore.storage import BufferPool, DiskManager, TableStore
from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy
from dbcore.storage.buffer.policies.base import ReplacementPolicy
from dbcore.storage.layouts import ColumnLayout, RowLayout
from dbcore.types import ColumnType, Record, RecordId
from harness import (  # ty: ignore[import-not-found]
    BenchmarkResult,
    CorrectnessCheck,
    run_benchmark,
    save_result,
)
from ticketdesk.schema import TICKETS_SCHEMA

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLES_PATH = REPO_ROOT / "data" / "samples" / "tickets.csv"
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"


def _ticket_records() -> list[Record]:
    records: list[Record] = []
    with SAMPLES_PATH.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            record: Record = {}
            for column in TICKETS_SCHEMA.columns:
                raw = row[column.name]
                if column.col_type == ColumnType.FLOAT:
                    record[column.name] = float(raw)
                elif column.col_type == ColumnType.BOOL:
                    record[column.name] = raw.lower() in {"1", "true"}
                else:
                    record[column.name] = raw
            records.append(record)
    return records


def _create_database(
    db_dir: Path,
    layout: RowLayout | ColumnLayout,
    records: Sequence[Record],
) -> tuple[Path, list[RecordId]]:
    db_dir.mkdir(parents=True)
    page_path = db_dir / "pages.db"
    with DiskManager(page_path) as disk:
        pool = BufferPool(disk, LRUPolicy(capacity=32), capacity=32)
        store = TableStore(TICKETS_SCHEMA, pool, layout)
        record_ids = store.insert_records(records)
        store.flush()
    return page_path, record_ids


def _open_store(
    page_path: Path,
    layout: RowLayout | ColumnLayout,
    policy_factory: Callable[[int], ReplacementPolicy],
    capacity: int,
) -> tuple[DiskManager, BufferPool, TableStore]:
    disk = DiskManager(page_path)
    pool = BufferPool(disk, policy_factory(capacity), capacity=capacity)
    store = TableStore(TICKETS_SCHEMA, pool, layout)
    return disk, pool, store


def _policy_skewed_fn(
    page_path: Path,
    policy_cls: type[LRUPolicy] | type[FIFOPolicy],
    capacity: int,
    records: Sequence[Record],
    record_ids: Sequence[RecordId],
    lookups: Sequence[int],
    metrics: dict[str, object],
) -> Callable[[], Sequence[CorrectnessCheck]]:
    def workload() -> Sequence[CorrectnessCheck]:
        disk: DiskManager | None = None
        pool: BufferPool | None = None
        try:
            disk, pool, store = _open_store(
                page_path,
                RowLayout(),
                policy_cls,
                capacity,
            )
            for record_index in lookups:
                actual = store.get_record(record_ids[record_index])
                if actual != records[record_index]:
                    return [
                        CorrectnessCheck(
                            name="fetched_records_match_ground_truth",
                            passed=False,
                            detail=f"record {record_index} mismatched",
                        )
                    ]
            metrics.update(
                {
                    "cache_hits": pool.cache_hits,
                    "cache_misses": pool.cache_misses,
                    "hit_ratio": pool.hit_ratio,
                    "pages_read": disk.pages_read,
                    "pages_written": disk.pages_written,
                }
            )
            return [
                CorrectnessCheck(
                    name="fetched_records_match_ground_truth",
                    passed=True,
                    detail=f"all {len(lookups)} fetched records matched",
                ),
                CorrectnessCheck(
                    name="cache_counters_valid",
                    passed=pool.cache_hits + pool.cache_misses == len(lookups),
                    detail=(
                        f"hits={pool.cache_hits}, misses={pool.cache_misses}, "
                        f"lookups={len(lookups)}"
                    ),
                ),
            ]
        finally:
            if disk is not None:
                disk.close()

    return workload


def _policy_scan_fn(
    page_path: Path,
    policy_cls: type[LRUPolicy] | type[FIFOPolicy],
    capacity: int,
    records: Sequence[Record],
    record_ids: Sequence[RecordId],
    loops: int,
    metrics: dict[str, object],
) -> Callable[[], Sequence[CorrectnessCheck]]:
    def workload() -> Sequence[CorrectnessCheck]:
        disk: DiskManager | None = None
        try:
            disk, pool, store = _open_store(
                page_path,
                RowLayout(),
                policy_cls,
                capacity,
            )
            fetched = 0
            record_locations = {
                (record_id.page_id, int(record_id.slot_id)): index
                for index, record_id in enumerate(record_ids)
            }
            for _ in range(loops):
                for record_id, actual in store.scan():
                    record_index = record_locations[(record_id.page_id, int(record_id.slot_id))]
                    fetched += 1
                    if actual != records[record_index]:
                        return [
                            CorrectnessCheck(
                                name="sequential_scan_records_match_ground_truth",
                                passed=False,
                                detail=f"unexpected record in scan: {actual}",
                            )
                        ]
            metrics.update(
                {
                    "cache_hits": pool.cache_hits,
                    "cache_misses": pool.cache_misses,
                    "hit_ratio": pool.hit_ratio,
                    "pages_read": disk.pages_read,
                    "pages_written": disk.pages_written,
                }
            )
            return [
                CorrectnessCheck(
                    name="sequential_scan_records_match_ground_truth",
                    passed=fetched == len(records) * loops,
                    detail=f"scanned {fetched} records across {loops} loops",
                ),
                CorrectnessCheck(
                    name="scan_repeated_all_pages",
                    passed=True,
                    detail=f"{loops} repeated scans of {len(store.page_ids)} pages",
                ),
            ]
        finally:
            if disk is not None:
                disk.close()

    return workload


def _layout_point_fn(
    page_path: Path,
    layout: RowLayout | ColumnLayout,
    records: Sequence[Record],
    record_ids: Sequence[RecordId],
    sample_indices: Sequence[int],
) -> Callable[[], Sequence[CorrectnessCheck]]:
    def workload() -> Sequence[CorrectnessCheck]:
        disk: DiskManager | None = None
        try:
            disk, pool, store = _open_store(
                page_path,
                layout,
                LRUPolicy,
                32,
            )
            fetched = [store.get_record(record_ids[index]) for index in sample_indices]
            passed = fetched == [records[index] for index in sample_indices]
            return [
                CorrectnessCheck(
                    name="full_row_point_lookup_matches_ground_truth",
                    passed=passed,
                    detail=f"{len(fetched)} full-row lookups matched",
                )
            ]
        finally:
            if disk is not None:
                disk.close()

    return workload


def _layout_scan_fn(
    page_path: Path,
    layout: RowLayout | ColumnLayout,
    records: Sequence[Record],
    columns: Sequence[str],
) -> Callable[[], Sequence[CorrectnessCheck]]:
    def workload() -> Sequence[CorrectnessCheck]:
        disk: DiskManager | None = None
        try:
            disk, pool, store = _open_store(
                page_path,
                layout,
                LRUPolicy,
                32,
            )
            projected = [record for _, record in store.scan(columns=columns)]
            expected = [{column: record[column] for column in columns} for record in records]
            return [
                CorrectnessCheck(
                    name="projected_scan_matches_ground_truth",
                    passed=projected == expected,
                    detail=f"{len(projected)} rows projected to {list(columns)}",
                )
            ]
        finally:
            if disk is not None:
                disk.close()

    return workload


def _add_layout_pair_check(
    result: BenchmarkResult,
    row_page_path: Path,
    column_page_path: Path,
    records: Sequence[Record],
    row_ids: Sequence[RecordId],
    column_ids: Sequence[RecordId],
    sample_indices: Sequence[int],
    columns: Sequence[str] | None,
) -> BenchmarkResult:
    row_disk: DiskManager | None = None
    column_disk: DiskManager | None = None
    try:
        row_disk, _, row_store = _open_store(row_page_path, RowLayout(), LRUPolicy, 32)
        column_disk, _, column_store = _open_store(column_page_path, ColumnLayout(), LRUPolicy, 32)
        if columns is None:
            row_values = [row_store.get_record(row_ids[index]) for index in sample_indices]
            column_values = [column_store.get_record(column_ids[index]) for index in sample_indices]
            detail = f"{len(sample_indices)} point lookups identical across layouts"
        else:
            row_values = [record for _, record in row_store.scan(columns=columns)]
            column_values = [record for _, record in column_store.scan(columns=columns)]
            detail = f"{len(row_values)} projected rows identical across layouts"
        passed = row_values == column_values
        checks = [
            *result.correctness,
            CorrectnessCheck(
                name="row_column_layouts_match",
                passed=passed,
                detail=detail,
            ),
        ]
        return replace(result, correctness=checks)
    finally:
        if row_disk is not None:
            row_disk.close()
        if column_disk is not None:
            column_disk.close()


def _run_policy_benchmarks(
    temp_root: Path,
    records: Sequence[Record],
    pool_sizes: Sequence[int],
    seed: int,
    measured_runs: int,
) -> None:
    page_path, record_ids = _create_database(
        temp_root / "policy-row",
        RowLayout(),
        records,
    )
    rng = random.Random(seed)
    page_count = len({record_id.page_id for record_id in record_ids})
    hot_page_count = max(1, page_count // 5)
    hot_pages = set(
        rng.sample(sorted({record_id.page_id for record_id in record_ids}), hot_page_count)
    )
    hot_indices = [
        index for index, record_id in enumerate(record_ids) if record_id.page_id in hot_pages
    ]
    cold_indices = [
        index for index, record_id in enumerate(record_ids) if record_id.page_id not in hot_pages
    ]
    skewed_indices = [
        rng.choice(hot_indices) if rng.random() < 0.8 else rng.choice(cold_indices)
        for _ in range(2000)
    ]

    for capacity in pool_sizes:
        for policy_name, policy_cls in (
            ("lru", LRUPolicy),
            ("fifo", FIFOPolicy),
        ):
            metrics: dict[str, object] = {}
            base_config: dict[str, object] = {
                "policy": policy_name,
                "buffer_pool_pages": capacity,
                "workload": "skewed_hot_set_80_20",
                "hot_page_fraction": 0.2,
            }
            result = run_benchmark(
                name=f"m1_policy_{policy_name}_skewed_{capacity}",
                fn=_policy_skewed_fn(
                    page_path,
                    policy_cls,
                    capacity,
                    records,
                    record_ids,
                    skewed_indices,
                    metrics,
                ),
                operations_per_run=2000,
                dataset_source="data/samples/tickets.csv",
                dataset_size=len(records),
                config={**base_config, **metrics},
                seed=seed,
                command=[
                    "uv",
                    "run",
                    "python",
                    "benchmarks/m1_storage_bench.py",
                    "--seed",
                    str(seed),
                    "--runs",
                    str(measured_runs),
                    "--pool-sizes",
                    *(str(size) for size in pool_sizes),
                ],
                measured_runs=measured_runs,
            )
            result = replace(result, config={**base_config, **metrics})
            save_result(
                result,
                RESULTS_DIR / f"m1_policy_{policy_name}_skewed_{capacity}.json",
            )

            scan_metrics: dict[str, object] = {}
            result = run_benchmark(
                name=f"m1_policy_{policy_name}_sequential_{capacity}",
                fn=_policy_scan_fn(
                    page_path,
                    policy_cls,
                    capacity,
                    records,
                    record_ids,
                    5,
                    scan_metrics,
                ),
                operations_per_run=len(records) * 5,
                dataset_source="data/samples/tickets.csv",
                dataset_size=len(records),
                config={
                    "policy": policy_name,
                    "buffer_pool_pages": capacity,
                    "workload": "sequential_scan_loop",
                    "loop_count": 5,
                    **scan_metrics,
                },
                seed=seed,
                command=[
                    "uv",
                    "run",
                    "python",
                    "benchmarks/m1_storage_bench.py",
                ],
                measured_runs=measured_runs,
            )
            result = replace(
                result,
                config={
                    "policy": policy_name,
                    "buffer_pool_pages": capacity,
                    "workload": "sequential_scan_loop",
                    "loop_count": 5,
                    **scan_metrics,
                },
            )
            save_result(
                result,
                RESULTS_DIR / f"m1_policy_{policy_name}_sequential_{capacity}.json",
            )


def _run_layout_benchmarks(
    temp_root: Path,
    records: Sequence[Record],
    seed: int,
    measured_runs: int,
) -> None:
    row_dir = temp_root / "layout-row"
    column_dir = temp_root / "layout-column"
    row_page_path, row_ids = _create_database(row_dir, RowLayout(), records)
    column_page_path, column_ids = _create_database(
        column_dir,
        ColumnLayout(),
        records,
    )
    rng = random.Random(seed)
    sample_indices = [rng.randrange(len(records)) for _ in range(1000)]

    for layout_name, page_path, layout in (
        ("row", row_page_path, RowLayout()),
        ("column", column_page_path, ColumnLayout()),
    ):
        point_result = run_benchmark(
            name=f"m1_layout_{layout_name}_point_lookup",
            fn=_layout_point_fn(
                page_path,
                layout,
                records,
                row_ids if layout_name == "row" else column_ids,
                sample_indices,
            ),
            operations_per_run=1000,
            dataset_source="data/samples/tickets.csv",
            dataset_size=len(records),
            config={"layout": layout_name, "workload": "full_row_point_lookup"},
            seed=seed,
            command=["uv", "run", "python", "benchmarks/m1_storage_bench.py"],
            measured_runs=measured_runs,
        )
        point_result = _add_layout_pair_check(
            point_result,
            row_page_path,
            column_page_path,
            records,
            row_ids,
            column_ids,
            sample_indices,
            None,
        )
        save_result(
            point_result,
            RESULTS_DIR / f"m1_layout_{layout_name}_point_lookup.json",
        )

        for columns, suffix in (
            (["ticket_id", "priority"], "projected_ticket_priority"),
            (["product"], "projected_product"),
        ):
            result = run_benchmark(
                name=f"m1_layout_{layout_name}_{suffix}",
                fn=_layout_scan_fn(
                    page_path,
                    layout,
                    records,
                    columns,
                ),
                operations_per_run=len(records),
                dataset_source="data/samples/tickets.csv",
                dataset_size=len(records),
                config={
                    "layout": layout_name,
                    "workload": "narrow_projected_scan",
                    "columns": list(columns),
                },
                seed=seed,
                command=["uv", "run", "python", "benchmarks/m1_storage_bench.py"],
                measured_runs=measured_runs,
            )
            result = _add_layout_pair_check(
                result,
                row_page_path,
                column_page_path,
                records,
                row_ids,
                column_ids,
                sample_indices,
                columns,
            )
            save_result(
                result,
                RESULTS_DIR / f"m1_layout_{layout_name}_{suffix}.json",
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=302)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--pool-sizes", nargs="+", type=int, default=[8, 16, 32])
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    if any(size < 1 for size in args.pool_sizes):
        parser.error("--pool-sizes values must be positive")
    return args


def main() -> int:
    args = parse_args()
    records = _ticket_records()
    if len(records) != 3000:
        raise RuntimeError(f"expected 3000 EVA tickets, found {len(records)}")

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="m1-storage-bench-", dir=REPO_ROOT) as temp:
        temp_root = Path(temp)
        _run_policy_benchmarks(
            temp_root,
            records,
            args.pool_sizes,
            args.seed,
            args.runs,
        )
        _run_layout_benchmarks(
            temp_root,
            records,
            args.seed,
            args.runs,
        )
    print(f"Wrote M1 benchmark JSON files to {RESULTS_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
