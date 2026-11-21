"""Reproducible M1 storage benchmarks (LRU vs FIFO, RowLayout vs ColumnLayout)."""

from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
from pathlib import Path

from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy
from dbcore.types import PageId, Record, RecordId
from ticketdesk.schema import TICKETS_SCHEMA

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

DATASET_SOURCE = "data/samples/tickets.csv"
SKEWED_LOOKUP_COUNT = 2000
SEQSCAN_PASSES = 3
POINT_LOOKUP_COUNT = 1000
LAYOUT_POOL_CAPACITY = 256
PROJ2_COLUMNS = ["ticket_id", "priority"]
PROJ1_COLUMNS = ["product"]


def _load_eva_tickets(csv_path: Path) -> list[Record]:
    """Load the 3,000 EVA support tickets as typed records."""
    with csv_path.open(encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def _prepare_store(
    db_dir: Path,
    layout: RowLayout | ColumnLayout,
    tickets: list[Record],
    *,
    pool_capacity: int = 256,
) -> tuple[Path, list[RecordId]]:
    """Persist all tickets once into a dedicated TableStore directory."""
    db_dir.mkdir(parents=True, exist_ok=True)
    page_file = db_dir / "pages.db"
    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, LRUPolicy(pool_capacity), capacity=pool_capacity)
        store = TableStore(TICKETS_SCHEMA, pool, layout)
        rids = store.insert_records(tickets)
        store.flush()
    return page_file, rids


def _build_skewed_plan(
    tickets: list[Record],
    rids: list[RecordId],
    seed: int,
    lookup_count: int,
) -> tuple[list[tuple[RecordId, Record]], int, int]:
    """Build a deterministic 80/20 hot-page lookup sequence (20% of pages get 80% of traffic)."""
    by_page: dict[PageId, list[tuple[RecordId, Record]]] = {}
    for rid, ticket in zip(rids, tickets, strict=True):
        by_page.setdefault(rid.page_id, []).append((rid, ticket))

    rng = random.Random(seed)
    all_pages = sorted(by_page)
    hot_count = max(1, round(len(all_pages) * 0.2))
    hot_pages = sorted(rng.sample(all_pages, k=hot_count))
    hot_set = set(hot_pages)
    cold_pages = [page_id for page_id in all_pages if page_id not in hot_set]

    plan: list[tuple[RecordId, Record]] = []
    for _ in range(lookup_count):
        if cold_pages and rng.random() >= 0.80:
            page_id = rng.choice(cold_pages)
        else:
            page_id = rng.choice(hot_pages)
        plan.append(rng.choice(by_page[page_id]))
    return plan, len(hot_pages), len(cold_pages)


def _run_suite_a(
    *,
    row_page_file: Path,
    row_rids: list[RecordId],
    tickets: list[Record],
    pool_sizes: list[int],
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, str, int, float, int]]:
    """Run Suite A: LRUPolicy vs FIFOPolicy on skewed 80/20 and sequential scan workloads."""
    total_pages = len({rid.page_id for rid in row_rids})
    db_file_bytes = row_page_file.stat().st_size
    skewed_plan, hot_page_count, cold_page_count = _build_skewed_plan(
        tickets, row_rids, seed, SKEWED_LOOKUP_COUNT
    )
    policies: tuple[tuple[str, type[LRUPolicy] | type[FIFOPolicy]], ...] = (
        ("lru", LRUPolicy),
        ("fifo", FIFOPolicy),
    )
    summary_rows: list[tuple[str, str, int, float, int]] = []

    for pool_size in pool_sizes:
        if pool_size >= total_pages:
            raise ValueError(
                f"pool_size={pool_size} must be smaller than total_pages={total_pages}"
            )

        for policy_name, policy_cls in policies:
            skewed_config: dict[str, object] = {
                "suite": "A_replacement_policy",
                "workload": "skewed_80_20",
                "policy": policy_name,
                "layout": "row",
                "buffer_pool_pages": pool_size,
                "total_pages": total_pages,
                "hot_pages": hot_page_count,
                "cold_pages": cold_page_count,
                "lookups": len(skewed_plan),
                "db_file_bytes": db_file_bytes,
            }

            def _run_skewed(
                _policy_cls: type[LRUPolicy] | type[FIFOPolicy] = policy_cls,
                _pool_size: int = pool_size,
                _cfg: dict[str, object] = skewed_config,
            ) -> list[CorrectnessCheck]:
                mismatches = 0
                with DiskManager(row_page_file) as disk:
                    pool = BufferPool(disk, _policy_cls(_pool_size), capacity=_pool_size)
                    store = TableStore(TICKETS_SCHEMA, pool, RowLayout())
                    for rid, expected in skewed_plan:
                        if store.get_record(rid) != expected:
                            mismatches += 1
                    hits = pool.cache_hits
                    misses = pool.cache_misses
                    hit_ratio = round(pool.hit_ratio, 6)
                    evictions = pool.evictions
                    pages_read = disk.pages_read
                    pages_written = disk.pages_written

                _cfg.update(
                    {
                        "cache_hits": hits,
                        "cache_misses": misses,
                        "hit_ratio": hit_ratio,
                        "evictions": evictions,
                        "pages_read": pages_read,
                        "pages_written": pages_written,
                    }
                )
                return [
                    CorrectnessCheck(
                        name="skewed_lookup_ground_truth",
                        passed=mismatches == 0,
                        detail=f"verified {len(skewed_plan)} lookups ({mismatches} mismatches)",
                    ),
                    CorrectnessCheck(
                        name="buffer_io_counters_consistent",
                        passed=(
                            hits + misses == len(skewed_plan)
                            and pages_read == misses
                            and evictions > 0
                        ),
                        detail=(
                            f"hits={hits}, misses={misses}, hit_ratio={hit_ratio:.4f}, "
                            f"pages_read={pages_read}, evictions={evictions}"
                        ),
                    ),
                ]

            skewed_res = run_benchmark(
                name=f"m1_policy_skewed_{policy_name}_p{pool_size}",
                fn=_run_skewed,
                operations_per_run=len(skewed_plan),
                dataset_source=DATASET_SOURCE,
                dataset_size=len(tickets),
                config=skewed_config,
                seed=seed,
                concurrency=1,
                command=command,
                warmup_runs=warmup_runs,
                measured_runs=measured_runs,
            )
            save_result(
                skewed_res,
                output_dir / f"m1_policy_skewed_{policy_name}_p{pool_size}.json",
            )
            summary_rows.append(
                (
                    "skewed_80_20",
                    policy_name,
                    pool_size,
                    float(str(skewed_res.config["hit_ratio"])),
                    int(str(skewed_res.config["pages_read"])),
                )
            )

            seq_config: dict[str, object] = {
                "suite": "A_replacement_policy",
                "workload": "sequential_scan",
                "policy": policy_name,
                "layout": "row",
                "buffer_pool_pages": pool_size,
                "total_pages": total_pages,
                "scan_passes": SEQSCAN_PASSES,
                "rows_per_pass": len(tickets),
                "db_file_bytes": db_file_bytes,
            }

            def _run_seqscan(
                _policy_cls: type[LRUPolicy] | type[FIFOPolicy] = policy_cls,
                _pool_size: int = pool_size,
                _cfg: dict[str, object] = seq_config,
            ) -> list[CorrectnessCheck]:
                mismatches = 0
                scanned_rows = 0
                with DiskManager(row_page_file) as disk:
                    pool = BufferPool(disk, _policy_cls(_pool_size), capacity=_pool_size)
                    store = TableStore(TICKETS_SCHEMA, pool, RowLayout())
                    for _ in range(SEQSCAN_PASSES):
                        pass_rows = [record for _, record in store.scan()]
                        scanned_rows += len(pass_rows)
                        if pass_rows != tickets:
                            mismatches += 1
                    hits = pool.cache_hits
                    misses = pool.cache_misses
                    hit_ratio = round(pool.hit_ratio, 6)
                    evictions = pool.evictions
                    pages_read = disk.pages_read
                    pages_written = disk.pages_written

                _cfg.update(
                    {
                        "cache_hits": hits,
                        "cache_misses": misses,
                        "hit_ratio": hit_ratio,
                        "evictions": evictions,
                        "pages_read": pages_read,
                        "pages_written": pages_written,
                    }
                )
                expected_fetches = total_pages * SEQSCAN_PASSES
                return [
                    CorrectnessCheck(
                        name="sequential_scan_ground_truth",
                        passed=mismatches == 0 and scanned_rows == len(tickets) * SEQSCAN_PASSES,
                        detail=(
                            f"scanned {scanned_rows} rows across {SEQSCAN_PASSES} passes "
                            f"({mismatches} pass mismatches)"
                        ),
                    ),
                    CorrectnessCheck(
                        name="buffer_io_counters_consistent",
                        passed=(
                            hits + misses == expected_fetches
                            and pages_read == misses
                            and evictions > 0
                        ),
                        detail=(
                            f"hits={hits}, misses={misses}, hit_ratio={hit_ratio:.4f}, "
                            f"pages_read={pages_read}, evictions={evictions}"
                        ),
                    ),
                ]

            seq_res = run_benchmark(
                name=f"m1_policy_seqscan_{policy_name}_p{pool_size}",
                fn=_run_seqscan,
                operations_per_run=len(tickets) * SEQSCAN_PASSES,
                dataset_source=DATASET_SOURCE,
                dataset_size=len(tickets),
                config=seq_config,
                seed=seed,
                concurrency=1,
                command=command,
                warmup_runs=warmup_runs,
                measured_runs=measured_runs,
            )
            save_result(
                seq_res,
                output_dir / f"m1_policy_seqscan_{policy_name}_p{pool_size}.json",
            )
            summary_rows.append(
                (
                    "sequential_scan",
                    policy_name,
                    pool_size,
                    float(str(seq_res.config["hit_ratio"])),
                    int(str(seq_res.config["pages_read"])),
                )
            )

    return summary_rows


def _collect_reference_outputs(
    page_file: Path,
    layout: RowLayout | ColumnLayout,
    rids: list[RecordId],
    sample_indices: list[int],
) -> tuple[list[Record], list[Record], list[Record]]:
    """Read once from a persisted store to cross-verify RowLayout vs ColumnLayout parity."""
    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, LRUPolicy(LAYOUT_POOL_CAPACITY), capacity=LAYOUT_POOL_CAPACITY)
        store = TableStore(TICKETS_SCHEMA, pool, layout)
        point_rows = [store.get_record(rids[idx]) for idx in sample_indices]
        proj2_rows = [record for _, record in store.scan(columns=PROJ2_COLUMNS)]
        proj1_rows = [record for _, record in store.scan(columns=PROJ1_COLUMNS)]
    return point_rows, proj2_rows, proj1_rows


def _run_suite_b(
    *,
    row_page_file: Path,
    row_rids: list[RecordId],
    col_page_file: Path,
    col_rids: list[RecordId],
    tickets: list[Record],
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, str, float, float]]:
    """Run Suite B: RowLayout vs ColumnLayout on full-row lookups and projected scans."""
    rng = random.Random(seed + 1)
    sample_indices = [rng.randrange(len(tickets)) for _ in range(POINT_LOOKUP_COUNT)]

    expected_point = [tickets[idx] for idx in sample_indices]
    expected_proj2 = [{col: row[col] for col in PROJ2_COLUMNS} for row in tickets]
    expected_proj1 = [{col: row[col] for col in PROJ1_COLUMNS} for row in tickets]

    ref_row_point, ref_row_p2, ref_row_p1 = _collect_reference_outputs(
        row_page_file, RowLayout(), row_rids, sample_indices
    )
    ref_col_point, ref_col_p2, ref_col_p1 = _collect_reference_outputs(
        col_page_file, ColumnLayout(), col_rids, sample_indices
    )
    cross_point_ok = ref_row_point == ref_col_point == expected_point
    cross_proj2_ok = ref_row_p2 == ref_col_p2 == expected_proj2
    cross_proj1_ok = ref_row_p1 == ref_col_p1 == expected_proj1

    layouts: tuple[
        tuple[str, type[RowLayout] | type[ColumnLayout], Path, list[RecordId]],
        ...,
    ] = (
        ("row", RowLayout, row_page_file, row_rids),
        ("column", ColumnLayout, col_page_file, col_rids),
    )
    summary_rows: list[tuple[str, str, float, float]] = []

    for layout_name, layout_cls, page_file, rids in layouts:
        total_pages = len({rid.page_id for rid in rids})
        db_file_bytes = page_file.stat().st_size
        lookup_rids = [rids[idx] for idx in sample_indices]

        point_config: dict[str, object] = {
            "suite": "B_storage_layout",
            "workload": "point_lookup_all_cols",
            "layout": layout_name,
            "columns_projected": len(TICKETS_SCHEMA.columns),
            "total_columns": len(TICKETS_SCHEMA.columns),
            "buffer_pool_pages": LAYOUT_POOL_CAPACITY,
            "total_pages": total_pages,
            "lookups": len(lookup_rids),
            "db_file_bytes": db_file_bytes,
        }

        def _run_point(
            _layout_cls: type[RowLayout] | type[ColumnLayout] = layout_cls,
            _page_file: Path = page_file,
            _lookup_rids: list[RecordId] = lookup_rids,
            _cfg: dict[str, object] = point_config,
        ) -> list[CorrectnessCheck]:
            with DiskManager(_page_file) as disk:
                pool = BufferPool(
                    disk, LRUPolicy(LAYOUT_POOL_CAPACITY), capacity=LAYOUT_POOL_CAPACITY
                )
                store = TableStore(TICKETS_SCHEMA, pool, _layout_cls())
                rows = [store.get_record(rid) for rid in _lookup_rids]
                _cfg.update(
                    {
                        "cache_hits": pool.cache_hits,
                        "cache_misses": pool.cache_misses,
                        "hit_ratio": round(pool.hit_ratio, 6),
                        "pages_read": disk.pages_read,
                        "pages_written": disk.pages_written,
                    }
                )
            return [
                CorrectnessCheck(
                    name="point_lookup_ground_truth",
                    passed=rows == expected_point,
                    detail=f"fetched {len(rows)} full records (all 9 columns)",
                ),
                CorrectnessCheck(
                    name="row_vs_column_parity",
                    passed=cross_point_ok and rows == expected_point,
                    detail="RowLayout and ColumnLayout outputs are identical",
                ),
            ]

        point_res = run_benchmark(
            name=f"m1_layout_point_lookup_{layout_name}",
            fn=_run_point,
            operations_per_run=len(lookup_rids),
            dataset_source=DATASET_SOURCE,
            dataset_size=len(tickets),
            config=point_config,
            seed=seed,
            concurrency=1,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(point_res, output_dir / f"m1_layout_point_lookup_{layout_name}.json")
        summary_rows.append(
            (
                "point_lookup_all_cols",
                layout_name,
                point_res.mean_ms,
                point_res.throughput_ops_per_sec,
            )
        )

        proj2_config: dict[str, object] = {
            "suite": "B_storage_layout",
            "workload": "projected_scan_2cols",
            "layout": layout_name,
            "columns_projected": len(PROJ2_COLUMNS),
            "projected_column_names": PROJ2_COLUMNS,
            "total_columns": len(TICKETS_SCHEMA.columns),
            "buffer_pool_pages": LAYOUT_POOL_CAPACITY,
            "total_pages": total_pages,
            "db_file_bytes": db_file_bytes,
        }

        def _run_proj2(
            _layout_cls: type[RowLayout] | type[ColumnLayout] = layout_cls,
            _page_file: Path = page_file,
            _cfg: dict[str, object] = proj2_config,
        ) -> list[CorrectnessCheck]:
            with DiskManager(_page_file) as disk:
                pool = BufferPool(
                    disk, LRUPolicy(LAYOUT_POOL_CAPACITY), capacity=LAYOUT_POOL_CAPACITY
                )
                store = TableStore(TICKETS_SCHEMA, pool, _layout_cls())
                rows = [record for _, record in store.scan(columns=PROJ2_COLUMNS)]
                _cfg.update(
                    {
                        "cache_hits": pool.cache_hits,
                        "cache_misses": pool.cache_misses,
                        "hit_ratio": round(pool.hit_ratio, 6),
                        "pages_read": disk.pages_read,
                        "pages_written": disk.pages_written,
                    }
                )
            return [
                CorrectnessCheck(
                    name="projected_scan_2cols_ground_truth",
                    passed=rows == expected_proj2,
                    detail=f"scanned {len(rows)} rows projecting {PROJ2_COLUMNS}",
                ),
                CorrectnessCheck(
                    name="row_vs_column_parity",
                    passed=cross_proj2_ok and rows == expected_proj2,
                    detail="RowLayout and ColumnLayout projected 2-col scans are identical",
                ),
            ]

        proj2_res = run_benchmark(
            name=f"m1_layout_proj2_scan_{layout_name}",
            fn=_run_proj2,
            operations_per_run=len(tickets),
            dataset_source=DATASET_SOURCE,
            dataset_size=len(tickets),
            config=proj2_config,
            seed=seed,
            concurrency=1,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(proj2_res, output_dir / f"m1_layout_proj2_scan_{layout_name}.json")
        summary_rows.append(
            (
                "projected_scan_2cols",
                layout_name,
                proj2_res.mean_ms,
                proj2_res.throughput_ops_per_sec,
            )
        )

        proj1_config: dict[str, object] = {
            "suite": "B_storage_layout",
            "workload": "projected_scan_1col",
            "layout": layout_name,
            "columns_projected": len(PROJ1_COLUMNS),
            "projected_column_names": PROJ1_COLUMNS,
            "total_columns": len(TICKETS_SCHEMA.columns),
            "buffer_pool_pages": LAYOUT_POOL_CAPACITY,
            "total_pages": total_pages,
            "db_file_bytes": db_file_bytes,
        }

        def _run_proj1(
            _layout_cls: type[RowLayout] | type[ColumnLayout] = layout_cls,
            _page_file: Path = page_file,
            _cfg: dict[str, object] = proj1_config,
        ) -> list[CorrectnessCheck]:
            with DiskManager(_page_file) as disk:
                pool = BufferPool(
                    disk, LRUPolicy(LAYOUT_POOL_CAPACITY), capacity=LAYOUT_POOL_CAPACITY
                )
                store = TableStore(TICKETS_SCHEMA, pool, _layout_cls())
                rows = [record for _, record in store.scan(columns=PROJ1_COLUMNS)]
                _cfg.update(
                    {
                        "cache_hits": pool.cache_hits,
                        "cache_misses": pool.cache_misses,
                        "hit_ratio": round(pool.hit_ratio, 6),
                        "pages_read": disk.pages_read,
                        "pages_written": disk.pages_written,
                    }
                )
            return [
                CorrectnessCheck(
                    name="projected_scan_1col_ground_truth",
                    passed=rows == expected_proj1,
                    detail=f"scanned {len(rows)} rows projecting {PROJ1_COLUMNS}",
                ),
                CorrectnessCheck(
                    name="row_vs_column_parity",
                    passed=cross_proj1_ok and rows == expected_proj1,
                    detail="RowLayout and ColumnLayout projected 1-col scans are identical",
                ),
            ]

        proj1_res = run_benchmark(
            name=f"m1_layout_proj1_scan_{layout_name}",
            fn=_run_proj1,
            operations_per_run=len(tickets),
            dataset_source=DATASET_SOURCE,
            dataset_size=len(tickets),
            config=proj1_config,
            seed=seed,
            concurrency=1,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(proj1_res, output_dir / f"m1_layout_proj1_scan_{layout_name}.json")
        summary_rows.append(
            (
                "projected_scan_1col",
                layout_name,
                proj1_res.mean_ms,
                proj1_res.throughput_ops_per_sec,
            )
        )

    return summary_rows


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI options for the M1 storage benchmark suite."""
    parser = argparse.ArgumentParser(description="Run M1 storage engine benchmarks.")
    parser.add_argument("--seed", type=int, default=302, help="Random seed (default: 302)")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs (default: 5)")
    parser.add_argument("--warmup", type=int, default=1, help="Warm-up runs (default: 1)")
    parser.add_argument(
        "--pool-sizes",
        type=int,
        nargs="+",
        default=[8, 16, 32],
        help="Buffer pool page capacities for Suite A (default: 8 16 32)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("benchmarks/results"),
        help="Directory for benchmark JSON outputs",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data/samples"),
        help="Directory containing EVA sample CSV files",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Execute Suite A (LRU vs FIFO) and Suite B (RowLayout vs ColumnLayout)."""
    args = parse_args(argv)
    tickets = _load_eva_tickets(args.data_dir / "tickets.csv")
    command = ["uv", "run", "python", "benchmarks/m1_storage_bench.py", *sys.argv[1:]]

    dbdata_root = Path(".dbdata")
    dbdata_root.mkdir(parents=True, exist_ok=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="m1_bench_", dir=dbdata_root) as tmp_root_str:
        tmp_root = Path(tmp_root_str)
        row_page_file, row_rids = _prepare_store(tmp_root / "row", RowLayout(), tickets)
        col_page_file, col_rids = _prepare_store(tmp_root / "column", ColumnLayout(), tickets)

        suite_a_rows = _run_suite_a(
            row_page_file=row_page_file,
            row_rids=row_rids,
            tickets=tickets,
            pool_sizes=args.pool_sizes,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )
        suite_b_rows = _run_suite_b(
            row_page_file=row_page_file,
            row_rids=row_rids,
            col_page_file=col_page_file,
            col_rids=col_rids,
            tickets=tickets,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )

    print("Suite A (Replacement Policy: LRU vs FIFO)")
    for workload, policy, pool_size, hit_ratio, pages_read in suite_a_rows:
        print(
            f"  {workload:16s} | {policy:4s} | pool={pool_size:2d} | "
            f"hit_ratio={hit_ratio:.4f} | pages_read={pages_read}"
        )

    print("Suite B (Storage Layout: RowLayout vs ColumnLayout)")
    for workload, layout_name, mean_ms, throughput in suite_b_rows:
        print(
            f"  {workload:22s} | {layout_name:6s} | mean={mean_ms:8.3f} ms | "
            f"throughput={throughput:10.2f} ops/s"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
