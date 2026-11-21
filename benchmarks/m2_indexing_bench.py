"""Reproducible M2 indexing benchmarks (B+ Tree vs LSM Tree vs full scan)."""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
import tempfile
from pathlib import Path
from typing import Any

from dbcore.indexing import BPlusTreeIndex, Index, IndexSelector, LSMTreeIndex
from dbcore.query import QueryExecutor
from dbcore.security import EncryptionHook, NoOpEncryptionHook, XorMaskEncryptionHook
from dbcore.storage import BufferPool, DiskManager, ObjectStore, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import PageId, Record, RecordId, SlotId, WorkloadHint
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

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

TICKETS_SOURCE = "data/samples/tickets.csv"
LABELS_SOURCE = "data/samples/tickets_labeled.csv"
KB_SOURCE = "data/samples/kb_articles.jsonl"
COMBINED_LOOKUP_SOURCE = "data/samples/tickets.csv (3,000) + data/samples/tickets_labeled.csv (900)"
MIXED_WORKLOAD_SOURCE = (
    "data/samples/tickets.csv (3,000) + data/samples/tickets_labeled.csv (900) "
    "+ deterministic ticket_events stream (2,000)"
)

BPTREE_ORDER = 64
BUILD_POOL_CAPACITY = 64
MIXED_POOL_CAPACITY = 32
LSM_MEMTABLE_LIMIT = 512
LSM_UNCOMPACTED_THRESHOLD = 16
LSM_COMPACTED_THRESHOLD = 4

POINT_QUERY_COUNT = 50
RANGE_QUERY_COUNT = 20
LABEL_QUERY_COUNT = 50
MIXED_OP_COUNT = 2500
DISK_ENCRYPT_PAGES = 256
PAGE_SIZE = 4096
XOR_SECRET_KEY = b"csai302-m2-bench-key"


def _load_tickets(csv_path: Path) -> list[Record]:
    """Load the 3,000 EVA support tickets."""
    with csv_path.open(encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def _load_labels(csv_path: Path) -> list[Record]:
    """Load the 900 EVA labeled tickets with typed numeric and boolean fields."""
    with csv_path.open(encoding="utf-8", newline="") as handle:
        return [
            {
                "ticket_id": row["ticket_id"],
                "intent": row["intent"],
                "sentiment": row["sentiment"],
                "category": row["category"],
                "resolution_time_hours": float(row["resolution_time_hours"]),
                "is_escalated": row["is_escalated"] in {"1", "true", "True"},
            }
            for row in csv.DictReader(handle)
        ]


def _load_kb_articles(jsonl_path: Path) -> list[tuple[str, bytes]]:
    """Load all 160 KB articles as (article_id, utf8_json_bytes)."""
    articles: list[tuple[str, bytes]] = []
    with jsonl_path.open(encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped:
                continue
            parsed = json.loads(stripped)
            articles.append((str(parsed["article_id"]), stripped.encode("utf-8")))
    return articles


def _canonical_rows(rows: list[Record]) -> list[tuple[tuple[str, object], ...]]:
    """Convert records into a deterministic sorted representation for parity assertions."""
    return sorted(tuple(sorted(row.items())) for row in rows)


def _has_query_executor() -> bool:
    """Detect whether PR #20 / Issue #10 QueryExecutor is available on this branch."""
    return hasattr(QueryExecutor, "register_table") and hasattr(QueryExecutor, "build_index")


def _bptree_disk_bytes(db_path: Path, meta_path: Path) -> int:
    """Return combined byte size of the B+ Tree page file and metadata locator."""
    db_bytes = db_path.stat().st_size if db_path.exists() else 0
    meta_bytes = meta_path.stat().st_size if meta_path.exists() else 0
    return db_bytes + meta_bytes


def _prepare_persisted_tables(
    base_dir: Path,
    tickets: list[Record],
    labels: list[Record],
) -> tuple[Path, list[RecordId], Path, list[RecordId]]:
    """Persist EVA tickets and labeled tickets once into separate TableStore directories."""
    tickets_dir = base_dir / "tickets_store"
    tickets_dir.mkdir(parents=True, exist_ok=True)
    tickets_db = tickets_dir / "pages.db"
    with DiskManager(tickets_db) as disk:
        pool = BufferPool(disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY)
        store = TableStore(TICKETS_SCHEMA, pool, RowLayout())
        ticket_rids = store.insert_records(tickets)
        store.flush()

    labels_dir = base_dir / "labels_store"
    labels_dir.mkdir(parents=True, exist_ok=True)
    labels_db = labels_dir / "pages.db"
    with DiskManager(labels_db) as disk:
        pool = BufferPool(disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY)
        store = TableStore(TICKET_LABELS_SCHEMA, pool, RowLayout())
        label_rids = store.insert_records(labels)
        store.flush()

    return tickets_db, ticket_rids, labels_db, label_rids


def _build_range_windows(tickets: list[Record]) -> list[tuple[str, str]]:
    """Build 20 selective 12-hour created_at range windows with non-colliding lower bounds."""
    present_timestamps = {str(row["created_at"]) for row in tickets}
    candidates: list[tuple[str, str]] = []
    for day in range(2, 31, 3):
        candidates.append((f"2025-11-{day:02d}T06:00:01", f"2025-11-{day:02d}T18:00:00"))
    for day in range(2, 31, 3):
        candidates.append((f"2025-12-{day:02d}T06:00:01", f"2025-12-{day:02d}T18:00:00"))

    windows = candidates[:RANGE_QUERY_COUNT]
    for low, _ in windows:
        if low in present_timestamps:
            raise ValueError(f"Range lower bound {low!r} unexpectedly appears in tickets.csv")
    return windows


def _run_suite_1_build(
    *,
    tmp_root: Path,
    tickets: list[Record],
    ticket_rids: list[RecordId],
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, float, int]]:
    """Measure build time and on-disk byte size for B+ Tree and LSM Tree (3,000 keys)."""
    pairs = [
        (str(ticket["ticket_id"]), rid) for ticket, rid in zip(tickets, ticket_rids, strict=True)
    ]
    expected_map = dict(pairs)
    spot_keys = [pairs[i][0] for i in range(0, len(pairs), 150)]
    suite_dir = tmp_root / "suite1_build"
    suite_dir.mkdir(parents=True, exist_ok=True)
    summary: list[tuple[str, float, int]] = []

    # Full 3,000-key build correctness verification outside the timed build loop.
    bp_verify_dir = suite_dir / "verify_bp"
    bp_verify_dir.mkdir()
    with DiskManager(bp_verify_dir / "idx.db") as disk:
        pool = BufferPool(disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY)
        bp = BPlusTreeIndex(pool, order=BPTREE_ORDER, meta_path=bp_verify_dir / "idx.meta")
        for key, rid in pairs:
            bp.insert(key, rid)
        pool.flush_all()
        bp_full_ok = all(bp.search(k) == [v] for k, v in expected_map.items())

    lsm_verify_dir = suite_dir / "verify_lsm"
    with LSMTreeIndex(
        lsm_verify_dir,
        memtable_limit=LSM_MEMTABLE_LIMIT,
        compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
    ) as lsm:
        for key, rid in pairs:
            lsm.insert(key, rid)
        lsm.flush()
        lsm_uncomp_ok = all(lsm.search(k) == [v] for k, v in expected_map.items())
        lsm.compact()
        lsm_comp_ok = all(lsm.search(k) == [v] for k, v in expected_map.items())

    bp_counter = 0
    bp_config: dict[str, object] = {
        "suite": "1_build_cost",
        "index_type": "bptree",
        "compacted": False,
        "order": BPTREE_ORDER,
        "buffer_pool_pages": BUILD_POOL_CAPACITY,
        "indexed_column": "tickets.ticket_id",
        "entries": len(pairs),
    }

    def _build_bptree() -> list[CorrectnessCheck]:
        nonlocal bp_counter
        bp_counter += 1
        run_dir = suite_dir / f"bp_run_{bp_counter}"
        run_dir.mkdir(parents=True, exist_ok=True)
        db_path = run_dir / "bptree.db"
        meta_path = run_dir / "bptree.meta"
        with DiskManager(db_path) as disk:
            pool = BufferPool(disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY)
            idx = BPlusTreeIndex(pool, order=BPTREE_ORDER, meta_path=meta_path)
            for key, rid in pairs:
                idx.insert(key, rid)
            pool.flush_all()
            spot_ok = all(idx.search(k) == [expected_map[k]] for k in spot_keys)
            tree_height = idx.tree_height
            pages_read = disk.pages_read
            pages_written = disk.pages_written
        disk_bytes = _bptree_disk_bytes(db_path, meta_path)
        bp_config.update(
            {
                "disk_size_bytes": disk_bytes,
                "tree_height": tree_height,
                "pages_read": pages_read,
                "pages_written": pages_written,
            }
        )
        return [
            CorrectnessCheck(
                name="bptree_build_all_3000_verified",
                passed=bp_full_ok and spot_ok,
                detail=f"verified 3,000 keys pre-check + {len(spot_keys)} spot keys",
            ),
            CorrectnessCheck(
                name="bptree_footprint_recorded",
                passed=disk_bytes > 0 and tree_height >= 2,
                detail=f"disk_size_bytes={disk_bytes}, tree_height={tree_height}",
            ),
        ]

    bp_res = run_benchmark(
        name="m2_build_bptree_tickets",
        fn=_build_bptree,
        operations_per_run=len(pairs),
        dataset_source=TICKETS_SOURCE,
        dataset_size=len(tickets),
        config=bp_config,
        seed=seed,
        command=command,
        warmup_runs=warmup_runs,
        measured_runs=measured_runs,
    )
    save_result(bp_res, output_dir / "m2_build_bptree_tickets.json")
    summary.append(("bptree", bp_res.mean_ms, int(str(bp_res.config["disk_size_bytes"]))))

    lsm_u_counter = 0
    lsm_u_config: dict[str, object] = {
        "suite": "1_build_cost",
        "index_type": "lsm",
        "compacted": False,
        "memtable_limit": LSM_MEMTABLE_LIMIT,
        "compaction_threshold": LSM_UNCOMPACTED_THRESHOLD,
        "indexed_column": "tickets.ticket_id",
        "entries": len(pairs),
    }

    def _build_lsm_uncompacted() -> list[CorrectnessCheck]:
        nonlocal lsm_u_counter
        lsm_u_counter += 1
        run_dir = suite_dir / f"lsm_u_run_{lsm_u_counter}"
        with LSMTreeIndex(
            run_dir,
            memtable_limit=LSM_MEMTABLE_LIMIT,
            compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
        ) as idx:
            for key, rid in pairs:
                idx.insert(key, rid)
            idx.flush()
            spot_ok = all(idx.search(k) == [expected_map[k]] for k in spot_keys)
            sst_count = idx.sstable_count
            disk_bytes = idx.disk_size_bytes()
        lsm_u_config.update({"disk_size_bytes": disk_bytes, "sstable_count": sst_count})
        return [
            CorrectnessCheck(
                name="lsm_uncompacted_build_verified",
                passed=lsm_uncomp_ok and spot_ok,
                detail=f"verified 3,000 keys pre-check + {len(spot_keys)} spot keys",
            ),
            CorrectnessCheck(
                name="lsm_uncompacted_sstables_present",
                passed=disk_bytes > 0 and sst_count > 1,
                detail=f"disk_size_bytes={disk_bytes}, sstable_count={sst_count}",
            ),
        ]

    lsm_u_res = run_benchmark(
        name="m2_build_lsm_uncompacted_tickets",
        fn=_build_lsm_uncompacted,
        operations_per_run=len(pairs),
        dataset_source=TICKETS_SOURCE,
        dataset_size=len(tickets),
        config=lsm_u_config,
        seed=seed,
        command=command,
        warmup_runs=warmup_runs,
        measured_runs=measured_runs,
    )
    save_result(lsm_u_res, output_dir / "m2_build_lsm_uncompacted_tickets.json")
    summary.append(
        ("lsm_uncompacted", lsm_u_res.mean_ms, int(str(lsm_u_res.config["disk_size_bytes"])))
    )

    lsm_c_counter = 0
    lsm_c_config: dict[str, object] = {
        "suite": "1_build_cost",
        "index_type": "lsm",
        "compacted": True,
        "memtable_limit": LSM_MEMTABLE_LIMIT,
        "compaction_threshold": LSM_UNCOMPACTED_THRESHOLD,
        "indexed_column": "tickets.ticket_id",
        "entries": len(pairs),
    }

    def _build_lsm_compacted() -> list[CorrectnessCheck]:
        nonlocal lsm_c_counter
        lsm_c_counter += 1
        run_dir = suite_dir / f"lsm_c_run_{lsm_c_counter}"
        with LSMTreeIndex(
            run_dir,
            memtable_limit=LSM_MEMTABLE_LIMIT,
            compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
        ) as idx:
            for key, rid in pairs:
                idx.insert(key, rid)
            idx.flush()
            before_bytes = idx.disk_size_bytes()
            before_sst = idx.sstable_count
            idx.compact()
            spot_ok = all(idx.search(k) == [expected_map[k]] for k in spot_keys)
            after_bytes = idx.disk_size_bytes()
            after_sst = idx.sstable_count
        lsm_c_config.update(
            {
                "disk_size_before_compaction_bytes": before_bytes,
                "sstable_count_before_compaction": before_sst,
                "disk_size_bytes": after_bytes,
                "sstable_count": after_sst,
            }
        )
        return [
            CorrectnessCheck(
                name="lsm_compacted_build_verified",
                passed=lsm_comp_ok and spot_ok,
                detail=f"verified 3,000 keys pre-check + {len(spot_keys)} spot keys",
            ),
            CorrectnessCheck(
                name="lsm_compacted_to_single_sstable",
                passed=after_bytes > 0 and after_sst == 1,
                detail=(
                    f"sstables: {before_sst} -> {after_sst}, bytes: {before_bytes} -> {after_bytes}"
                ),
            ),
        ]

    lsm_c_res = run_benchmark(
        name="m2_build_lsm_compacted_tickets",
        fn=_build_lsm_compacted,
        operations_per_run=len(pairs),
        dataset_source=TICKETS_SOURCE,
        dataset_size=len(tickets),
        config=lsm_c_config,
        seed=seed,
        command=command,
        warmup_runs=warmup_runs,
        measured_runs=measured_runs,
    )
    save_result(lsm_c_res, output_dir / "m2_build_lsm_compacted_tickets.json")
    summary.append(
        ("lsm_compacted", lsm_c_res.mean_ms, int(str(lsm_c_res.config["disk_size_bytes"])))
    )
    return summary


def _dedup_rids(rids: list[RecordId]) -> list[RecordId]:
    seen: set[RecordId] = set()
    ordered: list[RecordId] = []
    for rid in rids:
        if rid not in seen:
            seen.add(rid)
            ordered.append(rid)
    return ordered


def _execute_point_batch(
    *,
    path_kind: str,
    table_name: str,
    column_name: str,
    keys: list[str],
    projections: list[str],
    table_db: Path,
    schema: Any,
    bptree_paths: tuple[Path, Path] | None = None,
    lsm_dir: Path | None = None,
) -> list[list[Record]]:
    """Run a batch of point equality queries via QueryExecutor or direct TableStore+Index."""
    fetched_cols = list(projections)
    if column_name not in fetched_cols:
        fetched_cols.append(column_name)

    with DiskManager(table_db) as table_disk:
        table_pool = BufferPool(
            table_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
        )
        store = TableStore(schema, table_pool, RowLayout())

        if _has_query_executor():
            executor_cls: Any = QueryExecutor
            executor: Any = executor_cls(
                workload=WorkloadHint.READ_HEAVY
                if path_kind == "bptree"
                else WorkloadHint.WRITE_HEAVY
            )
            executor.register_table(table_name, store)
            if path_kind == "bptree" and bptree_paths is not None:
                with DiskManager(bptree_paths[0]) as idx_disk:
                    idx_pool = BufferPool(
                        idx_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
                    )
                    idx = BPlusTreeIndex(idx_pool, order=BPTREE_ORDER, meta_path=bptree_paths[1])
                    executor.register_index(table_name, column_name, idx, index_kind="bptree")
                    proj_sql = ", ".join(projections)
                    return [
                        executor.execute(
                            executor.parse(
                                f"SELECT {proj_sql} FROM {table_name} WHERE {column_name} = '{k}'"
                            )
                        )
                        for k in keys
                    ]
            if path_kind == "lsm" and lsm_dir is not None:
                with LSMTreeIndex(
                    lsm_dir,
                    memtable_limit=LSM_MEMTABLE_LIMIT,
                    compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
                ) as lsm_idx:
                    executor.register_index(table_name, column_name, lsm_idx, index_kind="lsm")
                    proj_sql = ", ".join(projections)
                    return [
                        executor.execute(
                            executor.parse(
                                f"SELECT {proj_sql} FROM {table_name} WHERE {column_name} = '{k}'"
                            )
                        )
                        for k in keys
                    ]
            proj_sql = ", ".join(projections)
            return [
                executor.execute(
                    executor.parse(
                        f"SELECT {proj_sql} FROM {table_name} WHERE {column_name} = '{k}'"
                    )
                )
                for k in keys
            ]

        if path_kind == "full_scan":
            results: list[list[Record]] = []
            for key in keys:
                matched = [
                    {col: row[col] for col in projections}
                    for _, row in store.scan(columns=fetched_cols)
                    if row[column_name] == key
                ]
                results.append(matched)
            return results

        if path_kind == "bptree" and bptree_paths is not None:
            with DiskManager(bptree_paths[0]) as idx_disk:
                idx_pool = BufferPool(
                    idx_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
                )
                bp_idx = BPlusTreeIndex(idx_pool, order=BPTREE_ORDER, meta_path=bptree_paths[1])
                results = []
                for key in keys:
                    rows = [
                        {
                            col: store.get_record(rid, columns=fetched_cols)[col]
                            for col in projections
                        }
                        for rid in _dedup_rids(bp_idx.search(key))
                    ]
                    results.append(rows)
                return results

        if path_kind == "lsm" and lsm_dir is not None:
            with LSMTreeIndex(
                lsm_dir,
                memtable_limit=LSM_MEMTABLE_LIMIT,
                compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
            ) as lsm_idx:
                results = []
                for key in keys:
                    rows = [
                        {
                            col: store.get_record(rid, columns=fetched_cols)[col]
                            for col in projections
                        }
                        for rid in _dedup_rids(lsm_idx.search(key))
                    ]
                    results.append(rows)
                return results

        raise ValueError(f"Unsupported path_kind={path_kind!r}")


def _execute_range_batch(
    *,
    path_kind: str,
    windows: list[tuple[str, str]],
    projections: list[str],
    table_db: Path,
    bptree_paths: tuple[Path, Path] | None = None,
    lsm_dir: Path | None = None,
) -> list[list[Record]]:
    """Run a batch of created_at BETWEEN range queries via QueryExecutor or TableStore+Index."""
    fetched_cols = list(projections)
    if "created_at" not in fetched_cols:
        fetched_cols.append("created_at")

    with DiskManager(table_db) as table_disk:
        table_pool = BufferPool(
            table_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
        )
        store = TableStore(TICKETS_SCHEMA, table_pool, RowLayout())

        if _has_query_executor():
            executor_cls: Any = QueryExecutor
            executor: Any = executor_cls(
                workload=WorkloadHint.RANGE_SCAN
                if path_kind == "bptree"
                else WorkloadHint.WRITE_HEAVY
            )
            executor.register_table("tickets", store)
            proj_sql = ", ".join(projections)
            if path_kind == "bptree" and bptree_paths is not None:
                with DiskManager(bptree_paths[0]) as idx_disk:
                    idx_pool = BufferPool(
                        idx_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
                    )
                    idx = BPlusTreeIndex(idx_pool, order=BPTREE_ORDER, meta_path=bptree_paths[1])
                    executor.register_index("tickets", "created_at", idx, index_kind="bptree")
                    return [
                        executor.execute(
                            executor.parse(
                                f"SELECT {proj_sql} FROM tickets "
                                f"WHERE created_at BETWEEN '{lo}' AND '{hi}'"
                            )
                        )
                        for lo, hi in windows
                    ]
            if path_kind == "lsm" and lsm_dir is not None:
                with LSMTreeIndex(
                    lsm_dir,
                    memtable_limit=LSM_MEMTABLE_LIMIT,
                    compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
                ) as lsm_idx:
                    executor.register_index("tickets", "created_at", lsm_idx, index_kind="lsm")
                    return [
                        executor.execute(
                            executor.parse(
                                f"SELECT {proj_sql} FROM tickets "
                                f"WHERE created_at BETWEEN '{lo}' AND '{hi}'"
                            )
                        )
                        for lo, hi in windows
                    ]
            return [
                executor.execute(
                    executor.parse(
                        f"SELECT {proj_sql} FROM tickets WHERE created_at BETWEEN '{lo}' AND '{hi}'"
                    )
                )
                for lo, hi in windows
            ]

        if path_kind == "full_scan":
            results: list[list[Record]] = []
            for lo, hi in windows:
                matched = [
                    {col: row[col] for col in projections}
                    for _, row in store.scan(columns=fetched_cols)
                    if lo <= str(row["created_at"]) <= hi
                ]
                results.append(matched)
            return results

        if path_kind == "bptree" and bptree_paths is not None:
            with DiskManager(bptree_paths[0]) as idx_disk:
                idx_pool = BufferPool(
                    idx_disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY
                )
                bp_idx = BPlusTreeIndex(idx_pool, order=BPTREE_ORDER, meta_path=bptree_paths[1])
                results = []
                for lo, hi in windows:
                    rids = _dedup_rids([rid for _, rid in bp_idx.range_scan(lo, hi)])
                    rows = [
                        {
                            col: store.get_record(rid, columns=fetched_cols)[col]
                            for col in projections
                        }
                        for rid in rids
                    ]
                    results.append(rows)
                return results

        if path_kind == "lsm" and lsm_dir is not None:
            with LSMTreeIndex(
                lsm_dir,
                memtable_limit=LSM_MEMTABLE_LIMIT,
                compaction_threshold=LSM_UNCOMPACTED_THRESHOLD,
            ) as lsm_idx:
                results = []
                for lo, hi in windows:
                    rids = _dedup_rids([rid for _, rid in lsm_idx.range_scan(lo, hi)])
                    rows = [
                        {
                            col: store.get_record(rid, columns=fetched_cols)[col]
                            for col in projections
                        }
                        for rid in rids
                    ]
                    results.append(rows)
                return results

        raise ValueError(f"Unsupported path_kind={path_kind!r}")


def _build_static_index_pair(
    root: Path,
    pairs: list[tuple[str, RecordId]],
    *,
    memtable_limit: int,
) -> tuple[tuple[Path, Path], Path, int]:
    """Build persisted B+ Tree and multi-SSTable LSM indexes for read-only lookup tests."""
    root.mkdir(parents=True, exist_ok=True)
    bp_db = root / "bp.db"
    bp_meta = root / "bp.meta"
    with DiskManager(bp_db) as disk:
        pool = BufferPool(disk, LRUPolicy(BUILD_POOL_CAPACITY), capacity=BUILD_POOL_CAPACITY)
        bp = BPlusTreeIndex(pool, order=BPTREE_ORDER, meta_path=bp_meta)
        for key, rid in pairs:
            bp.insert(key, rid)
        pool.flush_all()

    lsm_dir = root / "lsm"
    with LSMTreeIndex(
        lsm_dir, memtable_limit=memtable_limit, compaction_threshold=LSM_UNCOMPACTED_THRESHOLD
    ) as lsm:
        for key, rid in pairs:
            lsm.insert(key, rid)
        lsm.flush()
        sstable_count = lsm.sstable_count

    return (bp_db, bp_meta), lsm_dir, sstable_count


def _run_suite_2_lookups(
    *,
    tmp_root: Path,
    tickets: list[Record],
    ticket_rids: list[RecordId],
    tickets_db: Path,
    labels: list[Record],
    label_rids: list[RecordId],
    labels_db: Path,
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, str, float]]:
    """Compare Full Scan vs B+ Tree vs LSM Tree across point and range lookups."""
    suite_dir = tmp_root / "suite2_lookups"
    suite_dir.mkdir(parents=True, exist_ok=True)
    execution_mode = "query_executor" if _has_query_executor() else "direct_index_table_store"
    selector = IndexSelector()
    selector_read_ok = selector.select_index_type(WorkloadHint.READ_HEAVY) == "bptree"
    selector_range_ok = selector.select_index_type(WorkloadHint.RANGE_SCAN) == "bptree"

    ticket_id_pairs = [
        (str(t["ticket_id"]), rid) for t, rid in zip(tickets, ticket_rids, strict=True)
    ]
    created_at_pairs = [
        (str(t["created_at"]), rid) for t, rid in zip(tickets, ticket_rids, strict=True)
    ]
    label_id_pairs = [
        (str(lbl["ticket_id"]), rid) for lbl, rid in zip(labels, label_rids, strict=True)
    ]

    bp_ticket_id, lsm_ticket_id, sst_ticket_id = _build_static_index_pair(
        suite_dir / "idx_tickets_id", ticket_id_pairs, memtable_limit=LSM_MEMTABLE_LIMIT
    )
    bp_created_at, lsm_created_at, sst_created_at = _build_static_index_pair(
        suite_dir / "idx_tickets_created_at", created_at_pairs, memtable_limit=LSM_MEMTABLE_LIMIT
    )
    bp_label_id, lsm_label_id, sst_label_id = _build_static_index_pair(
        suite_dir / "idx_labels_id", label_id_pairs, memtable_limit=256
    )

    rng = random.Random(seed)
    all_ticket_ids = [str(t["ticket_id"]) for t in tickets]
    point_keys = ["T000004", *rng.sample([k for k in all_ticket_ids if k != "T000004"], 49)]
    point_proj = ["ticket_id", "priority", "product"]
    ticket_by_id = {str(t["ticket_id"]): t for t in tickets}
    expected_point = [
        _canonical_rows([{col: ticket_by_id[k][col] for col in point_proj}]) for k in point_keys
    ]

    windows = _build_range_windows(tickets)
    range_proj = ["ticket_id", "created_at", "priority"]
    expected_range = [
        _canonical_rows(
            [
                {col: row[col] for col in range_proj}
                for row in tickets
                if lo <= str(row["created_at"]) <= hi
            ]
        )
        for lo, hi in windows
    ]

    all_label_ids = [str(lbl["ticket_id"]) for lbl in labels]
    label_keys = rng.sample(all_label_ids, LABEL_QUERY_COUNT)
    label_proj = ["ticket_id", "category", "resolution_time_hours", "is_escalated"]
    label_by_id = {str(lbl["ticket_id"]): lbl for lbl in labels}
    expected_labels = [
        _canonical_rows([{col: label_by_id[k][col] for col in label_proj}]) for k in label_keys
    ]

    summary: list[tuple[str, str, float]] = []

    # 2A: Tickets Point Lookup (50 queries)
    for path_kind in ("full_scan", "bptree", "lsm"):
        cfg_2a: dict[str, object] = {
            "suite": "2_lookup_vs_scan",
            "query_kind": "point_lookup_tickets",
            "access_path": path_kind,
            "execution_mode": execution_mode,
            "table": "tickets",
            "predicate_column": "ticket_id",
            "queries_per_run": len(point_keys),
            "buffer_pool_pages": BUILD_POOL_CAPACITY,
            "sstable_count": sst_ticket_id if path_kind == "lsm" else 0,
        }

        def _run_2a(
            _path: str = path_kind,
        ) -> list[CorrectnessCheck]:
            batches = _execute_point_batch(
                path_kind=_path,
                table_name="tickets",
                column_name="ticket_id",
                keys=point_keys,
                projections=point_proj,
                table_db=tickets_db,
                schema=TICKETS_SCHEMA,
                bptree_paths=bp_ticket_id,
                lsm_dir=lsm_ticket_id,
            )
            canonical = [_canonical_rows(batch) for batch in batches]
            return [
                CorrectnessCheck(
                    name="point_lookup_parity",
                    passed=canonical == expected_point,
                    detail=f"verified {len(point_keys)} point queries on tickets.ticket_id",
                ),
                CorrectnessCheck(
                    name="index_selector_read_heavy_bptree",
                    passed=selector_read_ok,
                    detail="IndexSelector(READ_HEAVY) == 'bptree'",
                ),
            ]

        res_2a = run_benchmark(
            name=f"m2_lookup_point_{path_kind}",
            fn=_run_2a,
            operations_per_run=len(point_keys),
            dataset_source=TICKETS_SOURCE,
            dataset_size=len(tickets),
            config=cfg_2a,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(res_2a, output_dir / f"m2_lookup_point_{path_kind}.json")
        summary.append(("point_tickets", path_kind, res_2a.mean_ms))

    # 2B: Tickets Range Scan (20 created_at windows)
    for path_kind in ("full_scan", "bptree", "lsm"):
        cfg_2b: dict[str, object] = {
            "suite": "2_lookup_vs_scan",
            "query_kind": "range_scan_tickets_created_at",
            "access_path": path_kind,
            "execution_mode": execution_mode,
            "table": "tickets",
            "predicate_column": "created_at",
            "queries_per_run": len(windows),
            "buffer_pool_pages": BUILD_POOL_CAPACITY,
            "sstable_count": sst_created_at if path_kind == "lsm" else 0,
        }

        def _run_2b(
            _path: str = path_kind,
        ) -> list[CorrectnessCheck]:
            batches = _execute_range_batch(
                path_kind=_path,
                windows=windows,
                projections=range_proj,
                table_db=tickets_db,
                bptree_paths=bp_created_at,
                lsm_dir=lsm_created_at,
            )
            canonical = [_canonical_rows(batch) for batch in batches]
            return [
                CorrectnessCheck(
                    name="range_scan_parity",
                    passed=canonical == expected_range,
                    detail=f"verified {len(windows)} created_at range windows (exact parity)",
                ),
                CorrectnessCheck(
                    name="index_selector_range_scan_bptree",
                    passed=selector_range_ok,
                    detail="IndexSelector(RANGE_SCAN) == 'bptree'",
                ),
            ]

        res_2b = run_benchmark(
            name=f"m2_lookup_range_{path_kind}",
            fn=_run_2b,
            operations_per_run=len(windows),
            dataset_source=TICKETS_SOURCE,
            dataset_size=len(tickets),
            config=cfg_2b,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(res_2b, output_dir / f"m2_lookup_range_{path_kind}.json")
        summary.append(("range_tickets", path_kind, res_2b.mean_ms))

    # 2C: Labeled Tickets Point Lookup (50 queries)
    for path_kind in ("full_scan", "bptree", "lsm"):
        cfg_2c: dict[str, object] = {
            "suite": "2_lookup_vs_scan",
            "query_kind": "point_lookup_ticket_labels",
            "access_path": path_kind,
            "execution_mode": execution_mode,
            "table": "ticket_labels",
            "predicate_column": "ticket_id",
            "queries_per_run": len(label_keys),
            "buffer_pool_pages": BUILD_POOL_CAPACITY,
            "sstable_count": sst_label_id if path_kind == "lsm" else 0,
        }

        def _run_2c(
            _path: str = path_kind,
        ) -> list[CorrectnessCheck]:
            batches = _execute_point_batch(
                path_kind=_path,
                table_name="ticket_labels",
                column_name="ticket_id",
                keys=label_keys,
                projections=label_proj,
                table_db=labels_db,
                schema=TICKET_LABELS_SCHEMA,
                bptree_paths=bp_label_id,
                lsm_dir=lsm_label_id,
            )
            canonical = [_canonical_rows(batch) for batch in batches]
            return [
                CorrectnessCheck(
                    name="labels_point_lookup_parity",
                    passed=canonical == expected_labels,
                    detail=f"verified {len(label_keys)} point queries on ticket_labels.ticket_id",
                ),
                CorrectnessCheck(
                    name="index_selector_read_heavy_bptree",
                    passed=selector_read_ok,
                    detail="IndexSelector(READ_HEAVY) == 'bptree'",
                ),
            ]

        res_2c = run_benchmark(
            name=f"m2_lookup_labels_{path_kind}",
            fn=_run_2c,
            operations_per_run=len(label_keys),
            dataset_source=COMBINED_LOOKUP_SOURCE,
            dataset_size=len(tickets) + len(labels),
            config=cfg_2c,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(res_2c, output_dir / f"m2_lookup_labels_{path_kind}.json")
        summary.append(("point_labels", path_kind, res_2c.mean_ms))

    return summary


def _build_mixed_op_stream(
    *,
    tickets: list[Record],
    ticket_rids: list[RecordId],
    labels: list[Record],
    seed: int,
    read_count: int,
    write_count: int,
) -> tuple[list[tuple[str, str, RecordId | None]], dict[str, RecordId]]:
    """Generate deterministic mixed search/insert ops using EVA keys + ticket_events stream."""
    base_map = {str(t["ticket_id"]): rid for t, rid in zip(tickets, ticket_rids, strict=True)}
    expected_map = dict(base_map)
    base_keys = sorted(base_map)
    categories = [str(lbl["category"]) for lbl in labels]
    rng = random.Random(seed)

    actions = ["search"] * read_count + ["insert"] * write_count
    rng.shuffle(actions)

    stream: list[tuple[str, str, RecordId | None]] = []
    inserted_keys: list[str] = []
    insert_seq = 0
    for action in actions:
        if action == "search":
            if inserted_keys and rng.random() < 0.20:
                key = rng.choice(inserted_keys)
            else:
                key = rng.choice(base_keys)
            stream.append(("search", key, expected_map[key]))
        else:
            ref_ticket = tickets[insert_seq % len(tickets)]
            cat = categories[insert_seq % len(categories)]
            key = f"EV{insert_seq:06d}_{ref_ticket['ticket_id']}_{cat}"
            rid = RecordId(PageId(500 + insert_seq // 32), SlotId(insert_seq % 32))
            expected_map[key] = rid
            inserted_keys.append(key)
            stream.append(("insert", key, rid))
            insert_seq += 1

    return stream, expected_map


def _run_suite_3_mixed(
    *,
    tmp_root: Path,
    tickets: list[Record],
    ticket_rids: list[RecordId],
    labels: list[Record],
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, str, float, float]]:
    """Compare B+ Tree vs LSM Tree under Read-Heavy (80/20) and Write-Heavy (20/80)."""
    suite_dir = tmp_root / "suite3_mixed"
    suite_dir.mkdir(parents=True, exist_ok=True)
    total_snapshots = warmup_runs + measured_runs
    base_pairs = [(str(t["ticket_id"]), rid) for t, rid in zip(tickets, ticket_rids, strict=True)]

    selector = IndexSelector()
    read_decision = selector.select_from_metrics(read_ratio=0.80, write_ratio=0.20)
    write_decision = selector.select_from_metrics(read_ratio=0.20, write_ratio=0.80)
    selector_checks_ok = (
        read_decision.index_type == "bptree"
        and write_decision.index_type == "lsm"
        and selector.select_index_type(WorkloadHint.WRITE_HEAVY, range_queries_required=False)
        == "lsm"
        and selector.select_index_type(WorkloadHint.WRITE_HEAVY, range_queries_required=True)
        == "bptree"
    )

    workloads = [
        ("read_heavy", 0.80, 0.20, 2000, 500, read_decision.index_type),
        ("write_heavy", 0.20, 0.80, 500, 2000, write_decision.index_type),
    ]
    summary: list[tuple[str, str, float, float]] = []

    for workload_name, read_ratio, write_ratio, read_count, write_count, recommended in workloads:
        ops, expected_map = _build_mixed_op_stream(
            tickets=tickets,
            ticket_rids=ticket_rids,
            labels=labels,
            seed=seed + (0 if workload_name == "read_heavy" else 1),
            read_count=read_count,
            write_count=write_count,
        )
        inserted_sample = [
            (key, rid) for action, key, rid in ops if action == "insert" and rid is not None
        ][-25:]

        # Pre-seed identical directories before timed runs so copy/seed cost is never timed.
        bp_dirs: list[Path] = []
        lsm_dirs: list[Path] = []
        for idx in range(total_snapshots):
            bp_dir = suite_dir / f"{workload_name}_bp_{idx}"
            bp_dir.mkdir(parents=True, exist_ok=True)
            with DiskManager(bp_dir / "idx.db") as disk:
                pool = BufferPool(
                    disk, LRUPolicy(MIXED_POOL_CAPACITY), capacity=MIXED_POOL_CAPACITY
                )
                bp_idx = BPlusTreeIndex(pool, order=BPTREE_ORDER, meta_path=bp_dir / "idx.meta")
                for key, rid in base_pairs:
                    bp_idx.insert(key, rid)
                pool.flush_all()
            bp_dirs.append(bp_dir)

            lsm_dir = suite_dir / f"{workload_name}_lsm_{idx}"
            with LSMTreeIndex(
                lsm_dir,
                memtable_limit=LSM_MEMTABLE_LIMIT,
                compaction_threshold=LSM_COMPACTED_THRESHOLD,
            ) as lsm_idx:
                for key, rid in base_pairs:
                    lsm_idx.insert(key, rid)
                lsm_idx.flush()
            lsm_dirs.append(lsm_dir)

        bp_iter = iter(bp_dirs)
        bp_cfg: dict[str, object] = {
            "suite": "3_mixed_workload",
            "workload": workload_name,
            "index_type": "bptree",
            "read_ratio": read_ratio,
            "write_ratio": write_ratio,
            "read_ops": read_count,
            "write_ops": write_count,
            "order": BPTREE_ORDER,
            "buffer_pool_pages": MIXED_POOL_CAPACITY,
            "selector_recommended_index": recommended,
        }

        def _run_bp_mixed(
            _bp_iter: Any = bp_iter,
            _ops: list[tuple[str, str, RecordId | None]] = ops,
            _sample: list[tuple[str, RecordId]] = inserted_sample,
            _cfg: dict[str, object] = bp_cfg,
            _expected_count: int = len(expected_map),
            _read_count: int = read_count,
            _write_count: int = write_count,
            _recommended: str = recommended,
            _workload_name: str = workload_name,
        ) -> list[CorrectnessCheck]:
            run_dir = next(_bp_iter)
            db_path = run_dir / "idx.db"
            meta_path = run_dir / "idx.meta"
            search_mismatches = 0
            with DiskManager(db_path) as disk:
                pool = BufferPool(
                    disk, LRUPolicy(MIXED_POOL_CAPACITY), capacity=MIXED_POOL_CAPACITY
                )
                idx = BPlusTreeIndex(pool, order=BPTREE_ORDER, meta_path=meta_path)
                for action, key, rid in _ops:
                    if action == "search":
                        if idx.search(key) != [rid]:
                            search_mismatches += 1
                    elif rid is not None:
                        idx.insert(key, rid)
                pool.flush_all()
                post_ok = all(idx.search(k) == [r] for k, r in _sample)
                pages_read = disk.pages_read
                pages_written = disk.pages_written
            disk_bytes = _bptree_disk_bytes(db_path, meta_path)
            _cfg.update(
                {
                    "final_disk_size_bytes": disk_bytes,
                    "pages_read": pages_read,
                    "pages_written": pages_written,
                }
            )
            return [
                CorrectnessCheck(
                    name="mixed_search_and_post_insert_parity",
                    passed=search_mismatches == 0 and post_ok and _expected_count >= 3500,
                    detail=(
                        f"{_read_count} searches ({search_mismatches} mismatches), "
                        f"{_write_count} inserts, {len(_sample)} post-flush checks"
                    ),
                ),
                CorrectnessCheck(
                    name="index_selector_rules_verified",
                    passed=selector_checks_ok,
                    detail=f"IndexSelector recommended '{_recommended}' for {_workload_name}",
                ),
            ]

        bp_res = run_benchmark(
            name=f"m2_workload_{workload_name}_bptree",
            fn=_run_bp_mixed,
            operations_per_run=len(ops),
            dataset_source=MIXED_WORKLOAD_SOURCE,
            dataset_size=len(tickets) + write_count,
            config=bp_cfg,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(bp_res, output_dir / f"m2_workload_{workload_name}_bptree.json")
        summary.append((workload_name, "bptree", bp_res.throughput_ops_per_sec, bp_res.p95_ms))

        lsm_iter = iter(lsm_dirs)
        lsm_cfg: dict[str, object] = {
            "suite": "3_mixed_workload",
            "workload": workload_name,
            "index_type": "lsm",
            "read_ratio": read_ratio,
            "write_ratio": write_ratio,
            "read_ops": read_count,
            "write_ops": write_count,
            "memtable_limit": LSM_MEMTABLE_LIMIT,
            "compaction_threshold": LSM_COMPACTED_THRESHOLD,
            "selector_recommended_index": recommended,
        }

        def _run_lsm_mixed(
            _lsm_iter: Any = lsm_iter,
            _ops: list[tuple[str, str, RecordId | None]] = ops,
            _sample: list[tuple[str, RecordId]] = inserted_sample,
            _cfg: dict[str, object] = lsm_cfg,
            _expected_count: int = len(expected_map),
            _read_count: int = read_count,
            _write_count: int = write_count,
            _recommended: str = recommended,
            _workload_name: str = workload_name,
        ) -> list[CorrectnessCheck]:
            run_dir = next(_lsm_iter)
            search_mismatches = 0
            with LSMTreeIndex(
                run_dir,
                memtable_limit=LSM_MEMTABLE_LIMIT,
                compaction_threshold=LSM_COMPACTED_THRESHOLD,
            ) as idx:
                for action, key, rid in _ops:
                    if action == "search":
                        if idx.search(key) != [rid]:
                            search_mismatches += 1
                    elif rid is not None:
                        idx.insert(key, rid)
                idx.flush()
                post_ok = all(idx.search(k) == [r] for k, r in _sample)
                sst_count = idx.sstable_count
                disk_bytes = idx.disk_size_bytes()
            _cfg.update({"final_disk_size_bytes": disk_bytes, "final_sstable_count": sst_count})
            return [
                CorrectnessCheck(
                    name="mixed_search_and_post_insert_parity",
                    passed=search_mismatches == 0 and post_ok and _expected_count >= 3500,
                    detail=(
                        f"{_read_count} searches ({search_mismatches} mismatches), "
                        f"{_write_count} inserts, final sstables={sst_count}"
                    ),
                ),
                CorrectnessCheck(
                    name="index_selector_rules_verified",
                    passed=selector_checks_ok,
                    detail=f"IndexSelector recommended '{_recommended}' for {_workload_name}",
                ),
            ]

        lsm_res = run_benchmark(
            name=f"m2_workload_{workload_name}_lsm",
            fn=_run_lsm_mixed,
            operations_per_run=len(ops),
            dataset_source=MIXED_WORKLOAD_SOURCE,
            dataset_size=len(tickets) + write_count,
            config=lsm_cfg,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(lsm_res, output_dir / f"m2_workload_{workload_name}_lsm.json")
        summary.append((workload_name, "lsm", lsm_res.throughput_ops_per_sec, lsm_res.p95_ms))

    return summary


def _run_suite_4_encryption(
    *,
    tmp_root: Path,
    kb_articles: list[tuple[str, bytes]],
    seed: int,
    warmup_runs: int,
    measured_runs: int,
    output_dir: Path,
    command: list[str],
) -> list[tuple[str, str, float]]:
    """Measure ObjectStore and DiskManager overhead for NoOpEncryptionHook vs XorMask."""
    suite_dir = tmp_root / "suite4_security"
    suite_dir.mkdir(parents=True, exist_ok=True)
    hooks: tuple[tuple[str, EncryptionHook], ...] = (
        ("noop", NoOpEncryptionHook()),
        ("xormask", XorMaskEncryptionHook(XOR_SECRET_KEY)),
    )
    summary: list[tuple[str, str, float]] = []

    # 4A: ObjectStore across 160 KB articles (160 put + 160 get = 320 ops)
    for hook_name, hook in hooks:
        obj_counter = 0
        obj_cfg: dict[str, object] = {
            "suite": "4_object_and_encryption",
            "target": "ObjectStore",
            "hook": hook_name,
            "articles": len(kb_articles),
        }

        def _run_obj(
            _hook_name: str = hook_name,
            _hook: EncryptionHook = hook,
            _cfg: dict[str, object] = obj_cfg,
        ) -> list[CorrectnessCheck]:
            nonlocal obj_counter
            obj_counter += 1
            run_dir = suite_dir / f"obj_{_hook_name}_{obj_counter}"
            store = ObjectStore(run_dir, encryption_hook=_hook)
            object_ids = [
                store.put(payload, content_type="application/json") for _, payload in kb_articles
            ]
            restored = [store.get(oid) for oid in object_ids]
            roundtrip_ok = restored == [payload for _, payload in kb_articles]
            first_blob = (run_dir / "blobs" / f"{object_ids[0]}.bin").read_bytes()
            ciphertext_differs = (
                first_blob != kb_articles[0][1] if _hook_name == "xormask" else True
            )
            total_blob_bytes = sum(
                (run_dir / "blobs" / f"{oid}.bin").stat().st_size for oid in object_ids
            )
            _cfg["total_blob_bytes"] = total_blob_bytes
            return [
                CorrectnessCheck(
                    name="kb_articles_roundtrip",
                    passed=roundtrip_ok,
                    detail=f"put+get verified for {len(kb_articles)} KB articles",
                ),
                CorrectnessCheck(
                    name="ciphertext_transformation",
                    passed=ciphertext_differs,
                    detail="masked blob bytes differ from plaintext on disk"
                    if _hook_name == "xormask"
                    else "NoOp hook preserves plaintext bytes",
                ),
            ]

        obj_res = run_benchmark(
            name=f"m2_object_store_{hook_name}",
            fn=_run_obj,
            operations_per_run=len(kb_articles) * 2,
            dataset_source=KB_SOURCE,
            dataset_size=len(kb_articles),
            config=obj_cfg,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(obj_res, output_dir / f"m2_object_store_{hook_name}.json")
        summary.append(("ObjectStore_160kb", hook_name, obj_res.mean_ms))

    # 4B: DiskManager 4096-byte page read/write (256 write + 256 read = 512 ops)
    rng = random.Random(seed)
    page_payloads = [rng.randbytes(PAGE_SIZE) for _ in range(DISK_ENCRYPT_PAGES)]
    for hook_name, hook in hooks:
        disk_counter = 0
        disk_cfg: dict[str, object] = {
            "suite": "4_object_and_encryption",
            "target": "DiskManager",
            "hook": hook_name,
            "pages": DISK_ENCRYPT_PAGES,
            "page_size": PAGE_SIZE,
        }

        def _run_disk(
            _hook_name: str = hook_name,
            _hook: EncryptionHook = hook,
            _cfg: dict[str, object] = disk_cfg,
        ) -> list[CorrectnessCheck]:
            nonlocal disk_counter
            disk_counter += 1
            db_file = suite_dir / f"disk_{_hook_name}_{disk_counter}.db"
            with DiskManager(db_file, page_size=PAGE_SIZE, encryption_hook=_hook) as disk:
                for payload in page_payloads:
                    pid = disk.allocate_page()
                    disk.write_page(pid, payload)
                disk.sync()
                read_pages = [disk.read_page(PageId(i)) for i in range(DISK_ENCRYPT_PAGES)]
                pages_written = disk.pages_written
                pages_read = disk.pages_read
            raw_first_page = db_file.read_bytes()[:PAGE_SIZE]
            ciphertext_differs = (
                raw_first_page != page_payloads[0] if _hook_name == "xormask" else True
            )
            _cfg.update(
                {
                    "pages_written": pages_written,
                    "pages_read": pages_read,
                    "db_file_bytes": db_file.stat().st_size,
                }
            )
            return [
                CorrectnessCheck(
                    name="disk_pages_roundtrip",
                    passed=(
                        read_pages == page_payloads
                        and pages_written == DISK_ENCRYPT_PAGES
                        and pages_read == DISK_ENCRYPT_PAGES
                    ),
                    detail=f"wrote & read {DISK_ENCRYPT_PAGES} x {PAGE_SIZE}B pages",
                ),
                CorrectnessCheck(
                    name="ciphertext_transformation",
                    passed=ciphertext_differs,
                    detail="on-disk page bytes differ from plaintext"
                    if _hook_name == "xormask"
                    else "NoOp hook preserves plaintext page bytes",
                ),
            ]

        disk_res = run_benchmark(
            name=f"m2_disk_encryption_{hook_name}",
            fn=_run_disk,
            operations_per_run=DISK_ENCRYPT_PAGES * 2,
            dataset_source=f"deterministic {DISK_ENCRYPT_PAGES} x {PAGE_SIZE}B pages",
            dataset_size=DISK_ENCRYPT_PAGES,
            config=disk_cfg,
            seed=seed,
            command=command,
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
        )
        save_result(disk_res, output_dir / f"m2_disk_encryption_{hook_name}.json")
        summary.append(("DiskManager_256pages", hook_name, disk_res.mean_ms))

    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI options for the M2 indexing benchmark suite."""
    parser = argparse.ArgumentParser(description="Run M2 indexing and security benchmarks.")
    parser.add_argument("--seed", type=int, default=302, help="Random seed (default: 302)")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs (default: 5)")
    parser.add_argument("--warmup", type=int, default=1, help="Warm-up runs (default: 1)")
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
        help="Directory containing EVA sample files",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Execute all 4 M2 benchmark suites and persist raw JSON measurements."""
    args = parse_args(argv)
    tickets = _load_tickets(args.data_dir / "tickets.csv")
    labels = _load_labels(args.data_dir / "tickets_labeled.csv")
    kb_articles = _load_kb_articles(args.data_dir / "kb_articles.jsonl")
    command = ["uv", "run", "python", "benchmarks/m2_indexing_bench.py", *sys.argv[1:]]

    dbdata_root = Path(".dbdata")
    dbdata_root.mkdir(parents=True, exist_ok=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    # Ensure Index protocol type check remains exercised cleanly.
    _: type[Index] = Index

    with tempfile.TemporaryDirectory(prefix="m2_bench_", dir=dbdata_root) as tmp_root_str:
        tmp_root = Path(tmp_root_str)
        tickets_db, ticket_rids, labels_db, label_rids = _prepare_persisted_tables(
            tmp_root / "tables", tickets, labels
        )

        s1 = _run_suite_1_build(
            tmp_root=tmp_root,
            tickets=tickets,
            ticket_rids=ticket_rids,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )
        s2 = _run_suite_2_lookups(
            tmp_root=tmp_root,
            tickets=tickets,
            ticket_rids=ticket_rids,
            tickets_db=tickets_db,
            labels=labels,
            label_rids=label_rids,
            labels_db=labels_db,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )
        s3 = _run_suite_3_mixed(
            tmp_root=tmp_root,
            tickets=tickets,
            ticket_rids=ticket_rids,
            labels=labels,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )
        s4 = _run_suite_4_encryption(
            tmp_root=tmp_root,
            kb_articles=kb_articles,
            seed=args.seed,
            warmup_runs=args.warmup,
            measured_runs=args.runs,
            output_dir=args.output_dir,
            command=command,
        )

    print("Suite 1 (Build Cost & Footprint, 3,000 EVA tickets)")
    for name, mean_ms, size_bytes in s1:
        print(f"  {name:16s} | mean={mean_ms:8.3f} ms | size={size_bytes / 1024:.2f} KiB")

    print("Suite 2 (Indexed Lookup vs Full Scan)")
    for qkind, path_kind, mean_ms in s2:
        print(f"  {qkind:16s} | {path_kind:10s} | mean={mean_ms:8.3f} ms")

    print("Suite 3 (Mixed Workloads: Read-Heavy vs Write-Heavy)")
    for wname, idx_name, tp, p95_ms in s3:
        print(f"  {wname:12s} | {idx_name:6s} | tp={tp:10.2f} ops/s | p95={p95_ms:8.3f} ms")

    print("Suite 4 (ObjectStore & EncryptionHook Overhead)")
    for target, hook_name, mean_ms in s4:
        print(f"  {target:20s} | {hook_name:8s} | mean={mean_ms:8.3f} ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
