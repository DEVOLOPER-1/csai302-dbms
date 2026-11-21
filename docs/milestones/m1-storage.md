# Milestone 1: storage engine foundation

Status: Completed.

Internal deadline: end of Week 6. Rubric weight: 15 marks out of 100.

## Requirements from the course brief

- Custom persistent pages and records implemented by the team that survive process restarts.
- Buffer pool with configurable replacement policies, including mandatory LRU and FIFO implementations.
- Both row-oriented and column-oriented record layouts.
- Correctness tests and fair benchmarks comparing replacement policies and storage layouts.

## Checklist

- [x] Implement `DiskManager` in `src/dbcore/storage/disk.py` with restart persistence under `.dbdata/`.
- [x] Implement `PageHeader` and `SlottedPage` serialization in `src/dbcore/storage/page.py`.
- [x] Implement `LRUPolicy` and `FIFOPolicy` matching `ReplacementPolicy` in `src/dbcore/storage/buffer/policies/`.
- [x] Implement `BufferPool` pinning, dirty-page tracking, eviction, and I/O counters in `src/dbcore/storage/buffer/pool.py`.
- [x] Implement `RowLayout` and `ColumnLayout` matching `Layout` in `src/dbcore/storage/layouts/`.
- [x] Add unit and restart-persistence integration tests in `tests/`.
- [x] Run M1 benchmarks using `benchmarks/harness.py` and save results in `benchmarks/results/`.

## Required evidence

- Automated correctness tests verifying restart durability, buffer eviction under pinned frames, and row/column round-trips.
- 5-run benchmark tables and charts reporting cache hit/miss ratio, page I/O count, lookup vs scan latency, row vs column layout timing, and LRU vs FIFO comparisons.

## Measured benchmark results

Reproducible benchmark artifacts:

- Benchmark runner: [m1_storage_bench.py](../../benchmarks/m1_storage_bench.py)
- Raw 5-run JSON outputs: [benchmarks/results](../../benchmarks/results/) (`m1_*.json`, 18 files, all correctness checks passed)
- Interactive results notebook: [02_m1_storage_benchmarks.py](../../notebooks/02_m1_storage_benchmarks.py)

Command executed (`1` warm-up + `5` measured runs, `seed=302`, dataset `data/samples/tickets.csv`, `3,000` rows, commit `3c5ad4c`):

```bash
uv run python benchmarks/m1_storage_bench.py --seed 302
```

### Suite A: replacement policy comparison (`LRUPolicy` vs `FIFOPolicy`)

Workloads run over the `RowLayout` table (`108` total pages, `432.0` KiB): a `2,000`-lookup 80/20 skewed hot-set (`22` hot pages) and `3` sequential full-table scan passes (`9,000` row reads).

| Workload | Policy | Pool pages | Mean (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) | Hit ratio | Pages read |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `skewed_80_20` | `LRUPolicy` | 8 | 440.239 | 437.204 | 472.287 | 4542.99 | 0.2340 | 1532 |
| `skewed_80_20` | `FIFOPolicy` | 8 | 459.656 | 459.138 | 489.608 | 4351.08 | 0.2300 | 1540 |
| `skewed_80_20` | `LRUPolicy` | 16 | 447.093 | 452.140 | 461.545 | 4473.35 | 0.4480 | 1104 |
| `skewed_80_20` | `FIFOPolicy` | 16 | 448.673 | 456.042 | 472.775 | 4457.59 | 0.4200 | 1160 |
| `skewed_80_20` | `LRUPolicy` | 32 | 473.923 | 483.452 | 514.441 | 4220.10 | 0.7325 | 535 |
| `skewed_80_20` | `FIFOPolicy` | 32 | 509.671 | 501.316 | 539.900 | 3924.10 | 0.6430 | 714 |
| `sequential_scan` | `LRUPolicy` | 8 | 82.169 | 81.555 | 90.248 | 109530.76 | 0.0000 | 324 |
| `sequential_scan` | `FIFOPolicy` | 8 | 78.858 | 79.584 | 80.476 | 114128.73 | 0.0000 | 324 |
| `sequential_scan` | `LRUPolicy` | 16 | 77.354 | 75.052 | 86.168 | 116347.62 | 0.0000 | 324 |
| `sequential_scan` | `FIFOPolicy` | 16 | 77.663 | 77.445 | 81.979 | 115885.03 | 0.0000 | 324 |
| `sequential_scan` | `LRUPolicy` | 32 | 77.815 | 76.229 | 82.958 | 115659.56 | 0.0000 | 324 |
| `sequential_scan` | `FIFOPolicy` | 32 | 89.187 | 90.319 | 96.625 | 100911.66 | 0.0000 | 324 |

### Suite B: storage layout comparison (`RowLayout` vs `ColumnLayout`)

Comparison over `3,000` EVA tickets (`buffer_pool_pages=256`): `RowLayout` occupies `108` pages (`432.0` KiB) while `ColumnLayout` occupies `134` pages (`536.0` KiB).

| Workload | Layout | Columns | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `point_lookup_all_cols` | `RowLayout` | 9 / 9 | 223.481 | 15.087 | 223.480 | 241.428 | 4474.64 |
| `point_lookup_all_cols` | `ColumnLayout` | 9 / 9 | 228.155 | 13.768 | 225.909 | 246.342 | 4382.99 |
| `projected_scan_2cols` | `RowLayout` | 2 / 9 | 21.461 | 1.032 | 21.358 | 22.507 | 139789.50 |
| `projected_scan_2cols` | `ColumnLayout` | 2 / 9 | 9.603 | 0.247 | 9.518 | 9.895 | 312397.82 |
| `projected_scan_1col` | `RowLayout` | 1 / 9 | 18.634 | 1.303 | 18.523 | 19.916 | 160995.16 |
| `projected_scan_1col` | `ColumnLayout` | 1 / 9 | 6.098 | 0.533 | 6.171 | 6.720 | 491935.54 |
