# Milestone 2: advanced indexing system

Status: Completed.

Internal deadline: end of Week 8. Rubric weight: 15 marks out of 100.

## Requirements from the course brief

- Refactor the M1 storage engine to support object storage for binary blobs.
- Add a page-level encryption extension hook (extension point only, not a custom cipher design).
- Implement a B+ Tree index supporting equality and range lookups through the M1 storage engine.
- Implement an LSM Tree index optimized for write-heavy workloads.
- Document and implement a workload-based rule that selects between index types.
- Execute simple SQL-like indexed queries.
- Provide index correctness tests (including Hypothesis property tests) and read/write performance benchmarks.

## Checklist

- [x] Implement `ObjectStore` in `src/dbcore/storage/objects.py` and verify round-trip storage of `data/samples/kb_articles.jsonl` and `data/knowledge_base/*.md`.
- [x] Wire `EncryptionHook` in `src/dbcore/security/__init__.py` into page disk reads and writes.
- [x] Implement `BPlusTreeIndex` in `src/dbcore/indexing/bptree/` backed by `BufferPool`.
- [x] Implement `LSMTreeIndex` in `src/dbcore/indexing/lsm/` with memtable, SSTable flush, and compaction.
- [x] Implement and document `IndexSelector` rules in `src/dbcore/indexing/selector.py`.
- [x] Implement minimal SQL-like parser and indexed executor in `src/dbcore/query/`.
- [x] Add unit, integration, and Hypothesis property tests for B+ Tree and LSM Tree behavior.
- [x] Run M2 benchmarks using `benchmarks/harness.py` and save results in `benchmarks/results/`.

## Required evidence

- Correctness tests comparing `BPlusTreeIndex`, `LSMTreeIndex`, and full scan results across inserts, deletes, point lookups, and range scans.
- 5-run benchmark tables and charts reporting B+ Tree vs LSM Tree insert/lookup latency, index size and build cost, indexed search vs full scan, and read-heavy vs write-heavy workload throughput.

## Measured benchmark results

Reproducible benchmark artifacts:

- Benchmark runner: [m2_indexing_bench.py](../../benchmarks/m2_indexing_bench.py)
- Raw 5-run JSON outputs: [benchmarks/results](../../benchmarks/results/) (`m2_*.json`, 20 files, all correctness checks passed)
- Interactive results notebook: [03_m2_indexing_benchmarks.py](../../notebooks/03_m2_indexing_benchmarks.py)

Command executed (`1` warm-up + `5` measured runs, `seed=302`, commit `9542dc3`):

```bash
uv run python benchmarks/m2_indexing_bench.py --seed 302
```

PR #20 (`QueryExecutor`, Issue #10) and PR #21 (the duplicate-key sparse-seek fix in `src/dbcore/indexing/lsm/sstable.py`) are merged on `main`. The committed `m2_*.json` measurements below were captured prior to PR #20 in `direct_index_table_store` mode (`seed=302`, commit `9542dc3`); re-running `benchmarks/m2_indexing_bench.py` on `main` automatically switches Suite 2 to parsed SQL `QueryExecutor` execution.

### Suite 1: index build cost and on-disk footprint (3,000 EVA tickets)

| Index variant | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) | Disk size (KiB) |
| --- | --- | --- | --- | --- | --- | --- |
| `BPlusTreeIndex` (`order=64`) | 863.972 | 102.652 | 792.678 | 983.033 | 3472.33 | 388.04 |
| `LSMTreeIndex` (uncompacted, 6 SSTables) | 24.680 | 2.287 | 24.476 | 27.269 | 121557.79 | 105.58 |
| `LSMTreeIndex` (compacted, 1 SSTable) | 46.266 | 7.821 | 43.080 | 56.984 | 64841.93 | 104.98 |

### Suite 2: point and range lookup vs full scan

| Query workload | Access path | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | --- | --- | --- | --- | --- | --- |
| `tickets` point lookup (50 queries) | Full scan | 798.408 | 93.388 | 762.030 | 925.999 | 62.62 |
| `tickets` point lookup (50 queries) | `BPlusTreeIndex` | 32.792 | 8.844 | 27.002 | 43.762 | 1524.77 |
| `tickets` point lookup (50 queries) | `LSMTreeIndex` | 25.047 | 2.079 | 24.033 | 27.836 | 1996.22 |
| `tickets` `created_at` range (20 x 12h) | Full scan | 317.784 | 33.315 | 315.493 | 360.029 | 62.94 |
| `tickets` `created_at` range (20 x 12h) | `BPlusTreeIndex` | 306.172 | 67.534 | 342.315 | 349.313 | 65.32 |
| `tickets` `created_at` range (20 x 12h) | `LSMTreeIndex` | 272.059 | 21.567 | 270.861 | 297.201 | 73.51 |
| `ticket_labels` point lookup (50 queries) | Full scan | 165.520 | 5.824 | 162.957 | 172.093 | 302.08 |
| `ticket_labels` point lookup (50 queries) | `BPlusTreeIndex` | 44.913 | 0.789 | 44.809 | 45.739 | 1113.26 |
| `ticket_labels` point lookup (50 queries) | `LSMTreeIndex` | 49.818 | 2.684 | 49.480 | 53.182 | 1003.64 |

### Suite 3: read-heavy (80/20) vs write-heavy (20/80) workloads (2,500 ops/run)

| Workload | Index | Mean (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) | Disk size (KiB) |
| --- | --- | --- | --- | --- | --- | --- |
| `read_heavy` (80% search / 20% insert) | `BPlusTreeIndex` | 438.246 | 429.023 | 465.337 | 5704.56 | 448.04 |
| `read_heavy` (80% search / 20% insert) | `LSMTreeIndex` | 148.217 | 141.197 | 168.376 | 16867.17 | 132.48 |
| `write_heavy` (20% search / 80% insert) | `BPlusTreeIndex` | 881.397 | 834.782 | 989.668 | 2836.41 | 640.04 |
| `write_heavy` (20% search / 80% insert) | `LSMTreeIndex` | 101.188 | 104.687 | 106.126 | 24706.45 | 214.89 |

### Suite 4: ObjectStore and EncryptionHook overhead

| Target | Hook | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | --- | --- | --- | --- | --- | --- |
| `ObjectStore` (160 KB articles put+get) | `NoOpEncryptionHook` | 259.998 | 45.606 | 276.743 | 303.042 | 1230.78 |
| `ObjectStore` (160 KB articles put+get) | `XorMaskEncryptionHook` | 247.135 | 26.675 | 233.336 | 275.897 | 1294.84 |
| `DiskManager` (256 x 4 KiB write+read) | `NoOpEncryptionHook` | 3.051 | 0.168 | 3.047 | 3.243 | 167817.13 |
| `DiskManager` (256 x 4 KiB write+read) | `XorMaskEncryptionHook` | 227.758 | 15.189 | 226.142 | 246.579 | 2248.00 |

### Hypothesis evaluation

- Write-heavy performance confirms the `docs/project-idea.md` hypothesis and `IndexSelector` rule: `LSMTreeIndex` built `35.0x` faster than `BPlusTreeIndex`, used `3.7x` less compacted disk space, and achieved `8.7x` higher write-heavy throughput (`24706.45` vs `2836.41` ops/s).
- Indexed point and selective range lookups beat full table scans across all Suite 2 workloads (up to `31.9x` speedup on `tickets` point lookups and `3.7x` on `ticket_labels` with `BPlusTreeIndex`).
- On the 3,000-row 80/20 read-heavy mixed workload and 20-window range batch, `LSMTreeIndex` outperformed `BPlusTreeIndex` (`16867.17` vs `5704.56` ops/s), while `BPlusTreeIndex` beat `LSMTreeIndex` on `ticket_labels` point lookups (`44.913` vs `49.818` ms). Because `BPlusTreeIndex` decodes a full 4 KiB `Node` object per tree level on each pure-Python descent whereas `LSMTreeIndex` probes an in-memory dict plus 3 to 6 compact SSTables, small 3,000-row datasets favor LSM until larger uncompacted SSTable counts shift read latency toward B+ Tree.
