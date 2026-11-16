# Milestone 2: advanced indexing system

Status: Not started.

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

- [ ] Implement `ObjectStore` in `src/dbcore/storage/objects.py` and verify round-trip storage of `data/samples/kb_articles.jsonl` and `data/knowledge_base/*.md`.
- [ ] Wire `EncryptionHook` in `src/dbcore/security/__init__.py` into page disk reads and writes.
- [ ] Implement `BPlusTreeIndex` in `src/dbcore/indexing/bptree/` backed by `BufferPool`.
- [ ] Implement `LSMTreeIndex` in `src/dbcore/indexing/lsm/` with memtable, SSTable flush, and compaction.
- [ ] Implement and document `IndexSelector` rules in `src/dbcore/indexing/selector.py`.
- [ ] Implement minimal SQL-like parser and indexed executor in `src/dbcore/query/`.
- [ ] Add unit, integration, and Hypothesis property tests for B+ Tree and LSM Tree behavior.
- [ ] Run M2 benchmarks using `benchmarks/harness.py` and save results in `benchmarks/results/`.

## Required evidence

- Correctness tests comparing `BPlusTreeIndex`, `LSMTreeIndex`, and full scan results across inserts, deletes, point lookups, and range scans.
- 5-run benchmark tables and charts reporting B+ Tree vs LSM Tree insert/lookup latency, index size and build cost, indexed search vs full scan, and read-heavy vs write-heavy workload throughput.
