# Milestone 1: storage engine foundation

Status: Not started.

Internal deadline: end of Week 6. Rubric weight: 15 marks out of 100.

## Requirements from the course brief

- Custom persistent pages and records implemented by the team that survive process restarts.
- Buffer pool with configurable replacement policies, including mandatory LRU and FIFO implementations.
- Both row-oriented and column-oriented record layouts.
- Correctness tests and fair benchmarks comparing replacement policies and storage layouts.

## Checklist

- [ ] Implement `DiskManager` in `src/dbcore/storage/disk.py` with restart persistence under `.dbdata/`.
- [ ] Implement `PageHeader` and `SlottedPage` serialization in `src/dbcore/storage/page.py`.
- [ ] Implement `LRUPolicy` and `FIFOPolicy` matching `ReplacementPolicy` in `src/dbcore/storage/buffer/policies/`.
- [ ] Implement `BufferPool` pinning, dirty-page tracking, eviction, and I/O counters in `src/dbcore/storage/buffer/pool.py`.
- [ ] Implement `RowLayout` and `ColumnLayout` matching `Layout` in `src/dbcore/storage/layouts/`.
- [ ] Add unit and restart-persistence integration tests in `tests/`.
- [ ] Run M1 benchmarks using `benchmarks/harness.py` and save results in `benchmarks/results/`.

## Required evidence

- Automated correctness tests verifying restart durability, buffer eviction under pinned frames, and row/column round-trips.
- 5-run benchmark tables and charts reporting cache hit/miss ratio, page I/O count, lookup vs scan latency, row vs column layout timing, and LRU vs FIFO comparisons.
