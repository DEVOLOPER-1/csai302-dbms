# Benchmarking protocol

All M1 through M6 benchmarks (and optional Bonus M7) use `benchmarks/harness.py` to satisfy the mandatory evaluation rules in the course brief. M1 and M2 suites are complete on `main`; M3 through M7 suites are tracked in `#28`, `#32`, `#37`, `#39`, and `#43`.

## Measurement rules

1. Declare machine specifications, operating system, dataset source and size, configuration, random seed, concurrency level, and the exact command line.
2. Execute 1 warm-up run followed by 5 measured runs per configuration.
3. Record wall-clock execution time (ms), throughput (ops/sec, queries/sec, or tx/sec), mean, standard deviation, median, and p95 latency across the 5 measured runs.
4. Record correctness assertions (`CorrectnessCheck`) alongside every timing result.
5. Save raw JSON outputs under `benchmarks/results/` and plot comparisons in `notebooks/` without embedding benchmark loops inside notebooks.
6. Separate optional embedding generation time from vector retrieval time in M5 and M7 benchmarks.

## Benchmark suites by milestone

- M1 storage (`benchmarks/m1_storage_bench.py`, `notebooks/02_m1_storage_benchmarks.py`, completed): `LRUPolicy` vs `FIFOPolicy` buffer replacement policies and `RowLayout` vs `ColumnLayout` lookup and projected scan timing across `3,000` EVA tickets (`18` scenarios).
- M2 indexing (`benchmarks/m2_indexing_bench.py`, `notebooks/03_m2_indexing_benchmarks.py`, completed): `BPlusTreeIndex` vs `LSMTreeIndex` build cost and disk size, indexed lookup vs full scan, read-heavy vs write-heavy mixed workloads, and `ObjectStore` plus `EncryptionHook` overhead (`20` scenarios).
- M3 query processing (`benchmarks/m3_query_bench.py`, `notebooks/04_m3_query_benchmarks.py`, planned in `#28`): vectorized vs row-at-a-time filtering, Nested Loop vs Hash vs Sort-Merge joins, estimated vs measured optimizer costs, and declared TPC-H SF=0.01 queries (Q1, Q3, Q6).
- M4 transactions (`benchmarks/m4_tx_bench.py`, `notebooks/05_m4_tx_benchmarks.py`, planned in `#32`): concurrent EVA transaction throughput (`1, 2, 4, 8` threads), isolation/deadlock contention behavior, and ARIES crash recovery duration vs WAL log size.
- M5 distributed and vector (`benchmarks/m5_distributed_bench.py`, `notebooks/06_m5_distributed_benchmarks.py`, scaling and consensus suites completed, vector suite planned in `#37` after `#36`): shard scaling (`1, 3, 5` nodes), Raft quorum commit and leader failover time, 2PC cross-shard overhead, and exact top-k vector latency vs count and dimension.
- M6 system synthesis (`benchmarks/m6_e2e_bench.py`, `notebooks/07_m6_system_synthesis.py`, planned in `#39`): end-to-end HMAS-MoE triage throughput, repeatability, scalability curves, and cross-milestone synthesis.
- M7 optional bonus (`benchmarks/m7_vector_ann_bench.py`, `notebooks/08_m7_vector_ann_benchmarks.py`, planned in `#43`): ANN vs exact top-k Recall@k, query latency, build time, disk/memory size, and hybrid filter selectivity.
