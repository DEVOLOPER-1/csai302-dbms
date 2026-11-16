# Benchmarking protocol

All M1 through M6 benchmarks use `benchmarks/harness.py` to satisfy the mandatory evaluation rules in the course brief. Benchmark scripts for M1 and M2 are not built yet; only the shared measurement harness exists in this commit.

## Measurement rules

1. Declare machine specifications, operating system, dataset source and size, configuration, random seed, concurrency level, and the exact command line.
2. Execute 1 warm-up run followed by 5 measured runs per configuration.
3. Record wall-clock execution time (ms), throughput (ops/sec, queries/sec, or tx/sec), mean, standard deviation, median, and p95 latency across the 5 measured runs.
4. Record correctness assertions (`CorrectnessCheck`) alongside every timing result.
5. Save raw JSON outputs under `benchmarks/results/` and plot comparisons in `notebooks/` without embedding benchmark loops inside notebooks.

## Planned M1 and M2 suites (not built yet)

- M1 storage benchmarks: LRU vs FIFO buffer replacement policies (cache hit/miss ratio and disk page I/O counts) and row vs column layouts (point lookup vs projected scan timing).
- M2 indexing benchmarks: B+ Tree vs LSM Tree insert and lookup latency, index build time and byte size on disk, indexed lookup vs full page scan, and read-heavy vs write-heavy mixed workloads.
