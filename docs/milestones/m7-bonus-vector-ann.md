# Bonus Milestone 7: advanced vector search and ANN (optional)

Status: Optional bonus (planned only after mandatory M5 exact top-k baseline is complete).

Rubric weight: up to 2 optional bonus course marks (after the 100-to-15 conversion). This work never replaces any mandatory M1 through M6 requirement and integrates directly into `dbcore` storage, query, and recovery rather than using an external vector DBMS.

## Requirements from the course brief

- Disclosed embedding pipeline generating vectors from text records while recording model name, dimension, and source record IDs, and isolating embedding inference time from search time.
- Custom persistent approximate nearest-neighbor (ANN) index (IVF-Flat or HNSW) stored inside `dbcore`, supporting inserts, updates, deletes, and crash-recovery rebuilds.
- Hybrid search combining structured SQL-like filters with semantic similarity ranking through `dbcore.query`.
- Comparative evaluation reporting Recall@k, query latency, throughput, index build time, index size, memory usage, and filter selectivity against the mandatory M5 exact top-k baseline.

## Checklist

- [ ] (#42, `@DEVOLOPER-1`, `@HadySaeedcs`) Implement disclosed embedding pipeline (`src/ticketdesk/knowledge/embeddings.py`) and custom persistent IVF/HNSW ANN index (`src/dbcore/vector/ann.py`) with update/delete/recovery tests (+1 bonus mark).
- [ ] (#43, `@Mohamed0-0Mourad`, `@mosherby10`) Implement `HybridSearchExecutor` (`src/dbcore/query/hybrid.py`), integration test (`tests/integration/test_m7_hybrid_search.py`), 5-run `benchmarks/m7_vector_ann_bench.py`, and Recall@k vs latency Marimo notebook (`notebooks/08_m7_vector_ann_benchmarks.py`) (+1 bonus mark).

## Required evidence

- Automated tests verifying ANN Recall@k vs exact top-k, update/delete maintenance, restart durability, and hybrid SQL+vector filter accuracy.
- 5-run benchmark tables and Marimo plots isolating embedding generation time from search time and comparing ANN vs exact top-k across vector counts, dimensions, `k` values, and filter selectivities.
