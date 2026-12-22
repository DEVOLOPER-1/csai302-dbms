# Bonus Milestone 7: advanced vector search and ANN (optional)

Status: Completed (optional bonus, built on the M5 exact top-k baseline).

Rubric weight: up to 2 optional bonus course marks (after the 100-to-15 conversion). This work never replaces any mandatory M1 through M6 requirement and integrates directly into `dbcore` storage, query, and recovery rather than using an external vector DBMS.

## Requirements from the course brief

- Disclosed embedding pipeline generating vectors from text records while recording model name, dimension, and source record IDs, and isolating embedding inference time from search time.
- Custom persistent approximate nearest-neighbor (ANN) index (IVF-Flat or HNSW) stored inside `dbcore`, supporting inserts, updates, deletes, and crash-recovery rebuilds.
- Hybrid search combining structured SQL-like filters with semantic similarity ranking through `dbcore.query`.
- Comparative evaluation reporting Recall@k, query latency, throughput, index build time, index size, memory usage, and filter selectivity against the mandatory M5 exact top-k baseline.

## Checklist

- [x] (#42, `@DEVOLOPER-1`, `@HadySaeedcs`) Implement disclosed embedding pipeline (`src/ticketdesk/knowledge/embeddings.py`) and custom persistent IVF/HNSW ANN index (`src/dbcore/vector/ann.py`) with update/delete/recovery tests (+1 bonus mark).
- [x] (#43, `@Mohamed0-0Mourad`, `@mosherby10`) Implement `HybridSearchExecutor` (`src/dbcore/query/hybrid.py`), integration test (`tests/integration/test_m7_hybrid_search.py`), 5-run `benchmarks/m7_vector_ann_bench.py`, and Recall@k vs latency Marimo notebook (`notebooks/08_m7_vector_ann_benchmarks.py`) (+1 bonus mark).

## Required evidence

- Automated tests verifying ANN Recall@k vs exact top-k, update/delete maintenance, restart durability, and hybrid SQL+vector filter accuracy.
- 5-run benchmark tables and Marimo plots isolating embedding generation time from search time and comparing ANN vs exact top-k across vector counts, dimensions, `k` values, and filter selectivities.

## Hybrid search design (#43)

`HybridSearchExecutor` takes a SQL statement, a query vector, and `k`. The SQL decides which rows are allowed and the vector decides their order. A row and its vector are linked by the table's TEXT primary key.

```python
hybrid.search(
    "SELECT subject FROM tickets JOIN ticket_labels "
    "ON tickets.ticket_id = ticket_labels.ticket_id "
    "WHERE category = 'billing' AND priority = 'high'",
    query_vector,
    k=5,
    index_mode="exact",
    strategy="pre",
)
```

- SQL: conditions with `AND`, `OR`, ranges, and `!=`, and inner joins on primary keys. One condition per table runs through `QueryExecutor`, which uses an index when there is one. The engine's vectorized filter checks all conditions.
- Pre-filtering runs the SQL first. Exact mode then scores only the matching vectors.
- Post-filtering ranks vectors first and looks up each row by primary key until `k` rows pass. It needs an index on the primary key to be fast.
- ANN mode reads `nprobe` clusters and doubles that number until `k` rows pass or every cluster is read, so it returns `k` rows whenever `k` rows match.

## Benchmark results (#43)

- Command: `uv run python benchmarks/m7_vector_ann_bench.py --seed 302` (1 warm-up and 5 measured runs on an 8-CPU arm64 Mac). The dimension results were run separately with `--suite dimension`.
- Raw outputs: [benchmarks/results](../../benchmarks/results/) (`m7_*.json`, 82 files, all correctness checks passed)
- Notebook: [08_m7_vector_ann_benchmarks.py](../../notebooks/08_m7_vector_ann_benchmarks.py)
- Setup: 64 dimensions and 16 clusters unless stated. Latency uses 6 queries and recall uses 30. Embedding time is never part of a search time.

Median milliseconds per top-10 query, with Recall@10:

| Search | 160 articles | 1,000 tickets | 3,000 tickets |
| --- | --- | --- | --- |
| Exact | 11.4 (1.00) | 73.6 (1.00) | 232.3 (1.00) |
| ANN, 1 cluster | 1.1 (0.36) | 4.6 (0.71) | 18.9 (0.83) |
| ANN, 2 clusters | 2.0 (0.64) | 9.8 (0.86) | 35.0 (0.90) |
| ANN, 4 clusters | 3.6 (0.86) | 17.3 (0.97) | 62.5 (0.97) |
| ANN, 8 clusters | 6.4 (0.97) | 38.0 (1.00) | 125.9 (1.00) |
| ANN, 16 clusters | 11.6 (1.00) | 70.4 (1.00) | 232.0 (1.00) |

- On 3,000 tickets, reading 4 clusters is about 3.7 times faster than exact search and finds 97% of the true top 10.
- Reading all clusters gives the exact answer and saves no time. Results for `k` of 5 and 20 are in the notebook.

Median milliseconds per hybrid top-10 query on 3,000 tickets, with Recall@10. ANN starts at 4 clusters:

| Matching tickets | Exact, SQL first | Exact, SQL last | ANN, SQL first | ANN, SQL last |
| --- | --- | --- | --- | --- |
| 3,000 (100%) | 255 (1.00) | 243 (1.00) | 85 (0.97) | 66 (0.97) |
| 988 (32.9%) | 95 (1.00) | 250 (1.00) | 86 (0.94) | 72 (0.94) |
| 258 (8.6%) | 42 (1.00) | 283 (1.00) | 86 (0.94) | 106 (0.94) |
| 44 (1.5%) | 26 (1.00) | 471 (1.00) | 102 (0.86) | 269 (0.86) |

- When few rows match, exact search with SQL first is both the fastest and exact.
- When most rows match, ANN with SQL last is the fastest.

Cost of preparing the data:

| Vectors | Embedding ms | Storing vectors ms | ANN build ms | Vectors KiB | ANN extra KiB | ANN build peak KiB | Exact search peak KiB | ANN search peak KiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 160 | 14 | 114 | 126 | 85 | 6 | 543 | 174 | 143 |
| 1,000 | 52 | 977 | 858 | 530 | 14 | 2,457 | 355 | 191 |
| 3,000 | 162 | 5,625 | 2,441 | 1,591 | 34 | 7,042 | 821 | 286 |

Storing vectors was timed once. Memory is the Python peak reported by `tracemalloc`.

Median milliseconds per top-10 query on 1,000 tickets by dimension:

| Dimensions | Exact | ANN, 4 clusters | ANN Recall@10 |
| --- | --- | --- | --- |
| 32 | 69.6 | 16.0 | 0.95 |
| 64 | 76.3 | 18.0 | 0.97 |
| 128 | 91.7 | 27.3 | 0.98 |

## Known limitations

- Many sample tickets share the same text, so their vectors form tight groups. This favors a clustered index, and recall on more varied text can be lower.
- The embeddings are hashed word features, not a trained language model. The results measure speed and agreement with exact search, not how relevant the answers are to a person.
- Each vector is its own file, so reading vectors takes much of the search time.
- ANN results can miss nearer rows in clusters that were not read. The index must be updated together with the vectors.
- Hybrid search does not support `LIMIT` (use `k`), `ORDER BY`, aggregates, outer joins, or joins on other columns. The caller chooses the strategy; the optimizer does not.
