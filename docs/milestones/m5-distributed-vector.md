# Milestone 5: distributed layer and exact vector baseline

Status: Completed.

Internal deadline: end of Week 13. Rubric weight: 20 marks out of 100.

## Requirements from the course brief

- Sharding (`HashShardRouter` on `ticket_id` and `KeyShardRouter` on `channel`/`language`) and primary-backup replication across cluster nodes.
- Raft consensus integration (`RequestVote`, `AppendEntries`, majority quorum commit, persistent log/term/vote, leader failover, and partition safety).
- Two-Phase Commit (2PC) coordinator and participant protocol for atomic cross-shard updates.
- Mandatory exact top-k vector search baseline: persist fixed-dimensional float32 vectors in `dbcore` storage and implement exact cosine similarity and Euclidean distance search verified against a full scan.
- Failure and performance tests measuring node/shard scaling, failover, replication, and exact vector search timing.

## Checklist

- [x] (#33, `@mosherby10`) Implement `ClusterNode`, fault-injectable `InProcessNetwork` (`src/dbcore/distributed/node.py`), and `HashShardRouter` / `KeyShardRouter` / `ReplicatedShardGroup` (`src/dbcore/distributed/sharding.py`) (4 marks).
- [x] (#34, `@HadySaeedcs`) Implement `RaftNode` and `RaftCluster` in `src/dbcore/distributed/raft.py` with leader election, log replication, quorum commits, and partition safety (4 marks).
- [x] (#35, `@DEVOLOPER-1`) Implement durable `TwoPhaseCoordinator` and `TwoPCParticipant` in `src/dbcore/distributed/twopc.py` with crash recovery (4 marks).
- [x] (#36, `@Mohamed0-0Mourad`) Implement persistent `VectorStore` (`src/dbcore/vector/store.py`) and `ExactVectorIndex` (`src/dbcore/vector/exact.py`) for exact cosine and Euclidean top-k search (4 marks).
- [x] (#37, `@Mohamed0-0Mourad`, `@mosherby10`) Add end-to-end cluster + vector test (`tests/integration/test_m5_distributed_and_vector.py`), run 5-run `benchmarks/m5_distributed_bench.py`, and plot results in `notebooks/06_m5_distributed_benchmarks.py` (4 marks).

## Required evidence

- Automated tests verifying balanced shard placement, primary crash replica promotion, Raft leader failover without split-brain, 2PC cross-shard atomicity, and 100% exact top-k vector parity over EVA tickets and KB articles.
- 5-run benchmark tables and Marimo charts reporting throughput and latency across 1, 3, and 5 shards/nodes, Raft vs 2PC commit overhead, leader failover time, and exact vector search latency across counts and dimensions.

## Sharding and replication design (#33)

`PartitionedCluster.open(data_dir, router, shard_key)` creates or reopens `node_0` to `node_N`, each with its own page file, catalog, and shard logs.

- Placement: `HashShardRouter` uses SHA-256 modulo the shard count and `KeyShardRouter` uses an explicit key map. Shard `s` starts with its primary on node `s % num_nodes` and replicas on the following nodes. `cluster.json` records the layout, and reopening with a different one is refused.
- Writes: the primary syncs a batch to its log, sends it to the replicas, and commits after a quorum (a majority by default) has synced it. Rows are readable only after commit. A write that raises `QuorumError` has an unknown outcome: a later write or promotion can still commit it.
- Reads: the primary by default, or with `read_from_replica=True` any replica that holds everything committed. `scan` gathers rows from all shards.
- Failover: the next operation replaces a crashed primary. A candidate needs the most recent log among a majority and claims a new epoch from that majority, so committed rows survive and an old primary cannot commit. A primary that is running but partitioned needs an explicit `failover()`.
- Rejoin: a restarted node drops unconfirmed log entries that conflict with the primary and copies what it missed.
- Limits: promotion is decided by one in-process controller (Raft in #34 is the distributed election), batches are atomic per shard only (#35 covers cross-shard commits), primary keys are unique per shard, and logs are not compacted.

## Cluster test and benchmark results (#37)

`tests/integration/test_m5_distributed_and_vector.py` runs three nodes that each hold a Raft replica of three shards of EVA tickets. Raft commands drive the two-phase commit participants, so one escalation updates a ticket on one shard and inserts its action and event on the other two. The tests cover a leader crash and rejoin, a rejected transaction, a coordinator crash after the decision, a shard without a majority, and an escalation that cites the article found by exact vector search on every live node.

- Command: `uv run python benchmarks/m5_distributed_bench.py --seed 302` (1 warm-up and 5 measured runs on an 8-CPU arm64 Mac)
- Raw outputs: [benchmarks/results](../../benchmarks/results/) (`m5_*.json`, 63 files, all correctness checks passed)
- Notebook: [06_m5_distributed_benchmarks.py](../../notebooks/06_m5_distributed_benchmarks.py)

All nodes run in one process and are visited in turn, without network delay. The results show protocol and disk cost, not parallel speed-up.

Median milliseconds per row:

| Layout | Batch write | Single write | Point read | Full scan |
| --- | --- | --- | --- | --- |
| 1 shard, 1 copy | 0.069 | 0.093 | 0.192 | 0.007 |
| 3 shards, 1 copy | 0.069 | 0.088 | 0.192 | 0.007 |
| 5 shards, 1 copy | 0.068 | 0.086 | 0.191 | 0.007 |
| 3 shards, 3 copies | 0.198 | 0.332 | 0.205 | 0.008 |
| 5 shards, 3 copies | 0.196 | 0.321 | 0.204 | 0.008 |

Milliseconds per three-row transaction:

| Protocol | Median | Mean | Standard deviation | Transactions per second |
| --- | --- | --- | --- | --- |
| One node | 1.795 | 1.817 | 0.061 | 550 |
| Two-phase commit, 3 shards | 1.984 | 1.981 | 0.023 | 505 |
| Raft, 1 node | 3.659 | 3.769 | 0.246 | 265 |
| Raft, 3 nodes | 10.991 | 11.026 | 0.056 | 91 |
| Raft, 3 nodes, 500-entry log | 96.481 | 96.789 | 1.754 | 10 |

- Adding shards changes little, because this setup cannot use them in parallel.
- Three copies make single writes about 3.8 times slower on 3 shards. Point reads change by less than 10%, because they use only the primary.
- Two-phase commit costs about 11% more than one node. The work is not identical: two-phase commit writes extra log records, but each shard saves a smaller catalog.
- Raft slows down as its log grows, because each save rewrites the whole log.
- After a leader crash, electing a new leader and committing through it takes 37 ms of compute plus 10 to 12 logical clock ticks. The crashed node catches up in 17 ms. Ticks do not wait in real time, so a deployment adds the tick count times its tick length.

Median milliseconds per exact top-k query:

| Vectors | Dimensions | Cosine, top 5 | Cosine, top 10 | Euclidean, top 5 | Euclidean, top 10 |
| --- | --- | --- | --- | --- | --- |
| 160 articles | 32 | 9.6 | 9.7 | 9.4 | 9.3 |
| 160 articles | 64 | 10.8 | 10.8 | 10.4 | 10.5 |
| 160 articles | 128 | 13.0 | 13.0 | 12.4 | 12.3 |
| 1,000 tickets | 32 | 61.7 | 69.6 | 60.7 | 60.3 |
| 1,000 tickets | 64 | 69.3 | 69.1 | 66.5 | 68.2 |
| 1,000 tickets | 128 | 83.0 | 82.6 | 78.7 | 78.9 |
| 3,000 tickets | 32 | 197.9 | 197.9 | 194.1 | 193.1 |
| 3,000 tickets | 64 | 219.2 | 228.7 | 210.8 | 212.7 |
| 3,000 tickets | 128 | 263.6 | 261.9 | 255.5 | 249.3 |

- Every search returned the same ids, order, and scores as a full sort of the source vectors.
- Search time grows with the number of vectors, because an exact search scores all of them. The metric and `k` change it little.
- Four times as many dimensions take about 1.3 times as long. Reading vectors took 88% of the time at 32 dimensions and 70% at 128 in a separate check with 1,000 vectors, because each vector is its own file.
- Creating vectors from text and storing them is excluded from these times and recorded in each result file. The vectors are hashed word counts, so they measure exactness and speed, not search relevance.
