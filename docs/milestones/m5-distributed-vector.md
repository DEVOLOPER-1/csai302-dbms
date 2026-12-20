# Milestone 5: distributed layer and exact vector baseline

Status: Planned.

Internal deadline: end of Week 13. Rubric weight: 20 marks out of 100.

## Requirements from the course brief

- Sharding (`HashShardRouter` on `ticket_id` and `KeyShardRouter` on `channel`/`language`) and primary-backup replication across cluster nodes.
- Raft consensus integration (`RequestVote`, `AppendEntries`, majority quorum commit, persistent log/term/vote, leader failover, and partition safety).
- Two-Phase Commit (2PC) coordinator and participant protocol for atomic cross-shard updates.
- Mandatory exact top-k vector search baseline: persist fixed-dimensional float32 vectors in `dbcore` storage and implement exact cosine similarity and Euclidean distance search verified against a full scan.
- Failure and performance tests measuring node/shard scaling, failover, replication, and exact vector search timing.

## Checklist

- [ ] (#33, `@mosherby10`) Implement `ClusterNode`, fault-injectable `InProcessNetwork` (`src/dbcore/distributed/node.py`), and `HashShardRouter` / `KeyShardRouter` / `ReplicatedShardGroup` (`src/dbcore/distributed/sharding.py`) (4 marks).
- [ ] (#34, `@HadySaeedcs`) Implement `RaftNode` and `RaftCluster` in `src/dbcore/distributed/raft.py` with leader election, log replication, quorum commits, and partition safety (4 marks).
- [ ] (#35, `@DEVOLOPER-1`) Implement durable `TwoPhaseCoordinator` and `TwoPCParticipant` in `src/dbcore/distributed/twopc.py` with crash recovery (4 marks).
- [ ] (#36, `@Mohamed0-0Mourad`) Implement persistent `VectorStore` (`src/dbcore/vector/store.py`) and `ExactVectorIndex` (`src/dbcore/vector/exact.py`) for exact cosine and Euclidean top-k search (4 marks).
- [ ] (#37, `@Mohamed0-0Mourad`, `@mosherby10`) Add end-to-end cluster + vector test (`tests/integration/test_m5_distributed_and_vector.py`), run 5-run `benchmarks/m5_distributed_bench.py`, and plot results in `notebooks/06_m5_distributed_benchmarks.py` (4 marks).

## Required evidence

- Automated tests verifying balanced shard placement, primary crash replica promotion, Raft leader failover without split-brain, 2PC cross-shard atomicity, and 100% exact top-k vector parity over EVA tickets and KB articles.
- 5-run benchmark tables and Marimo charts reporting throughput and latency across 1, 3, and 5 shards/nodes, Raft vs 2PC commit overhead, leader failover time, and exact vector search latency across counts and dimensions.
