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

- [x] (#33, `@mosherby10`) Implement `ClusterNode`, fault-injectable `InProcessNetwork` (`src/dbcore/distributed/node.py`), and `HashShardRouter` / `KeyShardRouter` / `ReplicatedShardGroup` (`src/dbcore/distributed/sharding.py`) (4 marks).
- [ ] (#34, `@HadySaeedcs`) Implement `RaftNode` and `RaftCluster` in `src/dbcore/distributed/raft.py` with leader election, log replication, quorum commits, and partition safety (4 marks).
- [ ] (#35, `@DEVOLOPER-1`) Implement durable `TwoPhaseCoordinator` and `TwoPCParticipant` in `src/dbcore/distributed/twopc.py` with crash recovery (4 marks).
- [ ] (#36, `@Mohamed0-0Mourad`) Implement persistent `VectorStore` (`src/dbcore/vector/store.py`) and `ExactVectorIndex` (`src/dbcore/vector/exact.py`) for exact cosine and Euclidean top-k search (4 marks).
- [ ] (#37, `@Mohamed0-0Mourad`, `@mosherby10`) Add end-to-end cluster + vector test (`tests/integration/test_m5_distributed_and_vector.py`), run 5-run `benchmarks/m5_distributed_bench.py`, and plot results in `notebooks/06_m5_distributed_benchmarks.py` (4 marks).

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
