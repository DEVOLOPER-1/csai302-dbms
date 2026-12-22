# Milestone 4: transaction and recovery system

Status: Completed.

Internal deadline: end of Week 12. Rubric weight: 20 marks out of 100.

## Requirements from the course brief

- Implement MVCC with configurable isolation levels (`READ_COMMITTED`, `REPEATABLE_READ`, and `SERIALIZABLE`).
- Add Write-Ahead Logging (WAL) and ARIES-based 3-phase crash recovery (Analysis, Redo, Undo with CLRs).
- Create a thread-safe Strict 2PL lock manager (`S` and `X` locks) with wait-for graph deadlock detection and victim abort.
- Deliver ACID concurrency tests, documented isolation behavior, and demonstrated crash recovery.

## Checklist

- [x] (#29, `@HadySaeedcs`) Define M4 transaction protocols in `src/dbcore/tx/__init__.py` and implement `TransactionManager` + `MVCCStore` in `src/dbcore/tx/mvcc.py` covering `READ_COMMITTED`, `REPEATABLE_READ`, and `SERIALIZABLE` (7 marks).
- [x] (#30, `@mosherby10`) Implement CRC32-framed `WALManager` (`src/dbcore/tx/wal.py`) and `ARIESRecoveryManager` (`src/dbcore/tx/recovery.py`) with Analysis, Redo, Undo, CLRs, and checkpoints (5 marks).
- [x] (#31, `@DEVOLOPER-1`) Implement thread-safe `LockManager` and wait-for graph deadlock detector in `src/dbcore/tx/locks.py` with `S -> X` upgrades and deterministic victim abort (4 marks).
- [x] (#32, `@Mohamed0-0Mourad`) Add EVA 3-table escalation ACID integration test (`tests/integration/test_m4_acid_eva.py`), run 5-run `benchmarks/m4_tx_bench.py`, and plot results in `notebooks/05_m4_tx_benchmarks.py` (4 marks).

## Required evidence

- Automated tests demonstrating dirty-read prevention, non-repeatable read differences between `READ_COMMITTED` and `REPEATABLE_READ`, write-skew abort under `SERIALIZABLE`, deadlock detection, and ARIES recovery across crashes before commit, after commit, and mid-recovery.
- 5-run benchmark tables and Marimo charts reporting concurrent transaction throughput (`tx/sec`), deadlock/abort rates under contention, and ARIES recovery duration vs WAL log size.

## Benchmark evidence

- Concurrent throughput: `benchmarks/results/m4_concurrency_*.json`
- Contention and isolation: `benchmarks/results/m4_contention_*.json`
- ARIES recovery: `benchmarks/results/m4_recovery_*.json`
- Analysis notebook: `notebooks/05_m4_tx_benchmarks.py`

## Write-ahead log and recovery design (#30)

Open the log and tables, recover, and only then create the transaction manager, which copies table contents when it registers them:

```python
wal = WALManager(data_dir / "wal.log")
disk = WALDiskManager(data_dir / "pages.db", wal)
# Build the TableStore objects on a BufferPool over this disk.
report = ARIESRecoveryManager(wal, tables).recover()
manager = TransactionManager(tables, wal=wal)
```

- Log format: one line per record, `<crc32> <json>`, with full before and after images keyed by primary key. `append` buffers and `flush_to` writes and fsyncs.
- Write-ahead rule: `commit()` syncs the `COMMIT` record before any page is published, and `WALDiskManager` syncs the log before every page write.
- Rollback: aborting logs one CLR per change before the `ABORT` record, so recovery cannot undo an aborted change over a later commit to the same row.
- Analysis: starts at the last checkpoint and finds unfinished transactions and tables with changes that can be missing on disk.
- Redo: repeats every logged change in order, including CLRs. Setting or removing whole rows by key is repeatable, so page LSNs are not needed.
- Undo: reverses unfinished transactions from the newest record backwards and logs a CLR for each change. A repeated recovery continues from `undo_next_lsn`.
- Publication: recovered tables go to new pages and one atomic catalog replacement makes them current. Recovery then writes a checkpoint.
- Damage: an incomplete tail is discarded. Damage to a record that a later record proves was synced raises `WALError`.
- Log size: `truncate_safe()` drops records older than the last checkpoint needs. It is not called automatically.
