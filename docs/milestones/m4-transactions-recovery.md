# Milestone 4: transaction and recovery system

Status: Planned.

Internal deadline: end of Week 12. Rubric weight: 20 marks out of 100.

## Requirements from the course brief

- Implement MVCC with configurable isolation levels (`READ_COMMITTED`, `REPEATABLE_READ`, and `SERIALIZABLE`).
- Add Write-Ahead Logging (WAL) and ARIES-based 3-phase crash recovery (Analysis, Redo, Undo with CLRs).
- Create a thread-safe Strict 2PL lock manager (`S` and `X` locks) with wait-for graph deadlock detection and victim abort.
- Deliver ACID concurrency tests, documented isolation behavior, and demonstrated crash recovery.

## Checklist

- [ ] (#29, `@HadySaeedcs`) Define M4 transaction protocols in `src/dbcore/tx/__init__.py` and implement `TransactionManager` + `MVCCStore` in `src/dbcore/tx/mvcc.py` covering `READ_COMMITTED`, `REPEATABLE_READ`, and `SERIALIZABLE` (7 marks).
- [ ] (#30, `@mosherby10`) Implement CRC32-framed `WALManager` (`src/dbcore/tx/wal.py`) and `ARIESRecoveryManager` (`src/dbcore/tx/recovery.py`) with Analysis, Redo, Undo, CLRs, and checkpoints (5 marks).
- [ ] (#31, `@DEVOLOPER-1`) Implement thread-safe `LockManager` and wait-for graph deadlock detector in `src/dbcore/tx/locks.py` with `S -> X` upgrades and deterministic victim abort (4 marks).
- [ ] (#32, `@Mohamed0-0Mourad`) Add EVA 3-table escalation ACID integration test (`tests/integration/test_m4_acid_eva.py`), run 5-run `benchmarks/m4_tx_bench.py`, and plot results in `notebooks/05_m4_tx_benchmarks.py` (4 marks).

## Required evidence

- Automated tests demonstrating dirty-read prevention, non-repeatable read differences between `READ_COMMITTED` and `REPEATABLE_READ`, write-skew abort under `SERIALIZABLE`, deadlock detection, and ARIES recovery across crashes before commit, after commit, and mid-recovery.
- 5-run benchmark tables and Marimo charts reporting concurrent transaction throughput (`tx/sec`), deadlock/abort rates under contention, and ARIES recovery duration vs WAL log size.
