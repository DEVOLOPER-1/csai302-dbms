# Milestone 6: full system integration and final report

Status: Completed.

Internal deadline: end of Week 14 (final discussion in Week 15). Rubric weight: 10 marks out of 100.

## Requirements from the course brief

- Demonstrate all system components (M1 through M5) working together in one end-to-end system.
- Present cross-milestone performance analysis, scalability, repeatability, and live failure handling.
- Ensure repository reproducibility (`README.md`, automated tests, benchmark scripts, and final tagged submission `m6-final`).
- Submit a formal technical project report covering all 8 required sections (design rationale, architecture, implementation narrative, experimental method, results, discussion, limitations/contributions, and reproducibility appendix).
- Complete Week 15 final live demonstration and peer/instructor evaluation.

## Checklist

- [x] (#38, `@HadySaeedcs`) Implement simulated 4-stage HMAS-MoE `TriagePipeline` (`src/ticketdesk/agent/triage.py`), EVA KB loader (`src/ticketdesk/knowledge/__init__.py`), and `dbcore` CLI subcommands (`src/dbcore/cli.py`) (3 marks).
- [x] (#39, `@mosherby10`, `@Mohamed0-0Mourad`) Build full-stack integration test (`tests/integration/test_m6_end_to_end.py`), 5-run `benchmarks/m6_e2e_bench.py`, Marimo synthesis notebook (`notebooks/07_m6_system_synthesis.py`), and finalize `README.md` (2 marks).
- [x] (#40, `@DEVOLOPER-1`) Author the formal technical project report (`docs/report/final-technical-report.md`, `docs/report/final-technical-report.tex`, and `docs/report/final-technical-report.pdf`) with all 8 required sections and reproducibility appendix (3 marks).
- [x] (#41, `@Mohamed0-0Mourad`, `@DEVOLOPER-1`, `@HadySaeedcs`, `@mosherby10`) Prepare the Week 15 live demonstration runbook (`docs/demo-runbook.md`), editable PowerPoint and HTML slide decks (`docs/presentations/README.md`), Q&A prep, and verified individual contribution matrix (2 marks).

## Required evidence

- Passing end-to-end test suite exercising storage, indexing, SQL/ORM/optimizer, ACID crash recovery, Raft failover, exact vector search, and TicketDesk triage together.
- Complete formal technical report ([final-technical-report.md](../report/final-technical-report.md), [final-technical-report.tex](../report/final-technical-report.tex), [final-technical-report.pdf](../report/final-technical-report.pdf)), live demo runbook ([demo-runbook.md](../demo-runbook.md)), presentation decks ([presentations/README.md](../presentations/README.md)), cross-milestone synthesis notebook ([07_m6_system_synthesis.py](../../notebooks/07_m6_system_synthesis.py)), raw M6 benchmark outputs (`benchmarks/results/m6_*.json`), and final release tag `m6-final`.
