# Final presentation

Presentation deliverables for point 2 of issue #41.

- [PowerPoint presentation](DBCore_TicketDesk_Presentation.pptx)
- [Offline HTML presentation](DBCore_TicketDesk_Presentation.html)

Open the HTML file locally in a browser. The PowerPoint remains editable.

## Slide outline

1. dbcore & TicketDesk: Course, university and four team members.
2. Why build a database? Persistence, visible execution, algorithm comparisons and application integration.
3. System architecture: Application, query, storage, transactions, distribution and vector retrieval layers.
4. Workload and method: EVA tickets and labels, knowledge articles, deterministic workloads and repeated measurements.
5. M1. Persistent storage: Pages, buffer replacement and row/column layout trade-offs.
6. M2. Indexes and objects: B+ Tree, LSM, ObjectStore and workload-sensitive index selection.
7. M3. Query processing: Joins, aggregation, cost-based planning, EXPLAIN and SQLAlchemy access.
8. M4. Transactions and recovery: MVCC isolation, locking, deadlock detection, WAL and ARIES.
9. M5. Distribution and search: Sharding, Raft, durable 2PC, exact search and optional IVF-Flat.
10. M6. TicketDesk triage: Offline pipeline, atomic decisions and the live Dual-UI.
11. Measured results: Selected report benchmarks with their workload and measurement context.
12. Team and engineering lessons: Contribution summary, trade-offs, limitations and reproducibility.

## Scope and coordination

This contribution supplies the presentation files and slide outline only.
The shared live-demo runbook, detailed contribution/Q&A preparation and
four-person dry-run sign-off remain separate work under issue #41.
The runbook owner can link to this outline from docs/demo-runbook.md.

The offline triage transaction and distributed demonstrations are distinct.
UI/model-routing changes target faster replies; no measured model-response
speedup is claimed. Database benchmark results do not measure model latency.

## Template credit

PowerPoint template: Aliena by SlidesCarnival.
