# Project idea and workload specification

This project implements a custom database management system (`dbcore`) in Python 3.14 across six milestones: storage, indexing, query processing, transactions and recovery, a distributed layer, and system integration. The `ticketdesk` package sits on top of `dbcore` as a concrete customer-support workload and never replaces any engine requirement.

## Engine and application split

The repository separates the engine from its client workload at the package level:

- `src/dbcore/` contains storage pages, buffer pool management, record layouts, object storage, indexes, encryption hooks, and query execution. `dbcore` never imports `ticketdesk`, `sqlite3`, `duckdb`, or any other database engine. `tests/unit/test_import_boundary.py` enforces this rule using AST inspection.
- `src/ticketdesk/` defines the customer-support schemas, knowledge-base document loaders, SQLAlchemy ORM models, the offline simulated `TriagePipeline`, and the optional live Dual-UI web app (`ticketdesk.web`) with OpenRouter free-model routing. `ticketdesk` accesses `dbcore` strictly as a client.

## Domain dataset

We adopted the EVA bilingual customer-support dataset stored under `data/samples/`:

- `data/samples/tickets.csv`: 3,000 tickets across 1,099 distinct `customer_id` values, four channels (`email`, `webform`, `call_center`, `whatsapp`), two languages (`ar`, `en`), six retail products (`foundation`, `gift_box`, `lipstick`, `perfume`, `serum`, `shampoo`), and three priorities (`low`, `normal`, `high`).
- `data/samples/tickets_labeled.csv`: 900 labeled ground-truth rows (`intent`, `sentiment`, `category`, `resolution_time_hours`, `is_escalated`) across five categories (`account`, `billing`, `logistics`, `marketing`, `product`) matching a subset of `ticket_id` values in `tickets.csv`.
- `data/samples/kb_articles.jsonl`: 160 knowledge-base articles (`article_id`, `title`, `content`, `tags`) paired with four markdown articles in `data/knowledge_base/`.

Domain vocabulary lives in `EVA_PROFILE` and `GENERIC_PROFILE` inside `src/ticketdesk/schema.py` so switching domain categories or products later stays isolated from `dbcore`.

## HMAS-MoE ticket triage loop on top of dbcore

Our application layer adapts the **HMAS-MoE** (Hierarchical Multi-Agent Mixture-of-Experts) triage pipeline from our earlier prototype, replacing flat CSV files and standalone FAISS index files with `dbcore`:

1. Input validation and language check: read an incoming ticket from `tickets`, validate non-empty `subject` and `message`, and inspect `language` (`ar` or `en`).
2. Supervisor routing: assign or look up the target `category` (`account`, `billing`, `logistics`, `marketing`, `product`).
3. Detective checks: mask sensitive tokens before logging and run exact top-k vector similarity search over `tickets` to flag semantic duplicates within a time window.
4. Scholar retrieval and response logging: retrieve matching articles from `kb_documents` scoped by category tags using the M5 vector baseline, decide an action (`reply`, `escalate`, `duplicate_skip`, or `terminate`), and persist the decision to `agent_actions` and `ticket_events` in one transaction.

Actions are simulated and logged inside `dbcore`. No external email, webhook, or live LLM network calls run during engine execution.

Example walkthrough with records from `data/samples/`:

1. The agent reads ticket `T002701` (`channel`, `customer_id`, `language`, `subject`, `message`, `product`, `priority`) from `tickets` and inspects or predicts its label row (`intent="complaint_quality"`, `sentiment="neutral"`, `category="billing"`, `resolution_time_hours=17.59`, `is_escalated=1`).
2. Detective checks recent tickets from the same customer via vector similarity search to confirm `T002701` is not a duplicate.
3. Scholar retrieves matching `billing`-tagged knowledge-base entries such as `A0016` (`title="Refund policy"`, `tags=["usage", "complaint", "refund"]`) from `kb_documents` and `ObjectStore`.
4. The agent logs `action_type="escalate"` with `cited_article_id="A0016"` into `agent_actions`, appends pipeline trace events into `ticket_events`, and commits both writes atomically.

## Core tables

All six tables are defined as `TableSchema` instances in `src/ticketdesk/schema.py`:

| Table | Primary key | Main columns |
| --- | --- | --- |
| `customers` | `customer_id` | `primary_channel`, `primary_language`, `first_seen_at` |
| `tickets` | `ticket_id` | `created_at`, `channel`, `customer_id`, `language`, `subject`, `message`, `product`, `priority` |
| `ticket_labels` | `ticket_id` | `intent`, `sentiment`, `category`, `resolution_time_hours`, `is_escalated` |
| `ticket_events` | `event_id` | `ticket_id`, `stage`, `actor`, `payload_summary`, `created_at` |
| `kb_documents` | `article_id` | `title`, `tags`, `body_object_id` |
| `agent_actions` | `action_id` | `ticket_id`, `action_type`, `category`, `cited_article_id`, `confidence`, `needs_human_review`, `rationale`, `created_at` |

## Mapping to the course domain demonstration rule

The course brief requires every domain proposal to identify three queries, one multi-record transaction, a sharding scheme, an object-storage case, and vector-search sample records, while keeping TPC-H benchmark evaluation as a separate M3 requirement:

- Point lookup query: fetch a single ticket from `tickets` by `ticket_id`, such as `T000004` (M2).
- Filtered range query: list `tickets` where `priority = 'high'` and `created_at` falls between `2025-11-01T00:00:00` and `2025-12-01T00:00:00` (M2 and M3).
- Join aggregation query: join the 3,000 `tickets` rows with the 900 `ticket_labels` rows on `ticket_id` and compute ticket count and mean `resolution_time_hours` grouped by `category` and `priority` (M3).
- Multi-record transaction: classify or escalate a ticket by updating `ticket_labels.is_escalated`, inserting an `agent_actions` decision row, and inserting pipeline stage rows into `ticket_events` atomically, verified under an injected crash before commit (M4).
- Sharding example: partition `tickets` by `channel` (`email`, `webform`, `call_center`, `whatsapp`) or `language` (`ar`, `en`), or hash `ticket_id` across nodes with Raft consensus managing replica commits (M5).
- Object storage and security hook: store article bodies from `data/samples/kb_articles.jsonl` and raw unredacted message payloads in `dbcore.storage.objects.ObjectStore`, referencing only `ObjectId` inside `kb_documents.body_object_id`, while routing disk pages through `EncryptionHook` for PII protection (M2).
- Vector search sample records: fixed-dimension vectors for the 160 articles in `kb_articles.jsonl` (Scholar RAG retrieval) and the 3,000 `tickets` rows (Detective semantic deduplication), verified with exact top-k cosine similarity against a full scan baseline (M5).

## Hypothesis for the M2 workload-based index rule

In M2, `dbcore.indexing.selector.IndexSelector` selects between a B+ Tree and an LSM Tree based on workload characteristics. Our hypothesis is that primary-key point lookups and `created_at` range scans on `tickets` and `ticket_labels` execute with lower latency under `BPlusTreeIndex` because leaf sibling links avoid multi-SSTable merges, whereas append-only audit logs (`ticket_events`, `agent_actions`) sustain higher insert throughput under `LSMTreeIndex` because writes append sequentially in the memtable before compaction. M2 benchmarks will measure insert latency, lookup latency, index size, and mixed read/write throughput to test this hypothesis.

## Out of scope

- Live email, WhatsApp, or external webhook integrations.
- Live LLM API calls inside `src/dbcore/` execution or inside the reproducible M1 through M7 offline benchmark suites (the optional interactive Dual-UI demo in `src/ticketdesk/web/` calls OpenRouter outside `dbcore` using `openrouterKey` from `.env`, with automatic local fallback).
