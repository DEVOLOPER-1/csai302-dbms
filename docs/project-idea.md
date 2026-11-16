# Project idea and workload specification

This project implements a custom database management system (`dbcore`) in Python 3.14 across six milestones: storage, indexing, query processing, transactions and recovery, a distributed layer, and system integration. The `ticketdesk` package sits on top of `dbcore` as a demonstration workload and never replaces any engine requirement.

## Engine and application split

The repository separates the engine from its client workload at the package level:

- `src/dbcore/` contains storage pages, buffer pool management, record layouts, indexes, encryption hooks, and query execution. `dbcore` never imports `ticketdesk`, `sqlite3`, `duckdb`, or any other database package. `tests/unit/test_import_boundary.py` enforces this rule using AST inspection.
- `src/ticketdesk/` defines the support-ticket tables, seeded synthetic record generators, markdown knowledge-base loaders, and the simulated ticket-agent loop. `ticketdesk` calls `dbcore` as an external client.

## Unresolved domain choice

We have not chosen the final industry for `ticketdesk` among telecom support, medical intake, or a company IT help desk. Industry-specific categories, regions, customer tiers, and subject templates live in a `DomainProfile` dataclass in `src/ticketdesk/schema.py`. Only the `generic` profile ships right now. Switching profiles later updates vocabulary and knowledge-base markdown files in `data/knowledge_base/` without modifying `dbcore`. If medical is chosen later, all patient and clinical records will remain fully synthetic.

## Simulated ticket-agent loop

When the full stack is built in later milestones, a simulated **ticket agent** processes open tickets in four steps:

1. Read an open ticket record from `tickets` inside `dbcore`.
2. Retrieve matching knowledge-base articles from `kb_documents` using the M5 exact top-k vector-search baseline.
3. Choose one simulated action (`reply`, `escalate`, `reassign`, or `close`) from rule logic or offline metadata.
4. Persist the chosen action to `agent_actions` and append a state-change record to `ticket_events` in one transaction.

Actions are simulated. No real emails, webhooks, or external LLM requests are sent.

Example walkthrough with a synthetic ticket:

1. The agent reads ticket `T-00042` for customer `C-0019` (`category="outage"`, `priority="urgent"`, `status="open"`, `subject="API endpoint returning HTTP 503"`).
2. Vector search ranks `data/knowledge_base/kb_003_service_outage.md` as the top match.
3. The agent selects `escalate` because priority is `urgent` and the matched runbook directs regional incidents to the response queue.
4. The agent writes one row to `agent_actions` (`action_type="escalate"`, `kb_doc_id="kb_003_service_outage"`) and one row to `ticket_events` (`event_type="status_escalated"`), and updates `tickets.status` to `"escalated"`.

## Core tables

All six tables are defined as `TableSchema` instances in `src/ticketdesk/schema.py`:

| Table | Primary key | Main columns |
| --- | --- | --- |
| `customers` | `customer_id` | `full_name`, `region`, `tier`, `created_at` |
| `support_agents` | `agent_id` | `display_name`, `team`, `region` |
| `tickets` | `ticket_id` | `customer_id`, `assigned_agent_id`, `category`, `priority`, `status`, `subject`, `created_at`, `updated_at` |
| `ticket_events` | `event_id` | `ticket_id`, `event_type`, `actor_id`, `payload_summary`, `created_at` |
| `kb_documents` | `doc_id` | `title`, `category`, `body_object_id`, `updated_at` |
| `agent_actions` | `action_id` | `ticket_id`, `action_type`, `kb_doc_id`, `rationale`, `created_at` |

## Mapping to the course domain demonstration rule

The course brief requires every domain proposal to identify three queries, one multi-record transaction, a sharding scheme, an object-storage case, and vector-search sample records:

- Point lookup query: fetch a single row from `tickets` by `ticket_id` (M2).
- Filtered range query: list `tickets` where `status = 'open'` and `created_at` falls within a 24-hour window (M2 and M3).
- Join aggregation query: join `tickets` with `customers` on `customer_id` and count tickets grouped by `category` and `priority` (M3).
- Multi-record transaction: assign an open ticket to `agent_id`, update `tickets.status`, insert an `agent_actions` row, and insert a `ticket_events` row atomically, tested with an injected crash before commit (M4).
- Sharding example: partition `customers` and `tickets` by `customers.region` (`eu-west`, `us-east`, `mena`, `apac`) or hash `ticket_id` across nodes, with Raft consensus coordinating replica state (M5).
- Object storage use case: store raw markdown bodies from `data/knowledge_base/*.md` and future ticket attachment bytes inside `dbcore.storage.objects.ObjectStore`, storing only the returned `ObjectId` in `kb_documents.body_object_id` (M2).
- Vector search sample records: fixed-dimension vector representations derived from the markdown articles in `data/knowledge_base/`, tested with exact top-k cosine or Euclidean search against a full scan (M5).

## Hypothesis for the M2 workload-based index rule

In M2, `dbcore.indexing.selector.IndexSelector` selects between a B+ Tree and an LSM Tree based on workload characteristics. Our hypothesis is that point and timestamp range queries on `tickets` (`ticket_id`, `created_at`) perform faster under `BPlusTreeIndex` because read amplification stays bounded by tree height and sequential leaf links support ranges, whereas append-only audit streams (`ticket_events`, `agent_actions`) achieve higher write throughput under `LSMTreeIndex` because inserts buffer sequentially in memory before SSTable compaction. M2 benchmarks will measure insert latency, lookup latency, index size, and mixed read/write throughput to verify or refute this hypothesis.

## Out of scope

- Live email, SMS, or external ticketing webhook integrations.
- Live external LLM API calls during database execution.
- Web frontend, mobile app, or UI styling beyond CLI scripts and marimo exploration notebooks.
