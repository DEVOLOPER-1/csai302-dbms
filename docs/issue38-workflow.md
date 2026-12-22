# TicketDesk integration and offline demonstration (#38)

Run these commands from the repository root after `uv sync --locked --all-groups`.
The core CLI stays domain-neutral; application commands have a separate module
entrypoint to preserve the enforced `dbcore` import boundary.

```bash
uv run dbcore init --data-dir .dbdata
uv run python -m ticketdesk.agent.triage load-eva --data-dir .dbdata --source data
uv run python -m ticketdesk.agent.triage demo-triage --data-dir .dbdata --ticket-id T002701
uv run dbcore query --data-dir .dbdata "SELECT * FROM agent_actions WHERE ticket_id = 'T002701'"
uv run dbcore query --data-dir .dbdata "SELECT category FROM ticket_labels WHERE ticket_id = 'T002701'" --explain
uv run dbcore demo-crash-recovery --data-dir .dbdata
uv run dbcore demo-failover --data-dir .dbdata
```

`dbcore explain --data-dir .dbdata "SELECT ..."` is equivalent to query with
`--explain`. SQL parsing and execution use the existing QueryExecutor contract;
this change does not extend its SQL grammar. Explain uses the existing M3 cost
optimizer. Query results are JSON. The triage runner prints a JSON decision and
does not send replies, contact an LLM, or call external services.

Use `--layout column` on the initial `load-eva` command to import into column
storage. A reopened database retains its saved layouts. Use a separate directory
to compare layouts; switching the option does not rewrite existing tables.

## Data and persistence

The loader imports all 3,000 tickets, 900 ground-truth labels, and 1,099 customers
derived from their earliest ticket. It stores the 160 JSONL and four Markdown KB
article bodies in ObjectStore, with 164 metadata rows in `kb_documents` and 164
persisted KB vectors. It also persists 3,000 masked ticket vectors. README.md is
excluded from Markdown article discovery.

EVA topic tags such as `refund` and `usage` are mapped to the five routing
categories; the original tags remain intact. Embeddings are deterministic,
normalized 64-dimensional hashed word/bigram vectors. Search is the M5 exact
cosine baseline; this is a simulated retrieval system, not a trained language
model. Similarity scores are not calibrated probabilities.

Repeat imports preserve existing label decisions and do not add duplicate rows.
Conflicting ticket/customer/article contents cause an error instead of replacing
them. Import is a resumable bootstrap operation, not one bulk transaction across
tables, objects, and vectors. Rerun it after an interrupted import. Create a
pipeline only after import finishes. Vectors are derived from the imported,
immutable tickets; new ticket ingestion requires rebuilding them with the loader
or explicitly maintaining the vector index.

## Triage and failure behavior

Each application session opens WAL-backed pages and runs ARIES recovery before
constructing MVCC state. It builds a fresh B+ Tree over ticket IDs, then uses an
indexed QueryExecutor lookup. Existing labels guide category routing; unlabeled
tickets use deterministic English/Arabic keyword rules.

The Detective masks email addresses and long numeric identifiers before
vectorization. Duplicate candidates must be from the same customer, precede the
ticket, and fall within the previous 30 days; the default cosine threshold is
0.95. The Scholar searches category-scoped KB vectors and reads the cited body
through ObjectStore.

Empty subject/message, unsupported language/priority, or an invalid timestamp
produces `terminate`. A recent duplicate produces `duplicate_skip`. Existing
escalation, high priority, or no available KB article produces `escalate`;
otherwise the action is `reply`. T002701 produces a billing escalation with a
real KB citation. The example article in the design document is illustrative;
the chosen citation follows actual vector scores.

One serializable MVCC transaction with real WAL and LockManager updates or
inserts the label, inserts one action, and inserts four stage events. An exception
before commit leaves all three tables unchanged, including after restart.
Repeating successful triage intentionally adds another decision and event trace.
PII is not copied into these trace summaries; original tickets remain in their
source table.

Use one writer/session per database directory and close it before opening the
same directory through SQLAlchemy/DB-API. This workflow uses the local ACID path
allowed by #38; it does not claim that triage writes span shards using 2PC.
The default page-encryption hook is the existing no-op hook, not production PII
encryption.

Both failure demos use temporary subdirectories and preserve application data.
Recovery verifies committed data and loser undo. Failover verifies quorum commits
before and after leader failure, then checks all three replicas after restart.
The Raft harness simulates nodes synchronously; it does not launch network servers.

## Verification

```bash
uv run pytest tests/integration/test_issue38_workflow.py -v
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run ty check
```

The application tests cover both layouts, repeated full EVA import, persisted
vectors/objects, real triage and restart, SQLAlchemy access to the resulting
labels, duplicate filtering, PII masking, invalid input, atomic rollback, and both
failure demos. The independent #39 integration test and benchmark are unchanged.
