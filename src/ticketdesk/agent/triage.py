"""Offline TicketDesk triage using the database's existing storage and transaction APIs."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import uuid4

from dbcore.query import QueryExecutor
from dbcore.storage import ObjectStore
from dbcore.tx import IsolationLevel
from dbcore.tx.locks import LockManager
from dbcore.tx.mvcc import TransactionManager
from dbcore.types import ObjectId, Value
from dbcore.vector import ExactVectorIndex, VectorStore
from ticketdesk.knowledge import hashed_bow_vector
from ticketdesk.schema import EVA_PROFILE


@dataclass(frozen=True)
class TriageResult:
    ticket_id: str
    category: str
    action_type: str
    cited_article_id: str | None
    duplicate_ticket_id: str | None
    confidence: float
    needs_human_review: bool


def mask_pii(text: str) -> str:
    """Remove email addresses and long numeric identifiers before vectorization."""
    text = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", " [EMAIL] ", text)
    return re.sub(r"(?<!\w)\+?\d(?:[\d ()-]*\d){6,}(?!\w)", " [NUMBER] ", text)


def _category(text: str) -> str:
    rules = {
        "billing": ("refund", "payment", "invoice", "charge", "فاتورة"),
        "account": ("password", "login", "account", "حساب"),
        "logistics": ("delivery", "delayed", "shipping", "order", "شحن"),
        "marketing": ("promo", "discount", "coupon", "خصم"),
    }
    return next((name for name, words in rules.items() if any(w in text for w in words)), "product")


class TriagePipeline:
    """Run simulated triage against registered, indexed tables and persistent vectors."""

    def __init__(
        self,
        executor: QueryExecutor,
        transactions: TransactionManager,
        objects: ObjectStore,
        ticket_vectors: VectorStore,
        kb_vectors: VectorStore,
        *,
        duplicate_threshold: float = 0.95,
        recent_days: int = 30,
    ) -> None:
        if not 0 <= duplicate_threshold <= 1 or recent_days <= 0:
            raise ValueError("Invalid duplicate search configuration")
        self.executor = executor
        self.transactions = transactions
        self.objects = objects
        self.ticket_vectors = ticket_vectors
        self.kb_vectors = kb_vectors
        self.duplicate_threshold = duplicate_threshold
        self.recent_days = recent_days

    def process_ticket(self, ticket_id: str) -> TriageResult:
        if not isinstance(ticket_id, str) or not ticket_id.strip():
            raise ValueError("Ticket ID is required")
        literal = ticket_id.replace("'", "''")
        rows = self.executor.execute(
            self.executor.parse(f"SELECT * FROM tickets WHERE ticket_id = '{literal}'")
        )
        if len(rows) != 1:
            raise ValueError("Ticket not found or not unique")
        ticket = rows[0]
        valid = bool(
            str(ticket["subject"]).strip()
            and str(ticket["message"]).strip()
            and ticket["language"] in ("ar", "en")
            and ticket["priority"] in EVA_PROFILE.priorities
        )
        text = mask_pii(f"{ticket['subject']} {ticket['message']}").lower()
        timestamp = str(ticket["created_at"])
        try:
            created = datetime.fromisoformat(timestamp)
        except ValueError:
            valid = False
            created = datetime(1970, 1, 1)
        earliest = created - timedelta(days=self.recent_days)

        def recent(metadata: dict[str, Value]) -> bool:
            if (
                metadata.get("ticket_id") == ticket_id
                or metadata.get("customer_id") != ticket["customer_id"]
            ):
                return False
            try:
                return earliest <= datetime.fromisoformat(str(metadata["created_at"])) < created
            except ValueError, KeyError, TypeError:
                return False

        with self.transactions.transaction(IsolationLevel.SERIALIZABLE) as txn:
            label = self.transactions.read(txn, "ticket_labels", ticket_id)
            category = str(label["category"]) if label else _category(text)
            if category not in EVA_PROFILE.categories:
                category = _category(text)
            duplicates = (
                ExactVectorIndex(self.ticket_vectors).search(
                    hashed_bow_vector(text, self.ticket_vectors.dimension), k=5, filter_fn=recent
                )
                if valid
                else []
            )
            duplicate = (
                duplicates[0].item_id
                if duplicates and duplicates[0].score >= self.duplicate_threshold
                else None
            )
            hits = (
                ExactVectorIndex(self.kb_vectors).search(
                    hashed_bow_vector(text, self.kb_vectors.dimension),
                    k=5,
                    filter_fn=lambda metadata: (
                        category in json.loads(str(metadata.get("categories", "[]")))
                        or metadata.get("category") == category
                    ),
                )
                if valid
                else []
            )
            citation = None
            confidence = 0.0
            for hit in hits:
                document = self.transactions.read(txn, "kb_documents", hit.item_id)
                if document is not None and self.objects.get(
                    ObjectId(str(document["body_object_id"]))
                ):
                    citation = hit.item_id
                    confidence = max(0.0, min(1.0, hit.score))
                    break
            if not valid:
                action = "terminate"
            elif duplicate:
                action = "duplicate_skip"
            elif (label and label["is_escalated"]) or ticket["priority"] == "high" or not citation:
                action = "escalate"
            else:
                action = "reply"
            review = action == "escalate"
            record = (
                dict(label)
                if label
                else {
                    "ticket_id": ticket_id,
                    "intent": "unknown",
                    "sentiment": "neutral",
                    "resolution_time_hours": 0.0,
                }
            )
            record.update(category=category, is_escalated=review)
            if label is None:
                self.transactions.insert(txn, "ticket_labels", record)
            else:
                self.transactions.update(txn, "ticket_labels", ticket_id, record)
            run_id = uuid4().hex
            self.transactions.insert(
                txn,
                "agent_actions",
                {
                    "action_id": run_id,
                    "ticket_id": ticket_id,
                    "action_type": action,
                    "category": category,
                    "cited_article_id": citation,
                    "confidence": confidence,
                    "needs_human_review": review,
                    "rationale": f"Simulated {action} decision",
                    "created_at": timestamp,
                },
            )
            for stage, summary in [
                ("input", "Validated" if valid else "Invalid input"),
                ("supervisor", category),
                ("detective", "Duplicate" if duplicate else "No duplicate"),
                ("scholar", action),
            ]:
                self.transactions.insert(
                    txn,
                    "ticket_events",
                    {
                        "event_id": f"{run_id}-{stage}",
                        "ticket_id": ticket_id,
                        "stage": stage,
                        "actor": "agent",
                        "payload_summary": summary,
                        "created_at": timestamp,
                    },
                )
        return TriageResult(ticket_id, category, action, citation, duplicate, confidence, review)


class TicketDeskRuntime:
    """Single-writer application session; recover before attaching MVCC/indexes."""

    def __init__(self, data_dir, *, layout="row"):
        from contextlib import ExitStack
        from pathlib import Path

        from dbcore.catalog import Catalog
        from dbcore.storage import BufferPool, ColumnLayout, RowLayout, TableStore
        from dbcore.storage.buffer.policies import LRUPolicy
        from dbcore.tx.recovery import ARIESRecoveryManager
        from dbcore.tx.wal import WALDiskManager, WALManager
        from ticketdesk.schema import ALL_SCHEMAS

        if layout not in {"row", "column"}:
            raise ValueError("layout must be row or column")
        self._pipeline: TriagePipeline | None = None
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.resources = ExitStack()
        try:
            self.wal = self.resources.enter_context(WALManager(self.data_dir / "wal.log"))
            self.disk = self.resources.enter_context(
                WALDiskManager(self.data_dir / "pages.db", self.wal)
            )
            self.pool = BufferPool(self.disk, LRUPolicy(128), 128)
            catalog = Catalog.load(self.data_dir / "catalog.json")
            self.stores = {}
            for schema in ALL_SCHEMAS:
                meta = catalog.tables.get(schema.name)
                kind = meta.layout_name if meta else layout
                self.stores[schema.name] = TableStore(
                    schema, self.pool, ColumnLayout() if kind == "column" else RowLayout()
                )
            ARIESRecoveryManager(self.wal, self.stores).recover()
            self.objects = ObjectStore(self.data_dir / "objects")
            self.ticket_vectors = VectorStore(self.data_dir / "ticket-vectors", 64)
            self.resources.callback(self.ticket_vectors.close)
            self.kb_vectors = VectorStore(self.data_dir / "kb-vectors", 64)
            self.resources.callback(self.kb_vectors.close)
        except BaseException:
            self.resources.close()
            raise

    def load_eva(self, source):
        if self._pipeline is not None:
            raise RuntimeError("Load data before creating a triage pipeline")
        import csv
        from pathlib import Path

        from ticketdesk.knowledge import load_knowledge_base

        source = Path(source)
        with (source / "samples/tickets.csv").open(encoding="utf-8", newline="") as f:
            tickets = list(csv.DictReader(f))
        with (source / "samples/tickets_labeled.csv").open(encoding="utf-8", newline="") as f:
            labels = [
                {
                    **r,
                    "resolution_time_hours": float(r["resolution_time_hours"]),
                    "is_escalated": r["is_escalated"].lower() in ("true", "1"),
                }
                for r in csv.DictReader(f)
            ]
        customers = {}
        for r in tickets:
            if r["customer_id"] in customers and (
                customers[r["customer_id"]]["first_seen_at"] <= r["created_at"]
            ):
                continue
            customers[r["customer_id"]] = {
                "customer_id": r["customer_id"],
                "primary_channel": r["channel"],
                "primary_language": r["language"],
                "first_seen_at": r["created_at"],
            }
        for name, rows in [
            ("customers", list(customers.values())),
            ("tickets", tickets),
            ("ticket_labels", labels),
        ]:
            table = self.stores[name]
            key = table.schema.primary_key
            if key is None:
                raise ValueError(f"Missing primary key for {name}")
            existing = {r[key]: r for _, r in table.scan()}
            # Labels can legitimately change through triage. Preserve existing
            # keys instead of treating load-eva as a destructive reset.
            if name != "ticket_labels" and any(
                r[key] in existing and existing[r[key]] != r for r in rows
            ):
                raise ValueError(f"Existing {name} data conflicts with EVA input")
            table.insert_records([r for r in rows if r[key] not in existing])
            table.flush()
        count = load_knowledge_base(
            source, self.stores["kb_documents"], self.objects, self.kb_vectors
        )
        for row in tickets:
            self.ticket_vectors.upsert(
                row["ticket_id"],
                hashed_bow_vector(mask_pii(row["subject"] + " " + row["message"]).lower()),
                {k: row[k] for k in ("ticket_id", "customer_id", "created_at")},
            )
        for table in self.stores.values():
            table.flush()
        return {"tickets": len(tickets), "labels": len(labels), "kb_documents": count}

    def pipeline(self):
        if self._pipeline is not None:
            return self._pipeline
        from dbcore.indexing import BPlusTreeIndex

        executor = QueryExecutor()
        executor.register_table("tickets", self.stores["tickets"])
        # Fresh per-session index metadata avoids re-inserting stale RIDs after
        # recovery or a previous process; application ticket rows are immutable.
        import tempfile

        temp = self.resources.enter_context(tempfile.TemporaryDirectory(prefix="ticket-index-"))
        from pathlib import Path

        executor.build_index(
            "tickets", "ticket_id", BPlusTreeIndex(self.pool, meta_path=Path(temp) / "index.meta")
        )
        manager = TransactionManager(self.stores, wal=self.wal, lock_manager=LockManager())
        self._pipeline = TriagePipeline(
            executor, manager, self.objects, self.ticket_vectors, self.kb_vectors
        )
        return self._pipeline

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.resources.close()


def main(argv=None):
    """Application commands stay outside dbcore's architectural import boundary."""
    import argparse
    from dataclasses import asdict
    from pathlib import Path

    parser = argparse.ArgumentParser(prog="python -m ticketdesk.agent.triage")
    sub = parser.add_subparsers(dest="command", required=True)
    load = sub.add_parser("load-eva")
    load.add_argument("--source", type=Path, default=Path("data"))
    load.add_argument("--layout", choices=("row", "column"), default="row")
    demo = sub.add_parser("demo-triage")
    demo.add_argument("--ticket-id", required=True)
    for p in (load, demo):
        p.add_argument("--data-dir", type=Path, default=Path(".dbdata"))
    args = parser.parse_args(argv)
    with TicketDeskRuntime(args.data_dir, layout=getattr(args, "layout", "row")) as runtime:
        if args.command == "load-eva":
            result = runtime.load_eva(args.source)
        else:
            result = asdict(runtime.pipeline().process_ticket(args.ticket_id))
        print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
