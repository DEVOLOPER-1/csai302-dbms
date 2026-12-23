"""Instrumented live query orchestrator over dbcore, vector search, and OpenRouter.

Emits Server-Sent Events (SSE) after every query phase and database mutation so
the live monitor UI reflects database state and phase latencies in real time.
"""

from __future__ import annotations

import fcntl
import json
import math
import os
import queue
import statistics
import threading
import time
from collections import deque
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from dbcore.tx import IsolationLevel
from dbcore.types import ObjectId
from dbcore.vector import DistanceMetric, ExactVectorIndex, IVFFlatIndex
from ticketdesk.agent.openrouter import AgentDecision, IntentPlan, OpenRouterClient
from ticketdesk.agent.triage import TicketDeskRuntime, mask_pii
from ticketdesk.knowledge import hashed_bow_vector

PHASE_ORDER: tuple[str, ...] = (
    "openrouter_plan",
    "embedding",
    "vector_search",
    "db_read",
    "openrouter_decision",
    "db_write",
)


class EventBus:
    """Thread-safe fan-out bus for live Server-Sent Events subscribers."""

    def __init__(self, *, max_queue_size: int = 256) -> None:
        self._lock = threading.Lock()
        self._subscribers: set[queue.Queue[dict[str, Any]]] = set()
        self._max_queue_size = max_queue_size

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        sub: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=self._max_queue_size)
        with self._lock:
            self._subscribers.add(sub)
        return sub

    def unsubscribe(self, sub: queue.Queue[dict[str, Any]]) -> None:
        with self._lock:
            self._subscribers.discard(sub)

    def publish(self, event_type: str, payload: dict[str, Any]) -> None:
        message = {
            "event": event_type,
            "timestamp": datetime.now(UTC).isoformat(),
            "data": payload,
        }
        with self._lock:
            subscribers = list(self._subscribers)
        for sub in subscribers:
            try:
                sub.put_nowait(message)
            except queue.Full:
                try:
                    sub.get_nowait()
                    sub.put_nowait(message)
                except queue.Empty:
                    pass


@dataclass(frozen=True)
class PhaseTiming:
    """Single timed phase in a query's lifetime."""

    phase: str
    label: str
    start_offset_ms: float
    end_offset_ms: float
    duration_ms: float
    status: str
    detail: dict[str, Any]


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))
    return round(ordered[idx], 3)


class LiveTicketDeskEngine:
    """Coordinates OpenRouter, dbcore tables/indexes/WAL, vector search, and live SSE."""

    def __init__(
        self,
        data_dir: Path,
        *,
        eva_source: Path = Path("data"),
        openrouter_client: OpenRouterClient | None = None,
        auto_load_eva: bool = True,
        env_path: Path | None = None,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._lock_file = (self.data_dir / ".web.lock").open("a+", encoding="utf-8")
        try:
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._lock_file.close()
            raise RuntimeError(
                f"Another ticketdesk.web process is already using {self.data_dir}. "
                "Stop the existing server or pass a different --data-dir."
            ) from exc
        self._lock_file.seek(0)
        self._lock_file.truncate()
        self._lock_file.write(f"{os.getpid()}\n")
        self._lock_file.flush()

        self.eva_source = Path(eva_source)
        try:
            self.runtime = TicketDeskRuntime(self.data_dir)
        except BaseException:
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
            self._lock_file.close()
            raise
        self.client = openrouter_client or OpenRouterClient(env_path=env_path)
        self.bus = EventBus()
        self._lock = threading.RLock()

        if auto_load_eva and self.eva_source.exists():
            existing_tickets = list(self.runtime.stores["tickets"].scan())
            if not existing_tickets and (self.eva_source / "samples/tickets.csv").exists():
                self.runtime.load_eva(self.eva_source)

        self.pipeline = self.runtime.pipeline()
        self.kb_ivf = IVFFlatIndex(
            self.runtime.kb_vectors,
            self.data_dir / "kb-ivf",
            nlist=16,
            seed=302,
        )
        if self.runtime.kb_vectors.count() > 0:
            self.kb_ivf.build()

        self._traces: deque[dict[str, Any]] = deque(maxlen=50)
        self._mutations: deque[dict[str, Any]] = deque(maxlen=100)
        self._phase_history: dict[str, list[float]] = {name: [] for name in PHASE_ORDER}
        self._total_history: list[float] = []
        self._tx_committed = 0
        self._tx_skipped = 0
        self._hydrate_existing_activity()

    def _hydrate_existing_activity(self) -> None:
        """Seed mutation feed with persisted live agent actions on startup."""
        existing_actions = [dict(r) for _, r in self.runtime.stores["agent_actions"].scan()]
        for row in existing_actions[-20:]:
            self._mutations.appendleft(
                {
                    "trace_id": str(row.get("action_id", "")).removeprefix("ACT-") or "persisted",
                    "op": "PERSISTED",
                    "table": "agent_actions",
                    "key": str(row.get("action_id", "")),
                    "summary": (
                        f"action={row.get('action_type')}, "
                        f"ticket={row.get('ticket_id')}, "
                        f"category={row.get('category')}"
                    ),
                }
            )

    def close(self) -> None:
        with self._lock:
            try:
                self.runtime.resources.close()
            finally:
                try:
                    fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
                finally:
                    self._lock_file.close()

    def _pool_stats(self) -> dict[str, Any]:
        pool = self.runtime.pool
        disk = self.runtime.disk
        wal_path = self.data_dir / "wal.log"
        wal_bytes = wal_path.stat().st_size if wal_path.exists() else 0
        return {
            "capacity": pool.capacity,
            "frames_in_use": len(pool.frames),
            "cache_hits": pool.cache_hits,
            "cache_misses": pool.cache_misses,
            "evictions": pool.evictions,
            "hit_ratio": round(pool.hit_ratio, 4),
            "pages_read": int(getattr(disk, "pages_read", 0)),
            "pages_written": int(getattr(disk, "pages_written", 0)),
            "wal_bytes": wal_bytes,
            "wal_durable_lsn": int(self.runtime.wal.flushed_lsn),
            "wal_last_lsn": int(self.runtime.wal.last_lsn),
        }

    def _table_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for name, store in self.runtime.stores.items():
            counts[name] = sum(1 for _ in store.scan())
        return counts

    def _rolling_phase_stats(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for phase in (*PHASE_ORDER, "total"):
            values = self._total_history if phase == "total" else self._phase_history[phase]
            if not values:
                rows.append(
                    {
                        "phase": phase,
                        "count": 0,
                        "mean_ms": 0.0,
                        "median_ms": 0.0,
                        "p95_ms": 0.0,
                    }
                )
            else:
                rows.append(
                    {
                        "phase": phase,
                        "count": len(values),
                        "mean_ms": round(statistics.fmean(values), 3),
                        "median_ms": round(statistics.median(values), 3),
                        "p95_ms": _p95(values),
                    }
                )
        return rows

    def snapshot(self) -> dict[str, Any]:
        """Return full live database telemetry, table counts, and recent traces."""
        with self._lock:
            return {
                "openrouter_configured": bool(self.client.api_key),
                "default_model": self.client.default_model,
                "pool": self._pool_stats(),
                "table_counts": self._table_counts(),
                "vectors": {
                    "kb_vectors": self.runtime.kb_vectors.count(),
                    "ticket_vectors": self.runtime.ticket_vectors.count(),
                    "ivf_nlist": self.kb_ivf.nlist,
                },
                "transactions": {
                    "committed": self._tx_committed,
                    "skipped": self._tx_skipped,
                },
                "rolling_benchmarks": self._rolling_phase_stats(),
                "recent_traces": list(self._traces),
                "recent_mutations": list(self._mutations),
            }

    def read_table(self, table_name: str, *, limit: int = 50) -> list[dict[str, Any]]:
        """Read the most recent rows from a dbcore table."""
        with self._lock:
            store = self.runtime.stores.get(table_name)
            if store is None:
                raise KeyError(f"Unknown table: {table_name}")
            rows = [dict(row) for _, row in store.scan()]
            if limit > 0 and len(rows) > limit:
                return rows[-limit:][::-1]
            return rows[::-1]

    def handle_query(
        self,
        user_query: str,
        *,
        vector_mode: str = "ivf_flat",
        nprobe: int = 4,
        model: str | None = None,
        two_call_mode: bool = True,
    ) -> dict[str, Any]:
        """Execute a full live query lifecycle and emit phase-by-phase SSE events."""
        cleaned = user_query.strip()
        if not cleaned:
            raise ValueError("Query must not be empty")
        if vector_mode not in {"exact", "ivf_flat"}:
            vector_mode = "ivf_flat"
        nprobe = max(1, min(16, int(nprobe)))

        with self._lock:
            trace_id = uuid4().hex[:12]
            started_at = datetime.now(UTC).isoformat()
            total_t0 = time.perf_counter_ns()
            pool_before = self._pool_stats()
            phases: list[PhaseTiming] = []
            mutations_this_query: list[dict[str, Any]] = []

            self.bus.publish(
                "query_started",
                {
                    "trace_id": trace_id,
                    "query": cleaned,
                    "vector_mode": vector_mode,
                    "nprobe": nprobe,
                    "two_call_mode": two_call_mode,
                },
            )

            def _offset_ms() -> float:
                return round((time.perf_counter_ns() - total_t0) / 1_000_000.0, 3)

            def _emit_start(phase_name: str, label: str) -> float:
                start_off = _offset_ms()
                self.bus.publish(
                    "phase_started",
                    {
                        "trace_id": trace_id,
                        "phase": phase_name,
                        "label": label,
                        "start_offset_ms": start_off,
                    },
                )
                return start_off

            # Phase 1: OpenRouter Intent & Routing
            p1_start = _emit_start("openrouter_plan", "OpenRouter Intent & Route")
            if two_call_mode:
                plan = self.client.plan_query(cleaned, model=model)
                p1 = PhaseTiming(
                    phase="openrouter_plan",
                    label="OpenRouter Intent & Route",
                    start_offset_ms=p1_start,
                    end_offset_ms=_offset_ms(),
                    duration_ms=plan.latency_ms,
                    status="fallback" if plan.fallback_used else "ok",
                    detail={
                        "model": plan.resolved_model,
                        "category_hint": plan.category_hint,
                        "ticket_id_hint": plan.ticket_id_hint,
                        "search_query": plan.search_query,
                        "needs_vector_search": plan.needs_vector_search,
                        "likely_write_intent": plan.likely_write_intent,
                        "tokens": plan.prompt_tokens + plan.completion_tokens,
                        "error": plan.error,
                    },
                )
            else:
                plan = IntentPlan(
                    needs_db_read=True,
                    needs_vector_search=True,
                    ticket_id_hint=None,
                    category_hint="product",
                    search_query=cleaned,
                    likely_write_intent=False,
                    latency_ms=0.0,
                    resolved_model="skipped-1call-mode",
                    prompt_tokens=0,
                    completion_tokens=0,
                    fallback_used=False,
                )
                p1 = PhaseTiming(
                    phase="openrouter_plan",
                    label="OpenRouter Intent & Route",
                    start_offset_ms=p1_start,
                    end_offset_ms=_offset_ms(),
                    duration_ms=0.0,
                    status="skipped",
                    detail={"mode": "1-call mode"},
                )
            phases.append(p1)
            self._phase_history["openrouter_plan"].append(p1.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p1)})

            # Phase 2: Local Embedding Generation
            p2_start = _emit_start("embedding", "Local Vector Embedding")
            t2 = time.perf_counter_ns()
            normalized_text = mask_pii(plan.search_query or cleaned).lower()
            query_vec = hashed_bow_vector(normalized_text, self.runtime.kb_vectors.dimension)
            embed_ms = round((time.perf_counter_ns() - t2) / 1_000_000.0, 3)
            p2 = PhaseTiming(
                phase="embedding",
                label="Local Vector Embedding",
                start_offset_ms=p2_start,
                end_offset_ms=_offset_ms(),
                duration_ms=embed_ms,
                status="ok",
                detail={
                    "dimension": self.runtime.kb_vectors.dimension,
                    "vectorizer": "hashed-bow-64d",
                },
            )
            phases.append(p2)
            self._phase_history["embedding"].append(p2.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p2)})

            # Phase 3: Vector Search (Exact or IVF-Flat)
            p3_start = _emit_start("vector_search", f"Vector Search ({vector_mode})")
            t3 = time.perf_counter_ns()
            if plan.needs_vector_search and self.runtime.kb_vectors.count() > 0:
                if vector_mode == "ivf_flat":
                    raw_hits = self.kb_ivf.search(
                        query_vec, k=5, nprobe=nprobe, metric=DistanceMetric.COSINE
                    )
                else:
                    raw_hits = ExactVectorIndex(self.runtime.kb_vectors).search(
                        query_vec, k=5, metric=DistanceMetric.COSINE
                    )
            else:
                raw_hits = []
            vec_ms = round((time.perf_counter_ns() - t3) / 1_000_000.0, 3)
            p3 = PhaseTiming(
                phase="vector_search",
                label=f"Vector Search ({vector_mode})",
                start_offset_ms=p3_start,
                end_offset_ms=_offset_ms(),
                duration_ms=vec_ms,
                status="ok" if raw_hits else "empty",
                detail={
                    "index_mode": vector_mode,
                    "nprobe": nprobe if vector_mode == "ivf_flat" else None,
                    "hits_found": len(raw_hits),
                    "top_hit_id": raw_hits[0].item_id if raw_hits else None,
                    "top_score": round(raw_hits[0].score, 4) if raw_hits else 0.0,
                },
            )
            phases.append(p3)
            self._phase_history["vector_search"].append(p3.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p3)})

            # Phase 4: dbcore SQL/Index Lookup + ObjectStore KB Retrieval
            p4_start = _emit_start("db_read", "dbcore Read & ObjectStore")
            read_pool_before = self._pool_stats()
            t4 = time.perf_counter_ns()
            matched_ticket: dict[str, Any] | None = None
            matched_label: dict[str, Any] | None = None
            if plan.ticket_id_hint:
                literal = plan.ticket_id_hint.replace("'", "''")
                rows = self.pipeline.executor.execute(
                    self.pipeline.executor.parse(
                        f"SELECT * FROM tickets WHERE ticket_id = '{literal}'"
                    )
                )
                if rows:
                    matched_ticket = dict(rows[0])
                    with self.pipeline.transactions.transaction(IsolationLevel.READ_COMMITTED) as t:
                        lbl = self.pipeline.transactions.read(
                            t, "ticket_labels", str(matched_ticket["ticket_id"])
                        )
                        if lbl:
                            matched_label = dict(lbl)

            kb_hits: list[dict[str, Any]] = []
            with self.pipeline.transactions.transaction(IsolationLevel.READ_COMMITTED) as txn:
                for hit in raw_hits[:3]:
                    doc = self.pipeline.transactions.read(txn, "kb_documents", hit.item_id)
                    body_text = ""
                    if doc is not None:
                        raw_blob = self.runtime.objects.get(ObjectId(str(doc["body_object_id"])))
                        if raw_blob is not None:
                            body_text = raw_blob.decode("utf-8", errors="replace")
                    kb_hits.append(
                        {
                            "article_id": hit.item_id,
                            "title": str(doc["title"]) if doc else hit.item_id,
                            "score": round(hit.score, 4),
                            "body": body_text[:400],
                        }
                    )
            db_read_ms = round((time.perf_counter_ns() - t4) / 1_000_000.0, 3)
            read_pool_after = self._pool_stats()
            p4 = PhaseTiming(
                phase="db_read",
                label="dbcore Read & ObjectStore",
                start_offset_ms=p4_start,
                end_offset_ms=_offset_ms(),
                duration_ms=db_read_ms,
                status="ok",
                detail={
                    "matched_ticket_id": matched_ticket["ticket_id"] if matched_ticket else None,
                    "kb_blobs_loaded": len(kb_hits),
                    "cache_hits_delta": read_pool_after["cache_hits"]
                    - read_pool_before["cache_hits"],
                    "cache_misses_delta": read_pool_after["cache_misses"]
                    - read_pool_before["cache_misses"],
                    "pages_read_delta": read_pool_after["pages_read"]
                    - read_pool_before["pages_read"],
                },
            )
            phases.append(p4)
            self._phase_history["db_read"].append(p4.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p4)})

            # Phase 5: OpenRouter Grounded Decision
            p5_start = _emit_start("openrouter_decision", "OpenRouter Grounded Decision")
            db_context = {
                "matched_ticket_id": matched_ticket["ticket_id"] if matched_ticket else None,
                "matched_ticket": matched_ticket,
                "matched_label": matched_label,
                "table_counts": self._table_counts(),
            }
            decision: AgentDecision = self.client.decide_action(
                cleaned, db_context, kb_hits, model=model
            )
            p5 = PhaseTiming(
                phase="openrouter_decision",
                label="OpenRouter Grounded Decision",
                start_offset_ms=p5_start,
                end_offset_ms=_offset_ms(),
                duration_ms=decision.latency_ms,
                status="fallback" if decision.fallback_used else "ok",
                detail={
                    "model": decision.resolved_model,
                    "should_reply": decision.should_reply,
                    "db_action": decision.db_action,
                    "category": decision.category,
                    "priority": decision.priority,
                    "cited_article_id": decision.cited_article_id,
                    "reply_text": decision.reply_text,
                    "rationale": decision.rationale,
                    "tokens": decision.prompt_tokens + decision.completion_tokens,
                    "error": decision.error,
                },
            )
            phases.append(p5)
            self._phase_history["openrouter_decision"].append(p5.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p5)})

            # Phase 6: dbcore ACID Write + WAL Commit (only when db_action != "none")
            p6_start = _emit_start("db_write", "dbcore ACID Write & WAL")
            write_pool_before = self._pool_stats()
            t6 = time.perf_counter_ns()
            effective_ticket_id = decision.target_ticket_id
            effective_reply = decision.reply_text
            if decision.db_action != "none":
                effective_ticket_id, mutations_this_query = self._apply_db_action(
                    trace_id, cleaned, decision, matched_ticket, query_vec
                )
                if (
                    decision.should_reply
                    and effective_reply
                    and effective_ticket_id
                    and effective_ticket_id not in effective_reply
                ):
                    effective_reply = f"{effective_reply} (Ticket ID: {effective_ticket_id})"
                self._tx_committed += 1
                write_status = "committed"
            else:
                self._tx_skipped += 1
                write_status = "skipped"
            db_write_ms = round((time.perf_counter_ns() - t6) / 1_000_000.0, 3)
            write_pool_after = self._pool_stats()
            p6 = PhaseTiming(
                phase="db_write",
                label="dbcore ACID Write & WAL",
                start_offset_ms=p6_start,
                end_offset_ms=_offset_ms(),
                duration_ms=db_write_ms,
                status=write_status,
                detail={
                    "db_action": decision.db_action,
                    "rows_mutated": len(mutations_this_query),
                    "wal_bytes_delta": write_pool_after["wal_bytes"]
                    - write_pool_before["wal_bytes"],
                    "wal_durable_lsn": write_pool_after["wal_durable_lsn"],
                    "pages_written_delta": write_pool_after["pages_written"]
                    - write_pool_before["pages_written"],
                },
            )
            phases.append(p6)
            self._phase_history["db_write"].append(p6.duration_ms)
            self.bus.publish("phase_complete", {"trace_id": trace_id, "phase": asdict(p6)})

            total_ms = round((time.perf_counter_ns() - total_t0) / 1_000_000.0, 3)
            self._total_history.append(total_ms)
            pool_after = self._pool_stats()

            trace = {
                "trace_id": trace_id,
                "started_at": started_at,
                "query": cleaned,
                "vector_mode": vector_mode,
                "nprobe": nprobe,
                "total_ms": total_ms,
                "should_reply": decision.should_reply,
                "reply_text": effective_reply,
                "db_action": decision.db_action,
                "target_ticket_id": effective_ticket_id,
                "category": decision.category,
                "priority": decision.priority,
                "cited_article_id": decision.cited_article_id,
                "rationale": decision.rationale,
                "resolved_model": decision.resolved_model,
                "fallback_used": decision.fallback_used or plan.fallback_used,
                "kb_hits": kb_hits,
                "phases": [asdict(p) for p in phases],
                "mutations": mutations_this_query,
                "pool_delta": {
                    "cache_hits": pool_after["cache_hits"] - pool_before["cache_hits"],
                    "cache_misses": pool_after["cache_misses"] - pool_before["cache_misses"],
                    "pages_read": pool_after["pages_read"] - pool_before["pages_read"],
                    "pages_written": pool_after["pages_written"] - pool_before["pages_written"],
                    "wal_bytes": pool_after["wal_bytes"] - pool_before["wal_bytes"],
                },
            }
            self._traces.appendleft(trace)
            self.bus.publish(
                "trace_complete",
                {
                    "trace": trace,
                    "snapshot": {
                        "pool": pool_after,
                        "table_counts": self._table_counts(),
                        "vectors": {
                            "kb_vectors": self.runtime.kb_vectors.count(),
                            "ticket_vectors": self.runtime.ticket_vectors.count(),
                            "ivf_nlist": self.kb_ivf.nlist,
                        },
                        "transactions": {
                            "committed": self._tx_committed,
                            "skipped": self._tx_skipped,
                        },
                        "rolling_benchmarks": self._rolling_phase_stats(),
                    },
                },
            )
            return trace

    def _apply_db_action(
        self,
        trace_id: str,
        user_query: str,
        decision: AgentDecision,
        matched_ticket: dict[str, Any] | None,
        query_vec: Sequence[float],
    ) -> tuple[str, list[dict[str, Any]]]:
        """Persist ticket, label, agent_action, and ticket_event inside one SERIALIZABLE tx."""
        now_iso = datetime.now(UTC).isoformat()
        target_id = decision.target_ticket_id or (
            str(matched_ticket["ticket_id"]) if matched_ticket else f"LIVE-{trace_id[:8].upper()}"
        )
        mutations: list[dict[str, Any]] = []

        with self.pipeline.transactions.transaction(IsolationLevel.SERIALIZABLE) as txn:
            if decision.db_action == "delete_ticket":
                if self.pipeline.transactions.read(txn, "tickets", target_id) is not None:
                    self.pipeline.transactions.delete(txn, "tickets", target_id)
                    mutations.append(
                        {
                            "trace_id": trace_id,
                            "op": "DELETE",
                            "table": "tickets",
                            "key": target_id,
                            "summary": f"Removed ticket {target_id}",
                        }
                    )
                    self.runtime.ticket_vectors.delete(target_id)
                if self.pipeline.transactions.read(txn, "ticket_labels", target_id) is not None:
                    self.pipeline.transactions.delete(txn, "ticket_labels", target_id)
                    mutations.append(
                        {
                            "trace_id": trace_id,
                            "op": "DELETE",
                            "table": "ticket_labels",
                            "key": target_id,
                            "summary": f"Removed label for {target_id}",
                        }
                    )
                is_escalated = False
            else:
                existing_ticket = self.pipeline.transactions.read(txn, "tickets", target_id)
                if existing_ticket is None:
                    new_ticket = {
                        "ticket_id": target_id,
                        "customer_id": "CUST-LIVE-WEB",
                        "created_at": now_iso,
                        "channel": "web_chat",
                        "language": "ar"
                        if any("\u0600" <= ch <= "\u06ff" for ch in user_query)
                        else "en",
                        "product": decision.category,
                        "priority": decision.priority,
                        "subject": user_query[:80],
                        "message": user_query,
                    }
                    self.pipeline.transactions.insert(txn, "tickets", new_ticket)
                    mutations.append(
                        {
                            "trace_id": trace_id,
                            "op": "INSERT",
                            "table": "tickets",
                            "key": target_id,
                            "summary": f"priority={decision.priority}, subject={user_query[:48]}",
                        }
                    )
                    self.runtime.ticket_vectors.upsert(
                        target_id,
                        query_vec,
                        {
                            "ticket_id": target_id,
                            "customer_id": "CUST-LIVE-WEB",
                            "created_at": now_iso,
                        },
                    )

                existing_label = self.pipeline.transactions.read(txn, "ticket_labels", target_id)
                is_escalated = decision.db_action == "escalate_ticket"
                label_row = {
                    "ticket_id": target_id,
                    "category": decision.category,
                    "intent": decision.db_action,
                    "sentiment": "negative" if is_escalated else "neutral",
                    "resolution_time_hours": 0.0,
                    "is_escalated": is_escalated,
                }
                if existing_label is None:
                    self.pipeline.transactions.insert(txn, "ticket_labels", label_row)
                    mutations.append(
                        {
                            "trace_id": trace_id,
                            "op": "INSERT",
                            "table": "ticket_labels",
                            "key": target_id,
                            "summary": f"category={decision.category}, escalated={is_escalated}",
                        }
                    )
                else:
                    self.pipeline.transactions.update(txn, "ticket_labels", target_id, label_row)
                    mutations.append(
                        {
                            "trace_id": trace_id,
                            "op": "UPDATE",
                            "table": "ticket_labels",
                            "key": target_id,
                            "summary": f"category={decision.category}, escalated={is_escalated}",
                        }
                    )

            action_id = f"ACT-{trace_id}"
            action_row = {
                "action_id": action_id,
                "ticket_id": target_id,
                "action_type": decision.db_action,
                "category": decision.category,
                "cited_article_id": decision.cited_article_id,
                "confidence": 0.9 if not decision.fallback_used else 0.65,
                "needs_human_review": is_escalated,
                "rationale": decision.rationale[:240],
                "created_at": now_iso,
            }
            self.pipeline.transactions.insert(txn, "agent_actions", action_row)
            mutations.append(
                {
                    "trace_id": trace_id,
                    "op": "INSERT",
                    "table": "agent_actions",
                    "key": action_id,
                    "summary": f"action={decision.db_action}, ticket={target_id}",
                }
            )

            event_id = f"EVT-{trace_id}"
            event_row = {
                "event_id": event_id,
                "ticket_id": target_id,
                "stage": "live_agent",
                "actor": decision.resolved_model[:40],
                "payload_summary": json.dumps(
                    {
                        "db_action": decision.db_action,
                        "should_reply": decision.should_reply,
                        "cited": decision.cited_article_id,
                    }
                ),
                "created_at": now_iso,
            }
            self.pipeline.transactions.insert(txn, "ticket_events", event_row)
            mutations.append(
                {
                    "trace_id": trace_id,
                    "op": "INSERT",
                    "table": "ticket_events",
                    "key": event_id,
                    "summary": f"stage=live_agent, ticket={target_id}",
                }
            )

        for mut in mutations:
            self._mutations.appendleft(mut)
            self.bus.publish("db_mutation", mut)

        return target_id, mutations
