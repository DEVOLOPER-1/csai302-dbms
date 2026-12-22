"""Integration tests for the live Dual-UI web server, SSE bus, and OpenRouter agent."""

from __future__ import annotations

import json
import threading
import urllib.request
from pathlib import Path

from ticketdesk.agent.openrouter import (
    AgentDecision,
    IntentPlan,
    OpenRouterClient,
    load_openrouter_key,
)
from ticketdesk.web.engine import LiveTicketDeskEngine
from ticketdesk.web.server import create_server


class _StubOpenRouterClient(OpenRouterClient):
    """Deterministic OpenRouter test double exercising reply/no-reply and DB write/no-write."""

    def __init__(self) -> None:
        super().__init__(api_key="test-key", default_model="openrouter/free")

    def plan_query(self, user_query: str, *, model: str | None = None) -> IntentPlan:
        return IntentPlan(
            needs_db_read=True,
            needs_vector_search=True,
            ticket_id_hint=None,
            category_hint="billing",
            search_query=user_query,
            likely_write_intent="escalate" in user_query.lower(),
            latency_ms=12.5,
            resolved_model=model or "openrouter/free",
            prompt_tokens=20,
            completion_tokens=15,
            fallback_used=False,
        )

    def decide_action(
        self,
        user_query: str,
        db_context,
        kb_hits,
        *,
        model: str | None = None,
    ) -> AgentDecision:
        lowered = user_query.lower()
        cited = str(kb_hits[0]["article_id"]) if kb_hits else None
        if "silent escalate" in lowered:
            return AgentDecision(
                should_reply=False,
                reply_text=None,
                db_action="escalate_ticket",
                target_ticket_id=None,
                category="billing",
                priority="high",
                cited_article_id=cited,
                rationale="Silent escalation logged to dbcore without replying.",
                latency_ms=18.2,
                resolved_model=model or "openrouter/free",
                prompt_tokens=40,
                completion_tokens=22,
                fallback_used=False,
            )
        return AgentDecision(
            should_reply=True,
            reply_text="Refunds are processed within 5 business days.",
            db_action="none",
            target_ticket_id=None,
            category="billing",
            priority="low",
            cited_article_id=cited,
            rationale="Read-only policy answer; no DB mutation required.",
            latency_ms=14.0,
            resolved_model=model or "openrouter/free",
            prompt_tokens=35,
            completion_tokens=18,
            fallback_used=False,
        )


def test_load_openrouter_key_from_dotenv(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("openrouterKey", raising=False)
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text('# comment\nopenrouterKey="sk-or-test-123"\n', encoding="utf-8")
    assert load_openrouter_key(env_file) == "sk-or-test-123"


def test_live_engine_read_only_and_silent_mutation_emit_sse(tmp_path: Path) -> None:
    engine = LiveTicketDeskEngine(
        tmp_path / "db",
        eva_source=Path("data"),
        openrouter_client=_StubOpenRouterClient(),
        auto_load_eva=False,
    )
    sub = engine.bus.subscribe()
    try:
        # 1. Read-only query: replies, 0 DB mutations
        ro_trace = engine.handle_query("What is the refund policy?", vector_mode="exact")
        assert ro_trace["should_reply"] is True
        assert ro_trace["db_action"] == "none"
        assert ro_trace["mutations"] == []
        assert len(ro_trace["phases"]) == 6
        assert ro_trace["phases"][0]["phase"] == "openrouter_plan"
        assert ro_trace["phases"][-1]["status"] == "skipped"

        # 2. Silent escalate query: no reply, 4 DB mutations (tickets, labels, actions, events)
        mut_trace = engine.handle_query(
            "silent escalate double charge on invoice", vector_mode="ivf_flat", nprobe=4
        )
        assert mut_trace["should_reply"] is False
        assert mut_trace["reply_text"] is None
        assert mut_trace["db_action"] == "escalate_ticket"
        assert len(mut_trace["mutations"]) == 4
        assert mut_trace["phases"][-1]["status"] == "committed"

        # Verify persisted rows in dbcore
        actions = engine.read_table("agent_actions", limit=10)
        assert len(actions) == 1
        assert actions[0]["action_type"] == "escalate_ticket"
        tickets = engine.read_table("tickets", limit=10)
        assert len(tickets) == 1

        # Verify SSE events were emitted
        messages: list[dict] = []
        while not sub.empty():
            messages.append(sub.get_nowait())
        events = [msg["event"] for msg in messages]
        assert "query_started" in events
        assert "phase_started" in events
        assert "phase_complete" in events
        assert "db_mutation" in events
        assert "trace_complete" in events

        trace_completes = [msg["data"] for msg in messages if msg["event"] == "trace_complete"]
        assert len(trace_completes) == 2
        ro_vectors = trace_completes[0]["snapshot"]["vectors"]
        mut_vectors = trace_completes[1]["snapshot"]["vectors"]
        assert ro_vectors["ticket_vectors"] == 0
        assert mut_vectors["ticket_vectors"] == 1
        assert mut_vectors["kb_vectors"] == ro_vectors["kb_vectors"]
        assert mut_vectors["ivf_nlist"] == engine.kb_ivf.nlist
        snap = engine.snapshot()
        assert snap["pool"]["wal_durable_lsn"] > 0
        for row in snap["rolling_benchmarks"]:
            assert row["p95_ms"] >= row["median_ms"]
    finally:
        engine.bus.unsubscribe(sub)
        engine.close()


def test_dual_ui_http_endpoints(tmp_path: Path) -> None:
    engine = LiveTicketDeskEngine(
        tmp_path / "db",
        eva_source=Path("data"),
        openrouter_client=_StubOpenRouterClient(),
        auto_load_eva=False,
    )
    server = create_server(engine, host="127.0.0.1", port=0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        with urllib.request.urlopen(f"{base}/") as resp:
            assert resp.status == 200
            html1 = resp.read().decode("utf-8")
            assert "Agent Console" in html1

        with urllib.request.urlopen(f"{base}/monitor") as resp:
            assert resp.status == 200
            html2 = resp.read().decode("utf-8")
            assert "Live DB &amp; Benchmark Monitor" in html2

        with urllib.request.urlopen(f"{base}/favicon.ico") as resp:
            assert resp.status == 204

        with urllib.request.urlopen(f"{base}/api/state") as resp:
            state = json.loads(resp.read().decode("utf-8"))
            assert state["openrouter_configured"] is True
            assert "pool" in state

        req = urllib.request.Request(
            f"{base}/api/query",
            data=json.dumps(
                {"query": "silent escalate billing issue", "two_call_mode": True}
            ).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req) as resp:
            trace = json.loads(resp.read().decode("utf-8"))
            assert trace["db_action"] == "escalate_ticket"
            assert trace["should_reply"] is False

        with urllib.request.urlopen(f"{base}/api/tables/agent_actions?limit=5") as resp:
            table_data = json.loads(resp.read().decode("utf-8"))
            assert len(table_data["rows"]) == 1
    finally:
        server.shutdown()
        server.server_close()
        engine.close()
