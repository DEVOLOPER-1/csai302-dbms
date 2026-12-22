"""OpenRouter free-model client for the live TicketDesk agent.

Reads ``openrouterKey`` from ``.env`` (or process environment), calls OpenRouter's
OpenAI-compatible chat completions endpoint with automatic free-model fallback,
and falls back to deterministic local rules when offline or rate-limited.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ticketdesk.schema import EVA_PROFILE

OPENROUTER_CHAT_URL = "https://openrouter.ai/api/v1/chat/completions"

FREE_MODEL_CHAIN: tuple[str, ...] = (
    "nvidia/nemotron-3.5-lightning:free",
    "nvidia/nemotron-3.5-super-vl:free",
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
    "google/gemma-4-26b-a4b-it:free",
    "google/gemma-4-31b-it:free",
    "openrouter/free",
)

JSON_MODE_MODELS = frozenset(
    {
        "nvidia/nemotron-3.5-super-vl:free",
        "google/gemma-4-26b-a4b-it:free",
        "google/gemma-4-31b-it:free",
    }
)

VALID_DB_ACTIONS = frozenset(
    {
        "none",
        "create_ticket",
        "reply_ticket",
        "escalate_ticket",
        "reassign_ticket",
        "close_ticket",
        "delete_ticket",
    }
)


def load_openrouter_key(env_path: Path | None = None) -> str | None:
    """Return ``openrouterKey`` from environment variables or a local ``.env`` file."""
    env_val = os.environ.get("openrouterKey") or os.environ.get("OPENROUTER_API_KEY")  # noqa: SIM112
    if env_val and env_val.strip():
        return env_val.strip()

    candidates = [env_path] if env_path is not None else [Path.cwd() / ".env", Path(".env")]
    for candidate in candidates:
        if candidate is None or not candidate.is_file():
            continue
        for raw_line in candidate.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key.strip() in {"openrouterKey", "OPENROUTER_API_KEY"}:
                cleaned = value.strip().strip('"').strip("'")
                if cleaned:
                    return cleaned
    return None


def _extract_json_object(text: str) -> dict[str, Any]:
    """Parse a JSON object from raw text or a fenced markdown block."""
    cleaned = text.strip()
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, re.DOTALL)
    if fence_match:
        cleaned = fence_match.group(1)
    else:
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end != -1 and end > start:
            cleaned = cleaned[start : end + 1]
    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("Expected JSON object from OpenRouter response")
    return parsed


def _heuristic_category(text: str) -> str:
    lowered = text.lower()
    rules = {
        "billing": ("refund", "payment", "invoice", "charge", "charged", "فاتورة", "استرجاع"),
        "account": ("password", "login", "account", "locked", "حساب", "كلمة المرور"),
        "logistics": ("delivery", "delayed", "shipping", "order", "package", "شحن", "توصيل"),
        "marketing": ("promo", "discount", "coupon", "offer", "خصم", "كوبون"),
    }
    for name, keywords in rules.items():
        if any(word in lowered for word in keywords):
            return name
    return "product"


def _extract_ticket_id(text: str) -> str | None:
    match = re.search(r"\b((?:TKT|LIVE|EVA)[-_][A-Za-z0-9_-]+)\b", text, re.IGNORECASE)
    return match.group(1) if match else None


@dataclass(frozen=True)
class IntentPlan:
    """Phase 1 routing plan produced before querying dbcore."""

    needs_db_read: bool
    needs_vector_search: bool
    ticket_id_hint: str | None
    category_hint: str
    search_query: str
    likely_write_intent: bool
    latency_ms: float
    resolved_model: str
    prompt_tokens: int
    completion_tokens: int
    fallback_used: bool
    error: str | None = None


@dataclass(frozen=True)
class AgentDecision:
    """Phase 5 grounded decision on whether to reply and/or mutate dbcore."""

    should_reply: bool
    reply_text: str | None
    db_action: str
    target_ticket_id: str | None
    category: str
    priority: str
    cited_article_id: str | None
    rationale: str
    latency_ms: float
    resolved_model: str
    prompt_tokens: int
    completion_tokens: int
    fallback_used: bool
    error: str | None = None


class OpenRouterClient:
    """Thin stdlib HTTP client for OpenRouter free models with deterministic fallback."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        default_model: str = "nvidia/nemotron-3.5-lightning:free",
        timeout_seconds: float = 25.0,
        env_path: Path | None = None,
    ) -> None:
        self.api_key = api_key if api_key is not None else load_openrouter_key(env_path)
        self.default_model = default_model
        self.timeout_seconds = timeout_seconds

    def _model_candidates(self, requested: str | None) -> list[str]:
        ordered: list[str] = []
        for candidate in (requested, self.default_model, *FREE_MODEL_CHAIN):
            if candidate and candidate not in ordered:
                ordered.append(candidate)
        return ordered

    def _chat_json(
        self,
        system_prompt: str,
        user_prompt: str,
        *,
        model: str | None = None,
    ) -> tuple[dict[str, Any], str, int, int, float]:
        if not self.api_key:
            raise RuntimeError("openrouterKey not configured in environment or .env")

        last_error: Exception | None = None
        start_ns = time.perf_counter_ns()
        for candidate in self._model_candidates(model):
            payload: dict[str, Any] = {
                "model": candidate,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                "temperature": 0.1,
                "max_tokens": 1024,
                "reasoning": {"enabled": False},
            }
            if candidate in JSON_MODE_MODELS:
                payload["response_format"] = {"type": "json_object"}
            req = urllib.request.Request(
                OPENROUTER_CHAT_URL,
                data=json.dumps(payload).encode("utf-8"),
                headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "Content-Type": "application/json",
                    "HTTP-Referer": "https://github.com/DEVOLOPER-1/csai302-dbms",
                    "X-Title": "csai302-dbms TicketDesk Live Agent",
                },
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                    raw = json.loads(resp.read().decode("utf-8"))
                elapsed_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0
                choices = raw.get("choices") or []
                if not choices:
                    raise RuntimeError("OpenRouter returned no choices")
                content = str(choices[0].get("message", {}).get("content", ""))
                parsed = _extract_json_object(content)
                usage = raw.get("usage") or {}
                resolved = str(raw.get("model") or candidate)
                return (
                    parsed,
                    resolved,
                    int(usage.get("prompt_tokens") or 0),
                    int(usage.get("completion_tokens") or 0),
                    elapsed_ms,
                )
            except urllib.error.HTTPError as exc:
                last_error = exc
                if exc.code in {400, 404, 429, 500, 502, 503, 504}:
                    continue
                break
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
                last_error = exc
                continue
        raise RuntimeError(f"OpenRouter request failed: {last_error}")

    def plan_query(self, user_query: str, *, model: str | None = None) -> IntentPlan:
        """Phase 1: ask OpenRouter how to route the query into dbcore and vector search."""
        system = (
            "You are a routing planner for the TicketDesk support DBMS. "
            "Respond ONLY with a single JSON object with keys: "
            "needs_db_read (bool), needs_vector_search (bool), ticket_id_hint (string or null), "
            "category_hint (one of billing, account, logistics, marketing, product), "
            "search_query (short string for KB retrieval), likely_write_intent (bool)."
        )
        t0 = time.perf_counter_ns()
        try:
            data, resolved, p_tok, c_tok, elapsed_ms = self._chat_json(
                system, f"User query: {user_query}", model=model
            )
            category = str(data.get("category_hint") or _heuristic_category(user_query)).lower()
            if category not in EVA_PROFILE.categories:
                category = _heuristic_category(user_query)
            ticket_hint = data.get("ticket_id_hint")
            return IntentPlan(
                needs_db_read=bool(data.get("needs_db_read", True)),
                needs_vector_search=bool(data.get("needs_vector_search", True)),
                ticket_id_hint=str(ticket_hint) if ticket_hint else _extract_ticket_id(user_query),
                category_hint=category,
                search_query=str(data.get("search_query") or user_query),
                likely_write_intent=bool(data.get("likely_write_intent", False)),
                latency_ms=round(elapsed_ms, 3),
                resolved_model=resolved,
                prompt_tokens=p_tok,
                completion_tokens=c_tok,
                fallback_used=False,
            )
        except Exception as exc:
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            lowered = user_query.lower()
            write_words = (
                "escalate",
                "create",
                "open ticket",
                "close",
                "reassign",
                "refund",
                "broken",
                "damaged",
                "delayed",
                "missing",
                "urgent",
                "شكوى",
                "استرجاع",
            )
            return IntentPlan(
                needs_db_read=True,
                needs_vector_search=True,
                ticket_id_hint=_extract_ticket_id(user_query),
                category_hint=_heuristic_category(user_query),
                search_query=user_query,
                likely_write_intent=any(w in lowered for w in write_words),
                latency_ms=round(elapsed_ms, 3),
                resolved_model="local-heuristic-fallback",
                prompt_tokens=0,
                completion_tokens=0,
                fallback_used=True,
                error=str(exc),
            )

    def decide_action(
        self,
        user_query: str,
        db_context: Mapping[str, Any],
        kb_hits: Sequence[Mapping[str, Any]],
        *,
        model: str | None = None,
    ) -> AgentDecision:
        """Phase 5: decide whether to reply and/or apply a dbcore mutation."""
        system = (
            "You are the EVA Pharma TicketDesk support agent backed by a custom DBMS (dbcore). "
            "Given the user query, database context, and retrieved KB articles, decide BOTH: "
            "(1) whether to reply to the user (should_reply: bool; set false for spam, "
            "silent internal logging, or unactionable noise), and "
            "(2) what DB action to take (db_action: one of none, create_ticket, reply_ticket, "
            "escalate_ticket, reassign_ticket, close_ticket, delete_ticket). "
            "Use create_ticket when the user asks to open a ticket or place an order/request. "
            "Use delete_ticket when the user asks to remove or delete an existing ticket ID. "
            "Use db_action='none' for read-only questions or general policy inquiries. "
            "Respond ONLY with a single JSON object containing keys: "
            "should_reply (bool), reply_text (string or null), db_action (string), "
            "target_ticket_id (string or null), "
            "category (billing|account|logistics|marketing|product), "
            "priority (low|medium|high), cited_article_id (string or null), rationale (string)."
        )
        compact_kb = [
            {
                "article_id": hit.get("article_id"),
                "title": hit.get("title"),
                "score": hit.get("score"),
                "snippet": str(hit.get("body", ""))[:240],
            }
            for hit in kb_hits[:3]
        ]
        user_prompt = json.dumps(
            {
                "user_query": user_query,
                "db_context": db_context,
                "kb_hits": compact_kb,
            },
            ensure_ascii=False,
        )
        t0 = time.perf_counter_ns()
        try:
            data, resolved, p_tok, c_tok, elapsed_ms = self._chat_json(
                system, user_prompt, model=model
            )
            action = str(data.get("db_action") or "none").lower()
            if action not in VALID_DB_ACTIONS:
                action = "none"
            category = str(data.get("category") or _heuristic_category(user_query)).lower()
            if category not in EVA_PROFILE.categories:
                category = _heuristic_category(user_query)
            priority = str(data.get("priority") or "medium").lower()
            if priority not in EVA_PROFILE.priorities:
                priority = "medium"
            should_reply = bool(data.get("should_reply", True))
            reply_text = (
                str(data["reply_text"]) if (should_reply and data.get("reply_text")) else None
            )
            cited = data.get("cited_article_id")
            if not cited and compact_kb:
                cited = compact_kb[0].get("article_id")
            target_id = data.get("target_ticket_id") or db_context.get("matched_ticket_id")
            return AgentDecision(
                should_reply=should_reply,
                reply_text=reply_text,
                db_action=action,
                target_ticket_id=str(target_id) if target_id else None,
                category=category,
                priority=priority,
                cited_article_id=str(cited) if cited else None,
                rationale=str(data.get("rationale") or "OpenRouter decision"),
                latency_ms=round(elapsed_ms, 3),
                resolved_model=resolved,
                prompt_tokens=p_tok,
                completion_tokens=c_tok,
                fallback_used=False,
            )
        except Exception as exc:
            elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
            return self._fallback_decision(user_query, db_context, compact_kb, elapsed_ms, str(exc))

    def _fallback_decision(
        self,
        user_query: str,
        db_context: Mapping[str, Any],
        compact_kb: Sequence[Mapping[str, Any]],
        elapsed_ms: float,
        error: str,
    ) -> AgentDecision:
        lowered = user_query.lower().strip()
        category = _heuristic_category(user_query)
        cited = str(compact_kb[0]["article_id"]) if compact_kb else None
        matched_id = db_context.get("matched_ticket_id")

        if not lowered or "ignore" in lowered or "spam" in lowered or "silent" in lowered:
            return AgentDecision(
                should_reply=False,
                reply_text=None,
                db_action="none",
                target_ticket_id=str(matched_id) if matched_id else None,
                category=category,
                priority="low",
                cited_article_id=None,
                rationale="Fallback: silent ignore (no reply and no DB write).",
                latency_ms=round(elapsed_ms, 3),
                resolved_model="local-heuristic-fallback",
                prompt_tokens=0,
                completion_tokens=0,
                fallback_used=True,
                error=error,
            )

        if "escalate" in lowered or "urgent" in lowered or "fraud" in lowered:
            action = "escalate_ticket"
            priority = "high"
        elif "close" in lowered and matched_id:
            action = "close_ticket"
            priority = "low"
        elif "reassign" in lowered and matched_id:
            action = "reassign_ticket"
            priority = "medium"
        elif any(w in lowered for w in ("create", "new ticket", "broken", "refund", "delayed")):
            action = "create_ticket" if not matched_id else "reply_ticket"
            priority = "high" if "refund" in lowered else "medium"
        else:
            action = "none"
            priority = "low"

        snippet = str(compact_kb[0].get("snippet", "")) if compact_kb else ""
        reply = (
            f"Based on {cited or 'our support records'}: {snippet}"
            if snippet
            else "I checked the database and logged the result."
        )
        return AgentDecision(
            should_reply=True,
            reply_text=reply,
            db_action=action,
            target_ticket_id=str(matched_id) if matched_id else None,
            category=category,
            priority=priority,
            cited_article_id=cited,
            rationale=f"Fallback rule selected db_action={action} (OpenRouter unavailable).",
            latency_ms=round(elapsed_ms, 3),
            resolved_model="local-heuristic-fallback",
            prompt_tokens=0,
            completion_tokens=0,
            fallback_used=True,
            error=error,
        )
