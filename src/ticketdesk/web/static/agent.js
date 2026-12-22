"use strict";

const PHASE_DEFS = [
  { key: "openrouter_plan", label: "1. OpenRouter Intent" },
  { key: "embedding", label: "2. Embedding" },
  { key: "vector_search", label: "3. Vector Search" },
  { key: "db_read", label: "4. dbcore Read" },
  { key: "openrouter_decision", label: "5. OpenRouter Decision" },
  { key: "db_write", label: "6. dbcore ACID Write" },
];

const form = document.getElementById("query-form");
const queryInput = document.getElementById("query-input");
const vectorMode = document.getElementById("vector-mode");
const nprobeInput = document.getElementById("nprobe-input");
const modelSelect = document.getElementById("model-select");
const twoCallMode = document.getElementById("two-call-mode");
const submitBtn = document.getElementById("submit-btn");
const formStatus = document.getElementById("form-status");
const timeline = document.getElementById("timeline");
const emptyState = document.getElementById("empty-state");
const historyCount = document.getElementById("history-count");
const keyStatus = document.getElementById("key-status");
const sseStatus = document.getElementById("sse-status");
const liveStepper = document.getElementById("live-stepper");
const stepperTitle = document.getElementById("stepper-title");
const stepperTimer = document.getElementById("stepper-timer");
const stepperGrid = document.getElementById("stepper-grid");

let renderedTraceIds = new Set();
let activeStartMs = 0;
let timerHandle = null;
let stepState = {};

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function fmtMs(ms) {
  const val = Number(ms) || 0;
  if (val >= 1000) return `${(val / 1000).toFixed(2)} s`;
  return `${val.toFixed(1)} ms`;
}

function renderStepper() {
  stepperGrid.replaceChildren();
  PHASE_DEFS.forEach((def) => {
    const st = stepState[def.key] || { status: "pending", ms: null };
    const pill = el("div", `step-pill ${st.status}`);
    const top = el("div", "step-top");
    top.appendChild(el("span", "", def.label));
    if (st.status === "running") {
      const badge = el("span", "mono", "live");
      top.appendChild(badge);
    } else if (st.ms !== null) {
      top.appendChild(el("span", "mono", fmtMs(st.ms)));
    } else {
      top.appendChild(el("span", "muted mono", "wait"));
    }
    pill.appendChild(top);
    pill.appendChild(el("div", "muted mono", st.note || st.status));
    stepperGrid.appendChild(pill);
  });
}

function startLiveStepper(label) {
  stepState = {};
  liveStepper.hidden = false;
  stepperTitle.textContent = label;
  activeStartMs = performance.now();
  renderStepper();
  if (timerHandle) clearInterval(timerHandle);
  timerHandle = setInterval(() => {
    const elapsed = (performance.now() - activeStartMs) / 1000;
    stepperTimer.textContent = `${elapsed.toFixed(1)} s`;
  }, 100);
}

function stopLiveStepper() {
  if (timerHandle) {
    clearInterval(timerHandle);
    timerHandle = null;
  }
  liveStepper.hidden = true;
}

function renderExchange(trace) {
  if (renderedTraceIds.has(trace.trace_id)) return;
  renderedTraceIds.add(trace.trace_id);
  if (emptyState && emptyState.parentNode) emptyState.remove();
  historyCount.textContent = `${renderedTraceIds.size} ${renderedTraceIds.size === 1 ? "query" : "queries"}`;

  const card = el("article", "exchange");
  const header = el("div", "exchange-header");
  header.appendChild(el("strong", "mono", `Query #${trace.trace_id}`));

  const badges = el("div", "status-group");
  badges.appendChild(
    el(
      "span",
      `pill ${trace.should_reply ? "ok" : "warn"}`,
      trace.should_reply ? "Replied" : "No reply sent",
    ),
  );
  badges.appendChild(
    el(
      "span",
      `pill ${trace.db_action === "none" ? "" : "ok"}`,
      trace.db_action === "none" ? "DB: read-only" : `DB: ${trace.db_action}`,
    ),
  );
  badges.appendChild(el("span", "pill mono", fmtMs(trace.total_ms)));
  badges.appendChild(
    el("span", `pill mono ${trace.fallback_used ? "warn" : ""}`, trace.resolved_model),
  );
  header.appendChild(badges);
  card.appendChild(header);

  card.appendChild(el("div", "user-bubble", `User: ${trace.query}`));

  // Customer-facing reply cleanly separated from internal trace metadata
  const replyBox = el("div", `reply-box ${trace.should_reply ? "" : "silent"}`);
  if (trace.should_reply && trace.reply_text) {
    replyBox.appendChild(el("div", "", trace.reply_text));
  } else {
    replyBox.appendChild(
      el("div", "muted", "Agent intentionally chose not to send a customer reply."),
    );
  }
  card.appendChild(replyBox);

  // Internal agent & DB metadata strip
  const internals = el("div", "internals-strip");
  internals.appendChild(el("span", "", `Rationale: ${trace.rationale}`));
  if (trace.target_ticket_id) {
    internals.appendChild(el("span", "pill mono", `Ticket: ${trace.target_ticket_id}`));
  }
  if (trace.cited_article_id) {
    const kbHit = (trace.kb_hits || []).find((k) => k.article_id === trace.cited_article_id);
    if (kbHit) {
      const details = document.createElement("details");
      const summary = el("summary", "mono", `Cited KB: ${kbHit.article_id} (${kbHit.score})`);
      details.appendChild(summary);
      details.appendChild(el("p", "muted", `${kbHit.title}: ${kbHit.body}`));
      internals.appendChild(details);
    } else {
      internals.appendChild(el("span", "pill mono", `Cited KB: ${trace.cited_article_id}`));
    }
  }
  const mutLink = el("a", "btn sm", `View ${trace.mutations.length} DB mutation(s) in Monitor`);
  mutLink.href = "/monitor";
  mutLink.target = "_blank";
  mutLink.rel = "noopener";
  internals.appendChild(mutLink);
  card.appendChild(internals);

  // Visual proportional phase bar (balanced log scale so fast DB phases stay visible)
  const miniBar = el("div", "mini-bar");
  const weights = trace.phases.map((p) => Math.log10(1 + Math.max(0.05, Number(p.duration_ms) || 0)));
  const totalW = weights.reduce((a, b) => a + b, 0) || 1;
  const legend = el("div", "legend-row");
  trace.phases.forEach((p, idx) => {
    const seg = el("div", `mini-seg p-${p.phase}`);
    seg.style.width = `${(weights[idx] / totalW) * 100}%`;
    seg.title = `${p.label}: ${fmtMs(p.duration_ms)} (${p.status})`;
    miniBar.appendChild(seg);

    const item = el("span", "legend-item mono");
    item.appendChild(el("span", `swatch p-${p.phase}`));
    item.appendChild(document.createTextNode(`${p.label}: ${fmtMs(p.duration_ms)}`));
    legend.appendChild(item);
  });
  card.appendChild(miniBar);
  card.appendChild(legend);

  timeline.prepend(card);
}

function connectSSE() {
  const es = new EventSource("/api/events");
  es.onopen = () => {
    sseStatus.replaceChildren(el("span", "dot"), document.createTextNode("SSE Live"));
    sseStatus.className = "pill ok";
  };
  es.onerror = () => {
    sseStatus.replaceChildren(el("span", "dot pulse"), document.createTextNode("SSE Reconnecting"));
    sseStatus.className = "pill warn";
  };

  es.addEventListener("snapshot", (ev) => {
    const state = JSON.parse(ev.data);
    if (state.openrouter_configured) {
      keyStatus.textContent = `OpenRouter: ${state.default_model}`;
      keyStatus.className = "pill ok";
    } else {
      keyStatus.textContent = "openrouterKey missing (fallback)";
      keyStatus.className = "pill warn";
    }
    if (Array.isArray(state.recent_traces)) {
      [...state.recent_traces].reverse().forEach(renderExchange);
    }
  });

  es.addEventListener("query_started", (ev) => {
    const msg = JSON.parse(ev.data).data;
    startLiveStepper(`Running #${msg.trace_id} (${msg.vector_mode}): ${msg.query.slice(0, 72)}`);
  });

  es.addEventListener("phase_started", (ev) => {
    const msg = JSON.parse(ev.data).data;
    stepState[msg.phase] = { status: "running", ms: null, note: "executing..." };
    renderStepper();
  });

  es.addEventListener("phase_complete", (ev) => {
    const p = JSON.parse(ev.data).data.phase;
    stepState[p.phase] = {
      status: p.status === "skipped" ? "skipped" : "done",
      ms: p.duration_ms,
      note: p.detail && p.detail.model ? p.detail.model : p.status,
    };
    renderStepper();
  });

  es.addEventListener("trace_complete", (ev) => {
    const t = JSON.parse(ev.data).data.trace;
    stopLiveStepper();
    renderExchange(t);
  });
}

document.querySelectorAll(".chip-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    queryInput.value = btn.dataset.prompt || "";
    queryInput.setAttribute("aria-invalid", "false");
    queryInput.focus();
  });
});

queryInput.addEventListener("input", () => {
  queryInput.setCustomValidity("");
  queryInput.setAttribute("aria-invalid", "false");
});

queryInput.addEventListener("keydown", (e) => {
  if (e.isComposing) return;
  if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) {
    e.preventDefault();
    form.requestSubmit();
  }
});

form.addEventListener("submit", async (e) => {
  e.preventDefault();
  const query = queryInput.value.trim();
  if (!query) {
    queryInput.setCustomValidity("Please enter a query or customer message.");
    queryInput.setAttribute("aria-invalid", "true");
    queryInput.reportValidity();
    queryInput.focus();
    return;
  }

  submitBtn.disabled = true;
  submitBtn.textContent = "Running...";
  formStatus.textContent = "Streaming live progress below...";
  startLiveStepper(`Submitting: ${query.slice(0, 72)}`);
  try {
    const resp = await fetch("/api/query", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        query,
        vector_mode: vectorMode.value,
        nprobe: Number(nprobeInput.value) || 4,
        model: modelSelect.value,
        two_call_mode: twoCallMode.checked,
      }),
    });
    const data = await resp.json();
    if (!resp.ok) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    stopLiveStepper();
    renderExchange(data);
    queryInput.value = "";
    formStatus.textContent = `Completed #${data.trace_id} in ${fmtMs(data.total_ms)} (${data.db_action}).`;
  } catch (err) {
    stopLiveStepper();
    formStatus.textContent = `Error: ${err.message}`;
  } finally {
    submitBtn.disabled = false;
    submitBtn.textContent = "Send to Agent";
  }
});

connectSSE();
