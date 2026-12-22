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
const optionsSummary = document.getElementById("options-summary");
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

const renderedTraceIds = new Set();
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

function syncOptionsSummary() {
  const vec = vectorMode.value === "ivf_flat" ? `IVF-Flat (nprobe=${nprobeInput.value})` : "Exact Top-K";
  const calls = twoCallMode.checked ? "2-phase" : "1-call";
  optionsSummary.textContent = `${vec} · ${modelSelect.value} · ${calls}`;
}

function renderStepper() {
  stepperGrid.replaceChildren();
  PHASE_DEFS.forEach((def) => {
    const st = stepState[def.key] || { status: "pending", ms: null };
    const pill = el("div", `step-pill ${st.status}`);
    const top = el("div", "step-top");
    top.appendChild(el("span", "", def.label));
    if (st.status === "running") {
      top.appendChild(el("span", "mono", "live"));
    } else if (st.ms !== null) {
      top.appendChild(el("span", "mono", fmtMs(st.ms)));
    } else {
      top.appendChild(el("span", "step-note mono", "wait"));
    }
    pill.appendChild(top);
    pill.appendChild(el("div", "step-note mono", st.note || st.status));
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
    stepperTimer.replaceChildren(el("span", "dot pulse"), document.createTextNode(`${elapsed.toFixed(1)} s`));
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
  const top = el("div", "exchange-top");
  top.appendChild(el("strong", "mono", `Query #${trace.trace_id}`));

  const badges = el("div", "topbar-right");
  badges.appendChild(
    el("span", `tag ${trace.should_reply ? "ok" : "gold"}`, trace.should_reply ? "Replied" : "No reply sent"),
  );
  badges.appendChild(
    el("span", `tag ${trace.db_action === "none" ? "" : "dark"}`, trace.db_action === "none" ? "DB: read-only" : `DB: ${trace.db_action}`),
  );
  badges.appendChild(el("span", "tag mono", fmtMs(trace.total_ms)));
  badges.appendChild(el("span", `tag mono ${trace.fallback_used ? "gold" : ""}`, trace.resolved_model));
  top.appendChild(badges);
  card.appendChild(top);

  const body = el("div", "exchange-body");
  const userLine = el("div", "user-line");
  userLine.appendChild(el("strong", "", "Customer: "));
  userLine.appendChild(document.createTextNode(trace.query));
  body.appendChild(userLine);

  const replyBox = el("div", `reply-box ${trace.should_reply ? "" : "silent"}`);
  if (trace.should_reply && trace.reply_text) {
    replyBox.appendChild(el("div", "", trace.reply_text));
  } else {
    replyBox.appendChild(el("div", "", "Agent intentionally chose not to send a customer reply."));
  }
  body.appendChild(replyBox);

  const internals = el("div", "internals-strip");
  internals.appendChild(el("span", "muted", `Rationale: ${trace.rationale}`));
  if (trace.target_ticket_id) {
    internals.appendChild(el("span", "tag mono", `Ticket: ${trace.target_ticket_id}`));
  }
  if (trace.cited_article_id) {
    const kbHit = (trace.kb_hits || []).find((k) => k.article_id === trace.cited_article_id);
    if (kbHit) {
      const details = el("details", "kb-details");
      details.appendChild(el("summary", "mono", `Cited KB: ${kbHit.article_id} (${kbHit.score})`));
      details.appendChild(el("p", "muted", `${kbHit.title}: ${kbHit.body}`));
      internals.appendChild(details);
    } else {
      internals.appendChild(el("span", "tag mono", `Cited KB: ${trace.cited_article_id}`));
    }
  }
  const mutLink = el("a", "btn sm", `Inspect ${trace.mutations.length} DB mutation(s) in Monitor`);
  mutLink.href = "/monitor";
  mutLink.target = "_blank";
  mutLink.rel = "noopener";
  internals.appendChild(mutLink);
  body.appendChild(internals);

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
  body.appendChild(miniBar);
  body.appendChild(legend);

  card.appendChild(body);
  timeline.prepend(card);
}

function connectSSE() {
  const es = new EventSource("/api/events");
  es.onopen = () => {
    sseStatus.replaceChildren(el("span", "dot"), document.createTextNode("SSE Live"));
    sseStatus.className = "live-indicator ok";
  };
  es.onerror = () => {
    sseStatus.replaceChildren(el("span", "dot pulse"), document.createTextNode("Reconnecting"));
    sseStatus.className = "live-indicator";
  };

  es.addEventListener("snapshot", (ev) => {
    const state = JSON.parse(ev.data);
    if (state.openrouter_configured) {
      keyStatus.textContent = `OpenRouter: ${state.default_model}`;
      keyStatus.className = "live-indicator ok";
    } else {
      keyStatus.textContent = "Fallback mode";
      keyStatus.className = "live-indicator";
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

[vectorMode, nprobeInput, modelSelect, twoCallMode].forEach((ctrl) => {
  ctrl.addEventListener("change", syncOptionsSummary);
});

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
    queryInput.setCustomValidity("Please enter a customer message or query.");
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
    const saved = {
      vec: vectorMode.value,
      np: nprobeInput.value,
      mod: modelSelect.value,
      two: twoCallMode.checked,
    };
    form.reset();
    vectorMode.value = saved.vec;
    nprobeInput.value = saved.np;
    modelSelect.value = saved.mod;
    twoCallMode.checked = saved.two;
    syncOptionsSummary();
    formStatus.textContent = `Completed #${data.trace_id} in ${fmtMs(data.total_ms)} (${data.db_action}).`;
  } catch (err) {
    stopLiveStepper();
    formStatus.textContent = `Error: ${err.message}`;
  } finally {
    submitBtn.disabled = false;
    submitBtn.textContent = "Send to Agent \u2192";
  }
});

syncOptionsSummary();
connectSSE();
