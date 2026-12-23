"use strict";

const SVG_NS = "http://www.w3.org/2000/svg";

const PHASE_DEFS = [
  { key: "openrouter_plan", short: "Intent", label: "1. Intent" },
  { key: "embedding", short: "Embed", label: "2. Embed" },
  { key: "vector_search", short: "Vector", label: "3. Vector" },
  { key: "db_read", short: "DB Read", label: "4. DB Read" },
  { key: "openrouter_decision", short: "Decision", label: "5. Decision" },
  { key: "db_write", short: "ACID Write", label: "6. ACID Write" },
];

const form = document.getElementById("query-form");
const queryInput = document.getElementById("query-input");
const queryError = document.getElementById("query-error");
const vectorMode = document.getElementById("vector-mode");
const nprobeInput = document.getElementById("nprobe-input");
const nprobeHint = document.getElementById("nprobe-hint");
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
const stepperSvg = document.getElementById("stepper-svg");
const stepperGrid = document.getElementById("stepper-grid");
const stepperToggleBtn = document.getElementById("stepper-toggle-btn");

const statTotal = document.getElementById("stat-total");
const statTotalSub = document.getElementById("stat-total-sub");
const statWrites = document.getElementById("stat-writes");
const statMedian = document.getElementById("stat-median");
const statModels = document.getElementById("stat-models");

const renderedTraceIds = new Set();
const tracesById = new Map();

let activeTraceId = null;
let isLocalSubmitting = false;
let activeStartMs = 0;
let timerHandle = null;
let stepState = {};

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function svgEl(tag, attrs) {
  const node = document.createElementNS(SVG_NS, tag);
  if (attrs) {
    Object.entries(attrs).forEach(([k, v]) => {
      node.setAttribute(k, String(v));
    });
  }
  return node;
}

function safeParseJSON(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

function fmtMs(ms) {
  const val = Number(ms);
  if (!Number.isFinite(val) || val < 0) return "0.0 ms";
  if (val >= 1000) return `${(val / 1000).toFixed(2)} s`;
  return `${val.toFixed(1)} ms`;
}

function formatBytes(bytes) {
  const n = Number(bytes) || 0;
  if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
  if (n >= 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${n} B`;
}

function clampNprobe(rawVal) {
  const parsed = Number.parseInt(String(rawVal), 10);
  if (!Number.isFinite(parsed)) return 4;
  return Math.max(1, Math.min(16, parsed));
}

function syncVectorControls() {
  const isExact = vectorMode.value === "exact";
  nprobeInput.disabled = isExact;
  if (nprobeHint) {
    nprobeHint.textContent = isExact
      ? "Disabled in Exact Top-K mode (scans every KB vector directly)."
      : "Clusters probed in IVF-Flat search (1–16).";
  }
}

function syncOptionsSummary() {
  syncVectorControls();
  const clamped = clampNprobe(nprobeInput.value);
  const vec = vectorMode.value === "ivf_flat" ? `IVF-Flat (nprobe=${clamped})` : "Exact Top-K";
  const calls = twoCallMode.checked ? "2-phase" : "1-call";
  optionsSummary.textContent = `${vec} · ${modelSelect.value} · ${calls}`;
}

function normalizeStepStatus(rawStatus) {
  if (rawStatus === "running" || rawStatus === "live") return "live";
  if (rawStatus === "skipped") return "skipped";
  if (rawStatus === "fallback") return "fallback";
  if (rawStatus === "ok" || rawStatus === "committed" || rawStatus === "empty" || rawStatus === "done") {
    return "done";
  }
  return "wait";
}

function renderStepperSvg() {
  if (!stepperSvg) return;
  stepperSvg.replaceChildren();
  const xs = [30, 90, 150, 210, 270, 330];
  const cy = 17;

  const statusColor = (st) => {
    if (st === "live") return { fill: "#FFC600", stroke: "#FFC600", text: "#000000" };
    if (st === "done") return { fill: "#136F41", stroke: "#FFFFFF", text: "#FFFFFF" };
    if (st === "fallback") return { fill: "#7A5C00", stroke: "#FFC600", text: "#FFFFFF" };
    if (st === "skipped") return { fill: "#262626", stroke: "rgba(255,255,255,0.28)", text: "rgba(255,255,255,0.65)" };
    return { fill: "#141414", stroke: "rgba(255,255,255,0.34)", text: "rgba(255,255,255,0.82)" };
  };

  for (let i = 0; i < xs.length - 1; i += 1) {
    const leftSt = normalizeStepStatus((stepState[PHASE_DEFS[i].key] || {}).status);
    const rightSt = normalizeStepStatus((stepState[PHASE_DEFS[i + 1].key] || {}).status);
    let lineStroke = "rgba(255, 255, 255, 0.24)";
    if (leftSt === "done" && (rightSt === "done" || rightSt === "live" || rightSt === "fallback")) {
      lineStroke = "#136F41";
    } else if (leftSt === "live" || rightSt === "live" || leftSt === "fallback") {
      lineStroke = "#FFC600";
    }
    stepperSvg.appendChild(
      svgEl("line", {
        x1: xs[i] + 13,
        y1: cy,
        x2: xs[i + 1] - 13,
        y2: cy,
        stroke: lineStroke,
        "stroke-width": 2.75,
        "stroke-linecap": "round",
      }),
    );
  }

  PHASE_DEFS.forEach((def, idx) => {
    const st = normalizeStepStatus((stepState[def.key] || {}).status);
    const palette = statusColor(st);
    const g = svgEl("g");
    g.appendChild(
      svgEl("circle", {
        cx: xs[idx],
        cy,
        r: 12,
        fill: palette.fill,
        stroke: palette.stroke,
        "stroke-width": st === "live" ? 2.5 : 1.75,
      }),
    );
    const txt = svgEl("text", {
      x: xs[idx],
      y: cy + 4,
      "text-anchor": "middle",
      "font-family": "IBM Plex Mono, monospace",
      "font-size": 12,
      "font-weight": 700,
      fill: palette.text,
    });
    txt.textContent = String(idx + 1);
    g.appendChild(txt);
    stepperSvg.appendChild(g);
  });
}

function renderStepper() {
  stepperGrid.replaceChildren();
  renderStepperSvg();

  PHASE_DEFS.forEach((def) => {
    const raw = stepState[def.key] || { status: "wait", ms: null, note: "wait" };
    const norm = normalizeStepStatus(raw.status);
    const pill = el("div", `step-pill ${norm === "live" ? "running live" : norm}`);
    const top = el("div", "step-top");
    top.appendChild(el("span", "", def.label));

    if (norm === "live") {
      top.appendChild(el("span", "step-badge mono", "live"));
    } else if (raw.ms !== null && raw.ms !== undefined) {
      top.appendChild(el("span", "step-badge mono", fmtMs(raw.ms)));
    } else {
      top.appendChild(el("span", "step-badge mono", "wait"));
    }

    pill.appendChild(top);
    const noteText = raw.note || norm;
    pill.appendChild(el("div", "step-note mono", noteText));
    stepperGrid.appendChild(pill);
  });
}

function startLiveStepper(label, traceId = null) {
  activeTraceId = traceId;
  stepState = {};
  liveStepper.hidden = false;
  liveStepper.classList.remove("is-idle");
  stepperTitle.textContent = label;
  activeStartMs = performance.now();
  stepperTimer.className = "live-indicator running mono";
  stepperTimer.replaceChildren(el("span", "dot pulse"), document.createTextNode("0.0 s"));
  renderStepper();

  if (timerHandle) clearInterval(timerHandle);
  timerHandle = setInterval(() => {
    const elapsed = (performance.now() - activeStartMs) / 1000;
    stepperTimer.replaceChildren(el("span", "dot pulse"), document.createTextNode(`${elapsed.toFixed(1)} s`));
  }, 100);
}

function resetStepperIdle(summaryLabel) {
  if (timerHandle) {
    clearInterval(timerHandle);
    timerHandle = null;
  }
  activeTraceId = null;
  liveStepper.classList.add("is-idle");
  if (summaryLabel) {
    stepperTitle.textContent = summaryLabel;
  } else {
    stepperTitle.textContent = "Idle — submit a query to stream phases";
    stepState = {};
  }
  stepperTimer.className = "live-indicator mono";
  stepperTimer.replaceChildren(el("span", "dot"), document.createTextNode("Idle"));
  renderStepper();
}

function completeLiveStepperFromTrace(trace) {
  if (timerHandle) {
    clearInterval(timerHandle);
    timerHandle = null;
  }
  activeTraceId = null;
  stepState = {};
  (trace.phases || []).forEach((p) => {
    stepState[p.phase] = {
      status: p.status,
      ms: p.duration_ms,
      note: p.detail && p.detail.model ? p.detail.model : p.status,
    };
  });
  liveStepper.classList.add("is-idle");
  stepperTitle.textContent = `Last run #${trace.trace_id} · ${trace.db_action}`;
  stepperTimer.className = "live-indicator ok mono";
  stepperTimer.replaceChildren(el("span", "dot"), document.createTextNode(fmtMs(trace.total_ms)));
  renderStepper();
}

function updateSessionSummary() {
  const list = Array.from(tracesById.values());
  const total = list.length;
  statTotal.textContent = String(total);

  if (total === 0) {
    statTotalSub.textContent = "Waiting for first trace";
    statWrites.textContent = "0 / 0";
    statMedian.textContent = "—";
    statModels.textContent = "0 / 0";
    return;
  }

  let writes = 0;
  let readOnly = 0;
  let fallbacks = 0;
  let openrouterOk = 0;
  const durations = [];

  list.forEach((t) => {
    if (t.db_action && t.db_action !== "none") writes += 1;
    else readOnly += 1;
    if (t.fallback_used) fallbacks += 1;
    else openrouterOk += 1;
    const ms = Number(t.total_ms);
    if (Number.isFinite(ms)) durations.push(ms);
  });

  durations.sort((a, b) => a - b);
  const mid = Math.floor(durations.length / 2);
  const medianMs =
    durations.length === 0
      ? 0
      : durations.length % 2 === 1
        ? durations[mid]
        : (durations[mid - 1] + durations[mid]) / 2;

  statTotalSub.textContent = `Latest #${list[list.length - 1].trace_id}`;
  statWrites.textContent = `${writes} / ${readOnly}`;
  statMedian.textContent = fmtMs(medianMs);
  statModels.textContent = `${openrouterOk} / ${fallbacks}`;
}

function formatPhaseDetailSummary(phaseObj) {
  const d = phaseObj.detail || {};
  const parts = [`${phaseObj.label}: ${fmtMs(phaseObj.duration_ms)} (${phaseObj.status})`];
  if (d.model) parts.push(`model=${d.model}`);
  if (d.tokens !== undefined && d.tokens !== null) parts.push(`tokens=${d.tokens}`);
  if (d.index_mode) parts.push(`index=${d.index_mode}${d.nprobe ? ` nprobe=${d.nprobe}` : ""}`);
  if (d.hits_found !== undefined) parts.push(`hits=${d.hits_found}`);
  if (d.top_score !== undefined && d.hits_found) parts.push(`top_score=${d.top_score}`);
  if (d.cache_hits_delta !== undefined) {
    parts.push(`cache Δ=${d.cache_hits_delta}h/${d.cache_misses_delta || 0}m`);
  }
  if (d.rows_mutated !== undefined) parts.push(`rows_mutated=${d.rows_mutated}`);
  if (d.wal_bytes_delta !== undefined) parts.push(`WAL Δ=${formatBytes(d.wal_bytes_delta)}`);
  if (d.error) parts.push(`error=${d.error}`);
  return parts.join(" · ");
}

function renderPhaseDetailBox(box, phaseObj) {
  box.replaceChildren();
  const d = phaseObj.detail || {};
  box.appendChild(el("div", "", formatPhaseDetailSummary(phaseObj)));

  if (phaseObj.phase === "openrouter_plan" && phaseObj.status !== "skipped") {
    const planBits = [];
    if (d.category_hint) planBits.push(`category=${d.category_hint}`);
    if (d.ticket_id_hint) planBits.push(`ticket_id=${d.ticket_id_hint}`);
    if (d.needs_vector_search !== undefined) planBits.push(`vector_search=${d.needs_vector_search}`);
    if (d.likely_write_intent !== undefined) planBits.push(`write_intent=${d.likely_write_intent}`);
    if (planBits.length > 0) {
      box.appendChild(el("div", "muted", `LLM Route: ${planBits.join(" · ")}`));
    }
    if (d.search_query) {
      const sq = el("div", "rtl-safe");
      sq.setAttribute("dir", "auto");
      sq.textContent = `Search query: "${d.search_query}"`;
      box.appendChild(sq);
    }
  } else if (phaseObj.phase === "openrouter_decision") {
    const decBits = [];
    if (d.db_action) decBits.push(`action=${d.db_action}`);
    if (d.should_reply !== undefined) decBits.push(`should_reply=${d.should_reply}`);
    if (d.priority) decBits.push(`priority=${d.priority}`);
    if (d.cited_article_id) decBits.push(`cited=${d.cited_article_id}`);
    if (decBits.length > 0) {
      box.appendChild(el("div", "muted", `LLM Decision: ${decBits.join(" · ")}`));
    }
    if (d.reply_text) {
      const rep = el("div", "rtl-safe");
      rep.setAttribute("dir", "auto");
      rep.textContent = `LLM Reply: "${d.reply_text}"`;
      box.appendChild(rep);
    } else if (d.should_reply === false) {
      box.appendChild(el("div", "muted", "LLM Reply: (none — chose silent execution)"));
    }
    if (d.rationale) {
      const rat = el("div", "muted rtl-safe");
      rat.setAttribute("dir", "auto");
      rat.textContent = `Rationale: ${d.rationale}`;
      box.appendChild(rat);
    }
  } else if (phaseObj.phase === "db_read") {
    const readBits = [];
    if (d.matched_ticket_id) readBits.push(`matched_ticket=${d.matched_ticket_id}`);
    if (d.kb_blobs_loaded !== undefined) readBits.push(`kb_blobs_loaded=${d.kb_blobs_loaded}`);
    if (readBits.length > 0) {
      box.appendChild(el("div", "muted", `DB Output: ${readBits.join(" · ")}`));
    }
  } else if (phaseObj.phase === "db_write" && d.db_action) {
    box.appendChild(
      el("div", "muted", `DB Action: ${d.db_action} (durable LSN ${d.wal_durable_lsn ?? 0})`),
    );
  }
}

function renderExchange(trace) {
  if (!trace || !trace.trace_id) return;
  tracesById.set(trace.trace_id, trace);
  updateSessionSummary();

  if (renderedTraceIds.has(trace.trace_id)) return;
  renderedTraceIds.add(trace.trace_id);
  if (emptyState && emptyState.parentNode) emptyState.remove();
  historyCount.textContent = `${renderedTraceIds.size} ${renderedTraceIds.size === 1 ? "query" : "queries"}`;

  const card = el("article", "exchange");
  const top = el("div", "exchange-top");
  top.appendChild(el("strong", "mono", `Query #${trace.trace_id}`));

  const badges = el("div", "exchange-badges");
  badges.appendChild(
    el("span", `tag ${trace.should_reply ? "ok" : "gold"}`, trace.should_reply ? "Replied" : "No reply sent"),
  );
  badges.appendChild(
    el(
      "span",
      `tag ${trace.db_action === "none" ? "" : "dark"}`,
      trace.db_action === "none" ? "DB: read-only" : `DB: ${trace.db_action}`,
    ),
  );
  badges.appendChild(el("span", "tag mono", fmtMs(trace.total_ms)));
  badges.appendChild(el("span", "tag mono", trace.resolved_model || "unknown"));
  if (trace.fallback_used) {
    badges.appendChild(el("span", "tag gold", "Fallback"));
  }
  top.appendChild(badges);
  card.appendChild(top);

  const body = el("div", "exchange-body");

  // Conversation Pair
  const pair = el("div", "conversation-pair");
  const userLine = el("div", "user-line");
  userLine.appendChild(el("strong", "", "Customer: "));
  const queryText = el("span", "rtl-safe", trace.query || "");
  queryText.setAttribute("dir", "auto");
  userLine.appendChild(queryText);
  pair.appendChild(userLine);

  const replyBox = el("div", `reply-box ${trace.should_reply ? "" : "silent"}`);
  replyBox.appendChild(
    el(
      "span",
      "reply-label",
      trace.should_reply ? "Agent Reply" : "Silent Execution (No Customer Reply)",
    ),
  );
  if (trace.should_reply && trace.reply_text) {
    const replyBody = el("div", "rtl-safe", trace.reply_text);
    replyBody.setAttribute("dir", "auto");
    replyBox.appendChild(replyBody);
  } else {
    replyBox.appendChild(el("div", "", "Agent intentionally chose not to send a customer reply."));
  }
  pair.appendChild(replyBox);
  body.appendChild(pair);

  // Dual Visualizations Grid: Phase Latency Breakdown + KB Cosine Similarity Bars
  const vizGrid = el("div", "viz-grid");

  // Viz 1: Log10-Weighted Phase Latency Breakdown
  const phasePanel = el("div", "viz-panel");
  const phaseHead = el("div", "viz-head");
  phaseHead.appendChild(el("span", "viz-title", "Phase Latency Breakdown"));
  phaseHead.appendChild(el("span", "mono muted", `Total ${fmtMs(trace.total_ms)}`));
  phasePanel.appendChild(phaseHead);
  phasePanel.appendChild(
    el(
      "p",
      "viz-caption",
      "Bar segments scaled by log10(1 + ms) so sub-ms dbcore phases remain visible alongside LLM calls.",
    ),
  );

  const phases = Array.isArray(trace.phases) ? trace.phases : [];
  const miniBar = el("div", "mini-bar");
  const weights = phases.map((p) => Math.log10(1 + Math.max(0.05, Number(p.duration_ms) || 0)));
  const totalW = weights.reduce((a, b) => a + b, 0) || 1;
  const chipWrap = el("div", "phase-chips");
  const detailBox = el("div", "phase-detail-box mono");

  const chipButtons = [];
  const selectPhaseChip = (idx) => {
    chipButtons.forEach((btn, bIdx) => {
      btn.setAttribute("aria-pressed", bIdx === idx ? "true" : "false");
    });
    if (phases[idx]) {
      renderPhaseDetailBox(detailBox, phases[idx]);
    }
  };

  phases.forEach((p, idx) => {
    const seg = el("div", `mini-seg p-${p.phase}`);
    seg.style.inlineSize = `${(weights[idx] / totalW) * 100}%`;
    miniBar.appendChild(seg);

    const def = PHASE_DEFS.find((d) => d.key === p.phase);
    const chip = el("button", "phase-chip");
    chip.type = "button";
    chip.setAttribute("aria-pressed", "false");
    chip.appendChild(el("span", `swatch p-${p.phase}`));
    chip.appendChild(document.createTextNode(`${def ? def.short : p.label}: ${fmtMs(p.duration_ms)}`));
    chip.addEventListener("click", () => selectPhaseChip(idx));
    chip.addEventListener("focus", () => selectPhaseChip(idx));
    chipButtons.push(chip);
    chipWrap.appendChild(chip);
  });

  phasePanel.appendChild(miniBar);
  phasePanel.appendChild(chipWrap);
  if (phases.length > 0) {
    const defaultIdx = Math.max(
      0,
      phases.findIndex((p) => p.phase === "openrouter_decision"),
    );
    selectPhaseChip(defaultIdx);
    phasePanel.appendChild(detailBox);
  }
  vizGrid.appendChild(phasePanel);

  // Viz 2: KB Vector Cosine Similarity Bars
  const kbPanel = el("div", "viz-panel");
  const kbHead = el("div", "viz-head");
  kbHead.appendChild(el("span", "viz-title", "KB Vector Cosine Similarity"));
  kbHead.appendChild(el("span", "mono muted", `${trace.vector_mode || "ivf_flat"} · 0.00–1.00`));
  kbPanel.appendChild(kbHead);

  const kbHits = Array.isArray(trace.kb_hits) ? trace.kb_hits : [];
  if (kbHits.length === 0) {
    kbPanel.appendChild(el("p", "viz-caption", "No KB vector retrieval ran for this query."));
  } else {
    kbPanel.appendChild(
      el("p", "viz-caption", "Top retrieved knowledge articles ranked by cosine similarity; cited match highlighted in EVA Gold."),
    );
    const barsList = el("div", "kb-bars");
    kbHits.forEach((hit) => {
      const isCited = trace.cited_article_id && hit.article_id === trace.cited_article_id;
      const row = el("div", `kb-hit-row ${isCited ? "is-cited" : ""}`);

      const meta = el("div", "kb-hit-meta");
      const leftTitle = el("span", "kb-hit-title rtl-safe");
      leftTitle.setAttribute("dir", "auto");
      leftTitle.textContent = `${hit.article_id}: ${hit.title || ""}`;
      meta.appendChild(leftTitle);

      const rightScore = el("div", "exchange-badges");
      if (isCited) {
        rightScore.appendChild(el("span", "tag cited-pill", "Cited"));
      }
      const scoreNum = Math.max(0, Math.min(1, Number(hit.score) || 0));
      rightScore.appendChild(el("span", "mono", scoreNum.toFixed(4)));
      meta.appendChild(rightScore);
      row.appendChild(meta);

      const track = el("div", "kb-bar-track");
      const fill = el("div", "kb-bar-fill");
      fill.style.inlineSize = `${Math.max(2, scoreNum * 100)}%`;
      track.appendChild(fill);
      row.appendChild(track);

      if (hit.body) {
        const details = el("details", "kb-details");
        details.appendChild(el("summary", "", "Read article excerpt"));
        const p = el("p", "rtl-safe", hit.body);
        p.setAttribute("dir", "auto");
        details.appendChild(p);
        row.appendChild(details);
      }
      barsList.appendChild(row);
    });
    kbPanel.appendChild(barsList);
    const ticks = el("div", "kb-scale-ticks mono");
    ticks.appendChild(el("span", "", "0.00"));
    ticks.appendChild(el("span", "", "0.50"));
    ticks.appendChild(el("span", "", "1.00"));
    kbPanel.appendChild(ticks);
  }
  vizGrid.appendChild(kbPanel);
  body.appendChild(vizGrid);

  // Internals Strip
  const internals = el("div", "internals-strip");
  const internalsMeta = el("div", "internals-meta");
  const ratWrap = el("span", "muted rationale-wrap");
  ratWrap.appendChild(document.createTextNode("Rationale: "));
  const ratText = el("span", "rtl-safe", trace.rationale || "");
  ratText.setAttribute("dir", "auto");
  ratWrap.appendChild(ratText);
  internalsMeta.appendChild(ratWrap);

  if (trace.target_ticket_id) {
    internalsMeta.appendChild(el("span", "tag mono", `Ticket: ${trace.target_ticket_id}`));
  }
  if (trace.pool_delta) {
    const pd = trace.pool_delta;
    internalsMeta.appendChild(
      el(
        "span",
        "tag mono",
        `Pool Δ: ${pd.cache_hits || 0}h/${pd.cache_misses || 0}m · WAL ${formatBytes(pd.wal_bytes || 0)}`,
      ),
    );
  }
  internals.appendChild(internalsMeta);

  const mutCount = Array.isArray(trace.mutations) ? trace.mutations.length : 0;
  const mutLink = el("a", "btn sm", `Inspect ${mutCount} DB mutation(s) in Monitor \u2197`);
  mutLink.href = "/monitor";
  mutLink.target = "_blank";
  mutLink.rel = "noopener";
  internals.appendChild(mutLink);
  body.appendChild(internals);

  card.appendChild(body);
  timeline.prepend(card);
}

function setFormFeedback(message, isError = false) {
  formStatus.textContent = message;
  formStatus.className = isError ? "form-status is-error" : "form-status";
  if (isError) {
    formStatus.setAttribute("role", "alert");
  } else {
    formStatus.setAttribute("role", "status");
  }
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
    const state = safeParseJSON(ev.data);
    if (!state) return;

    if (state.openrouter_configured) {
      keyStatus.textContent = `OpenRouter: ${state.default_model}`;
      keyStatus.className = "live-indicator ok";
    } else {
      keyStatus.textContent = "Local Fallback";
      keyStatus.className = "live-indicator warn";
    }

    if (Array.isArray(state.recent_traces)) {
      [...state.recent_traces].reverse().forEach(renderExchange);
    }

    if (!isLocalSubmitting) {
      const latest =
        Array.isArray(state.recent_traces) && state.recent_traces.length > 0
          ? state.recent_traces[0]
          : null;
      if (latest) {
        completeLiveStepperFromTrace(latest);
      } else {
        resetStepperIdle();
      }
    }
  });

  es.addEventListener("query_started", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data) return;
    const msg = parsed.data;
    if (isLocalSubmitting || activeTraceId === null) {
      startLiveStepper(`Running #${msg.trace_id} (${msg.vector_mode}): ${String(msg.query || "").slice(0, 64)}`, msg.trace_id);
    }
  });

  es.addEventListener("phase_started", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data) return;
    const msg = parsed.data;
    if (isLocalSubmitting && !activeTraceId) return;
    if (activeTraceId && msg.trace_id && msg.trace_id !== activeTraceId) return;
    stepState[msg.phase] = { status: "live", ms: null, note: "executing..." };
    renderStepper();
  });

  es.addEventListener("phase_complete", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data || !parsed.data.phase) return;
    const msg = parsed.data;
    if (isLocalSubmitting && !activeTraceId) return;
    if (activeTraceId && msg.trace_id && msg.trace_id !== activeTraceId) return;
    const p = msg.phase;
    stepState[p.phase] = {
      status: p.status,
      ms: p.duration_ms,
      note: p.detail && p.detail.model ? p.detail.model : p.status,
    };
    renderStepper();
  });

  es.addEventListener("trace_complete", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data || !parsed.data.trace) return;
    const t = parsed.data.trace;
    renderExchange(t);
    if ((!isLocalSubmitting && !activeTraceId) || t.trace_id === activeTraceId) {
      completeLiveStepperFromTrace(t);
    }
  });
}

// Accessible '?' Toggletip Disclosures
function initToggletips() {
  const buttons = document.querySelectorAll(".info-tip[aria-controls]");
  const closeAll = (exceptBtn = null) => {
    buttons.forEach((btn) => {
      if (btn === exceptBtn) return;
      const targetId = btn.getAttribute("aria-controls");
      const panel = targetId ? document.getElementById(targetId) : null;
      btn.setAttribute("aria-expanded", "false");
      if (panel) panel.hidden = true;
    });
  };

  buttons.forEach((btn) => {
    btn.addEventListener("click", () => {
      const targetId = btn.getAttribute("aria-controls");
      const panel = targetId ? document.getElementById(targetId) : null;
      if (!panel) return;
      const willOpen = btn.getAttribute("aria-expanded") !== "true";
      closeAll(btn);
      btn.setAttribute("aria-expanded", willOpen ? "true" : "false");
      panel.hidden = !willOpen;
    });
  });

  document.addEventListener("keydown", (e) => {
    if (e.key !== "Escape") return;
    const openBtn = Array.from(buttons).find((b) => b.getAttribute("aria-expanded") === "true");
    if (openBtn) {
      closeAll();
      openBtn.focus();
    }
  });
}

if (stepperToggleBtn) {
  stepperToggleBtn.addEventListener("click", () => {
    const expanded = liveStepper.classList.toggle("is-expanded");
    stepperToggleBtn.setAttribute("aria-expanded", expanded ? "true" : "false");
    stepperToggleBtn.textContent = expanded ? "Hide" : "Steps";
  });
}

nprobeInput.addEventListener("change", () => {
  nprobeInput.value = String(clampNprobe(nprobeInput.value));
  syncOptionsSummary();
});

[vectorMode, modelSelect, twoCallMode].forEach((ctrl) => {
  ctrl.addEventListener("change", syncOptionsSummary);
});

document.querySelectorAll(".chip-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    queryInput.value = btn.dataset.prompt || "";
    queryInput.setCustomValidity("");
    queryInput.setAttribute("aria-invalid", "false");
    if (queryError) {
      queryError.hidden = true;
      queryError.textContent = "";
    }
    queryInput.focus();
  });
});

queryInput.addEventListener("input", () => {
  queryInput.setCustomValidity("");
  queryInput.setAttribute("aria-invalid", "false");
  if (queryError) {
    queryError.hidden = true;
    queryError.textContent = "";
  }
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
    if (queryError) {
      queryError.textContent = "Please enter a customer message or query before sending.";
      queryError.hidden = false;
    }
    queryInput.focus();
    return;
  }

  const clampedNprobe = clampNprobe(nprobeInput.value);
  nprobeInput.value = String(clampedNprobe);
  syncOptionsSummary();

  isLocalSubmitting = true;
  submitBtn.disabled = true;
  submitBtn.textContent = "Running...";
  setFormFeedback("Streaming live 6-phase progress below...", false);
  startLiveStepper(`Submitting: ${query.slice(0, 64)}`, null);

  try {
    const resp = await fetch("/api/query", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        query,
        vector_mode: vectorMode.value,
        nprobe: clampedNprobe,
        model: modelSelect.value,
        two_call_mode: twoCallMode.checked,
      }),
    });

    const rawBody = await resp.text();
    const data = safeParseJSON(rawBody);
    if (!resp.ok) {
      const msg = (data && data.error) || rawBody.slice(0, 140) || `HTTP ${resp.status}`;
      throw new Error(msg);
    }
    if (!data || !data.trace_id) {
      throw new Error("Server returned an invalid JSON trace response.");
    }

    completeLiveStepperFromTrace(data);
    renderExchange(data);

    const saved = {
      vec: vectorMode.value,
      np: String(clampedNprobe),
      mod: modelSelect.value,
      two: twoCallMode.checked,
    };
    form.reset();
    vectorMode.value = saved.vec;
    nprobeInput.value = saved.np;
    modelSelect.value = saved.mod;
    twoCallMode.checked = saved.two;
    syncOptionsSummary();
    setFormFeedback(`Completed #${data.trace_id} in ${fmtMs(data.total_ms)} (${data.db_action}).`, false);
  } catch (err) {
    resetStepperIdle("Last request failed — check message and retry");
    setFormFeedback(`Error: ${err && err.message ? err.message : "Request failed"}`, true);
  } finally {
    isLocalSubmitting = false;
    submitBtn.disabled = false;
    submitBtn.textContent = "Send to Agent \u2192";
  }
});

initToggletips();
syncOptionsSummary();
renderStepper();
connectSSE();
