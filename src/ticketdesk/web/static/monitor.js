"use strict";

const SVG_NS = "http://www.w3.org/2000/svg";

const PHASE_NAMES = {
  openrouter_plan: "1. Intent & Route",
  embedding: "2. 64-D Embedding",
  vector_search: "3. Vector Search",
  db_read: "4. dbcore Read",
  openrouter_decision: "5. Decision LLM",
  db_write: "6. ACID Write",
  total: "Total Query",
};

const sseStatus = document.getElementById("sse-status");
const activeQueryPill = document.getElementById("active-query-pill");

const kpiHitRatio = document.getElementById("kpi-hit-ratio");
const kpiHitDetail = document.getElementById("kpi-hit-detail");
const kpiIo = document.getElementById("kpi-io");
const kpiEvictions = document.getElementById("kpi-evictions");
const kpiWalLsn = document.getElementById("kpi-wal-lsn");
const kpiWalBytes = document.getElementById("kpi-wal-bytes");
const kpiTx = document.getElementById("kpi-tx");
const kpiTxSkip = document.getElementById("kpi-tx-skip");
const kpiRows = document.getElementById("kpi-rows");
const kpiVectors = document.getElementById("kpi-vectors");

const meterHit = document.getElementById("meter-hit");
const meterFrames = document.getElementById("meter-frames");
const meterWal = document.getElementById("meter-wal");
const meterTx = document.getElementById("meter-tx");
const meterCorpus = document.getElementById("meter-corpus");

const wfMeta = document.getElementById("wf-meta");
const wfExplainer = document.getElementById("wf-explainer");
const traceSelector = document.getElementById("trace-selector");
const waterfall = document.getElementById("waterfall");
const spanInspector = document.getElementById("span-inspector");
const scaleLogBtn = document.getElementById("scale-log");
const scaleLinearBtn = document.getElementById("scale-linear");

const walSyncBadge = document.getElementById("wal-sync-badge");
const gaugeSvg = document.getElementById("gauge-svg");
const gaugeLegend = document.getElementById("gauge-legend");
const meterFramesText = document.getElementById("meter-frames-text");
const meterFramesBar = document.getElementById("meter-frames-bar");
const meterFramesSub = document.getElementById("meter-frames-sub");
const meterIoText = document.getElementById("meter-io-text");
const meterIoBar = document.getElementById("meter-io-bar");
const meterWalText = document.getElementById("meter-wal-text");
const meterWalBar = document.getElementById("meter-wal-bar");
const meterWalSub = document.getElementById("meter-wal-sub");

const whiskerChart = document.getElementById("whisker-chart");
const benchBody = document.getElementById("bench-body");
const corpusBars = document.getElementById("corpus-bars");
const trendSummary = document.getElementById("trend-summary");
const trendStrip = document.getElementById("trend-strip");

const mutFilterBar = document.getElementById("mut-filter-bar");
const mutationList = document.getElementById("mutation-list");
const mutCount = document.getElementById("mut-count");

const tableTabs = document.getElementById("table-tabs");
const explorerPanel = document.getElementById("explorer-panel");
const tableFilter = document.getElementById("table-filter");
const explorerStatus = document.getElementById("explorer-status");
const explorerError = document.getElementById("explorer-error");
const explorerErrorMsg = document.getElementById("explorer-error-msg");
const explorerRetry = document.getElementById("explorer-retry");
const explorerHead = document.getElementById("explorer-head");
const explorerBody = document.getElementById("explorer-body");

const rowDialog = document.getElementById("row-dialog");
const rowDialogTitle = document.getElementById("row-dialog-title");
const rowDialogSubtitle = document.getElementById("row-dialog-subtitle");
const rowDialogBody = document.getElementById("row-dialog-body");
const rowDialogClose = document.getElementById("row-dialog-close");

let activeTable = "agent_actions";
let scaleMode = "log";
let recentTraces = [];
let liveTrace = null;
let selectedTraceId = null;
let userPinnedTrace = false;
let selectedPhaseKey = null;

let allMutations = [];
let activeMutFilter = "all";

let loadedRows = [];
let tableLoadSeq = 0;
let lastTableCounts = {};
let lastVectors = { kb_vectors: 0, ticket_vectors: 0, ivf_nlist: 16 };
let lastRowTrigger = null;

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
  if (!Number.isFinite(val) || val < 0) return "0.00 ms";
  if (val >= 1000) return `${(val / 1000).toFixed(2)} s`;
  return `${val.toFixed(2)} ms`;
}

function fmtShortMs(ms) {
  const val = Number(ms);
  if (!Number.isFinite(val) || val < 0) return "0ms";
  if (val >= 1000) return `${(val / 1000).toFixed(1)}s`;
  if (val >= 10) return `${Math.round(val)}ms`;
  return `${val.toFixed(1)}ms`;
}

function formatBytes(bytes) {
  const n = Number(bytes) || 0;
  if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
  if (n >= 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${n} B`;
}

function flashCard(id) {
  const node = document.getElementById(id);
  if (!node) return;
  node.classList.remove("flash-update");
  void node.offsetWidth;
  node.classList.add("flash-update");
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
    if (rowDialog && rowDialog.open) return;
    const openBtn = Array.from(buttons).find((b) => b.getAttribute("aria-expanded") === "true");
    if (openBtn) {
      closeAll();
      openBtn.focus();
    }
  });
}

function updateTabCounts(tableCounts) {
  if (!tableCounts) return;
  lastTableCounts = tableCounts;
  document.querySelectorAll("#table-tabs .tab-btn").forEach((btn) => {
    const tbl = btn.dataset.table;
    if (tbl && Object.prototype.hasOwnProperty.call(tableCounts, tbl)) {
      const count = Number(tableCounts[tbl] || 0).toLocaleString();
      btn.textContent = `${tbl} (${count})`;
    }
  });
}

function renderGauge(pool) {
  if (!pool) return;
  const hits = Math.max(0, Number(pool.cache_hits || 0));
  const misses = Math.max(0, Number(pool.cache_misses || 0));
  const total = hits + misses;
  const hitRatio = Number(pool.hit_ratio || 0);
  const evictions = Math.max(0, Number(pool.evictions || 0));
  const framesInUse = Math.max(0, Number(pool.frames_in_use || 0));
  const capacity = Math.max(0, Number(pool.capacity || 0));
  const pagesRead = Math.max(0, Number(pool.pages_read || 0));
  const pagesWritten = Math.max(0, Number(pool.pages_written || 0));
  const walDurable = Math.max(0, Number(pool.wal_durable_lsn || 0));
  const walLast = Math.max(0, Number(pool.wal_last_lsn || 0));
  const walBytes = Math.max(0, Number(pool.wal_bytes || 0));

  // Ring Gauge SVG (viewBox="0 0 240 160")
  gaugeSvg.replaceChildren();
  const cx = 120;
  const cy = 80;
  const r = 56;
  const circ = 2 * Math.PI * r;

  gaugeSvg.appendChild(
    svgEl("circle", {
      cx,
      cy,
      r,
      fill: "none",
      stroke: "#EFECE4",
      "stroke-width": 16,
    }),
  );

  if (total > 0) {
    const hitFrac = hits / total;
    const hitLen = hitFrac * circ;
    const missLen = Math.max(0, circ - hitLen);

    if (missLen > 0.5) {
      gaugeSvg.appendChild(
        svgEl("circle", {
          cx,
          cy,
          r,
          fill: "none",
          stroke: "#7A5C00",
          "stroke-width": 16,
          "stroke-dasharray": `${missLen.toFixed(2)} ${circ.toFixed(2)}`,
          "stroke-dashoffset": `${(-hitLen).toFixed(2)}`,
          transform: `rotate(-90 ${cx} ${cy})`,
        }),
      );
    }

    if (hitLen > 0.5) {
      gaugeSvg.appendChild(
        svgEl("circle", {
          cx,
          cy,
          r,
          fill: "none",
          stroke: "#136F41",
          "stroke-width": 16,
          "stroke-dasharray": `${hitLen.toFixed(2)} ${circ.toFixed(2)}`,
          transform: `rotate(-90 ${cx} ${cy})`,
        }),
      );
    }
  }

  const pctText = svgEl("text", {
    x: cx,
    y: cy + 5,
    "text-anchor": "middle",
    "font-family": "IBM Plex Mono, monospace",
    "font-size": 22,
    "font-weight": 700,
    fill: "#000000",
  });
  pctText.textContent = `${(hitRatio * 100).toFixed(1)}%`;
  gaugeSvg.appendChild(pctText);

  const subText = svgEl("text", {
    x: cx,
    y: cy + 23,
    "text-anchor": "middle",
    "font-family": "IBM Plex Sans, sans-serif",
    "font-size": 11,
    "font-weight": 600,
    fill: "rgba(0,0,0,0.64)",
  });
  subText.textContent = total > 0 ? "RAM Hit Ratio" : "No Page Reads";
  gaugeSvg.appendChild(subText);

  gaugeLegend.replaceChildren();
  const makeLeg = (color, label) => {
    const item = el("span", "legend-item mono");
    const sw = el("span", "swatch");
    sw.style.background = color;
    sw.setAttribute("aria-hidden", "true");
    item.appendChild(sw);
    item.appendChild(document.createTextNode(label));
    return item;
  };
  gaugeLegend.appendChild(makeLeg("#136F41", `Hits: ${hits.toLocaleString()}`));
  gaugeLegend.appendChild(makeLeg("#7A5C00", `Misses: ${misses.toLocaleString()}`));
  gaugeLegend.appendChild(makeLeg("#000000", `Evictions: ${evictions.toLocaleString()}`));

  // Frame Pool Occupancy
  const framePct = capacity > 0 ? Math.min(100, (framesInUse / capacity) * 100) : 0;
  meterFramesText.textContent = `${framesInUse} / ${capacity} frames (${framePct.toFixed(0)}%)`;
  meterFramesBar.style.inlineSize = `${framePct}%`;
  meterFramesSub.textContent = `${evictions.toLocaleString()} LRU page evictions`;

  // Disk I/O Mix
  const ioTotal = pagesRead + pagesWritten;
  meterIoText.textContent = `${pagesRead.toLocaleString()} read / ${pagesWritten.toLocaleString()} written`;
  meterIoBar.replaceChildren();
  if (ioTotal > 0) {
    const readPct = (pagesRead / ioTotal) * 100;
    const writePct = (pagesWritten / ioTotal) * 100;
    if (readPct > 0) {
      const segR = el("div", "meter-fill slate");
      segR.style.inlineSize = `${readPct}%`;
      meterIoBar.appendChild(segR);
    }
    if (writePct > 0) {
      const segW = el("div", "meter-fill ok");
      segW.style.inlineSize = `${writePct}%`;
      meterIoBar.appendChild(segW);
    }
  }

  // WAL Sync Status
  const isSynced = walDurable >= walLast;
  walSyncBadge.textContent = isSynced ? "Durable Sync" : "Flush Pending";
  walSyncBadge.className = `tag ${isSynced ? "ok" : "gold"} mono`;
  const walPct = walLast > 0 ? Math.min(100, (walDurable / walLast) * 100) : 100;
  meterWalText.textContent = `LSN ${walDurable} / ${walLast}`;
  meterWalBar.style.inlineSize = `${walPct}%`;
  meterWalBar.className = `meter-fill ${isSynced ? "ok" : "gold"}`;
  meterWalSub.textContent = `${formatBytes(walBytes)} WAL log on disk`;
}

function updateKpis(snapshot, shouldFlash = false) {
  const p = snapshot.pool;
  if (p) {
    const ratioPct = Math.max(0, Math.min(100, Number(p.hit_ratio || 0) * 100));
    kpiHitRatio.textContent = `${ratioPct.toFixed(1)}%`;
    kpiHitDetail.textContent = `${Number(p.cache_hits || 0)} hits / ${Number(p.cache_misses || 0)} misses`;
    if (meterHit) meterHit.style.inlineSize = `${ratioPct}%`;

    kpiIo.textContent = `${Number(p.pages_read || 0)}R / ${Number(p.pages_written || 0)}W`;
    kpiEvictions.textContent = `${Number(p.evictions || 0)} evict · ${Number(p.frames_in_use || 0)}/${Number(p.capacity || 0)} frames`;
    const framePct = p.capacity > 0 ? Math.min(100, (p.frames_in_use / p.capacity) * 100) : 0;
    if (meterFrames) meterFrames.style.inlineSize = `${framePct}%`;

    kpiWalLsn.textContent = `LSN ${Number(p.wal_durable_lsn || 0)}`;
    kpiWalBytes.textContent = `${formatBytes(p.wal_bytes || 0)} on disk`;
    const walPct = p.wal_last_lsn > 0 ? Math.min(100, (p.wal_durable_lsn / p.wal_last_lsn) * 100) : 100;
    if (meterWal) {
      meterWal.style.inlineSize = `${walPct}%`;
      meterWal.className = `kpi-meter-fill ${p.wal_durable_lsn >= p.wal_last_lsn ? "ok" : ""}`;
    }

    renderGauge(p);
  }

  if (snapshot.transactions) {
    const committed = Number(snapshot.transactions.committed || 0);
    const skipped = Number(snapshot.transactions.skipped || 0);
    const txTotal = committed + skipped;
    kpiTx.textContent = `${committed} committed`;
    kpiTxSkip.textContent = `${skipped} read-only`;
    if (meterTx) {
      meterTx.style.inlineSize = `${txTotal > 0 ? (committed / txTotal) * 100 : 0}%`;
    }
  }

  if (snapshot.table_counts) {
    const tc = snapshot.table_counts;
    kpiRows.textContent = `${Number(tc.tickets || 0)} / ${Number(tc.agent_actions || 0)}`;
    updateTabCounts(tc);
  }

  if (snapshot.vectors) {
    lastVectors = snapshot.vectors;
    const kbV = Number(snapshot.vectors.kb_vectors || 0);
    const tktV = Number(snapshot.vectors.ticket_vectors || 0);
    const nlist = Number(snapshot.vectors.ivf_nlist || 0);
    kpiVectors.textContent = `${kbV} KB vecs · ${tktV} tkt · nlist=${nlist}`;
    if (meterCorpus) {
      const totalDocs = Math.max(1, Number(lastTableCounts.tickets || 0) + Number(lastTableCounts.kb_documents || 0));
      const idxPct = Math.min(100, Math.round(((kbV + tktV) / totalDocs) * 100));
      meterCorpus.style.inlineSize = `${idxPct}%`;
    }
  }

  renderCorpusDistribution(lastTableCounts, lastVectors);

  if (shouldFlash) {
    ["card-hit", "card-io", "card-wal", "card-tx", "card-rows"].forEach(flashCard);
  }
}

function getActiveWaterfallContext() {
  if (!userPinnedTrace) {
    if (liveTrace) {
      const suffix = liveTrace.inFlightPhase ? ` · ${liveTrace.inFlightPhase.label}` : "";
      return {
        header: `Running #${liveTrace.trace_id} (${liveTrace.vector_mode}): ${String(liveTrace.query || "").slice(0, 68)}${suffix}`,
        phases: liveTrace.phases || [],
        inFlight: liveTrace.inFlightPhase || null,
        traceId: liveTrace.trace_id,
      };
    }
    const latest = recentTraces[0];
    if (latest) {
      return {
        header: `Latest #${latest.trace_id} | ${fmtMs(latest.total_ms)} | ${latest.db_action} | ${latest.resolved_model}`,
        phases: latest.phases || [],
        inFlight: null,
        traceId: latest.trace_id,
      };
    }
  } else if (selectedTraceId) {
    const pinned = recentTraces.find((t) => t.trace_id === selectedTraceId);
    if (pinned) {
      return {
        header: `Pinned #${pinned.trace_id} | ${fmtMs(pinned.total_ms)} | ${pinned.db_action} | ${pinned.resolved_model}`,
        phases: pinned.phases || [],
        inFlight: null,
        traceId: pinned.trace_id,
      };
    }
  }

  return {
    header: "Waiting for query from Agent Console...",
    phases: [],
    inFlight: null,
    traceId: null,
  };
}

function syncTraceSelector() {
  const prevPinned = userPinnedTrace ? selectedTraceId : "__auto__";
  traceSelector.replaceChildren();

  const autoOpt = el("option", "", "Auto-follow latest live query");
  autoOpt.value = "__auto__";
  traceSelector.appendChild(autoOpt);

  recentTraces.forEach((t) => {
    const opt = el(
      "option",
      "",
      `#${t.trace_id} · ${fmtMs(t.total_ms)} · ${t.db_action} · ${String(t.query || "").slice(0, 38)}`,
    );
    opt.value = t.trace_id;
    traceSelector.appendChild(opt);
  });

  if (prevPinned !== "__auto__" && recentTraces.some((t) => t.trace_id === prevPinned)) {
    traceSelector.value = prevPinned;
  } else {
    userPinnedTrace = false;
    selectedTraceId = null;
    traceSelector.value = "__auto__";
  }
}

function renderSpanInspector(p) {
  if (!p) {
    spanInspector.hidden = true;
    spanInspector.replaceChildren();
    return;
  }

  spanInspector.hidden = false;
  spanInspector.replaceChildren();

  const head = el("div", "inspector-head");
  head.appendChild(el("strong", "", `${p.label || p.phase} (${p.status})`));
  head.appendChild(
    el(
      "span",
      "mono",
      `start=${fmtMs(p.start_offset_ms)} · duration=${p.duration_ms === null ? "running" : fmtMs(p.duration_ms)}`,
    ),
  );
  spanInspector.appendChild(head);

  const detail = p.detail && typeof p.detail === "object" ? p.detail : {};
  const priorityKeys = [
    ["model", "Model"],
    ["tokens", "Tokens"],
    ["index_mode", "Vector Index"],
    ["nprobe", "nprobe"],
    ["hits_found", "Hits Found"],
    ["top_score", "Top Score"],
    ["kb_blobs_loaded", "KB Blobs"],
    ["matched_ticket_id", "Matched Ticket"],
    ["cache_hits_delta", "Cache Hits Δ"],
    ["cache_misses_delta", "Cache Misses Δ"],
    ["pages_read_delta", "Pages Read Δ"],
    ["pages_written_delta", "Pages Written Δ"],
    ["wal_bytes_delta", "WAL Bytes Δ"],
    ["wal_durable_lsn", "WAL Durable LSN"],
    ["rows_mutated", "Rows Mutated"],
    ["db_action", "DB Action"],
    ["should_reply", "Should Reply"],
    ["cited_article_id", "Cited Article"],
    ["category_hint", "Category Hint"],
    ["likely_write_intent", "Write Intent"],
    ["error", "Error"],
  ];

  const kvGrid = el("div", "inspector-kv-grid");
  const renderedKeys = new Set();

  const appendKv = (label, rawVal) => {
    const box = el("div", "inspector-kv");
    box.appendChild(el("span", "", label));
    let display = rawVal;
    if (typeof rawVal === "boolean") display = rawVal ? "true" : "false";
    else if (label.includes("WAL Bytes") && Number.isFinite(Number(rawVal))) display = formatBytes(rawVal);
    box.appendChild(el("strong", "mono", String(display)));
    kvGrid.appendChild(box);
  };

  priorityKeys.forEach(([key, label]) => {
    if (Object.prototype.hasOwnProperty.call(detail, key) && detail[key] !== null && detail[key] !== undefined && detail[key] !== "") {
      renderedKeys.add(key);
      appendKv(label, detail[key]);
    }
  });

  Object.entries(detail).forEach(([key, val]) => {
    if (renderedKeys.has(key) || val === null || val === undefined || val === "") return;
    appendKv(key.replace(/_/g, " "), typeof val === "object" ? JSON.stringify(val) : val);
  });

  if (kvGrid.children.length > 0) {
    spanInspector.appendChild(kvGrid);
  }

  const rawDetails = el("details", "inspector-raw");
  rawDetails.appendChild(el("summary", "", "Raw span JSON"));
  const pre = document.createElement("pre");
  pre.textContent = JSON.stringify(
    {
      phase: p.phase,
      label: p.label,
      status: p.status,
      start_offset_ms: p.start_offset_ms,
      end_offset_ms: p.end_offset_ms,
      duration_ms: p.duration_ms,
      detail,
    },
    null,
    2,
  );
  rawDetails.appendChild(pre);
  spanInspector.appendChild(rawDetails);
}

function renderWaterfall(restorePhaseFocus = null) {
  const ctx = getActiveWaterfallContext();
  wfMeta.textContent = ctx.header;
  waterfall.replaceChildren();

  if (scaleMode === "log") {
    wfExplainer.replaceChildren();
    wfExplainer.appendChild(el("strong", "", "Log10 mode: "));
    wfExplainer.appendChild(
      document.createTextNode(
        "Bar widths use log10(1 + duration_ms) so sub-millisecond dbcore operations stay visible alongside multi-second OpenRouter calls. Select any row to inspect span metrics.",
      ),
    );
  } else {
    wfExplainer.replaceChildren();
    wfExplainer.appendChild(el("strong", "", "Linear mode: "));
    wfExplainer.appendChild(
      document.createTextNode(
        "Bars are positioned by true wall-clock offset (ms). Notice how sub-ms dbcore phases shrink to hairlines next to multi-second LLM calls.",
      ),
    );
  }

  const items = [...ctx.phases];
  if (ctx.inFlight) {
    items.push({
      phase: ctx.inFlight.phase,
      label: ctx.inFlight.label,
      start_offset_ms: ctx.inFlight.start_offset_ms || 0,
      end_offset_ms: ctx.inFlight.start_offset_ms || 0,
      duration_ms: null,
      status: "running",
      detail: { state: "executing now..." },
    });
  }

  if (items.length === 0) {
    waterfall.appendChild(
      el(
        "div",
        "empty-viz",
        "Waiting for a query trace. Submit an inquiry on the Agent Console to stream live phase timings.",
      ),
    );
    return;
  }

  const totalLinear = Math.max(
    1,
    ...items.map((p) => Number(p.end_offset_ms || 0)),
    items.reduce((a, p) => a + (Number(p.duration_ms) || 0), 0),
  );
  const logWeights = items.map((p) =>
    p.duration_ms === null ? 1.2 : Math.log10(1 + Math.max(0.1, Number(p.duration_ms) || 0)),
  );
  const totalLog = logWeights.reduce((a, b) => a + b, 0) || 1;

  // Axis Header Row
  const axisRow = el("div", "wf-axis mono");
  axisRow.appendChild(el("span", "", "Phase"));
  const ticks = el("div", "wf-axis-ticks");
  if (scaleMode === "linear") {
    [0, 0.25, 0.5, 0.75, 1].forEach((f) => {
      ticks.appendChild(el("span", "", fmtShortMs(totalLinear * f)));
    });
  } else {
    ["0%", "25%", "50%", "75%", "100% (log10)"].forEach((lbl) => {
      ticks.appendChild(el("span", "", lbl));
    });
  }
  axisRow.appendChild(ticks);
  axisRow.appendChild(el("span", "wf-dur", "Duration"));
  waterfall.appendChild(axisRow);

  let runningLogLeft = 0;
  let selectedItem = null;

  items.forEach((p, idx) => {
    const isSelected = selectedPhaseKey === p.phase;
    if (isSelected) selectedItem = p;

    const row = el("button", `wf-row ${isSelected ? "selected" : ""}`);
    row.type = "button";
    row.dataset.phase = p.phase;
    row.setAttribute("aria-pressed", isSelected ? "true" : "false");
    row.appendChild(el("span", "wf-label", `${p.label} (${p.status})`));

    const track = el("span", "wf-track");
    const bar = el("span", `wf-bar p-${p.phase} ${p.status === "running" ? "pulse" : ""}`);
    if (scaleMode === "linear") {
      const leftPct = Math.min(96, ((Number(p.start_offset_ms) || 0) / totalLinear) * 100);
      const widthPct =
        p.duration_ms === null
          ? Math.max(8, 100 - leftPct)
          : Math.max(1.2, ((Number(p.duration_ms) || 0) / totalLinear) * 100);
      bar.style.left = `${leftPct}%`;
      bar.style.width = `${Math.min(100 - leftPct, widthPct)}%`;
    } else {
      const widthPct = Math.max(3, (logWeights[idx] / totalLog) * 100);
      bar.style.left = `${Math.min(97, runningLogLeft)}%`;
      bar.style.width = `${Math.min(100 - runningLogLeft, widthPct)}%`;
      runningLogLeft += widthPct;
    }
    track.appendChild(bar);
    row.appendChild(track);
    row.appendChild(
      el("span", "wf-dur mono", p.duration_ms === null ? "running..." : fmtMs(p.duration_ms)),
    );

    row.addEventListener("click", () => {
      if (selectedPhaseKey === p.phase) {
        selectedPhaseKey = null;
        renderSpanInspector(null);
      } else {
        selectedPhaseKey = p.phase;
        renderSpanInspector(p);
      }
      renderWaterfall(p.phase);
    });

    waterfall.appendChild(row);
  });

  if (selectedItem) {
    renderSpanInspector(selectedItem);
  }

  if (restorePhaseFocus) {
    const btn = waterfall.querySelector(`.wf-row[data-phase="${CSS.escape(restorePhaseFocus)}"]`);
    if (btn) btn.focus();
  }
}

function renderRollingBenchmarks(rows) {
  benchBody.replaceChildren();
  whiskerChart.replaceChildren();

  const safeRows = Array.isArray(rows) ? rows : [];
  if (safeRows.length === 0) {
    whiskerChart.appendChild(el("div", "empty-viz", "No benchmark statistics available yet."));
    return;
  }

  const hasAnyRuns = safeRows.some(
    (r) =>
      Number(r.count || 0) > 0 &&
      (Number(r.p95_ms || 0) > 0 || Number(r.mean_ms || 0) > 0 || Number(r.median_ms || 0) > 0),
  );

  if (!hasAnyRuns) {
    whiskerChart.appendChild(
      el(
        "div",
        "empty-viz",
        "No phase runs recorded in this session yet. Submit a query on the Agent Console to populate Median / Mean / p95 ranges.",
      ),
    );
  } else {
    const LOG_MIN = Math.log10(0.1);
    const LOG_MAX = Math.log10(30000);
    const SPAN = LOG_MAX - LOG_MIN;
    const X_PAD = 8;
    const X_WIDTH = 344;

    const toX = (ms) => {
      const val = Number(ms);
      if (!Number.isFinite(val) || val <= 0) return X_PAD;
      const clamped = Math.max(0.1, Math.min(30000, val));
      const frac = (Math.log10(clamped) - LOG_MIN) / SPAN;
      return X_PAD + frac * X_WIDTH;
    };

    const axis = el("div", "whisker-axis mono");
    axis.appendChild(el("span", "", "Phase"));
    const ticks = el("div", "whisker-ticks");
    ["0.1ms", "1ms", "10ms", "100ms", "1s", "10s", "30s"].forEach((t) => {
      ticks.appendChild(el("span", "", t));
    });
    axis.appendChild(ticks);
    axis.appendChild(el("span", "whisker-stats", "p50 / p95"));
    whiskerChart.appendChild(axis);

    const gridTickMs = [0.1, 1, 10, 100, 1000, 10000, 30000];

    safeRows.forEach((r) => {
      const row = el("div", "whisker-row");
      const labelText = PHASE_NAMES[r.phase] || r.phase;
      row.appendChild(el("span", "whisker-label", labelText));

      const svg = svgEl("svg", {
        class: "whisker-svg",
        viewBox: "0 0 360 24",
        role: "img",
        "aria-label": `${labelText}: ${r.count} runs, median ${fmtMs(r.median_ms)}, mean ${fmtMs(r.mean_ms)}, p95 ${fmtMs(r.p95_ms)}`,
      });

      gridTickMs.forEach((msVal) => {
        const gx = toX(msVal);
        svg.appendChild(
          svgEl("line", {
            x1: gx.toFixed(1),
            y1: 2,
            x2: gx.toFixed(1),
            y2: 22,
            stroke: "rgba(0,0,0,0.1)",
            "stroke-width": 1,
          }),
        );
      });

      svg.appendChild(
        svgEl("line", {
          x1: X_PAD,
          y1: 12,
          x2: X_PAD + X_WIDTH,
          y2: 12,
          stroke: "rgba(0,0,0,0.18)",
          "stroke-width": 1.5,
        }),
      );

      const count = Number(r.count || 0);
      if (count > 0) {
        const xMed = toX(r.median_ms);
        const xMean = toX(r.mean_ms);
        const xP95 = toX(r.p95_ms);
        const xMin = Math.min(xMed, xMean, xP95);
        const xMax = Math.max(xMed, xMean, xP95);

        svg.appendChild(
          svgEl("line", {
            x1: xMin.toFixed(1),
            y1: 12,
            x2: xMax.toFixed(1),
            y2: 12,
            stroke: "#1C2F44",
            "stroke-width": 2.5,
            "stroke-linecap": "round",
          }),
        );

        // p95 cap
        svg.appendChild(
          svgEl("line", {
            x1: xP95.toFixed(1),
            y1: 6,
            x2: xP95.toFixed(1),
            y2: 18,
            stroke: "#000000",
            "stroke-width": 2.5,
            "stroke-linecap": "round",
          }),
        );

        // Mean tick (black outline + gold core)
        svg.appendChild(
          svgEl("line", {
            x1: xMean.toFixed(1),
            y1: 4,
            x2: xMean.toFixed(1),
            y2: 20,
            stroke: "#000000",
            "stroke-width": 4.5,
            "stroke-linecap": "round",
          }),
        );
        svg.appendChild(
          svgEl("line", {
            x1: xMean.toFixed(1),
            y1: 5,
            x2: xMean.toFixed(1),
            y2: 19,
            stroke: "#FFC600",
            "stroke-width": 2.2,
            "stroke-linecap": "round",
          }),
        );

        // Median circle
        svg.appendChild(
          svgEl("circle", {
            cx: xMed.toFixed(1),
            cy: 12,
            r: 4.5,
            fill: "#1C2F44",
            stroke: "#FFFFFF",
            "stroke-width": 1.3,
          }),
        );
      }

      row.appendChild(svg);
      row.appendChild(
        el(
          "span",
          "whisker-stats mono",
          count > 0 ? `${fmtShortMs(r.median_ms)} / ${fmtShortMs(r.p95_ms)}` : "0 runs",
        ),
      );
      whiskerChart.appendChild(row);
    });
  }

  safeRows.forEach((r) => {
    const tr = document.createElement("tr");
    tr.appendChild(el("td", "mono", r.phase));
    tr.appendChild(el("td", "mono", r.count));
    tr.appendChild(el("td", "mono", fmtMs(r.mean_ms)));
    tr.appendChild(el("td", "mono", fmtMs(r.median_ms)));
    tr.appendChild(el("td", "mono", fmtMs(r.p95_ms)));
    benchBody.appendChild(tr);
  });
}

function renderCorpusDistribution(tableCounts, vectors) {
  corpusBars.replaceChildren();
  const tc = tableCounts || {};
  const vec = vectors || {};

  const items = [
    { key: "tickets", label: "tickets", count: Number(tc.tickets || 0), fill: "#1C2F44" },
    { key: "customers", label: "customers", count: Number(tc.customers || 0), fill: "#1C2F44" },
    { key: "ticket_labels", label: "ticket_labels", count: Number(tc.ticket_labels || 0), fill: "#1C2F44" },
    { key: "kb_documents", label: "kb_documents", count: Number(tc.kb_documents || 0), fill: "#4A5568" },
    { key: "ticket_events", label: "ticket_events", count: Number(tc.ticket_events || 0), fill: "#136F41" },
    { key: "agent_actions", label: "agent_actions", count: Number(tc.agent_actions || 0), fill: "#136F41" },
    { key: "kb_vectors", label: "kb_vectors", count: Number(vec.kb_vectors || 0), fill: "#7A5C00" },
    { key: "ticket_vectors", label: "ticket_vectors", count: Number(vec.ticket_vectors || 0), fill: "#7A5C00" },
  ];

  const maxLog = Math.max(
    1,
    ...items.map((it) => Math.log10(1 + Math.max(0, it.count))),
  );

  items.forEach((it) => {
    const row = el("div", "corpus-row");
    row.appendChild(el("span", "corpus-name mono", it.label));

    const w = it.count > 0 ? Math.max(6, (Math.log10(1 + it.count) / maxLog) * 216) : 0;
    const svg = svgEl("svg", {
      class: "corpus-track-svg",
      viewBox: "0 0 220 14",
      role: "img",
      "aria-label": `${it.label}: ${it.count.toLocaleString()} entries`,
    });
    svg.appendChild(
      svgEl("rect", {
        x: 0,
        y: 1,
        width: 220,
        height: 12,
        rx: 6,
        fill: "#EFECE4",
      }),
    );
    if (w > 0) {
      svg.appendChild(
        svgEl("rect", {
          x: 0,
          y: 1,
          width: w.toFixed(1),
          height: 12,
          rx: 6,
          fill: it.fill,
        }),
      );
    }
    row.appendChild(svg);
    row.appendChild(el("span", "corpus-count mono", it.count.toLocaleString()));
    corpusBars.appendChild(row);
  });
}

function renderLatencyTrend(restoreFocusTraceId = null) {
  trendStrip.replaceChildren();
  const slice = recentTraces.slice(0, 12).reverse();
  trendSummary.textContent = `${slice.length} recent ${slice.length === 1 ? "trace" : "traces"}`;

  if (slice.length === 0) {
    const empty = el("div", "empty-viz", "No completed traces yet. Queries run on Agent Console appear here.");
    empty.style.gridColumn = "1 / -1";
    trendStrip.appendChild(empty);
    return;
  }

  const logVals = slice.map((t) => Math.log10(1 + Math.max(0.1, Number(t.total_ms) || 0)));
  const maxLog = Math.max(0.5, ...logVals);
  const activeId = userPinnedTrace ? selectedTraceId : recentTraces[0] ? recentTraces[0].trace_id : null;

  slice.forEach((t, idx) => {
    const isWrite = Boolean(t.db_action && t.db_action !== "none");
    const isSelected = activeId === t.trace_id;
    const heightPx = Math.round(12 + (logVals[idx] / maxLog) * 40);

    const btn = el("button", "trend-bar-btn");
    btn.type = "button";
    btn.dataset.trendTrace = String(t.trace_id);
    btn.setAttribute("aria-pressed", isSelected ? "true" : "false");
    btn.setAttribute(
      "aria-label",
      `Trace #${t.trace_id}, ${fmtMs(t.total_ms)}, ${isWrite ? t.db_action : "read-only"}`,
    );
    btn.title = `#${t.trace_id} · ${fmtMs(t.total_ms)} · ${t.db_action}`;

    const col = el("span", `trend-bar-col ${isWrite ? "is-write" : "is-read"}`);
    col.style.blockSize = `${heightPx}px`;
    btn.appendChild(col);
    btn.appendChild(el("span", "trend-bar-label mono", fmtShortMs(t.total_ms)));

    btn.addEventListener("click", () => {
      userPinnedTrace = true;
      selectedTraceId = t.trace_id;
      selectedPhaseKey = null;
      renderSpanInspector(null);
      syncTraceSelector();
      renderWaterfall();
      renderLatencyTrend(t.trace_id);
    });

    trendStrip.appendChild(btn);
  });

  if (restoreFocusTraceId) {
    const targetBtn = trendStrip.querySelector(
      `[data-trend-trace="${CSS.escape(String(restoreFocusTraceId))}"]`,
    );
    if (targetBtn) targetBtn.focus();
  }
}

function renderMutations() {
  mutationList.replaceChildren();
  const filtered =
    activeMutFilter === "all"
      ? allMutations
      : allMutations.filter((m) => m.table === activeMutFilter);

  if (activeMutFilter === "all") {
    mutCount.textContent = `${filtered.length} events`;
  } else {
    mutCount.textContent = `${filtered.length} of ${allMutations.length} events`;
  }

  if (filtered.length === 0) {
    mutationList.appendChild(
      el(
        "li",
        "muted",
        activeMutFilter === "all"
          ? "No mutations recorded yet."
          : `No mutations recorded for table "${activeMutFilter}".`,
      ),
    );
    return;
  }

  filtered.slice(0, 60).forEach((mut) => {
    const li = el("li", "mutation-item");
    li.appendChild(el("span", `tag ${mut.op === "PERSISTED" ? "" : "ok"} mono`, mut.op));
    li.appendChild(el("span", "tag gold mono", `#${mut.trace_id}`));
    li.appendChild(el("span", "mono", `${mut.table}[${mut.key}]`));
    const sum = el("span", "muted rtl-safe", mut.summary);
    sum.setAttribute("dir", "auto");
    li.appendChild(sum);
    mutationList.appendChild(li);
  });
}

function openRowDialog(row, cols, triggerNode) {
  lastRowTrigger = triggerNode || document.activeElement;
  const keyVal = cols.length > 0 ? row[cols[0]] : "";
  rowDialogTitle.textContent = `${activeTable} · Row Detail`;
  rowDialogSubtitle.textContent = keyVal ? `${cols[0]}=${keyVal}` : `${cols.length} columns`;
  rowDialogBody.replaceChildren();

  cols.forEach((c) => {
    const wrap = el("div", "row-dialog-field");
    wrap.appendChild(el("dt", "mono", c));
    const rawVal = row[c] === null || row[c] === undefined ? "—" : String(row[c]);
    const dd = el("dd", "mono rtl-safe", rawVal);
    dd.setAttribute("dir", "auto");
    wrap.appendChild(dd);
    rowDialogBody.appendChild(wrap);
  });

  if (typeof rowDialog.showModal === "function") {
    rowDialog.showModal();
    rowDialogClose.focus();
  }
}

function renderExplorerRows() {
  explorerHead.replaceChildren();
  explorerBody.replaceChildren();

  if (loadedRows.length === 0) {
    explorerStatus.textContent = `0 rows in ${activeTable}`;
    const tr = document.createElement("tr");
    tr.appendChild(el("td", "muted", `No rows in ${activeTable}.`));
    explorerBody.appendChild(tr);
    return;
  }

  const query = (tableFilter.value || "").trim().toLowerCase();
  const cols = Object.keys(loadedRows[0]);
  const visible = query
    ? loadedRows.filter((row) =>
        cols.some((c) => {
          const val = row[c];
          return val !== null && val !== undefined && String(val).toLowerCase().includes(query);
        }),
      )
    : loadedRows;

  explorerStatus.textContent = query
    ? `Showing ${visible.length} of ${loadedRows.length} loaded rows`
    : `Showing ${loadedRows.length} latest rows`;

  const hr = document.createElement("tr");
  hr.appendChild(el("th", "mono", "Inspect"));
  cols.forEach((c) => hr.appendChild(el("th", "mono", c)));
  explorerHead.appendChild(hr);

  if (visible.length === 0) {
    const tr = document.createElement("tr");
    const td = el("td", "muted", `No rows match "${tableFilter.value.trim()}".`);
    td.colSpan = cols.length + 1;
    tr.appendChild(td);
    explorerBody.appendChild(tr);
    return;
  }

  visible.forEach((row) => {
    const tr = el("tr", "is-clickable");

    const actionTd = document.createElement("td");
    const inspectBtn = el("button", "btn sm row-inspect-btn", "Inspect");
    inspectBtn.type = "button";
    const keyPreview = cols.length > 0 && row[cols[0]] !== undefined ? String(row[cols[0]]) : "row";
    inspectBtn.setAttribute("aria-label", `Inspect ${activeTable} row ${keyPreview}`);
    inspectBtn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      openRowDialog(row, cols, inspectBtn);
    });
    actionTd.appendChild(inspectBtn);
    tr.appendChild(actionTd);

    cols.forEach((c) => {
      const val = row[c] === null || row[c] === undefined ? "" : String(row[c]);
      const td = el("td", "mono rtl-safe", val);
      td.setAttribute("dir", "auto");
      td.title = val;
      tr.appendChild(td);
    });

    tr.addEventListener("click", () => {
      openRowDialog(row, cols, inspectBtn);
    });

    explorerBody.appendChild(tr);
  });
}

async function loadTable(name) {
  const reqSeq = ++tableLoadSeq;
  activeTable = name;
  const tabBtns = Array.from(document.querySelectorAll("#table-tabs .tab-btn"));
  tabBtns.forEach((btn) => {
    const isActive = btn.dataset.table === name;
    btn.setAttribute("aria-selected", isActive ? "true" : "false");
    btn.setAttribute("tabindex", isActive ? "0" : "-1");
    if (isActive && explorerPanel && btn.id) {
      explorerPanel.setAttribute("aria-labelledby", btn.id);
    }
  });

  explorerError.hidden = true;
  explorerStatus.textContent = `Loading ${name}...`;

  try {
    const resp = await fetch(`/api/tables/${encodeURIComponent(name)}?limit=25`);
    const rawBody = await resp.text();
    if (reqSeq !== tableLoadSeq) return;
    const data = safeParseJSON(rawBody);
    if (!resp.ok) {
      const detail = (data && data.error) || rawBody.slice(0, 120) || `HTTP ${resp.status}`;
      throw new Error(detail);
    }
    if (!data || !Array.isArray(data.rows)) {
      throw new Error("Server returned malformed table JSON.");
    }
    loadedRows = data.rows;
    renderExplorerRows();
  } catch (err) {
    if (reqSeq !== tableLoadSeq) return;
    loadedRows = [];
    explorerHead.replaceChildren();
    explorerBody.replaceChildren();
    explorerStatus.textContent = "Load failed";
    explorerErrorMsg.textContent = `Could not load "${name}": ${err && err.message ? err.message : "Network error"}`;
    explorerError.hidden = false;
  }
}

// Event Listeners
if (tableTabs) {
  const tabs = Array.from(tableTabs.querySelectorAll(".tab-btn"));
  tabs.forEach((btn, idx) => {
    btn.addEventListener("click", () => loadTable(btn.dataset.table));
    btn.addEventListener("keydown", (e) => {
      let nextIdx = null;
      if (e.key === "ArrowRight") nextIdx = (idx + 1) % tabs.length;
      else if (e.key === "ArrowLeft") nextIdx = (idx - 1 + tabs.length) % tabs.length;
      else if (e.key === "Home") nextIdx = 0;
      else if (e.key === "End") nextIdx = tabs.length - 1;
      if (nextIdx !== null) {
        e.preventDefault();
        tabs[nextIdx].focus();
        loadTable(tabs[nextIdx].dataset.table);
      }
    });
  });
}

if (tableFilter) {
  tableFilter.addEventListener("input", renderExplorerRows);
}

if (explorerRetry) {
  explorerRetry.addEventListener("click", () => loadTable(activeTable));
}

if (rowDialogClose) {
  rowDialogClose.addEventListener("click", () => rowDialog.close());
}

if (rowDialog) {
  rowDialog.addEventListener("close", () => {
    if (lastRowTrigger && lastRowTrigger.isConnected) {
      lastRowTrigger.focus();
    }
    lastRowTrigger = null;
  });
}

if (mutFilterBar) {
  mutFilterBar.querySelectorAll(".filter-pill").forEach((pill) => {
    pill.addEventListener("click", () => {
      activeMutFilter = pill.dataset.mutTable || "all";
      mutFilterBar.querySelectorAll(".filter-pill").forEach((p) => {
        p.setAttribute("aria-pressed", p === pill ? "true" : "false");
      });
      renderMutations();
    });
  });
}

traceSelector.addEventListener("change", () => {
  const val = traceSelector.value;
  if (val === "__auto__") {
    userPinnedTrace = false;
    selectedTraceId = null;
  } else {
    userPinnedTrace = true;
    selectedTraceId = val;
  }
  selectedPhaseKey = null;
  renderSpanInspector(null);
  renderWaterfall();
  renderLatencyTrend();
});

scaleLogBtn.addEventListener("click", () => {
  scaleMode = "log";
  scaleLogBtn.classList.add("dark");
  scaleLinearBtn.classList.remove("dark");
  scaleLogBtn.setAttribute("aria-pressed", "true");
  scaleLinearBtn.setAttribute("aria-pressed", "false");
  renderWaterfall();
});

scaleLinearBtn.addEventListener("click", () => {
  scaleMode = "linear";
  scaleLinearBtn.classList.add("dark");
  scaleLogBtn.classList.remove("dark");
  scaleLinearBtn.setAttribute("aria-pressed", "true");
  scaleLogBtn.setAttribute("aria-pressed", "false");
  renderWaterfall();
});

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
    const snap = safeParseJSON(ev.data);
    if (!snap) return;

    // Reset stale in-flight state on SSE reconnect
    liveTrace = null;
    activeQueryPill.hidden = true;

    updateKpis(snap, false);
    if (snap.rolling_benchmarks) renderRollingBenchmarks(snap.rolling_benchmarks);

    allMutations = Array.isArray(snap.recent_mutations) ? [...snap.recent_mutations] : [];
    renderMutations();

    recentTraces = Array.isArray(snap.recent_traces) ? [...snap.recent_traces] : [];
    syncTraceSelector();
    renderWaterfall();
    renderLatencyTrend();
  });

  es.addEventListener("query_started", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data) return;
    const msg = parsed.data;

    liveTrace = {
      trace_id: msg.trace_id,
      query: msg.query,
      vector_mode: msg.vector_mode,
      phases: [],
      inFlightPhase: null,
    };
    activeQueryPill.hidden = false;

    if (!userPinnedTrace) {
      selectedPhaseKey = null;
      renderSpanInspector(null);
      renderWaterfall();
    }
  });

  es.addEventListener("phase_started", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data) return;
    const msg = parsed.data;
    if (liveTrace && (!msg.trace_id || msg.trace_id === liveTrace.trace_id)) {
      liveTrace.inFlightPhase = msg;
      if (!userPinnedTrace) renderWaterfall();
    }
  });

  es.addEventListener("phase_complete", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data || !parsed.data.phase) return;
    const msg = parsed.data;
    if (liveTrace && (!msg.trace_id || msg.trace_id === liveTrace.trace_id)) {
      liveTrace.inFlightPhase = null;
      liveTrace.phases.push(msg.phase);
      if (!userPinnedTrace) renderWaterfall();
    }
  });

  es.addEventListener("db_mutation", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data) return;
    const mut = parsed.data;
    allMutations.unshift(mut);
    if (allMutations.length > 100) allMutations.pop();
    renderMutations();
    if (mut.table === activeTable) {
      loadTable(activeTable);
    }
  });

  es.addEventListener("trace_complete", (ev) => {
    const parsed = safeParseJSON(ev.data);
    if (!parsed || !parsed.data || !parsed.data.trace) return;
    const msg = parsed.data;
    const t = msg.trace;

    activeQueryPill.hidden = true;
    liveTrace = null;

    recentTraces = [t, ...recentTraces.filter((x) => x.trace_id !== t.trace_id)].slice(0, 50);
    syncTraceSelector();

    if (!userPinnedTrace) {
      renderWaterfall();
    }

    if (msg.snapshot) {
      updateKpis(msg.snapshot, true);
      if (msg.snapshot.rolling_benchmarks) {
        renderRollingBenchmarks(msg.snapshot.rolling_benchmarks);
      }
    }
    renderLatencyTrend();
    loadTable(activeTable);
  });
}

initToggletips();
loadTable(activeTable);
connectSSE();
