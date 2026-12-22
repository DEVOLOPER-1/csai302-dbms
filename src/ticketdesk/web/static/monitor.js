"use strict";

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

const wfMeta = document.getElementById("wf-meta");
const waterfall = document.getElementById("waterfall");
const spanInspector = document.getElementById("span-inspector");
const scaleLogBtn = document.getElementById("scale-log");
const scaleLinearBtn = document.getElementById("scale-linear");
const benchBody = document.getElementById("bench-body");
const mutationList = document.getElementById("mutation-list");
const mutCount = document.getElementById("mut-count");
const explorerHead = document.getElementById("explorer-head");
const explorerBody = document.getElementById("explorer-body");

let activeTable = "agent_actions";
let scaleMode = "log";
let currentPhases = [];
let currentHeader = "Waiting for query from Agent Console...";
let inFlightPhase = null;
let selectedPhaseKey = null;

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function fmtMs(ms) {
  const val = Number(ms) || 0;
  if (val >= 1000) return `${(val / 1000).toFixed(2)} s`;
  return `${val.toFixed(2)} ms`;
}

function formatBytes(bytes) {
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${bytes} B`;
}

function flashCard(id) {
  const node = document.getElementById(id);
  if (!node) return;
  node.classList.remove("flash-update");
  void node.offsetWidth;
  node.classList.add("flash-update");
}

function updateKpis(snapshot, shouldFlash = false) {
  const p = snapshot.pool;
  if (p) {
    kpiHitRatio.textContent = `${(p.hit_ratio * 100).toFixed(1)}%`;
    kpiHitDetail.textContent = `${p.cache_hits} hits / ${p.cache_misses} misses`;
    kpiIo.textContent = `${p.pages_read}R / ${p.pages_written}W`;
    kpiEvictions.textContent = `${p.evictions} evictions (${p.frames_in_use}/${p.capacity} frames)`;
    kpiWalLsn.textContent = `LSN ${p.wal_durable_lsn}`;
    kpiWalBytes.textContent = `${formatBytes(p.wal_bytes)} on disk`;
  }
  if (snapshot.transactions) {
    kpiTx.textContent = `${snapshot.transactions.committed} committed`;
    kpiTxSkip.textContent = `${snapshot.transactions.skipped} read-only`;
  }
  if (snapshot.table_counts) {
    const tc = snapshot.table_counts;
    kpiRows.textContent = `${tc.tickets || 0} / ${tc.agent_actions || 0}`;
  }
  if (snapshot.vectors) {
    kpiVectors.textContent = `${snapshot.vectors.kb_vectors} KB vectors (nlist=${snapshot.vectors.ivf_nlist})`;
  }
  if (shouldFlash) {
    ["card-hit", "card-io", "card-wal", "card-tx", "card-rows"].forEach(flashCard);
  }
}

function renderWaterfall() {
  wfMeta.textContent = currentHeader;
  waterfall.replaceChildren();

  const items = [...currentPhases];
  if (inFlightPhase) {
    items.push({
      phase: inFlightPhase.phase,
      label: inFlightPhase.label,
      start_offset_ms: inFlightPhase.start_offset_ms || 0,
      end_offset_ms: inFlightPhase.start_offset_ms || 0,
      duration_ms: null,
      status: "running",
      detail: { state: "executing now..." },
    });
  }
  if (items.length === 0) return;

  const totalLinear = Math.max(
    1,
    ...items.map((p) => Number(p.end_offset_ms || 0)),
    items.reduce((a, p) => a + (Number(p.duration_ms) || 0), 0),
  );
  const logWeights = items.map((p) =>
    p.duration_ms === null ? 1.2 : Math.log10(1 + Math.max(0.1, Number(p.duration_ms) || 0)),
  );
  const totalLog = logWeights.reduce((a, b) => a + b, 0) || 1;
  let runningLogLeft = 0;

  items.forEach((p, idx) => {
    const row = el("div", `wf-row ${selectedPhaseKey === p.phase ? "selected" : ""}`);
    row.appendChild(el("div", "wf-label", `${p.label} (${p.status})`));

    const track = el("div", "wf-track");
    const bar = el("div", `wf-bar p-${p.phase} ${p.status === "running" ? "pulse" : ""}`);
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
      el("div", "wf-dur mono", p.duration_ms === null ? "running..." : fmtMs(p.duration_ms)),
    );

    row.addEventListener("click", () => {
      selectedPhaseKey = p.phase;
      spanInspector.hidden = false;
      spanInspector.textContent = `${p.label} (${p.status}) | start=${fmtMs(p.start_offset_ms)} | duration=${p.duration_ms === null ? "running" : fmtMs(p.duration_ms)}\n${JSON.stringify(p.detail || {}, null, 2)}`;
      renderWaterfall();
    });
    waterfall.appendChild(row);
  });
}

function renderRollingBenchmarks(rows) {
  benchBody.replaceChildren();
  rows.forEach((r) => {
    const tr = document.createElement("tr");
    tr.appendChild(el("td", "mono", r.phase));
    tr.appendChild(el("td", "mono", r.count));
    tr.appendChild(el("td", "mono", fmtMs(r.mean_ms)));
    tr.appendChild(el("td", "mono", fmtMs(r.median_ms)));
    tr.appendChild(el("td", "mono", fmtMs(r.p95_ms)));
    benchBody.appendChild(tr);
  });
}

function prependMutation(mut) {
  const firstMuted = mutationList.querySelector("li.muted");
  if (firstMuted) firstMuted.remove();
  const li = el("li", "mutation-item");
  li.appendChild(el("span", `pill ${mut.op === "PERSISTED" ? "" : "ok"} mono`, mut.op));
  li.appendChild(el("span", "pill mono", `#${mut.trace_id}`));
  li.appendChild(el("span", "mono", `${mut.table}[${mut.key}]`));
  li.appendChild(el("span", "muted", mut.summary));
  mutationList.prepend(li);
  while (mutationList.children.length > 50) {
    mutationList.lastElementChild.remove();
  }
  mutCount.textContent = `${mutationList.children.length} events`;
}

async function loadTable(name) {
  activeTable = name;
  document.querySelectorAll("#table-tabs .tab-btn").forEach((btn) => {
    btn.setAttribute("aria-selected", btn.dataset.table === name ? "true" : "false");
  });
  try {
    const resp = await fetch(`/api/tables/${encodeURIComponent(name)}?limit=25`);
    const data = await resp.json();
    const rows = data.rows || [];
    explorerHead.replaceChildren();
    explorerBody.replaceChildren();
    if (rows.length === 0) {
      const tr = document.createElement("tr");
      tr.appendChild(el("td", "muted", `No rows in ${name}.`));
      explorerBody.appendChild(tr);
      return;
    }
    const cols = Object.keys(rows[0]);
    const hr = document.createElement("tr");
    cols.forEach((c) => hr.appendChild(el("th", "mono", c)));
    explorerHead.appendChild(hr);

    rows.forEach((row) => {
      const tr = document.createElement("tr");
      cols.forEach((c) => {
        const val = row[c] === null || row[c] === undefined ? "" : String(row[c]);
        const td = el("td", "mono", val);
        td.title = val;
        tr.appendChild(td);
      });
      explorerBody.appendChild(tr);
    });
  } catch {
    explorerBody.replaceChildren();
  }
}

document.querySelectorAll("#table-tabs .tab-btn").forEach((btn) => {
  btn.addEventListener("click", () => loadTable(btn.dataset.table));
});

scaleLogBtn.addEventListener("click", () => {
  scaleMode = "log";
  scaleLogBtn.classList.add("primary");
  scaleLinearBtn.classList.remove("primary");
  scaleLogBtn.setAttribute("aria-pressed", "true");
  scaleLinearBtn.setAttribute("aria-pressed", "false");
  renderWaterfall();
});

scaleLinearBtn.addEventListener("click", () => {
  scaleMode = "linear";
  scaleLinearBtn.classList.add("primary");
  scaleLogBtn.classList.remove("primary");
  scaleLinearBtn.setAttribute("aria-pressed", "true");
  scaleLogBtn.setAttribute("aria-pressed", "false");
  renderWaterfall();
});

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
    const snap = JSON.parse(ev.data);
    updateKpis(snap, false);
    if (snap.rolling_benchmarks) renderRollingBenchmarks(snap.rolling_benchmarks);
    if (snap.recent_mutations && snap.recent_mutations.length > 0) {
      mutationList.replaceChildren();
      [...snap.recent_mutations].reverse().forEach(prependMutation);
    }
    if (snap.recent_traces && snap.recent_traces.length > 0) {
      const latest = snap.recent_traces[0];
      currentPhases = latest.phases;
      inFlightPhase = null;
      currentHeader = `Latest #${latest.trace_id} | ${fmtMs(latest.total_ms)} | ${latest.db_action} | ${latest.resolved_model}`;
      renderWaterfall();
    }
  });

  es.addEventListener("query_started", (ev) => {
    const msg = JSON.parse(ev.data).data;
    activeQueryPill.hidden = false;
    currentPhases = [];
    inFlightPhase = null;
    selectedPhaseKey = null;
    spanInspector.hidden = true;
    currentHeader = `Running #${msg.trace_id} (${msg.vector_mode}): ${msg.query.slice(0, 72)}`;
    renderWaterfall();
  });

  es.addEventListener("phase_started", (ev) => {
    inFlightPhase = JSON.parse(ev.data).data;
    renderWaterfall();
  });

  es.addEventListener("phase_complete", (ev) => {
    const p = JSON.parse(ev.data).data.phase;
    inFlightPhase = null;
    currentPhases.push(p);
    renderWaterfall();
  });

  es.addEventListener("db_mutation", (ev) => {
    const mut = JSON.parse(ev.data).data;
    prependMutation(mut);
    if (mut.table === activeTable) {
      loadTable(activeTable);
    }
  });

  es.addEventListener("trace_complete", (ev) => {
    const msg = JSON.parse(ev.data).data;
    const t = msg.trace;
    activeQueryPill.hidden = true;
    inFlightPhase = null;
    currentPhases = t.phases;
    currentHeader = `Completed #${t.trace_id} | ${fmtMs(t.total_ms)} | ${t.db_action} | ${t.resolved_model}`;
    renderWaterfall();
    if (msg.snapshot) {
      updateKpis(msg.snapshot, true);
      if (msg.snapshot.rolling_benchmarks) {
        renderRollingBenchmarks(msg.snapshot.rolling_benchmarks);
      }
    }
    loadTable(activeTable);
  });
}

loadTable(activeTable);
connectSSE();
