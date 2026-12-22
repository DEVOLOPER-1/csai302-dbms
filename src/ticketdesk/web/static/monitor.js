"use strict";

const sseStatus = document.getElementById("sse-status");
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
const benchBody = document.getElementById("bench-body");
const mutationList = document.getElementById("mutation-list");
const explorerHead = document.getElementById("explorer-head");
const explorerBody = document.getElementById("explorer-body");

let activeTable = "agent_actions";
let activeTracePhases = [];
let activeTraceHeader = "";

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function formatBytes(bytes) {
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${bytes} B`;
}

function updateKpis(snapshot) {
  const p = snapshot.pool;
  if (p) {
    kpiHitRatio.textContent = `${(p.hit_ratio * 100).toFixed(1)}%`;
    kpiHitDetail.textContent = `${p.cache_hits} hits / ${p.cache_misses} misses`;
    kpiIo.textContent = `${p.pages_read}R / ${p.pages_written}W`;
    kpiEvictions.textContent = `${p.evictions} evictions (${p.frames_in_use}/${p.capacity})`;
    kpiWalLsn.textContent = String(p.wal_durable_lsn);
    kpiWalBytes.textContent = formatBytes(p.wal_bytes);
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
    kpiVectors.textContent = `${snapshot.vectors.kb_vectors} KB vecs (nlist=${snapshot.vectors.ivf_nlist})`;
  }
}

function renderWaterfall(headerText, phases) {
  wfMeta.textContent = headerText;
  waterfall.replaceChildren();
  const total = phases.reduce((acc, p) => acc + (Number(p.duration_ms) || 0), 0) || 1;
  phases.forEach((p) => {
    const row = el("div", "wf-row");
    row.appendChild(el("div", "", `${p.label} (${p.status})`));
    const track = el("div", "wf-track");
    const pct = Math.max(1, Math.min(100, ((Number(p.duration_ms) || 0) / total) * 100));
    const bar = el("div", `wf-bar p-${p.phase}`);
    bar.style.width = `${pct}%`;
    track.appendChild(bar);
    row.appendChild(track);
    row.appendChild(el("div", "mono", `${Number(p.duration_ms).toFixed(2)} ms`));
    waterfall.appendChild(row);
  });
}

function renderRollingBenchmarks(rows) {
  benchBody.replaceChildren();
  rows.forEach((r) => {
    const tr = document.createElement("tr");
    tr.appendChild(el("td", "mono", r.phase));
    tr.appendChild(el("td", "mono", r.count));
    tr.appendChild(el("td", "mono", r.mean_ms.toFixed(2)));
    tr.appendChild(el("td", "mono", r.median_ms.toFixed(2)));
    tr.appendChild(el("td", "mono", r.p95_ms.toFixed(2)));
    benchBody.appendChild(tr);
  });
}

function prependMutation(mut) {
  const firstMuted = mutationList.querySelector("li.muted");
  if (firstMuted) firstMuted.remove();
  const li = el("li", "mutation-item");
  li.appendChild(el("span", "pill ok mono", mut.op));
  li.appendChild(el("span", "mono", `${mut.table}[${mut.key}]`));
  li.appendChild(el("span", "muted", mut.summary));
  mutationList.prepend(li);
  while (mutationList.children.length > 50) {
    mutationList.lastElementChild.remove();
  }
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
        tr.appendChild(el("td", "mono", val.length > 72 ? `${val.slice(0, 72)}...` : val));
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

function connectSSE() {
  const es = new EventSource("/api/events");
  es.onopen = () => {
    sseStatus.textContent = "SSE Live";
    sseStatus.className = "pill ok";
  };
  es.onerror = () => {
    sseStatus.textContent = "SSE Reconnecting...";
    sseStatus.className = "pill warn";
  };

  es.addEventListener("snapshot", (ev) => {
    const snap = JSON.parse(ev.data);
    updateKpis(snap);
    if (snap.rolling_benchmarks) renderRollingBenchmarks(snap.rolling_benchmarks);
    if (snap.recent_mutations && snap.recent_mutations.length > 0) {
      mutationList.replaceChildren();
      [...snap.recent_mutations].reverse().forEach(prependMutation);
    }
    if (snap.recent_traces && snap.recent_traces.length > 0) {
      const latest = snap.recent_traces[0];
      renderWaterfall(
        `Latest #${latest.trace_id} | ${latest.total_ms.toFixed(1)} ms | ${latest.db_action} | ${latest.resolved_model}`,
        latest.phases,
      );
    }
  });

  es.addEventListener("query_started", (ev) => {
    const msg = JSON.parse(ev.data).data;
    activeTracePhases = [];
    activeTraceHeader = `Running #${msg.trace_id} (${msg.vector_mode}): ${msg.query.slice(0, 64)}`;
    renderWaterfall(activeTraceHeader, activeTracePhases);
  });

  es.addEventListener("phase_complete", (ev) => {
    const msg = JSON.parse(ev.data).data;
    activeTracePhases.push(msg.phase);
    renderWaterfall(activeTraceHeader, activeTracePhases);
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
    renderWaterfall(
      `Completed #${t.trace_id} | ${t.total_ms.toFixed(1)} ms | ${t.db_action} | ${t.resolved_model}`,
      t.phases,
    );
    if (msg.snapshot) {
      updateKpis(msg.snapshot);
      if (msg.snapshot.rolling_benchmarks) {
        renderRollingBenchmarks(msg.snapshot.rolling_benchmarks);
      }
    }
    loadTable(activeTable);
  });
}

loadTable(activeTable);
connectSSE();
