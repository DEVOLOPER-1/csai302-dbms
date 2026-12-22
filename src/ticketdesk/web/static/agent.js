"use strict";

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
const keyStatus = document.getElementById("key-status");

function createEl(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined && text !== null) el.textContent = String(text);
  return el;
}

function renderExchange(trace) {
  if (emptyState) emptyState.remove();

  const card = createEl("article", "exchange");
  const header = createEl("div", "exchange-header");
  header.appendChild(createEl("strong", "", `Query #${trace.trace_id}`));

  const badges = createEl("div", "nav-actions");
  badges.appendChild(
    createEl(
      "span",
      `pill ${trace.should_reply ? "ok" : "warn"}`,
      trace.should_reply ? "Replied" : "No reply sent",
    ),
  );
  badges.appendChild(
    createEl(
      "span",
      `pill ${trace.db_action === "none" ? "" : "ok"}`,
      trace.db_action === "none" ? "DB: read-only" : `DB: ${trace.db_action}`,
    ),
  );
  badges.appendChild(createEl("span", "pill mono", `${trace.total_ms.toFixed(1)} ms`));
  badges.appendChild(
    createEl(
      "span",
      `pill mono ${trace.fallback_used ? "warn" : ""}`,
      trace.resolved_model,
    ),
  );
  header.appendChild(badges);
  card.appendChild(header);

  card.appendChild(createEl("div", "", `User: ${trace.query}`));

  const replyBox = createEl("div", `reply-box ${trace.should_reply ? "" : "silent"}`);
  if (trace.should_reply && trace.reply_text) {
    replyBox.appendChild(createEl("div", "", trace.reply_text));
  } else {
    replyBox.appendChild(
      createEl("div", "muted", "Agent intentionally chose not to send a reply."),
    );
  }
  const metaText = [
    `Rationale: ${trace.rationale}`,
    trace.cited_article_id ? `Cited KB: ${trace.cited_article_id}` : null,
    trace.target_ticket_id ? `Ticket: ${trace.target_ticket_id}` : null,
    `Mutations: ${trace.mutations.length}`,
  ]
    .filter(Boolean)
    .join(" | ");
  replyBox.appendChild(createEl("div", "muted mono", metaText));
  card.appendChild(replyBox);

  const phasesLine = trace.phases
    .map((p) => `${p.label}: ${p.duration_ms.toFixed(1)}ms`)
    .join("  ->  ");
  card.appendChild(createEl("div", "muted mono", phasesLine));

  timeline.prepend(card);
}

async function loadInitialState() {
  try {
    const resp = await fetch("/api/state");
    const state = await resp.json();
    if (state.openrouter_configured) {
      keyStatus.textContent = `OpenRouter ready (${state.default_model})`;
      keyStatus.className = "pill ok";
    } else {
      keyStatus.textContent = "openrouterKey missing (fallback mode)";
      keyStatus.className = "pill warn";
    }
    if (Array.isArray(state.recent_traces) && state.recent_traces.length > 0) {
      [...state.recent_traces].reverse().forEach(renderExchange);
    }
  } catch {
    keyStatus.textContent = "Server offline";
    keyStatus.className = "pill danger";
  }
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
  formStatus.textContent = "Running OpenRouter -> Vector Search -> dbcore...";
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
    renderExchange(data);
    queryInput.value = "";
    formStatus.textContent = `Completed #${data.trace_id} in ${data.total_ms.toFixed(1)} ms (${data.db_action}).`;
  } catch (err) {
    formStatus.textContent = `Error: ${err.message}`;
  } finally {
    submitBtn.disabled = false;
  }
});

loadInitialState();
