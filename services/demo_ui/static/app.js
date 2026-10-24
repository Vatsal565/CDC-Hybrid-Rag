"use strict";

/* CDC Hybrid RAG console. Talks only to the console server (services/demo_ui/app.py), which
   mints the reader's token and calls the query API. All text is inserted as text, never HTML. */

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v == null || v === false) continue;
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = v;
    else if (k === "dataset") Object.assign(node.dataset, v);
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat()) {
    if (c == null || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}

const fmt = {
  ms: (ms) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)} s`),
  num: (n) => (typeof n === "number" ? n.toLocaleString("en-GB") : "—"),
  age: (s) => (typeof s === "number" ? `${s.toFixed(1)} s` : "—"),
  type: (t) => (t || "").replace(/_/g, " "),
  date(iso) {
    const d = new Date(iso);
    return isNaN(d) ? "" : d.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric" });
  },
};

class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function detailOf(body, status) {
  const d = body && body.detail;
  if (!d) return `HTTP ${status}`;
  if (typeof d === "string") return d;
  if (Array.isArray(d)) return d.map((x) => x.msg || JSON.stringify(x)).join("; ");
  return JSON.stringify(d);
}

async function api(path, { method = "GET", body } = {}) {
  const res = await fetch(path, {
    method,
    headers: body ? { "content-type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  let data = null;
  try {
    data = await res.json();
  } catch {
    /* no JSON body */
  }
  if (!res.ok) throw new HttpError(res.status, detailOf(data, res.status));
  return data;
}

const state = { people: [], byId: new Map(), reader: null, systemTimer: null };

/* ------------------------------------------------------------------ views */

const VIEWS = ["ask", "search", "live", "system"];

function showView(name) {
  if (!VIEWS.includes(name)) name = "ask";
  for (const v of VIEWS) $(`#view-${v}`).hidden = v !== name;
  for (const a of $$(".sections a")) {
    if (a.dataset.view === name) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  }
  clearInterval(state.systemTimer);
  if (name === "system") {
    refreshSystem();
    state.systemTimer = setInterval(refreshSystem, 3000);
  }
}

/* Deep links: #search?q=CUST-0047, #ask?q=...&as=eid_9b023657 open a section and run it. */
function route() {
  const [name, query] = location.hash.slice(1).split("?");
  showView(name);
  const params = new URLSearchParams(query || "");
  const as = params.get("as");
  if (as && state.byId.has(as) && state.reader && state.reader.sub !== as) {
    $("#reader").value = as;
    setReader(as);
  }
  const q = params.get("q");
  if (!q || !state.reader) return;
  if (name === "search") {
    $("#search-q").value = q;
    search(q);
  } else if (name === "ask") {
    $("#ask-q").value = q;
    ask(q);
  }
}

window.addEventListener("hashchange", route);

/* ------------------------------------------------------------------ reader */

async function loadPeople() {
  const data = await api("/api/people");
  const select = $("#reader");
  select.replaceChildren();
  for (const t of data.tenants) {
    const group = el("optgroup", { label: t.tenant });
    for (const r of t.readers) {
      const person = { ...r, tenant: t.tenant };
      state.byId.set(r.sub, person);
      state.people.push(person);
      const teams = `${r.groups.length} team${r.groups.length === 1 ? "" : "s"}`;
      group.append(el("option", { value: r.sub, title: r.groups.join(", "), text: `${r.sub} · ${teams}` }));
    }
    select.append(group);
  }
  let saved = null;
  try {
    saved = localStorage.getItem("reader");
  } catch {
    /* storage unavailable */
  }
  select.value = state.byId.has(saved) ? saved : data.default;
  setReader(select.value);
  select.addEventListener("change", () => setReader(select.value));
}

function setReader(sub) {
  const r = state.byId.get(sub);
  state.reader = r;
  try {
    localStorage.setItem("reader", sub);
  } catch {
    /* storage unavailable */
  }
  $("#r-tenant").textContent = r.tenant;
  $("#r-groups").replaceChildren(...r.groups.map((g) => el("span", { class: "tag", text: g })));
  $("#r-principals").textContent = [r.sub, ...r.groups.map((g) => `group:${g}`)].join(" · ");
  suggestions("#ask-suggest", r.ask, (q) => {
    $("#ask-q").value = q;
    ask(q);
  });
  suggestions("#search-suggest", r.search, (q) => {
    $("#search-q").value = q;
    search(q);
  });
}

function suggestions(sel, items, pick) {
  const box = $(sel);
  box.replaceChildren();
  if (!items || !items.length) return;
  box.append(el("span", { class: "lead", text: "Try" }));
  items.forEach((q, i) => {
    if (i) box.append(el("span", { class: "dot", text: "·" }));
    box.append(el("button", { type: "button", text: q, onclick: () => pick(q) }));
  });
}

/* ------------------------------------------------------------------ health */

async function refreshHealth() {
  const h = $("#health");
  try {
    const s = await api("/api/health");
    if (!s.up) {
      h.className = "health bad";
      h.textContent = "Query API not running";
      return;
    }
    const ages = Object.values(s.canary_age_s || {});
    const oldest = ages.length ? Math.max(...ages) : null;
    if (s.serving) {
      h.className = "health ok";
      h.textContent = `Serving · indexes checked ${oldest == null ? "" : oldest.toFixed(0) + " s ago"}`;
      h.title = "Age of the canary row in each index; the API refuses to serve past 30 s";
    } else {
      h.className = "health bad";
      h.textContent = `Not serving · ${s.reason || "unknown reason"}`;
    }
  } catch {
    h.className = "health bad";
    h.textContent = "Console server unreachable";
  }
}

/* ------------------------------------------------------------------ I. Ask */

let askRun = 0;

async function ask(query) {
  query = query.trim();
  if (!query || !state.reader) return;
  const run = ++askRun;
  $("#answer").hidden = false;
  $("#answer-sources-block").hidden = true;
  $("#answer-context-block").hidden = true;
  $("#answer-meta").textContent = "Searching the passages this reader may read…";
  $("#answer-text").replaceChildren();
  const started = performance.now();

  let res;
  try {
    res = await fetch("/api/answer", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ reader: state.reader.sub, query }),
    });
  } catch {
    return answerError(run, "The console server is not answering.");
  }
  if (!res.ok) {
    let body = null;
    try {
      body = await res.json();
    } catch {
      /* no JSON body */
    }
    return answerError(run, detailOf(body, res.status), res.status);
  }

  const ctx = { run, context: [], model: null, node: null, caret: null, started };
  const stream = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    const { value, done } = await stream.read();
    if (done) break;
    if (run !== askRun) {
      stream.cancel();
      return;
    }
    buffer += decoder.decode(value, { stream: true });
    let cut;
    while ((cut = buffer.indexOf("\n\n")) >= 0) {
      const ev = parseEvent(buffer.slice(0, cut));
      buffer = buffer.slice(cut + 2);
      if (ev) onAnswerEvent(ev, ctx);
    }
  }
}

function parseEvent(raw) {
  let event = "message";
  const data = [];
  for (const line of raw.split("\n")) {
    if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("data:")) data.push(line.slice(5).trimStart());
  }
  if (!data.length) return null;
  try {
    return { event, data: JSON.parse(data.join("\n")) };
  } catch {
    return null;
  }
}

function onAnswerEvent({ event, data }, ctx) {
  const meta = $("#answer-meta");
  const text = $("#answer-text");
  if (event === "context") {
    ctx.context = data.citations || [];
    ctx.model = data.model;
    renderContext(ctx.context, []);
    if (!ctx.context.length) return;
    meta.replaceChildren(
      `${ctx.context.length} passages after reranking · writing with `,
      el("span", { class: "model", text: data.model }),
      "…",
    );
    ctx.caret = el("span", { class: "caret" });
    ctx.node = el("p", { class: "streaming" }, ctx.caret);
    text.replaceChildren(ctx.node);
  } else if (event === "token" && ctx.caret) {
    ctx.caret.before(data.text);
  } else if (event === "done") {
    renderFinal(data, ctx, performance.now() - ctx.started);
  } else if (event === "error") {
    answerError(ctx.run, data.detail || "The answer could not be completed.");
  }
}

function renderFinal(a, ctx, elapsed) {
  const meta = $("#answer-meta");
  const text = $("#answer-text");
  if (a.status !== "answered") {
    text.replaceChildren(
      el(
        "p",
        { class: "notice" },
        "The documents this reader may see don’t answer this.",
        el("small", {
          text: ctx.context.length
            ? "The model found no answer it could support with the passages below."
            : "No passage this reader may see matched the question, so no model was asked.",
        }),
      ),
    );
    meta.replaceChildren(
      ...(a.model ? ["Checked with ", el("span", { class: "model", text: a.model }), " · "] : []),
      fmt.ms(elapsed),
    );
    renderContext(ctx.context, []);
    return;
  }
  renderAnswerText(text, a.answer);
  const used = a.citations.map((c) => c.n);
  meta.replaceChildren(
    "Answered by ",
    el("span", { class: "model", text: a.model }),
    ` · ${fmt.ms(elapsed)} · cites ${used.length} of ${ctx.context.length} passages`,
  );
  $("#answer-sources").replaceChildren(...a.citations.map((c) => sourceItem(c, `src-${c.n}`)));
  $("#answer-sources-block").hidden = false;
  renderContext(ctx.context, used);
}

function sourceItem(c, id) {
  const where = [fmt.type(c.source_type), c.source_id, fmt.date(c.updated_at), `doc ${c.doc_id}`];
  return el(
    "li",
    { id },
    el("span", { class: "n", text: c.n }),
    el(
      "div",
      {},
      el("div", { class: "src-title", text: c.title }),
      el("div", { class: "src-meta", text: where.filter(Boolean).join(" · ") }),
      el("div", { class: "src-snippet", text: c.snippet }),
    ),
  );
}

function renderContext(items, used) {
  $("#answer-context-block").hidden = !items.length;
  $("#answer-context").replaceChildren(
    ...items.map((c) => {
      const li = sourceItem(c);
      if (used.includes(c.n)) li.classList.add("cited");
      return li;
    }),
  );
}

function renderAnswerText(container, answer) {
  container.replaceChildren();
  const bullet = /^\s*(?:[-*•]|\d+[.)])\s+/;
  for (const block of answer.split(/\n{2,}/)) {
    const lines = block.split("\n").filter((l) => l.trim());
    if (!lines.length) continue;
    if (lines.every((l) => bullet.test(l))) {
      container.append(el("ul", {}, lines.map((l) => inline(el("li"), l.replace(bullet, "")))));
    } else {
      container.append(inline(el("p"), lines.map((l) => l.replace(/^#+\s*/, "")).join(" ")));
    }
  }
}

function inline(node, text) {
  for (const part of text.split(/(\*\*[^*]+\*\*|\[\d+\])/)) {
    if (!part) continue;
    const cite = /^\[(\d+)\]$/.exec(part);
    if (cite) {
      const n = cite[1];
      node.append(
        el("sup", { class: "cite" }, el("a", { href: `#src-${n}`, text: n, onclick: (e) => jumpTo(e, n) })),
      );
    } else if (part.startsWith("**") && part.endsWith("**")) {
      node.append(el("strong", { text: part.slice(2, -2) }));
    } else {
      node.append(part);
    }
  }
  return node;
}

function jumpTo(event, n) {
  event.preventDefault();
  const target = document.getElementById(`src-${n}`);
  if (!target) return;
  target.scrollIntoView({ behavior: "smooth", block: "center" });
  target.classList.add("flash");
  setTimeout(() => target.classList.remove("flash"), 1400);
}

function answerError(run, message, status) {
  if (run !== askRun) return;
  const hint = {
    429: "Every model in the list is rate limited. Wait a minute and ask again.",
    503: "The API is running but can’t answer right now.",
    502: "Start the query API with make api.",
  }[status];
  $("#answer-meta").textContent = status ? `HTTP ${status}` : "";
  $("#answer-text").replaceChildren(
    el("p", { class: "notice error" }, message, hint ? el("small", { text: hint }) : null),
  );
}

/* ------------------------------------------------------------------ II. Search */

let searchRun = 0;
const MODES = ["bm25", "vector", "hybrid"];

async function search(query) {
  query = query.trim();
  if (!query || !state.reader) return;
  const run = ++searchRun;
  $("#columns").hidden = false;
  $("#isolation").hidden = true;
  for (const col of $$(".col")) {
    $(".col-meta", col).textContent = "searching…";
    $(".results", col).replaceChildren();
  }
  const found = await Promise.all(
    MODES.map(async (mode) => {
      try {
        const data = await api("/api/search", {
          method: "POST",
          body: { reader: state.reader.sub, query, mode, k: 8 },
        });
        if (run === searchRun) renderColumn(mode, data);
        return data;
      } catch (e) {
        if (run === searchRun) renderColumnError(mode, e);
        return null;
      }
    }),
  );
  if (run === searchRun && found[2]) isolationCheck(query, found[2], run);
}

function renderColumn(mode, data) {
  const col = $(`.col[data-mode="${mode}"]`);
  const n = data.results.length;
  $(".col-meta", col).textContent = `${n} result${n === 1 ? "" : "s"} · ${fmt.ms(data.elapsed_ms)}`;
  const list = $(".results", col);
  if (!n) {
    list.replaceChildren(el("li", { class: "empty" }, "Nothing this reader may see matches."));
    return;
  }
  list.replaceChildren(
    ...data.results.map((r) => {
      const fused =
        mode === "hybrid"
          ? el("span", { class: "fused", text: `bm25 ${r.bm25_rank ?? "–"} · vector ${r.vector_rank ?? "–"}` })
          : null;
      return el(
        "li",
        {
          dataset: { doc: r.doc_id },
          onmouseenter: () => highlight(r.doc_id, true),
          onmouseleave: () => highlight(r.doc_id, false),
        },
        el("span", { class: "rank", text: r.rank }),
        el(
          "div",
          {},
          el("div", { class: "r-title", text: r.title }),
          el("div", { class: "r-meta" }, `${fmt.type(r.source_type)} · doc ${r.doc_id}`, fused),
          el("div", { class: "r-snippet", text: r.snippet }),
        ),
      );
    }),
  );
}

function renderColumnError(mode, e) {
  const col = $(`.col[data-mode="${mode}"]`);
  $(".col-meta", col).textContent = e.status ? `HTTP ${e.status}` : "failed";
  $(".results", col).replaceChildren(el("li", { class: "empty" }, el("p", { class: "notice error", text: e.message })));
}

function highlight(doc, on) {
  for (const li of $$(`.results li[data-doc="${doc}"]`)) li.classList.toggle("hl", on);
}

async function isolationCheck(query, mine, run) {
  const tenants = [...new Set(state.people.map((p) => p.tenant))];
  const next = tenants[(tenants.indexOf(state.reader.tenant) + 1) % tenants.length];
  const other = state.people.find((p) => p.tenant === next && p.tenant !== state.reader.tenant);
  if (!other) return;
  let theirs;
  try {
    theirs = await api("/api/search", {
      method: "POST",
      body: { reader: other.sub, query, mode: "hybrid", k: 8 },
    });
  } catch {
    return;
  }
  if (run !== searchRun) return;
  const mineIds = new Set(mine.results.map((r) => r.doc_id));
  const shared = theirs.results.filter((r) => mineIds.has(r.doc_id)).length;
  const n = theirs.results.length;
  const p = $("#isolation");
  p.hidden = false;
  p.replaceChildren(
    "Read as ",
    el("span", { class: "mono", text: other.sub }),
    " of ",
    el("strong", { text: other.tenant }),
    n ? `, the same query returns ${n} result${n === 1 ? "" : "s"}` : ", the same query finds nothing",
    shared
      ? el("strong", { class: "state-bad", text: `, ${shared} of them shared with this reader.` })
      : n
        ? ", none of them in the list above. Each organization searches only its own documents."
        : ": none of the documents above is in their organization.",
  );
}

/* ------------------------------------------------------------------ III. Live change */

const live = { doc: null, marker: null, acl: null, writer: null, tenant: null, phase: "none", busy: false };

const same = (a, b) => Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((x, i) => x === b[i]);
const aclIsExpected = (field) => (s) => same(s[field].acl, s.expected_acl);
const apiShows = (visible) => (s) => s.api.status === 200 && s.api.visible === visible;

const EXPERIMENTS = {
  insert: {
    title: "Insert",
    rows: [
      ["Committed", "Postgres"],
      ["Searchable by the reader", "query API · /search", apiShows(true)],
      ["Chunks indexed", "OpenSearch", (s) => s.opensearch.count > 0],
      ["Vectors indexed", "Qdrant", (s) => s.qdrant.count > 0],
    ],
  },
  revoke: {
    title: "Revoke access",
    rows: [
      ["ACL changed", "Postgres"],
      ["Hidden from the reader", "query API · Postgres re-check", apiShows(false)],
      ["ACL updated", "OpenSearch", aclIsExpected("opensearch")],
      ["ACL updated", "Qdrant", aclIsExpected("qdrant")],
    ],
  },
  restore: {
    title: "Restore access",
    rows: [
      ["ACL changed", "Postgres"],
      ["Visible to the reader again", "query API · /search", apiShows(true)],
      ["ACL updated", "OpenSearch", aclIsExpected("opensearch")],
      ["ACL updated", "Qdrant", aclIsExpected("qdrant")],
    ],
  },
  delete: {
    title: "Delete",
    rows: [
      ["Row deleted", "Postgres"],
      ["Gone for the reader", "query API · /search", apiShows(false)],
      ["Chunks removed", "OpenSearch", (s) => s.opensearch.count === 0],
      ["Vectors removed", "Qdrant", (s) => s.qdrant.count === 0],
    ],
  },
};

function setButtons() {
  const b = (id, on) => ($(id).disabled = live.busy || !on);
  b("#btn-insert", live.phase === "none");
  b("#btn-revoke", live.phase === "visible");
  b("#btn-restore", live.phase === "revoked");
  b("#btn-delete", live.phase === "visible" || live.phase === "revoked");
}

function renderDocLine(extra) {
  const line = $("#live-doc");
  if (!live.doc) {
    line.replaceChildren(extra || "");
    return;
  }
  line.replaceChildren(
    "Note ",
    el("span", { class: "mono", text: `doc ${live.doc}` }),
    " · marker ",
    el("span", { class: "mono", text: live.marker }),
    " · tenant ",
    el("span", { class: "mono", text: live.tenant }),
    " · ACL ",
    el("span", { class: "mono", text: (live.acl || []).join(", ") }),
    " · written as ",
    el("span", { class: "mono", text: live.writer }),
  );
}

async function liveStep(op, action) {
  live.busy = true;
  setButtons();
  try {
    await action();
    renderDocLine();
    await runExperiment(op);
  } catch (e) {
    renderDocLine(el("span", { class: "state-bad", text: e.message }));
  } finally {
    live.busy = false;
    setButtons();
  }
}

async function runExperiment(op) {
  const spec = EXPERIMENTS[op];
  const rows = spec.rows.map(([step, where, test]) => {
    const fill = el("span", { style: "width:0" });
    const ms = el("td", { class: "ms" });
    const tr = el(
      "tr",
      { class: "pending" },
      el("td", { class: "step", text: step }),
      el("td", { class: "where", text: where }),
      el("td", { class: "bar-cell" }, el("div", { class: "bar" }, fill)),
      ms,
    );
    return { test, tr, fill, msCell: ms, ms: null };
  });
  $("#live-log").prepend(
    el(
      "section",
      { class: "experiment" },
      el(
        "h3",
        {},
        el("span", { text: `${spec.title} · doc ${live.doc}` }),
        el("span", { class: "when", text: new Date().toLocaleTimeString("en-GB") }),
      ),
      el("table", { class: "timeline" }, el("tbody", {}, rows.map((r) => r.tr))),
    ),
  );

  const done = (row, ms) => {
    row.ms = ms;
    row.tr.className = "";
    row.msCell.textContent = ms === 0 ? "0 ms" : fmt.ms(ms);
    const scale = Math.max(1000, ...rows.filter((r) => r.ms != null).map((r) => r.ms));
    for (const r of rows) if (r.ms != null) r.fill.style.width = `${(100 * r.ms) / scale}%`;
  };
  done(rows[0], 0); // the commit is the reference point

  const deadline = performance.now() + 20000;
  while (rows.some((r) => r.ms == null) && performance.now() < deadline) {
    let s;
    try {
      s = await api(`/api/live/${live.doc}/state`);
    } catch (e) {
      renderDocLine(el("span", { class: "state-bad", text: e.message }));
      break;
    }
    for (const r of rows) if (r.ms == null && r.test && r.test(s)) done(r, s.since_ms);
    if (rows.every((r) => r.ms != null)) break;
    await sleep(100);
  }
  for (const r of rows) {
    if (r.ms == null) {
      r.tr.className = "missed";
      r.msCell.textContent = "not within 20 s";
    }
  }
}

function initLive() {
  $("#btn-insert").addEventListener("click", () => {
    const text = $("#note").value.trim();
    if (!text || !state.reader) return;
    liveStep("insert", async () => {
      const r = await api("/api/live/note", { method: "POST", body: { reader: state.reader.sub, text } });
      Object.assign(live, { doc: r.doc_id, marker: r.marker, acl: r.acl, tenant: r.tenant, writer: state.reader.sub });
      live.phase = "visible";
    });
  });
  for (const [id, action] of [["#btn-revoke", "revoke"], ["#btn-restore", "restore"]]) {
    $(id).addEventListener("click", () =>
      liveStep(action, async () => {
        const r = await api(`/api/live/${live.doc}/acl`, { method: "POST", body: { action } });
        live.acl = r.acl;
        live.phase = action === "revoke" ? "revoked" : "visible";
      }),
    );
  }
  $("#btn-delete").addEventListener("click", async () => {
    await liveStep("delete", async () => {
      await api(`/api/live/${live.doc}`, { method: "DELETE" });
      live.phase = "deleted";
    });
    Object.assign(live, { doc: null, phase: "none" });
    renderDocLine("The note is gone from Postgres and both indexes. Write another to run it again.");
    setButtons();
  });
  setButtons();
}

/* ------------------------------------------------------------------ IV. System */

async function refreshSystem() {
  let s;
  try {
    s = await api("/api/status");
  } catch (e) {
    $("#pipeline").replaceChildren(el("li", { class: "station down" }, el("div", { class: "s-figure", text: e.message })));
    return;
  }
  renderPipeline(s);
  renderFreshness(s);
  renderModels(s);
  renderTraffic(s);
}

function station(name, role, figure, note, down) {
  return el(
    "li",
    { class: down ? "station down" : "station" },
    el("div", { class: "s-name", text: name }),
    el("div", { class: "s-role", text: role }),
    el("div", { class: "s-figure", text: figure }),
    el("div", { class: "s-note", text: note || "" }),
  );
}

function renderPipeline(s) {
  const ages = (s.api && s.api.canary_age_s) || {};
  const pg = s.postgres, conn = s.connector, k = s.kafka, os = s.opensearch, qd = s.qdrant;
  const firstModel = (s.models.llm || []).find((m) => m.key_set);
  $("#pipeline").replaceChildren(
    station("Postgres", "Source of truth", pg.error ? "unreachable" : fmt.num(pg.rows), pg.error ? "" : `rows in ${pg.tenants} tenants`, pg.error),
    station("Debezium", "Reads the write-ahead log", conn.error ? "unreachable" : conn.state, conn.error ? "" : `task ${(conn.tasks || []).join(", ")}`, conn.error || conn.state !== "RUNNING"),
    station("Kafka", "cdc.public.documents", k.error ? "unreachable" : fmt.num(k.events), k.error ? "" : "change events kept", k.error),
    station("Indexer", "Versioned writes to both stores", k.error ? "—" : `${fmt.num(k.indexer_lag)} behind`, k.error ? "" : `${fmt.num(k.dlt_total)} parked in the DLT, ${fmt.num(k.dlt_pending)} pending`, k.error),
    station("OpenSearch", "Keyword index (BM25)", os.error ? "unreachable" : fmt.num(os.chunks), os.error ? "" : `chunks · canary ${fmt.age(ages.opensearch)}`, os.error),
    station("Qdrant", "Vector index", qd.error ? "unreachable" : fmt.num(qd.points), qd.error ? "" : `${qd.dims}-dim vectors · canary ${fmt.age(ages.qdrant)}`, qd.error),
    station("Query API", "Filter, fuse, re-check", !s.api.up ? "not running" : s.api.serving ? "serving" : "refusing", s.api.up && !s.api.serving ? s.api.reason : "tenant and ACL filter in both stores", !s.api.serving),
    station(
      "Answers",
      "Rerank, then a language model",
      firstModel ? firstModel.model.split("/").pop() : "no LLM key",
      [
        firstModel ? `via ${firstModel.model.split("/")[0]}` : "",
        s.models.reranker ? `reranked by ${s.models.reranker.split("/").pop()}` : "rerank off",
      ].filter(Boolean).join(" · "),
      !firstModel,
    ),
  );
}

function ledger(id, caption, head, rows) {
  const parts = [el("caption", { text: caption })];
  if (head) parts.push(el("thead", {}, el("tr", {}, head.map((h) => el("th", { text: h })))));
  parts.push(el("tbody", {}, rows));
  $(id).replaceChildren(...parts);
}

function cell(text, cls) {
  return el("td", { class: cls, text });
}

function renderFreshness(s) {
  const ages = (s.api && s.api.canary_age_s) || {};
  const sla = s.api && s.api.revocation_sla_s;
  const ageRow = (store) => {
    const a = ages[store];
    const cls = typeof a === "number" && sla && a <= sla ? "num state-ok" : "num state-bad";
    return el("tr", {}, cell(`Canary age in ${store === "opensearch" ? "OpenSearch" : "Qdrant"}`), cell(fmt.age(a), cls));
  };
  ledger("#freshness", "Freshness", null, [
    ageRow("opensearch"),
    ageRow("qdrant"),
    el("tr", {}, cell("Revocation SLA"), cell(sla ? `${sla} s` : "—", "num")),
    el("tr", {}, cell("Serving"), cell(s.api.serving ? "yes" : "no", s.api.serving ? "num state-ok" : "num state-bad")),
  ]);
}

function renderModels(s) {
  const calls = {};
  for (const c of (s.traffic && s.traffic.llm) || []) {
    calls[c.model] = calls[c.model] || {};
    calls[c.model][c.outcome] = c.count;
  }
  const rows = [
    el("tr", {}, cell("Embeddings"), cell(s.models.embedding, "code")),
    el("tr", {}, cell("Reranker"), cell(s.models.reranker || "off", "code")),
  ];
  (s.models.llm || []).forEach((m, i) => {
    const c = calls[m.model] || {};
    const used = Object.entries(c).map(([k, v]) => `${v} ${k.replace("_", " ")}`).join(", ");
    rows.push(
      el(
        "tr",
        {},
        cell(i === 0 ? "Language models, in order" : ""),
        el(
          "td",
          { class: "code" },
          el("span", { class: m.key_set ? "" : "state-quiet", text: m.model }),
          el("span", { class: "llm-state", text: m.key_set ? used || "ready" : `no ${m.key}` }),
        ),
      ),
    );
  });
  ledger("#models", "Models", null, rows);
}

function renderTraffic(s) {
  const reqs = ((s.traffic && s.traffic.requests) || []).slice().sort((a, b) => b.count - a.count);
  const rows = reqs.length
    ? reqs.map((r) =>
        el(
          "tr",
          {},
          cell(`/${r.endpoint}`, "code"),
          cell(r.mode, "code"),
          cell(r.status, r.status === "200" ? "num state-ok" : "num state-bad"),
          cell(fmt.num(r.count), "num"),
        ),
      )
    : [el("tr", {}, el("td", { colspan: 4, class: "state-quiet", text: "No requests yet." }))];
  ledger("#traffic", "Requests since the API started", ["Endpoint", "Mode", "Status", "Count"], rows);
}

/* ------------------------------------------------------------------ start */

async function init() {
  $("#today").textContent = new Date().toLocaleDateString("en-GB", {
    weekday: "long",
    day: "numeric",
    month: "long",
    year: "numeric",
  });
  $("#ask-form").addEventListener("submit", (e) => {
    e.preventDefault();
    ask($("#ask-q").value);
  });
  $("#search-form").addEventListener("submit", (e) => {
    e.preventDefault();
    search($("#search-q").value);
  });
  initLive();
  showView(location.hash.slice(1).split("?")[0]);
  refreshHealth();
  setInterval(refreshHealth, 5000);
  try {
    await loadPeople();
  } catch (e) {
    $("#r-tenant").textContent = "—";
    $(".aside-note").textContent = `Couldn’t load readers: ${e.message}`;
    return;
  }
  route();
}

init();
