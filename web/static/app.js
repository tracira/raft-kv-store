"use strict";

const $ = (id) => document.getElementById(id);
const ROLE = { leader: "In charge", follower: "Backup", candidate: "Asking for votes" };
const NAME = ["A", "B", "C"];
const server = (id) => `Server ${NAME[id]}`;

// All text goes in through textContent: keys and values are user input.
function el(tag, attrs = {}, ...children) {
  const node = tag.startsWith("svg:")
    ? document.createElementNS("http://www.w3.org/2000/svg", tag.slice(4))
    : document.createElement(tag);
  for (const [name, value] of Object.entries(attrs)) {
    if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else if (value !== false && value != null) node.setAttribute(name, value === true ? "" : value);
  }
  node.append(...children.filter((c) => c != null && c !== false));
  return node;
}

// Rebuild a section only when what it shows changed, so clicks and focus survive polling.
const drawn = {};
function changed(name, data) {
  const key = JSON.stringify(data);
  if (drawn[name] === key) return false;
  drawn[name] = key;
  return true;
}

let state = null;
let selectedEntry = null;
let viewedNode = null; // null follows the leader
let selectedKey = null;
const measured = [];

const reduced = matchMedia("(prefers-reduced-motion: reduce)");
const EASE = "cubic-bezier(.2,.75,.2,1)";
// Every animation goes through here, so one setting turns them all off.
function animate(node, frames, options) {
  if (reduced.matches || !node || document.hidden) return null;
  return node.animate(frames, { duration: 450, easing: EASE, fill: "backwards", ...options });
}

async function post(url, body) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || response.statusText);
  return result;
}

const running = (node) => node.status === "up";
const fmt = (n) => (n == null ? "—" : n.toLocaleString("en-US").replace(/,/g, "\u2009"));

/* ---- headline ---------------------------------------------------------- */

function countTo(node, target) {
  const from = Number(node.dataset.value ?? target);
  node.dataset.value = target;
  if (from === target || reduced.matches || document.hidden) { node.textContent = fmt(target); return; }
  const began = performance.now();
  const step = (now) => {
    if (Number(node.dataset.value) !== target) return;
    const t = Math.min(1, (now - began) / 500);
    node.textContent = fmt(Math.round(from + (target - from) * (1 - (1 - t) ** 3)));
    if (t < 1) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

function drawHeadline() {
  const { leader, nodes } = state;
  const up = nodes.filter(running).length;
  const booting = nodes.some((n) => n.status === "starting");
  const commit = leader == null ? null : nodes[leader].commit;
  const term = leader != null && nodes[leader].term;
  const title = $("headline");
  const dot = () => el("i", {}, ".");
  $("eyebrow").textContent = `${up} of 3 servers working`;

  if (changed("headline", [leader, up, booting, term])) {
    let sub;
    if (leader != null && up >= 2) {
      title.replaceChildren(
        el("span", {}, `${server(leader)} is in charge.`), " ",
        el("span", {}, "Your data has ", up === 3 ? "three copies" : "two copies", dot()));
      sub = up === 3 ? "Three computers keep the same notes. Try the four steps and watch them cope with a failure."
        : "One is down. The other two are a majority, so everything still works.";
    } else if (booting) {
      title.replaceChildren("Starting up", dot());
      sub = "This takes about 10 seconds.";
    } else {
      title.replaceChildren(up >= 2 ? "Choosing who is in charge" : "Too few servers to save anything", dot());
      sub = up >= 2 ? "" : "At least two must be working. Wake one, or start over.";
    }
    $("subline").textContent = sub;
    [...title.children].forEach((child, i) =>
      animate(child, [{ opacity: 0, transform: "translateY(.45em)" }, { opacity: 1, transform: "none" }], { delay: i * 70 }));
  }
  const counter = $("commitCount");
  if (counter) countTo(counter, commit);
}

/* ---- commit rate: how fast the leader's commit index is moving ---------- */

const rates = Array(130).fill(0);
let sample = null;
function drawRate() {
  const commit = Math.max(0, ...state.nodes.filter(running).map((n) => n.commit || 0));
  if (sample) {
    const seconds = state.now - sample.now;
    if (seconds <= 0) return;
    rates.push(Math.max(0, commit - sample.commit) / seconds);
    rates.shift();
  }
  sample = { now: state.now, commit };
  const top = Math.max(10, ...rates);
  const line = rates.map((r, i) => `${i ? "L" : "M"}${(i / (rates.length - 1)) * 1000},${104 - (r / top) * 96}`).join("");
  const [area, stroke] = $("rate").children;
  stroke.setAttribute("d", line);
  area.setAttribute("d", `${line}L1000,110L0,110Z`);
  const now = rates[rates.length - 1];
  $("rateNow").textContent = fmt(Math.round(now));
}

/* ---- node table -------------------------------------------------------- */

const STATUS = { starting: "Starting", paused: "Frozen", dead: "Shut down" };

function actionButton(node, action, label) {
  return el("button", {
    type: "button",
    "aria-label": `${label} ${server(node.id)}`,
    onclick: (event) => {
      event.target.disabled = true;
      post("/api/node", { node: node.id, action }).catch(showLost);
    },
  }, label);
}

const CARD_FIELDS = [["keys", "Notes stored"], ["term", "Election number"]];
let previous = null; // { leader, term, last[] } from the last poll

function buildCards() {
  $("nodes").replaceChildren(...state.nodes.map((n) => el("article", { class: "node" },
    el("header", {}, el("h3", {}, server(n.id)), el("span", { class: "role" })),
    el("p", { class: "big" }, el("b"), el("span", {}, "requests saved")),
    el("dl", {}, ...CARD_FIELDS.map(([k, label]) => el("div", {}, el("dt", {}, label), el("dd", { "data-k": k })))),
    el("div", { class: "act" }))));
}

// A dot travels from one card to another along a shallow arc.
function fly(from, to, cls, delay) {
  if (reduced.matches || document.hidden) return;
  const cards = $("nodes").children, stage = $("stage").getBoundingClientRect();
  const centre = (i) => {
    const r = cards[i].getBoundingClientRect();
    return [r.left - stage.left + r.width / 2, r.top - stage.top + Math.min(r.height / 2, 64)];
  };
  const [x0, y0] = centre(from), [x1, y1] = centre(to);
  const stacked = Math.abs(x1 - x0) < 20;
  const mid = [(x0 + x1) / 2 + (stacked ? 70 : 0), (y0 + y1) / 2 - (stacked ? 0 : 70)];
  const at = (x, y) => ({ transform: `translate(${x}px,${y}px)` });
  const dot = el("i", { class: cls });
  $("flights").append(dot);
  const flight = animate(dot, [at(x0, y0), at(...mid), at(x1, y1)], { duration: 720, delay, fill: "both", easing: "ease-in-out" });
  if (flight) flight.onfinish = () => dot.remove();
  else dot.remove();
}

function drawMessages() {
  const { leader, nodes } = state;
  const term = leader == null ? null : nodes[leader].term;
  if (previous && leader != null) {
    if (term !== previous.term) {
      // Votes that really were cast for the new leader in this term.
      nodes.forEach((n, i) => {
        if (i !== leader && running(n) && n.votedFor === leader && n.term === term) fly(i, leader, "vote", 0);
      });
      animate($("nodes").children[leader], [{ boxShadow: "0 0 0 0 rgb(217 72 15 / .55)" }, { boxShadow: "0 0 0 22px rgb(217 72 15 / 0)" }],
        { duration: 900, delay: 600, iterations: 2 });
    }
    nodes.forEach((n, i) => {
      const grew = (n.last || 0) - (previous.last[i] || 0);
      if (i !== leader && running(n) && grew > 0) {
        for (let k = 0; k < Math.min(grew, 3); k++) fly(leader, i, "entry", k * 110);
      }
    });
  }
  previous = { leader, term: term ?? previous?.term, last: nodes.map((n) => n.last) };
}

function drawNodes() {
  const body = $("nodes");
  if (body.children.length !== state.nodes.length) buildCards();
  state.nodes.forEach((n, i) => {
    const card = body.children[i];
    card.className = `node ${n.status}${n.id === state.leader ? " leader" : ""}`;
    card.querySelector(".role").textContent = running(n) ? ROLE[n.role] : STATUS[n.status];
    card.querySelector(".big b").textContent = fmt(n.commit);
    card.querySelectorAll("dd").forEach((dd) => { dd.textContent = fmt(n[dd.dataset.k]); });
    const actions = card.querySelector(".act");
    if (actions.dataset.status !== n.status) {
      actions.dataset.status = n.status;
      actions.replaceChildren(...(
        n.status === "up" ? [actionButton(n, "pause", "Freeze"), actionButton(n, "kill", "Shut down")]
        : n.status === "paused" ? [actionButton(n, "resume", "Wake up"), actionButton(n, "kill", "Shut down")]
        : []));
    }
  });
}

/* ---- replication ledger ------------------------------------------------ */

function drawEntry() {
  const line = $("entry");
  const entry = selectedEntry;
  if (!entry) return;
  const verb = { Put: "Saved", Get: "Looked up", Append: "Added to" }[entry.op] || entry.op;
  line.replaceChildren(
    `Request ${entry.i}: ${verb} `, el("b", {}, entry.k),
    entry.op === "Get" ? "" : ` = ${entry.v}`,
    ` · from ${entry.c.startsWith("web-") ? "this page" : "the speed test"}`);
}

const WORD = { Put: "Save", Get: "Look", Append: "Add" };
let shown = new Set();   // cells already on screen: "node:index:term"
let ledgerEnd = null;
const commitAt = [];     // last drawn position of each node's commit rule, in %

function drawLedger() {
  const ledger = $("ledger");
  const columns = Math.max(5, Math.min(18, Math.floor((ledger.clientWidth - 76) / 56)));
  const signature = [columns, state.leader, selectedEntry && selectedEntry.i,
    state.nodes.map((n) => [n.status, n.last, n.commit, n.snapshot, n.log && n.log.length])];
  if (!changed("ledger", signature)) return;

  const end = Math.max(columns, ...state.nodes.map((n) => n.last || 0));
  const start = end - columns + 1;
  const rows = [], strips = [], marks = [], fresh = [], seen = new Set();
  const moved = ledgerEnd == null ? 0 : end - ledgerEnd;
  ledgerEnd = end;
  for (const node of state.nodes) {
    const entries = new Map((node.log || []).map((e) => [e.i, e]));
    const cells = [];
    for (let i = start; i <= end; i++) {
      const entry = entries.get(i);
      if (entry) {
        const pending = i > node.commit ? " pending" : "";
        const selected = selectedEntry && selectedEntry.i === i && selectedEntry.t === entry.t ? " selected" : "";
        const id = `${node.id}:${i}:${entry.t}`;
        const cell = el("button", {
          type: "button", class: `cell${pending}${selected}`,
          "aria-label": `${server(node.id)}, request ${i}: ${WORD[entry.op]} ${entry.k}`,
          onclick: () => { selectedEntry = entry; drawEntry(); drawn.ledger = null; drawLedger(); },
        }, el("b", {}, WORD[entry.op] || entry.op), el("span", {}, entry.k));
        seen.add(id);
        if (!shown.has(id)) fresh.push({ cell, node: node.id, column: i - start });
        cells.push(cell);
      } else if (node.snapshot && i <= node.snapshot) {
        cells.push(el("div", { class: "cell compact", title: "Old requests, packed away" }, "▪"));
      } else {
        cells.push(el("div", { class: "cell missing" }, "·"));
      }
    }
    rows.push(el("div", { class: "row" },
      el("div", { class: `who${node.id === state.leader ? " leader" : ""}` }, `${server(node.id)}`),
      el("div", { class: "cells" }, strips[strips.push(el("div", { class: "strip" }, ...cells)) - 1],
        marks[node.id] = node.commit >= start && el("i", { class: "rule" }))));
  }
  const step = columns > 8 ? 2 : 1;
  const axis = [];
  for (let i = start; i <= end; i++) axis.push(el("div", { class: "axis" }, (end - i) % step === 0 ? String(i) : ""));
  const axisRow = el("div", { class: "axis-row" }, ...axis);
  ledger.replaceChildren(...rows, el("div"), el("div", { class: "clip" }, axisRow),
    el("p", { class: "legend" }, "▪ old, packed away\u2003striped: not safe yet\u2003· not received"));

  state.nodes.forEach((node) => {
    const mark = marks[node.id];
    if (!mark) return;
    const at = ((node.commit - start + 1) / columns) * 100;
    mark.style.left = `${at}%`;
    const from = commitAt[node.id] ?? 0;
    if (from !== at) animate(mark, [{ left: `${from}%` }, { left: `${at}%` }], { duration: 650 });
    commitAt[node.id] = at;
  });
  if (moved > 0 && moved < columns) {
    const width = strips[0].clientWidth / columns;
    [...strips, axisRow].forEach((strip) =>
      animate(strip, [{ transform: `translateX(${moved * width}px)` }, { transform: "none" }]));
  }
  // The first draw ripples left to right; after that each new entry lands leader first.
  const first = shown.size === 0;
  fresh.forEach(({ cell, node, column }) => animate(cell,
    [{ opacity: 0, transform: "translateX(22px)", background: "rgb(217 72 15 / .35)" }, { opacity: 1, transform: "none" }],
    { duration: 600, delay: first ? column * 35 : node === state.leader ? 0 : 160 }));
  shown = seen;
}

/* ---- skip list --------------------------------------------------------- */

// The same walk as SkipList::search_element: go right while the next key is smaller, then drop.
function searchPath(data, levels, key) {
  const path = [];
  let at = -1; // header
  for (let level = levels - 1; level >= 0; level--) {
    for (;;) {
      let next = at + 1;
      while (next < data.length && data[next].h <= level) next++;
      if (next >= data.length || data[next].k >= key) break;
      path.push({ level, from: at, to: next });
      at = next;
    }
    path.push({ level, from: at, to: at, stop: true });
  }
  return { path, at };
}

let towerAt = new Map(); // key -> x of its tower at the last draw
let tracedKey = null;

function drawTowers() {
  const fallback = state.leader ?? state.nodes.findIndex((n) => n.data);
  const id = viewedNode ?? fallback;
  const node = state.nodes[id];

  if (changed("pick", [id, viewedNode])) {
    $("pick").replaceChildren(...state.nodes.map((n) => el("button", {
      type: "button", "aria-pressed": String(n.id === id),
      onclick: () => { viewedNode = n.id; draw(); },
    }, NAME[n.id])));
  }
  // std::string order is byte order, which the server already applied; keep its order.
  const data = (node && node.data) || [];
  if (!changed("towers", [id, data, selectedKey])) return;
  const box = $("towers");
  if (!data.length) {
    box.replaceChildren(el("p", { class: "empty" }, "Nothing saved yet."));
    $("keyDetail").textContent = "";
    return;
  }

  const W = 72, H = 30, LEFT = 56;
  const levels = Math.max(...data.map((d) => d.h));
  const width = LEFT + data.length * W + 30;
  const height = levels * H + 34;
  const y = (level) => (levels - 1 - level) * H + H / 2;
  const x = (index) => (index < 0 ? LEFT - 22 : LEFT + index * W + W / 2);
  const ink = "#0f3b3d", rule = "#d8d2c4", red = "#d9480f";
  const svg = el("svg:svg", { width, height, viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": `Notes stored on ${server(id)}` });
  const line = (x1, y1, x2, y2, stroke, w = 1) => svg.append(el("svg:line", { x1, y1, x2, y2, stroke, "stroke-width": w }));
  const text = (tx, ty, content, attrs = {}) => svg.append(el("svg:text", { x: tx, y: ty, "font-size": 11, fill: ink, ...attrs }, content));

  for (let level = 0; level < levels; level++) {
    text(0, y(level) + 4, `L${level}`, { fill: "#5f5b57" });
    let last = -1;
    data.forEach((d, i) => { if (d.h > level) last = i; });
    line(x(-1), y(level), x(last), y(level), rule);
  }
  line(x(-1), y(levels - 1), x(-1), y(0), ink, 2);

  const found = selectedKey != null ? data.findIndex((d) => d.k === selectedKey) : -1;
  let trace = null;
  if (found >= 0) {
    const { path } = searchPath(data, levels, selectedKey);
    let d = `M${x(-1)},${y(levels - 1)}`;
    for (const step of path) d += ` V${y(step.level)}` + (step.stop ? "" : ` H${x(step.to)}`);
    d += ` V${y(0)} H${x(found)}`;
    trace = el("svg:path", { d, fill: "none", stroke: red, "stroke-width": 2.5 });
    svg.append(trace);
  }

  const places = new Map();
  const grow = [];
  data.forEach((d, i) => {
    const picked = i === found;
    const group = el("svg:g", { class: "key", tabindex: 0, role: "button", "aria-label": `Note ${d.k}` });
    const choose = () => { selectedKey = d.k; $("form").key.value = d.k; tracedKey = null; draw(); };
    group.addEventListener("click", choose);
    group.addEventListener("keydown", (e) => { if (e.key === "Enter") choose(); });
    const boxes = [];
    for (let level = 0; level < d.h; level++) {
      boxes.push(el("svg:rect", { x: x(i) - 9, y: y(level) - 9, width: 18, height: 18, fill: picked ? red : ink }));
    }
    const label = d.k.length > 8 ? d.k.slice(0, 7) + "…" : d.k;
    group.append(...boxes, el("svg:text", { x: x(i), y: height - 8, "text-anchor": "middle", "font-size": 12, fill: picked ? red : ink }, label));
    svg.append(group);
    places.set(d.k, x(i));
    grow.push({ group, boxes, key: d.k, at: x(i), column: i });
  });
  const scroll = box.scrollLeft;
  box.replaceChildren(svg);
  box.scrollLeft = scroll;

  const first = towerAt.size === 0;
  for (const { group, boxes, key, at, column } of grow) {
    const before = towerAt.get(key);
    if (before == null) {
      boxes.forEach((rect, level) => animate(rect,
        [{ opacity: 0, transform: "translateY(-26px)" }, { opacity: 1, transform: "none" }],
        { delay: (first ? column * 45 : 0) + level * 80 }));
    } else if (before !== at) {
      animate(group, [{ transform: `translateX(${before - at}px)` }, { transform: "none" }]);
    }
  }
  towerAt = places;
  if (trace && tracedKey !== `${id}:${selectedKey}`) {
    const length = trace.getTotalLength();
    animate(trace, [{ strokeDasharray: length, strokeDashoffset: length }, { strokeDasharray: length, strokeDashoffset: 0 }],
      { duration: 1100, easing: "linear" });
  }
  if (trace && tracedKey !== `${id}:${selectedKey}`) {
    const at = x(found);
    if (at < box.scrollLeft || at > box.scrollLeft + box.clientWidth - 40) {
      box.scrollTo({ left: at - box.clientWidth / 2, behavior: reduced.matches ? "auto" : "smooth" });
    }
  }
  tracedKey = trace ? `${id}:${selectedKey}` : null;

  const detail = $("keyDetail");
  const extra = node.keys > data.length ? `(first ${data.length} of ${node.keys} drawn)` : "";
  if (found >= 0) detail.replaceChildren(el("b", {}, data[found].k), ` = ${data[found].v}\u2003tower height ${data[found].h} ${extra}`);
  else detail.textContent = `${node.keys} ${node.keys === 1 ? "note" : "notes"}. Tap one to see how it is found. ${extra}`;
}

/* ---- terms and events -------------------------------------------------- */

let latestEvent = 0;
function drawTerms() {
  const terms = state.terms.slice(-8);
  const spans = terms.map((t, i) => Math.max(1, Math.round((i + 1 < terms.length ? terms[i + 1].start : t.end) - t.start)));
  if (changed("terms", [terms.map((t) => [t.term, t.leader]), spans])) {
    const strip = $("terms");
    const old = new Map([...strip.children].map((box) => [box.dataset.term, box]));
    strip.replaceChildren(...terms.map((t, i) => {
      let box = old.get(String(t.term));
      const isNew = !box;
      box ??= el("div", { "data-term": t.term }, el("b", {}, String(t.term)), el("span"));
      box.title = `Election ${t.term}: ${server(t.leader)}, about ${spans[i]} s`;
      box.lastElementChild.textContent = `${NAME[t.leader]} · ${spans[i]}s`;
      box.style.flexGrow = spans[i];
      if (isNew) queueMicrotask(() => animate(box, [{ flexGrow: 0, opacity: 0 }, { flexGrow: spans[i], opacity: 1 }], { duration: 700 }));
      return box;
    }));
  }
  if (changed("events", state.events.map((e) => e.at))) {
    const items = state.events.map((e) => el("li", {},
      el("time", {}, new Date(e.at * 1000).toLocaleTimeString("en-GB", { hour12: false })), el("span", {}, e.text)));
    $("events").replaceChildren(...items);
    state.events.forEach((e, i) => {
      if (e.at > latestEvent) animate(items[i], [{ opacity: 0, transform: "translateX(-18px)" }, { opacity: 1, transform: "none" }]);
    });
    latestEvent = state.events[0]?.at ?? latestEvent;
  }
}

/* ---- load test --------------------------------------------------------- */

function drawLoad() {
  const load = state.load;
  const elapsed = load.running ? Math.max(0, Math.round(state.now - load.since)) : 0;
  if (!changed("load", [load, elapsed, state.leader == null])) return;
  document.querySelectorAll("[data-clients]").forEach((b) => { b.disabled = load.running || state.leader == null; });
  $("loadState").textContent = load.running ? `Running with ${load.clients} ${load.clients === 1 ? "user" : "users"}… ${elapsed}s` : load.error || "";
  if (load.result && !measured.some((m) => m.since === load.since)) {
    measured.unshift({ since: load.since, ...load.result });
    $("measured").replaceChildren(...measured.slice(0, 6).map((m) => el("tr", {},
      ...[m.clients, Math.round(m.throughput), m.p50, m.p99, m.stale_reads].map((v) => el("td", { class: "n" }, String(v))))));
  }
}

/* ---- requests ---------------------------------------------------------- */

const form = $("form");
form.addEventListener("change", () => {
  const op = form.op.value;
  $("valueField").hidden = op === "Get";
  $("appendNote").hidden = op !== "Append";
});

function record(op, key, value, result) {
  const history = $("history");
  history.querySelector(".empty")?.remove();
  const outcome = !result.ok ? "not saved"
    : op !== "Get" ? "saved"
    : result.found ? result.value : "nothing saved under that name";
  const trace = result.trace.map((t) => `${server(t.node)} ${t.reply === "ErrWrongLeader" ? "is not in charge" : t.reply === "no response" ? "did not answer" : "answered"}`).join(", then ");
  history.prepend(el("li", {},
    el("div", { class: `line${result.ok ? "" : " failed"}` },
      el("span", {}, op === "Get" ? `Looked up ${key}: ${outcome}` : `${key} = ${value} `,
        op === "Get" ? null : el("span", { class: "nowrap" }, `· ${outcome}`)),
      el("span", {}, `${result.ms} ms`)),
    el("div", { class: "trace" }, result.ok ? trace : "Not enough servers answered. It may still be saved later.")));
  animate(history.firstElementChild, [{ opacity: 0, transform: "translateY(-14px)", background: "rgb(217 72 15 / .14)" }, { opacity: 1, transform: "none" }], { duration: 700 });
  while (history.children.length > 8) history.lastElementChild.remove();
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const op = form.op.value, key = form.key.value, value = op === "Get" ? "" : form.value.value;
  const button = form.querySelector(".go");
  button.disabled = true;
  try {
    const result = await post("/api/kv", { op, key, value });
    record(op, key, value, result);
    if (result.ok) selectedKey = key;
  } catch (error) {
    record(op, key, value, { ok: false, ms: 0, trace: [], message: error.message });
  } finally {
    button.disabled = false;
  }
});

document.querySelectorAll("[data-clients]").forEach((button) => {
  button.addEventListener("click", () => {
    button.disabled = true;
    post("/api/load", { clients: Number(button.dataset.clients) }).catch(showLost);
  });
});

/* ---- four guided steps, each ticked off by what the cluster really does --- */

const guide = { saved: false, frozen: null, checked: false, woke: false };
const step = (name) => document.querySelector(`[data-step="${name}"]`);

function drawGuide() {
  const up = state.nodes.filter(running).length;
  if (guide.frozen != null && state.nodes[guide.frozen].status === "up") guide.woke = true;
  const done = { save: guide.saved, freeze: guide.frozen != null && state.leader != null && state.leader !== guide.frozen, check: guide.checked, wake: guide.woke };
  if (!changed("guide", [done, guide.frozen, state.leader, up])) return;
  const ready = {
    save: state.leader != null,
    freeze: guide.saved && guide.frozen == null && state.leader != null && up === 3,
    check: done.freeze && state.leader != null,
    wake: guide.frozen != null && state.nodes[guide.frozen].status === "paused",
  };
  const next = Object.keys(done).find((k) => !done[k]);
  for (const name of Object.keys(done)) {
    const item = step(name);
    item.className = done[name] ? "done" : name === next ? "next" : "";
    item.querySelector("button").disabled = !ready[name];
  }
  if (done.freeze) step("freeze").querySelector("p").textContent = `${server(guide.frozen)} froze. ${server(state.leader ?? 0)} took over.`;
}

async function request(op, key, value) {
  const result = await post("/api/kv", { op, key, value });
  record(op, key, value, result);
  return result;
}

step("save").querySelector("button").addEventListener("click", async () => {
  const result = await request("Put", "city", "Hangzhou").catch(showLost);
  if (result?.ok) { guide.saved = true; selectedKey = "city"; draw(); }
});
step("freeze").querySelector("button").addEventListener("click", () => {
  if (state?.leader == null) return;
  guide.frozen = state.leader;
  post("/api/node", { node: guide.frozen, action: "pause" }).catch(showLost);
});
step("check").querySelector("button").addEventListener("click", async () => {
  const result = await request("Get", "city", "").catch(showLost);
  if (!result?.ok) return;
  guide.checked = true;
  step("check").querySelector("p").textContent = result.found ? `Yes: city = ${result.value}` : "Nothing under that name.";
  draw();
});
step("wake").querySelector("button").addEventListener("click", () => {
  post("/api/node", { node: guide.frozen, action: "resume" }).catch(showLost);
});

function resetGuide() {
  Object.assign(guide, { saved: false, frozen: null, checked: false, woke: false });
  step("freeze").querySelector("p").textContent = "Freeze the one in charge.";
  step("check").querySelector("p").textContent = "Is your note still there?";
}

$("reset").addEventListener("click", () => {
  if (!confirm("This erases everything and restarts all three servers. Continue?")) return;
  post("/api/reset", {}).catch(showLost);
});

/* ---- polling ----------------------------------------------------------- */

function showLost() {
  $("link").textContent = "Lost connection";
  $("link").classList.add("lost");
  document.body.classList.add("stale");
}

let generation = null;
function draw() {
  if (!state) return;
  if (state.generation !== generation) {
    generation = state.generation;
    selectedEntry = null;
    selectedKey = null;
    viewedNode = null;
    previous = null;
    resetGuide();
    sample = null;
    rates.fill(0);
    shown = new Set();
    ledgerEnd = null;
    commitAt.length = 0;
    towerAt = new Map();
    $("entry").textContent = "Tap a box to see what it was.";
  }
  drawHeadline();
  drawNodes();
  drawGuide();
  drawMessages();
  drawLedger();
  drawTowers();
  drawTerms();
  drawLoad();
}

async function poll() {
  try {
    const response = await fetch("/api/state", { signal: AbortSignal.timeout(3000) });
    if (!response.ok) throw new Error(response.statusText);
    state = await response.json();
    $("link").textContent = "Live";
    $("link").classList.remove("lost");
    document.body.classList.remove("stale");
    draw();
    drawRate();
  } catch (error) {
    console.error(error);
    showLost();
  }
  setTimeout(poll, 300);
}

addEventListener("resize", draw);
poll();
