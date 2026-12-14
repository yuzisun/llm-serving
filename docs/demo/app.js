// Router demo: runs sim/demo.py per router in Web Workers (Pyodide), then plays the run back as a live SLO monitor.
"use strict";

const ARMS = {   // colour slots match the cluster results page: the colour follows the router, never its rank
  "random": { name: "Random", slot: 1 },
  "llmd-default": { name: "llm-d default", slot: 2 },
  "ring-plain": { name: "Ring, unbounded", slot: 3 },
  "ring-lf2.0": { name: "Bounded ring ×2.0", slot: 6 },
  "kv-sticky": { name: "KV-sticky v1 (ours)", slot: 8 },
  "kv-sticky2": { name: "KV-sticky v2 (ours)", slot: 7 },
};
const ORDER = Object.keys(ARMS);
const WARM = 30, WIN = 10;

const PRESETS = [
  { label: "1 · Ring vs default, one EPP", arms: ["ring-lf2.0", "llmd-default"], rate: 22, epp: 1,
    caption: "Where we started. With a single EPP replica the llm-d default sees every request, so its prefix index is complete and it also balances load. The ring places by hash alone: hot pods overload and TPOT breaks." },
  { label: "2 · Split across 2 EPPs", arms: ["ring-lf2.0", "llmd-default"], rate: 22, epp: 2,
    caption: "Same routers, but traffic is split across 2 EPP replicas, as in any HA deployment. Each default replica only indexes its own picks, so the replicas disagree about where prompts are cached and goodput collapses. The ring has no state, so it does not care." },
  { label: "3 · KV-cache events", arms: ["llmd-default", "ring-lf2.0", "kv-sticky", "kv-sticky2"], rate: 22, epp: 2,
    caption: "Workers publish KV-cache events, so every EPP replica sees the same cache state. Both versions of our KV-sticky stay near 100% with the traffic split; v2's local accounting and KV-weighted load matter closer to capacity." },
  { label: "4 · Worker restart", arms: ["llmd-default", "ring-lf2.0", "kv-sticky", "kv-sticky2"], rate: 22, epp: 2,
    event: "worker-restart", eventT: 60,
    caption: "At 60 s worker emu-0 restarts: its in-flight requests fail and its cache is empty. KV-event routers see the cache disappear and re-place; the default's own index still believes the pod holds the prompts." },
  { label: "5 · EPP restart", arms: ["llmd-default", "ring-lf2.0", "kv-sticky", "kv-sticky2"], rate: 22, epp: 2,
    event: "epp-restart", eventT: 60,
    caption: "At 60 s EPP replica 0 is replaced and loses its in-memory state (the default's prefix index, the ring's counters). Barely visible: hot prompts are re-learned within seconds. Compare with experiment 2: losing state once is cheap; replicas disagreeing all the time is what hurts." },
  { label: "6 · Traffic burst", arms: ["llmd-default", "ring-lf2.0", "kv-sticky", "kv-sticky2"], rate: 16, epp: 2,
    event: "burst", eventT: 50, burstRate: 14,
    caption: "Traffic jumps from 16 to 30 req/s for 20 s from 50 s, well past capacity. Every router breaches; watch how fast each one recovers when the burst ends." },
  { label: "7 · Slow KV events", arms: ["ring-lf2.0", "kv-sticky", "kv-sticky2"], rate: 22, epp: 2, kvdelay: 2,
    caption: "KV events reach the EPP 2 s late. KV-sticky remembers its own recent picks for 2 s, so a burst of one prompt stays together until the events arrive, and goodput barely moves." },
];
const DEFAULTS = { arms: [], rate: 20, pods: 4, epp: 2, scale: 1, duration: 120, kvdelay: 0.05, event: "none", eventT: 60, burstRate: 14 };

const $ = (id) => document.getElementById(id);
const css = (name) => getComputedStyle(document.querySelector(".viz")).getPropertyValue(name).trim();
const color = (arm) => css(`--s${ARMS[arm].slot}`);
const el = (tag, attrs = {}, text) => {
  const svg = ["svg", "g", "path", "line", "rect", "text", "circle"].includes(tag);
  const e = svg ? document.createElementNS("http://www.w3.org/2000/svg", tag) : document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  return e;
};

// ---------------------------------------------------------------- settings form
let preset = 0;
function initForm() {
  PRESETS.forEach((p, i) => {
    const b = el("button", { type: "button", "aria-pressed": "false" }, p.label);
    b.onclick = () => { applyPreset(i); run(); };
    $("presets").append(b);
  });
  for (const a of ORDER) {
    const l = el("label");
    const cb = el("input", { type: "checkbox", value: a });
    const k = el("span", { class: "key" }); k.style.background = color(a);
    l.append(cb, k, document.createTextNode(ARMS[a].name));
    $("arms").append(l);
  }
  for (let t = 20; t <= 160; t += 10) $("event-t").append(el("option", { value: t }, `${t} s`));
  $("rate").oninput = () => { $("rate-out").textContent = `${$("rate").value} req/s`; };
  $("form").onchange = () => { markPreset(-1); };
  $("run").onclick = run;
  for (const id of ["slo-ttft", "slo-tpot", "slo-target"]) $(id).oninput = () => { reanalyze(); draw(); };
  applyPreset(0);
}
function markPreset(i) {
  preset = i;
  [...$("presets").children].forEach((b, j) => b.setAttribute("aria-pressed", String(j === i)));
  $("caption").textContent = i >= 0 ? PRESETS[i].caption : "Custom settings.";
}
function applyPreset(i) {
  const p = { ...DEFAULTS, ...PRESETS[i] };
  for (const cb of $("arms").querySelectorAll("input")) cb.checked = p.arms.includes(cb.value);
  $("rate").value = p.rate; $("rate").oninput();
  $("pods").value = p.pods; $("epp").value = p.epp; $("scale").value = p.scale; $("duration").value = p.duration;
  $("kvdelay").value = p.kvdelay; $("event").value = p.event; $("event-t").value = p.eventT; $("burst-rate").value = p.burstRate;
  markPreset(i);
}
function readConfig() {
  const arms = [...$("arms").querySelectorAll("input:checked")].map((c) => c.value);
  const duration = +$("duration").value, kind = $("event").value, t = Math.min(+$("event-t").value, duration - 10);
  const events = kind === "none" ? [] : kind === "burst" ? [{ kind, t, until: t + 20, rate: +$("burst-rate").value }]
    : [{ kind, t, pod: 0 }];
  return { arms, base: { pods: +$("pods").value, rate: +$("rate").value, duration, scale: +$("scale").value,
    n_epp: +$("epp").value, split: +$("epp").value > 1, kv_delay: +$("kvdelay").value, events } };
}

// ---------------------------------------------------------------- simulation (worker pool)
const cache = new Map();
let pool = null;
function makePool(n) {
  const workers = [];
  const alt = new URLSearchParams(location.hash.slice(1)).get("pyodide");
  for (let i = 0; i < n; i++) {
    const w = new Worker(alt ? `worker.js?pyodide=${encodeURIComponent(alt)}` : "worker.js", { type: "module" });
    w.ready = new Promise((res, rej) => {
      w.onmessage = (e) => { if (e.data.type === "ready") res(); else if (e.data.type === "error") rej(new Error(e.data.message)); };
    });
    workers.push(w);
  }
  return workers;
}
function simulate(w, config) {
  return new Promise((res, rej) => {
    const id = Math.random().toString(36).slice(2);
    w.onmessage = (e) => {
      if (e.data.id !== id) return;
      if (e.data.type === "result") res(e.data.data); else rej(new Error(e.data.message));
    };
    w.postMessage({ id, config });
  });
}
async function runAll(arms, base) {
  if (!pool) {
    pool = makePool(Math.max(1, Math.min(4, (navigator.hardwareConcurrency || 4) - 1)));
  }
  const out = {}, todo = arms.filter((a) => !cache.has(JSON.stringify({ a, base })));
  arms.forEach((a) => { const k = JSON.stringify({ a, base }); if (cache.has(k)) out[a] = cache.get(k); });
  let done = arms.length - todo.length;
  const status = () => { $("status").textContent = `Simulating ${done}/${arms.length} routers…`; };
  if (todo.length) {
    $("status").textContent = "Loading the Python runtime (about 15 MB the first time)…";
    await Promise.all(pool.map((w) => w.ready));
    status();
  }
  const queue = [...todo];
  await Promise.all(pool.map(async (w) => {
    while (queue.length) {
      const a = queue.shift();
      const t0 = performance.now();
      const d = await simulate(w, { arm: a, ...base });
      d.wall = (performance.now() - t0) / 1000;
      cache.set(JSON.stringify({ a, base }), d);
      out[a] = d; done++; status();
    }
  }));
  return out;
}

// ---------------------------------------------------------------- analysis (depends on SLO targets only)
let results = null, view = null;
function slo() {
  return { ttft: +$("slo-ttft").value || 2, tpot: (+$("slo-tpot").value || 100) / 1000, target: +$("slo-target").value || 95 };
}
function p95(xs) {
  if (!xs.length) return null;
  xs.sort((a, b) => a - b);
  return xs[Math.min(xs.length - 1, Math.floor(0.95 * xs.length))];
}
function analyze(d, s) {
  const r = d.requests, n = r.at.length, good = new Uint8Array(n);
  for (let i = 0; i < n; i++) good[i] = r.ttft[i] !== null && r.ttft[i] <= s.ttft && (r.tpot[i] ?? 0) <= s.tpot ? 1 : 0;
  const ser = { t: [], gp: [], ttft: [], tpot: [], n: [], fail: [] };
  let lo = 0, hi = 0;
  for (let t = WIN; t <= d.duration + 1e-9; t++) {
    while (hi < n && r.at[hi] <= t) hi++;
    while (lo < hi && r.at[lo] <= t - WIN) lo++;
    let g = 0, f = 0; const tt = [], tp = [];
    for (let i = lo; i < hi; i++) {
      g += good[i];
      if (r.ttft[i] === null) f++; else { tt.push(r.ttft[i]); if (r.tpot[i] !== null) tp.push(r.tpot[i] * 1000); }
    }
    ser.t.push(t); ser.n.push(hi - lo); ser.fail.push(f);
    ser.gp.push(hi > lo ? (100 * g) / (hi - lo) : null); ser.ttft.push(p95(tt)); ser.tpot.push(p95(tp));
  }
  // Alerts fire when a new status has held for HOLD consecutive seconds (no flapping), stamped when it fires.
  const alerts = [], HOLD = 3;
  let level = "good", cand = null, since = 0;
  ser.t.forEach((t, i) => {
    if (t < WARM + WIN || ser.gp[i] === null) return;
    const lv = statusOf(ser.gp[i], s.target);
    if (lv === level) { cand = null; return; }
    if (lv !== cand) { cand = lv; since = t; }
    if (t - since + 1 >= HOLD) {
      alerts.push({ t, arm: d.arm, level: lv, gp: ser.gp[i], ttft: ser.ttft[i], tpot: ser.tpot[i], fail: ser.fail[i] });
      level = lv; cand = null;
    }
  });
  return { good, ser, alerts };
}
function statusOf(gp, target) { return gp >= target ? "good" : gp >= target - 5 ? "warn" : "crit"; }
function reanalyze() {
  if (!results) return;
  const s = slo();
  view = { s, arms: Object.keys(results).sort((a, b) => ORDER.indexOf(a) - ORDER.indexOf(b)), a: {} };
  for (const arm of view.arms) view.a[arm] = analyze(results[arm], s);
}

// ---------------------------------------------------------------- playback
let T = 0, playing = false, last = 0;
function tick(now) {
  if (playing) {
    T = Math.min(dur(), T + ((now - last) / 1000) * +$("speed").value);
    if (T >= dur()) setPlaying(false);
    draw();
  }
  last = now;
  requestAnimationFrame(tick);
}
const dur = () => (results ? results[view.arms[0]].duration : 120);
function setPlaying(p) {
  playing = p;
  $("play").textContent = p ? "❚❚" : "▶";
  $("play").setAttribute("aria-label", p ? "Pause" : "Play");
}

// ---------------------------------------------------------------- run
async function run() {
  const { arms, base } = readConfig();
  if (!arms.length) { $("status").textContent = "Pick at least one router."; return; }
  $("run").disabled = true;
  try {
    const t0 = performance.now();
    results = await runAll(arms, base);
    reanalyze();
    buildMonitor(base);
    $("status").textContent = `Simulated ${arms.length} router${arms.length > 1 ? "s" : ""} × ${base.duration} s in ${((performance.now() - t0) / 1000).toFixed(1)} s.`;
    T = 0; setPlaying(true); draw();
  } catch (e) {
    $("status").textContent = `Simulation failed: ${e.message}`;
    console.error(e);
    pool?.forEach((w) => w.terminate()); pool = null;      // retry from scratch on the next run
  } finally {
    $("run").disabled = false;
  }
}

// ---------------------------------------------------------------- monitor
const CH = [
  { key: "gp", title: "Goodput (%)", slo: (s) => s.target, max: () => 100, fmt: (v) => `${v.toFixed(1)}%` },
  { key: "ttft", title: "p95 TTFT (s)", slo: (s) => s.ttft, max: (s, m) => Math.max(s.ttft * 2, Math.min(m, s.ttft * 6)), fmt: (v) => `${v.toFixed(2)} s` },
  { key: "tpot", title: "p95 TPOT (ms)", slo: (s) => s.tpot * 1000, max: (s, m) => Math.max(s.tpot * 2000, Math.min(m, s.tpot * 6000)), fmt: (v) => `${Math.round(v)} ms` },
];
const W = 1160, H = 190, M = { l: 52, r: 16, t: 26, b: 24 };
let charts = [];

function buildMonitor(base) {
  framed = null;                       // new chart objects (and maybe new events): always redraw their frames
  $("alerts").dataset.key = "";
  $("monitor").hidden = false;
  $("scrub").max = base.duration;
  const legend = $("legend"); legend.replaceChildren();
  for (const a of view.arms) {
    const s = el("span"); const k = el("span", { class: "key" }); k.style.background = color(a);
    s.append(k, document.createTextNode(" " + ARMS[a].name)); legend.append(s);
  }
  const cards = $("cards"); cards.replaceChildren();
  for (const a of view.arms) {
    const c = el("div", { class: "card" });
    const name = el("div", { class: "name" }); const k = el("span", { class: "key" }); k.style.background = color(a);
    name.append(k, document.createTextNode(ARMS[a].name));
    const badge = el("div", { class: "badge idle" }); badge.append(el("i", {}, "…"), el("span", {}, "Warming up"));
    const big = el("div", { class: "big" }, "–");
    const sub = el("div", { class: "meta" });
    const dl = el("dl");
    const fields = {};
    for (const [key, label] of [["win", "Last 10 s goodput"], ["ttft", "p95 TTFT"], ["tpot", "p95 TPOT"], ["hit", "Prompt tokens from cache"], ["fail", "Failed requests"], ["breach", "Time below target"]]) {
      dl.append(el("dt", {}, label)); fields[key] = el("dd", {}, "–"); dl.append(fields[key]);
    }
    c.append(name, big, sub, badge, dl); cards.append(c);
    c.refs = { badge, big, sub, fields, arm: a };
  }
  const box = $("charts"); box.replaceChildren(); charts = [];
  for (const spec of CH) {
    const div = el("div", { class: "chart" });
    const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": spec.title });
    div.append(svg); box.append(div);
    const ch = { spec, svg, div };
    div.addEventListener("pointermove", (e) => hover(ch, e));
    div.addEventListener("pointerleave", () => { $("tip").hidden = true; drawHair(null); });
    charts.push(ch);
  }
  const heat = $("heat"); heat.replaceChildren();
  for (const a of view.arms) {
    const d = results[a], div = el("div", { class: "heat" });
    const hn = el("div", { class: "hname" }); const k = el("span", { class: "key" }); k.style.background = color(a);
    hn.append(k, document.createTextNode(ARMS[a].name));
    const cv = el("canvas", { width: d.samples.t.length, height: d.pods.length * 6, "aria-label": `Pod load over time, ${ARMS[a].name}` });
    cv.style.height = `${d.pods.length * 20}px`;
    const labels = el("div", { class: "pods" });
    d.pods.forEach((name) => labels.append(el("span", {}, name)));
    const row = el("div", { class: "heatrow" }); row.append(labels, cv);
    div.append(hn, row); heat.append(div);
  }
  const lg = el("div", { class: "heat-legend" });
  lg.append(document.createTextNode("0"), el("span", { class: "ramp" }), document.createTextNode("40+ requests"));
  heat.append(lg);
}

function nice(v) {     // smallest of 1, 2, 4, 5, 8 × 10^k at or above v, so the 4 grid steps are round numbers
  const k = 10 ** Math.floor(Math.log10(v)), f = v / k;
  return [1, 2, 4, 5, 8, 10].find((x) => x >= f - 1e-9) * k;
}
const sx = (t) => M.l + (t / dur()) * (W - M.l - M.r);
function frame(ch) {
  const { spec, svg } = ch, s = view.s;
  let m = 0;
  for (const a of view.arms) for (const v of view.a[a].ser[spec.key]) if (v !== null && v > m) m = v;
  const ymax = nice(spec.max(s, m)), sy = (v) => H - M.b - (Math.min(v, ymax) / ymax) * (H - M.t - M.b);
  svg.replaceChildren();
  svg.append(el("text", { x: M.l, y: 16, class: "title" }, spec.title));
  svg.append(el("rect", { x: sx(0), y: M.t, width: sx(WARM) - sx(0), height: H - M.t - M.b, class: "warm" }));
  svg.append(el("text", { x: sx(WARM) - 4, y: H - M.b - 6, "text-anchor": "end" }, "warm-up"));
  const evs = results[view.arms[0]].events;
  for (const e of evs) {
    if (e.kind === "burst") {
      svg.append(el("rect", { x: sx(e.t), y: M.t, width: sx(e.until) - sx(e.t), height: H - M.t - M.b, class: "burst" }));
      svg.append(el("text", { x: sx(e.t) + 4, y: H - M.b - 6 }, `burst +${e.rate} req/s`));
    } else {
      svg.append(el("line", { x1: sx(e.t), x2: sx(e.t), y1: M.t, y2: H - M.b, class: "ev" }));
      svg.append(el("text", { x: sx(e.t) + 4, y: H - M.b - 6 }, e.kind === "worker-restart" ? "worker emu-0 restarts" : "EPP replica 0 restarts"));
    }
  }
  const g = el("g", { class: "grid" });
  for (let i = 0; i <= 4; i++) {
    const v = (ymax * i) / 4, y = sy(v);
    g.append(el("line", { x1: M.l, x2: W - M.r, y1: y, y2: y }));
    svg.append(el("text", { x: M.l - 6, y: y + 4, "text-anchor": "end" }, +v.toFixed(2)));
  }
  svg.prepend(g);
  for (let t = 0; t <= dur(); t += 20) svg.append(el("text", { x: sx(t), y: H - 6, "text-anchor": "middle" }, `${t} s`));
  const yS = sy(spec.slo(s));
  svg.append(el("line", { x1: M.l, x2: W - M.r, y1: yS, y2: yS, class: "slo-line" }));
  svg.append(el("text", { x: W - M.r, y: yS - 4, "text-anchor": "end" }, spec.key === "gp" ? `target ${s.target}%` : `SLO ${spec.fmt(spec.slo(s))}`));
  ch.paths = {};
  for (const a of view.arms) {
    const p = el("path", { class: "series" }); p.style.stroke = color(a);
    svg.append(p); ch.paths[a] = p;
  }
  ch.hair = el("line", { class: "hair", y1: M.t, y2: H - M.b, visibility: "hidden" }); svg.append(ch.hair);
  ch.sy = sy; ch.ymax = ymax;
}

let framed = null;
function draw() {
  if (!view) return;
  const key = JSON.stringify(view.s) + view.arms.join() + dur();
  if (framed !== key) { charts.forEach(frame); framed = key; }
  $("scrub").value = T; $("clock").textContent = `${Math.floor(T)} s`;
  for (const ch of charts) {
    for (const a of view.arms) {
      const ser = view.a[a].ser; let dstr = "", pen = false;
      for (let i = 0; i < ser.t.length && ser.t[i] <= T; i++) {
        const v = ser[ch.spec.key][i];
        if (v === null) { pen = false; continue; }
        dstr += `${pen ? "L" : "M"}${sx(ser.t[i]).toFixed(1)},${ch.sy(v).toFixed(1)}`; pen = true;
      }
      ch.paths[a].setAttribute("d", dstr);
    }
  }
  drawCards(); drawAlerts(); drawHeat();
}

function drawCards() {
  const s = view.s;
  for (const c of $("cards").children) {
    const { badge, big, sub, fields, arm } = c.refs, d = results[arm], r = d.requests, an = view.a[arm];
    let g = 0, n = 0, fail = 0, hit = 0, cnt = 0;
    for (let i = 0; i < r.at.length; i++) {
      if (r.at[i] + r.done[i] > T) continue;
      if (r.ttft[i] === null) fail++;
      hit += r.cached[i]; cnt++;
      if (r.at[i] >= WARM) { n++; g += an.good[i]; }
    }
    const idx = Math.floor(T) - WIN, ser = an.ser;
    const win = idx >= 0 && idx < ser.t.length ? ser.gp[idx] : null;
    let below = 0;
    for (let i = 0; i < ser.t.length && ser.t[i] <= T; i++) if (ser.t[i] >= WARM + WIN && ser.gp[i] !== null && ser.gp[i] < s.target) below++;
    big.textContent = n ? `${((100 * g) / n).toFixed(1)}%` : "–";
    sub.textContent = `goodput so far · target ${s.target}%`;
    fields.win.textContent = win === null ? "–" : `${win.toFixed(1)}%`;
    fields.ttft.textContent = idx >= 0 && ser.ttft[idx] !== null ? `${ser.ttft[idx].toFixed(2)} s` : "–";
    fields.tpot.textContent = idx >= 0 && ser.tpot[idx] !== null ? `${Math.round(ser.tpot[idx])} ms` : "–";
    fields.hit.textContent = cnt ? `${((100 * hit) / cnt).toFixed(0)}%` : "–";
    fields.fail.textContent = String(fail);
    fields.breach.textContent = `${below} s`;
    const lv = T < WARM + WIN || win === null ? "idle" : statusOf(win, s.target);
    const txt = { idle: ["…", "Warming up"], good: ["✓", "Now: meeting target"], warn: ["!", "Now: at risk"], crit: ["✕", "Now: breaching target"] }[lv];
    badge.className = `badge ${lv}`;
    badge.children[0].textContent = txt[0]; badge.children[1].textContent = txt[1];
  }
}

function drawAlerts() {
  const all = view.arms.flatMap((a) => view.a[a].alerts).filter((x) => x.t <= T).sort((a, b) => b.t - a.t);
  const ol = $("alerts");
  const key = all.length + JSON.stringify(view.s);
  if (ol.dataset.key === key) return;
  ol.dataset.key = key; ol.replaceChildren();
  if (!all.length) { ol.append(el("li", { class: "empty" }, T < WARM + WIN ? "Monitoring starts after the warm-up." : "No alerts: every router is meeting the target.")); return; }
  for (const x of all.slice(0, 60)) {
    const li = el("li");
    const icon = { good: "✓", warn: "!", crit: "✕" }[x.level];
    const b = el("span", { class: `badge ${x.level}` }); b.append(el("i", {}, icon));
    const k = el("span", { class: "key" }); k.style.background = color(x.arm);
    const what = x.level === "good" ? `recovered: ${x.gp.toFixed(0)}% ≥ ${view.s.target}%`
      : `${x.level === "warn" ? "at risk" : "breach"}: ${x.gp.toFixed(0)}% < ${view.s.target}%`
        + (x.tpot !== null ? ` · p95 TPOT ${Math.round(x.tpot)} ms` : "") + (x.ttft !== null ? ` · p95 TTFT ${x.ttft.toFixed(2)} s` : "")
        + (x.fail ? ` · ${x.fail} failed` : "");
    const body = el("span"); body.append(k, document.createTextNode(` ${ARMS[x.arm].name}: ${what}`));
    li.append(el("span", { class: "t" }, `${x.t} s`), b, body);
    ol.append(li);
  }
}

function hexToRgb(h) { const n = parseInt(h.replace("#", ""), 16); return [(n >> 16) & 255, (n >> 8) & 255, n & 255]; }
function drawHeat() {
  const h0 = hexToRgb(css("--h0")), h1 = hexToRgb(css("--h1"));
  [...$("heat").querySelectorAll("canvas")].forEach((cv, j) => {
    const d = results[view.arms[j]], ctx = cv.getContext("2d"), P = d.pods.length;
    const img = ctx.createImageData(cv.width, cv.height);
    d.samples.t.forEach((t, x) => {
      if (t > T) return;
      for (let p = 0; p < P; p++) {
        const f = Math.min(1, d.samples.load[x][p] / 40);
        const rgb = h0.map((v, i) => Math.round(v + (h1[i] - v) * f));
        for (let y = p * 6; y < p * 6 + 5; y++) {
          const o = (y * cv.width + x) * 4;
          img.data[o] = rgb[0]; img.data[o + 1] = rgb[1]; img.data[o + 2] = rgb[2]; img.data[o + 3] = 255;
        }
      }
    });
    ctx.putImageData(img, 0, 0);
  });
}

function drawHair(t) {
  for (const ch of charts) {
    if (t === null) { ch.hair.setAttribute("visibility", "hidden"); continue; }
    ch.hair.setAttribute("x1", sx(t)); ch.hair.setAttribute("x2", sx(t)); ch.hair.setAttribute("visibility", "visible");
  }
}
function hover(ch, e) {
  const rect = ch.svg.getBoundingClientRect();
  const x = ((e.clientX - rect.left) / rect.width) * W;
  const t = Math.round(((x - M.l) / (W - M.l - M.r)) * dur());
  if (t < WIN || t > Math.min(T, dur())) { $("tip").hidden = true; drawHair(null); return; }
  drawHair(t);
  const tip = $("tip"); tip.replaceChildren();
  tip.append(el("div", { class: "head" }, `${ch.spec.title} · window ${t - WIN}–${t} s`));
  for (const a of view.arms) {
    const v = view.a[a].ser[ch.spec.key][t - WIN];
    const row = el("div", { class: "row" });
    const k = el("span", { class: "key" }); k.style.background = color(a);
    row.append(el("b", {}, v === null ? "–" : ch.spec.fmt(v)), k, el("span", {}, ARMS[a].name));
    tip.append(row);
  }
  tip.hidden = false;
  const tx = Math.min(window.innerWidth - tip.offsetWidth - 12, e.clientX + 14);
  tip.style.left = `${tx}px`; tip.style.top = `${e.clientY + 14}px`;
}

// ---------------------------------------------------------------- wire up
$("play").onclick = () => { if (T >= dur()) T = 0; setPlaying(!playing); };
$("scrub").oninput = () => { T = +$("scrub").value; setPlaying(false); draw(); };
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { framed = null; draw(); });
initForm();
requestAnimationFrame(tick);
{ // shareable links: #preset=3 runs experiment 3 on load; &at=120 jumps to that second, paused
  const h = new URLSearchParams(location.hash.slice(1));
  const i = parseInt(h.get("preset"), 10);
  if (i >= 1 && i <= PRESETS.length) {
    applyPreset(i - 1);
    run().then(() => {
      if (h.has("at")) { T = Math.min(dur(), +h.get("at")); setPlaying(false); draw(); }
    });
  }
}
