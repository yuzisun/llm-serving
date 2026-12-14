"""Render the router-comparison page (docs/index.html).

    uv run python -m bench.report [--r20 results/bench/r20] [--r14 results/bench/r14] [--par results/bench/par]
        [--iso results/bench/iso] [--sim results/sim] [--out docs/index.html]

Sources: the original comparison (r20/r14), the step 2 sensitivity batch on parallel lanes (par), the lane interference
check (iso), and simulator outputs (sim: validation.json and layouts-<policy>.json from sim/emusim.py).

Charts are inline SVG (no JS libraries): fixed categorical slots per arm, hairline grids, <=24px bars, value labels,
hover tooltips, and a table view for every figure. Palette: validated with the dataviz skill's validate_palette.js."""
import argparse
import glob
import html
import json
import math
import pathlib
import statistics
from collections import Counter, defaultdict

from . import analyze as A

ARMS = ["random", "llmd-default", "ring-plain", "ring-lf1.1", "ring-lf1.25", "ring-lf2.0", "llmd-precise", "kv-sticky"]
NAMES = {"random": "Random", "llmd-default": "llm-d default scorers", "ring-plain": "Ring, unbounded",
         "ring-lf1.1": "Bounded ×1.1", "ring-lf1.25": "Bounded ×1.25", "ring-lf2.0": "Bounded ×2.0",
         "llmd-precise": "llm-d precise (KV events)", "kv-sticky": "KV-sticky v1 (ours, KV events)",
         "hot-ring": "Bounded ×2.0 + hot-key copies", "kv-sticky2": "KV-sticky v2 (ours)",
         "kv-sticky-local": "v1 + local accounting", "kv-sticky-kv16": "v1 + KV weight 16",
         "llmd-precise-spec": "llm-d precise + speculative indexing"}
SLOT = {a: i + 1 for i, a in enumerate(ARMS)}          # fixed: colour follows the arm, never its rank
SLOT["hot-ring"] = SLOT["ring-lf2.0"]                  # the same ring router with step 4.2 added
SLOT["kv-sticky2"] = SLOT["random"]                    # 8 slots max; random never shares a chart with v2
SLOT["kv-sticky-local"] = SLOT["ring-lf1.1"]           # ablation arms reuse slots of arms from the original comparison
SLOT["kv-sticky-kv16"] = SLOT["ring-lf1.25"]
SLOT["llmd-precise-spec"] = SLOT["ring-plain"]
SIM_POLICY = {"llmd-default": "llmd-default", "precise": "llmd-precise", "kvs-lf1000000": "kv-sticky", "hot-a3-lf2.0": "hot-ring"}
e = html.escape
HEAD = 1.2   # headroom beyond the last tick so end-of-bar value labels never clip

CSS = """
.viz{color-scheme:light;--surface:#fff;--page:#f9f9f9;--ink:#191919;--ink2:#666;--grid:#e7e7e7;--axis:#c2c2c2;
--s1:#257de0;--s2:#f47230;--s3:#00b894;--s4:#f2a600;--s5:#ee7fac;--s6:#008a17;--s7:#6a4ce2;--s8:#ec4647;--good:#006c10;--bad:#dc3c3d}
@media (prefers-color-scheme:dark){:root:where(:not([data-theme=light])) .viz{color-scheme:dark;--surface:#191919;--page:#0b0b0b;
--ink:#efefef;--ink2:#9c9c9c;--grid:#303030;--axis:#474747;--s1:#338ced;--s2:#e76624;--s3:#00a888;--s4:#d28e05;--s5:#e24d8b;--s6:#0aac23;--s7:#9887ef;--s8:#eb6263;
--good:#53c556}}
body{margin:0;background:var(--page,#f9f9f9);font:15px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
.viz{background:var(--page);color:var(--ink);padding:24px 16px 64px}
main{max-width:940px;margin:0 auto}h1{font-size:28px;margin:0 0 4px}h2{font-size:20px;margin:40px 0 8px}
.sub{color:var(--ink2);margin:0 0 20px}.card{background:var(--surface);border:1px solid rgba(128,128,128,.18);border-radius:10px;padding:16px 18px;margin:14px 0}
figure{margin:0}figcaption{color:var(--ink2);font-size:13px;margin-top:6px}svg{width:100%;height:auto;display:block}
svg text{fill:var(--ink);font:12px system-ui,sans-serif}svg .t2{fill:var(--ink2)}svg .ttl{font-weight:600;font-size:13px}
.grid{stroke:var(--grid);stroke-width:1}.axis{stroke:var(--axis);stroke-width:1}.ring{stroke:var(--surface);stroke-width:2}
.hit{fill:transparent}.hov:hover{opacity:.82}.legend{display:flex;flex-wrap:wrap;gap:6px 16px;margin:0 0 8px;font-size:13px;color:var(--ink2)}
.steps{margin:0;padding:0;list-style:none;counter-reset:st}.steps li{position:relative;padding:0 0 14px 40px;border-left:2px solid var(--grid);margin-left:14px}
.steps li:last-child{border-left-color:transparent}.steps li::before{counter-increment:st;content:counter(st);position:absolute;left:-15px;top:0;width:28px;height:28px;
border-radius:50%;background:var(--surface);border:2px solid var(--axis);text-align:center;line-height:24px;font-size:13px;font-weight:600}
.steps b.t{display:block;font-size:15px}.steps .r{color:var(--ink2);font-size:14px}.tag{font-size:12px;padding:1px 7px;border-radius:9px;
border:1px solid var(--axis);margin-left:6px;color:var(--ink2);white-space:nowrap}
.legend i{display:inline-block;width:14px;height:0;border-top:3px solid;vertical-align:middle;margin-right:6px;border-radius:2px}
table{border-collapse:collapse;font-size:13px;width:100%}th,td{white-space:nowrap;padding:4px 8px;border-bottom:1px solid var(--grid);text-align:right;
font-variant-numeric:tabular-nums}th:first-child,td:first-child{text-align:left}th{color:var(--ink2);font-weight:600}
details{margin-top:8px;font-size:13px;color:var(--ink2)}summary{cursor:pointer}code{background:rgba(128,128,128,.14);padding:1px 5px;border-radius:4px}
#tip{position:fixed;pointer-events:none;background:var(--surface);color:var(--ink);border:1px solid var(--axis);border-radius:8px;
padding:6px 10px;font-size:12px;display:none;z-index:9;box-shadow:0 2px 8px rgba(0,0,0,.18);max-width:280px}#tip b{display:block;font-size:14px}
#tip span{color:var(--ink2)}.warn{border-left:4px solid #fbb315}.pill{font-size:12px;color:var(--ink2)}
"""
JS = """
const tip=document.getElementById('tip');
function show(ev,t){const [v,...rest]=t.split('\\n');tip.replaceChildren();const b=document.createElement('b');b.textContent=v;tip.appendChild(b);
for(const r of rest){const s=document.createElement('span');s.textContent=r;tip.appendChild(s);tip.appendChild(document.createElement('br'));}
tip.style.display='block';const w=tip.offsetWidth;tip.style.left=Math.min(ev.clientX+14,innerWidth-w-8)+'px';tip.style.top=(ev.clientY+14)+'px';}
document.addEventListener('pointermove',ev=>{const el=ev.target.closest&&ev.target.closest('[data-tip]');if(el)show(ev,el.dataset.tip);else tip.style.display='none';});
document.addEventListener('focusin',ev=>{const el=ev.target.closest('[data-tip]');if(el){const r=el.getBoundingClientRect();show({clientX:r.left+r.width/2,clientY:r.top},el.dataset.tip);}});
document.addEventListener('focusout',()=>tip.style.display='none');
"""


def col(arm):
    return f"var(--s{SLOT[arm]})"


def nice_max(v, steps=(1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10)):
    if not v or v <= 0:
        return 1.0
    mag = 10 ** math.floor(math.log10(v))
    return next(s * mag for s in steps if s * mag >= v)


def bar_path(x0, y, w, h, r=4):
    if w <= 0:
        return ""
    r = min(r, w, h / 2)   # rounded data end, square at the baseline
    return f"M{x0:.1f},{y:.1f}h{w - r:.1f}a{r},{r} 0 0 1 {r},{r}v{h - 2 * r:.1f}a{r},{r} 0 0 1 -{r},{r}h-{w - r:.1f}z"


def agg(runs, f):
    vals = [f(r) for r in runs]
    vals = [v for v in vals if v is not None]
    return (sum(vals) / len(vals), vals) if vals else (None, [])


def hbar_panels(panels, arms, label_w=150, W=900, row=30, bar=16):
    """panels: [{title, data:{arm:(mean, [per-repeat])}, fmt, xmax}]. One row per arm, one panel per metric."""
    n = len(panels)
    gap = 28
    pw = (W - label_w - gap * (n - 1) - 20) / n
    top = 34
    H = top + row * len(arms) + 22
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for i, a in enumerate(arms):
        y = top + i * row + row / 2
        s.append(f'<text x="{label_w - 12}" y="{y + 4:.0f}" text-anchor="end">{e(NAMES[a])}</text>')
    for k, p in enumerate(panels):
        x0 = label_w + k * (pw + gap)
        s.append(f'<text class="ttl" x="{x0}" y="16">{e(p["title"])}</text>')
        scale = p["xmax"] * HEAD
        for t in range(0, 3):
            gx = x0 + pw * (p["xmax"] * t / 2) / scale
            s.append(f'<line class="{"axis" if t == 0 else "grid"}" x1="{gx:.1f}" x2="{gx:.1f}" y1="{top - 4}" y2="{H - 22}"/>')
            s.append(f'<text class="t2" x="{gx:.1f}" y="{H - 6}" text-anchor="{"start" if t == 0 else "middle" if t == 1 else "end"}">{e(p["fmt"](p["xmax"] * t / 2, True))}</text>')
        for i, a in enumerate(arms):
            m, reps = p["data"].get(a, (None, []))
            y = top + i * row + (row - bar) / 2
            if m is None:
                s.append(f'<text class="t2" x="{x0 + 6}" y="{y + 12:.0f}">{p.get("none", "not run")}</text>')
                continue
            w = max(2.0, pw * min(m / scale, 1))
            tip = f'{NAMES[a]}\n{p["title"]}: {p["fmt"](m, False)}' + ("\nrepeats: " + ", ".join(p["fmt"](v, False) for v in reps) if len(reps) > 1 else "")
            s.append(f'<g class="hov" tabindex="0" data-tip="{e(tip)}"><path d="{bar_path(x0, y, w, bar)}" style="fill:{col(a)}"/>'
                     f'<rect class="hit" x="{x0}" y="{y - 6}" width="{pw:.0f}" height="{bar + 12}"/></g>')
            far = x0 + w
            if len(reps) > 1:
                for v in reps:
                    cx = x0 + pw * min(v / scale, 1)
                    far = max(far, cx + 4)
                    s.append(f'<circle class="ring" cx="{cx:.1f}" cy="{y + bar / 2:.1f}" r="3.5" style="fill:var(--ink)"/>')
            s.append(f'<text x="{far + 6:.1f}" y="{y + 12:.0f}">{e(p["fmt"](m, False))}</text>')
    s.append("</svg>")
    return "".join(s)


def legend(arms):
    return '<div class="legend">' + "".join(f'<span><i style="border-color:{col(a)}"></i>{e(NAMES[a])}</span>' for a in arms) + "</div>"


def table(head, rows):
    h = "".join(f"<th>{e(c)}</th>" for c in head)
    b = "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in r) + "</tr>" for r in rows)
    return f"<details><summary>Table view</summary><table><tr>{h}</tr>{b}</table></details>"


def f_pct(v, axis=False):
    return f"{v * 100:.0f}%" if axis else f"{v * 100:.1f}%"


def f_s(v, axis=False):
    return f"{v:.1f}s" if axis else f"{v:.2f} s"


def f_x(v, axis=False):
    return f"{v:.1f}×" if axis else f"{v:.2f}×"


def cdf_chart(groups, arms, W=900, H=340):
    L, R, T, B = 52, 20, 14, 40
    vals = [v for a in arms for r in groups[a] for v in r["cdf"] if v]
    lo, hi = 10 ** math.floor(math.log10(max(min(vals), 1e-3))), 10 ** math.ceil(math.log10(max(vals)))
    X = lambda v: L + (W - L - R) * (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo))
    Y = lambda p: T + (H - T - B) * (1 - p)
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for p in (0, .25, .5, .75, 1):
        s.append(f'<line class="{"axis" if p == 0 else "grid"}" x1="{L}" x2="{W - R}" y1="{Y(p):.1f}" y2="{Y(p):.1f}"/>'
                 f'<text class="t2" x="{L - 8}" y="{Y(p) + 4:.1f}" text-anchor="end">{int(p * 100)}%</text>')
    d = int(math.log10(hi) - math.log10(lo))
    for k in range(d + 1):
        v = lo * 10 ** k
        s.append(f'<line class="grid" x1="{X(v):.1f}" x2="{X(v):.1f}" y1="{T}" y2="{H - B}"/>'
                 f'<text class="t2" x="{X(v):.1f}" y="{H - B + 16}" text-anchor="middle">{v:g} s</text>')
    s.append(f'<text class="t2" x="{(L + W - R) / 2}" y="{H - 6}" text-anchor="middle">time to first token (log scale)</text>')
    for a in arms:
        pts = sorted(v for r in groups[a] for v in r["cdf"])
        n = len(pts)
        step = max(1, n // 120)
        idx = list(range(0, n, step)) + ([n - 1] if (n - 1) % step else [])
        path = " ".join(f"{'M' if k == 0 else 'L'}{X(pts[i]):.1f},{Y((i + .5) / n):.1f}" for k, i in enumerate(idx))
        s.append(f'<path d="{path}" fill="none" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="stroke:{col(a)}"/>')
        for q, p in (("p50", .5), ("p95", .95), ("p99", .99)):
            m, reps = agg(groups[a], lambda r, q=q: r["ttft"][q])
            if m:
                tip = f'{NAMES[a]}\nTTFT {q}: {m:.2f} s' + ("\nrepeats: " + ", ".join(f"{v:.2f}" for v in reps) if len(reps) > 1 else "")
                s.append(f'<g tabindex="0" data-tip="{e(tip)}"><circle class="ring" cx="{X(m):.1f}" cy="{Y(p):.1f}" r="4" style="fill:{col(a)}"/>'
                         f'<circle class="hit" cx="{X(m):.1f}" cy="{Y(p):.1f}" r="12"/></g>')
    s.append("</svg>")
    return "".join(s)


def timeline_grid(groups, arms, W=900):
    cols, pw, ph = 3, 270, 130
    rows = math.ceil(len(arms) / cols)
    H = rows * (ph + 44)
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for i, a in enumerate(arms):
        ox, oy = 40 + (i % cols) * (pw + 24), 26 + (i // cols) * (ph + 44)
        tl = {}
        for r in groups[a]:
            for t, g in r["timeline"]:
                if g is not None:
                    tl.setdefault(t, []).append(g)
        pts = sorted((t, sum(v) / len(v)) for t, v in tl.items())
        tmax = max(t for t, _ in pts) + A.WINDOW if pts else 120
        X = lambda t: ox + pw * t / tmax
        Y = lambda g: oy + ph * (1 - g)
        s.append(f'<text class="ttl" x="{ox}" y="{oy - 10}">{e(NAMES[a])}</text>')
        s.append(f'<rect x="{ox}" y="{oy}" width="{pw * A.WARM / tmax:.1f}" height="{ph}" style="fill:var(--grid);opacity:.55"/>')
        for g in (0, .5, 1):
            s.append(f'<line class="{"axis" if g == 0 else "grid"}" x1="{ox}" x2="{ox + pw}" y1="{Y(g):.1f}" y2="{Y(g):.1f}"/>'
                     + (f'<text class="t2" x="{ox - 6}" y="{Y(g) + 4:.1f}" text-anchor="end">{int(g * 100)}%</text>' if i % cols == 0 else ""))
        s.append(f'<text class="t2" x="{ox}" y="{oy + ph + 14}">0 s</text><text class="t2" x="{ox + pw}" y="{oy + ph + 14}" text-anchor="end">{tmax:.0f} s</text>')
        if pts:
            path = " ".join(f"{'M' if k == 0 else 'L'}{X(t + A.WINDOW / 2):.1f},{Y(g):.1f}" for k, (t, g) in enumerate(pts))
            s.append(f'<path d="{path}" fill="none" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="stroke:{col(a)}"/>')
            for t, g in pts:
                tip = f"{NAMES[a]}\ngoodput {g * 100:.0f}%\nrequests arriving {t:.0f}–{t + A.WINDOW:.0f} s" + (" (warm-up)" if t < A.WARM else "")
                s.append(f'<g tabindex="0" data-tip="{e(tip)}"><circle class="ring" cx="{X(t + A.WINDOW / 2):.1f}" cy="{Y(g):.1f}" r="4" style="fill:{col(a)}"/>'
                         f'<circle class="hit" cx="{X(t + A.WINDOW / 2):.1f}" cy="{Y(g):.1f}" r="12"/></g>')
    s.append("</svg>")
    return "".join(s)


def podshare_chart(groups, arms, W=900, row=34, label_w=150):
    top, pw = 30, W - label_w - 40
    H = top + row * len(arms) + 24
    X = lambda v: label_w + pw * v / 0.5
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for t in (0, .1, .2, .3, .4, .5):
        s.append(f'<line class="{"axis" if t == 0 else "grid"}" x1="{X(t):.1f}" x2="{X(t):.1f}" y1="{top - 6}" y2="{H - 24}"/>'
                 f'<text class="t2" x="{X(t):.1f}" y="{H - 8}" text-anchor="middle">{int(t * 100)}%</text>')
    s.append(f'<line x1="{X(.25):.1f}" x2="{X(.25):.1f}" y1="{top - 6}" y2="{H - 24}" stroke-width="2" style="stroke:var(--ink2)"/>'
             f'<text class="t2" x="{X(.25) + 6:.1f}" y="{top - 12}">perfectly even: 25%</text>')
    for i, a in enumerate(arms):
        y = top + i * row + row / 2
        s.append(f'<text x="{label_w - 12}" y="{y + 4:.0f}" text-anchor="end">{e(NAMES[a])}</text>')
        for ri, r in enumerate(groups[a]):
            tot = sum(r["pod_requests"])
            for k, n in enumerate(sorted(r["pod_requests"])):
                dy = (ri - (len(groups[a]) - 1) / 2) * 10
                tip = f"{NAMES[a]}\n{n / tot * 100:.1f}% of requests ({int(n)})\nrepeat {r['repeat'] + 1}, pod ranked {k + 1} of {len(r['pod_requests'])} by load"
                s.append(f'<g tabindex="0" data-tip="{e(tip)}"><circle class="ring" cx="{X(n / tot):.1f}" cy="{y + dy:.1f}" r="4" style="fill:{col(a)}"/>'
                         f'<circle class="hit" cx="{X(n / tot):.1f}" cy="{y + dy:.1f}" r="11"/></g>')
    s.append("</svg>")
    return "".join(s)


LAYOUT_ROWS = [("ring-plain", "Ring, unbounded"), ("ring-lf1.25", "Bounded ×1.25"), ("ring-lf2.0", "Bounded ×2.0"),
               ("hot-a2-lf1000000", "Hot-key copies α=2, unbounded"), ("hot-a2-lf2.0", "Hot-key copies α=2 + ×2.0"),
               ("hot-a2-lf1.5", "Hot-key copies α=2 + ×1.5"), ("hot-a3-lf2.0", "Hot-key copies α=3 + ×2.0"),
               ("llmd-default", "llm-d default (one EPP; 20 layouts)")]


def q(vals, p):
    v = sorted(vals)
    return v[min(len(v) - 1, int(p * len(v)))]


def dist_chart(rows, W=900, label_w=230, row=34):
    """One row per policy: every layout as a faint dot, p10–p90 as a thick band, median as a tick. Rows carry identity
    (labels), so a single neutral ink is used rather than series colours."""
    top, H = 26, 26 + row * len(rows) + 24
    pw = W - label_w - 90
    X = lambda v: label_w + pw * v
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for t in range(0, 11, 2):
        gx = X(t / 10)
        s.append(f'<line class="{"axis" if t == 0 else "grid"}" x1="{gx:.1f}" x2="{gx:.1f}" y1="{top - 6}" y2="{H - 22}"/>'
                 f'<text class="t2" x="{gx:.1f}" y="{H - 6}" text-anchor="middle">{t * 10}%</text>')
    for i, (label, vals) in enumerate(rows):
        y = top + i * row + row / 2
        s.append(f'<text x="{label_w - 12}" y="{y + 4:.0f}" text-anchor="end">{e(label)}</text>')
        for v in vals:
            s.append(f'<circle cx="{X(v):.1f}" cy="{y:.1f}" r="2.5" style="fill:var(--ink);opacity:.22"/>')
        lo, md, hi = q(vals, .1), statistics.median(vals), q(vals, .9)
        s.append(f'<line x1="{X(lo):.1f}" x2="{X(hi):.1f}" y1="{y + 9:.1f}" y2="{y + 9:.1f}" style="stroke:var(--ink);stroke-width:3;stroke-linecap:round"/>')
        s.append(f'<line x1="{X(md):.1f}" x2="{X(md):.1f}" y1="{y - 9:.1f}" y2="{y + 12:.1f}" style="stroke:var(--ink);stroke-width:2.5"/>')
        tip = (f"{label}\\nlayouts: {len(vals)}\\nmin {min(vals) * 100:.1f}%  p10 {lo * 100:.1f}%\\nmedian {md * 100:.1f}%  "
               f"p90 {hi * 100:.1f}%\\nmax {max(vals) * 100:.1f}%  mean {statistics.mean(vals) * 100:.1f}%").replace("\\n", "\n")
        s.append(f'<rect class="hit" tabindex="0" data-tip="{e(tip)}" x="{label_w}" y="{y - row / 2:.1f}" width="{pw}" height="{row}"/>')
        s.append(f'<text x="{X(1) + 8:.1f}" y="{y + 4:.0f}">{md * 100:.1f}%</text>')
    s.append(f'<text class="t2" x="{X(1) + 8:.1f}" y="{top - 10}">median</text></svg>')
    return "".join(s)


def scatter_chart(points, arms, W=900, H=430):
    """Cluster goodput (x) vs simulator goodput (y) per run; the diagonal is perfect agreement."""
    L, T, S = 70, 14, H - 60
    X = lambda v: L + S * v
    Y = lambda v: T + S * (1 - v)
    s = [f'<svg viewBox="0 0 {W} {H}" role="img">']
    for t in range(0, 11, 2):
        v = t / 10
        s.append(f'<line class="grid" x1="{X(v):.1f}" x2="{X(v):.1f}" y1="{T}" y2="{T + S}"/><line class="grid" x1="{L}" x2="{L + S}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/>'
                 f'<text class="t2" x="{X(v):.1f}" y="{T + S + 16}" text-anchor="middle">{t * 10}%</text>'
                 f'<text class="t2" x="{L - 8}" y="{Y(v) + 4:.1f}" text-anchor="end">{t * 10}%</text>')
    s.append(f'<line class="axis" x1="{X(0)}" y1="{Y(0)}" x2="{X(1)}" y2="{Y(1)}" style="stroke-dasharray:4 4"/>'
             f'<text class="t2" x="{L + S / 2}" y="{H - 8}" text-anchor="middle">cluster goodput</text>'
             f'<text class="t2" transform="translate(16,{T + S / 2}) rotate(-90)" text-anchor="middle">simulator goodput</text>')
    for pt in points:
        if pt["arm"] not in arms:
            continue
        tip = (f"{NAMES[pt['arm']]}\ncluster {pt['cluster'] * 100:.1f}%  sim {pt['sim'] * 100:.1f}%\nprefill ×{pt['scale']:g}, "
               f"layout {pt['layout']}, EPP {pt['epp']}\n{pt['file']}")
        s.append(f'<g tabindex="0" data-tip="{e(tip)}"><circle class="ring" cx="{X(pt["cluster"]):.1f}" cy="{Y(pt["sim"]):.1f}" r="4.5" style="fill:{col(pt["arm"])}"/>'
                 f'<circle class="hit" cx="{X(pt["cluster"]):.1f}" cy="{Y(pt["sim"]):.1f}" r="10"/></g>')
    # side note: per-arm agreement
    x0 = L + S + 40
    s.append(f'<text class="ttl" x="{x0}" y="{T + 12}">sim − cluster (mean / worst)</text>')
    for i, a in enumerate(arms):
        ds = [pt["sim"] - pt["cluster"] for pt in points if pt["arm"] == a]
        if not ds:
            continue
        y = T + 36 + i * 24
        s.append(f'<line x1="{x0}" x2="{x0 + 14}" y1="{y - 4}" y2="{y - 4}" style="stroke:{col(a)};stroke-width:3"/>'
                 f'<text x="{x0 + 22}" y="{y}">{e(NAMES[a])}: {statistics.mean(ds) * 100:+.1f} / {max(map(abs, ds)) * 100:.1f} pts (n={len(ds)})</text>')
    s.append("</svg>")
    return "".join(s)


def card(title, sub, inner):
    return f'<section class="card"><h2 style="margin-top:0">{e(title)}</h2><p class="sub" style="margin-bottom:8px">{sub}</p>{inner}</section>'


def f_rps(v, axis=False):
    return f"{v:.0f}" if axis else f"{v:g} req/s"


STEPS = [
    ("Baseline: our ring vs the llm-d default", "kept as the reference",
     "One pod layout, 20 req/s. Random placement: 3% goodput. The llm-d default: 99–100% when one endpoint-picker (EPP) replica takes "
     "the traffic, 47.7–83% when traffic splits across both replicas. Our consistent-hash ring: 90.8–98.7%, whatever the split."),
    ("Instrument every request", "tool",
     "Each response reports which pod served it, cached tokens and how much prefill ran next to it. Finding: requests miss the TPOT "
     "target when cache-miss prefill lands on the pod decoding them."),
    ("Vary the cost model (prefill ×0.5 / ×1 / ×2)", "changed the metric",
     "At ×0.5 every router passes and at ×2 every router fails at 20 req/s, so one fixed rate only separates routers near capacity. "
     "Headline metric from here: the highest rate held at ≥ 95% goodput."),
    ("Many pod layouts, bounded load, hot-key copies", "kept: bounded ×2.0 + copies",
     "In the simulator over 200 layouts the unbounded ring ranges 37–99.5% (mean 85.7%). Bounding at ×2.0: mean 93.3%. Adding hot-key "
     "copies: mean 94.3%, worst layout 63% → 79%. Still ~5 points behind the default with one EPP replica."),
    ("Load-aware placement for the ring (ring as a score, scraped load)", "dropped: no gain",
     "Neither beat bounded ×2.0. A diagnostic “sticky” policy (new key to the least-loaded pod, then stay) reproduced the default "
     "(98.5% vs 99.4%), so the default's edge is load-aware first placement plus stickiness. But any per-replica key table collapses "
     "when traffic splits, which is exactly the default's failure."),
    ("Agree without shared state (balance keys by traffic share)", "dropped: negative result",
     "The more evenly it balanced, the less the two replicas agreed, and split goodput followed agreement (92% → 95, 46% → 73). "
     "Also learned: under load the winners keep the hot key on one pod."),
    ("Shared cache state from KV-cache events (simulator)", "kept",
     "Pods publish which prefix blocks they hold; every replica sees the same view. Capacity at ≥ 95%: default 24 / 18 req/s "
     "(one / split EPP), llm-d precise 24 / 25, our KV-sticky 26 / 27, our best ring 18 / 18."),
    ("KV events on the cluster", "result",
     "Emulator publishes vLLM-format events; llm-d's precise prefix scorer and our KV-sticky scorer read them. At 24 req/s with split "
     "traffic: default 5–8%, llm-d precise 98–99%, KV-sticky 93–98%. KV events fix the collapse; llm-d's own scorer is as good as "
     "or slightly better than ours."),
    ("Disruptions: kill, restart, scale, roll out", "ring retired",
     "Kill one EPP replica, rolling EPP restart, workers 4→3 and 4→5, worker rolling update, on the cluster with 2 runs each. The bounded ring recovers slowest "
     "(about 135–145 s after kill, restart or scale-down) and drops to 70–86% after scale-down. It wins no scenario, so it stays only as a "
     "documented baseline. KV-sticky and llm-d precise are close; each wins one scenario."),
    ("Find llm-d precise's weakness, then fix ours", "simulator win; see step 11",
     "Near capacity, precise can collapse and stay collapsed: once queues form, its queue score spreads prompts away from their cache, "
     "the hit rate falls, prefill demand rises past capacity and the backlog never drains (0% goodput on some simulator seeds). "
     "KV-sticky v2 stays on the cache holder unless it is overloaded, counts its own picks between metric scrapes, and weights load by "
     "KV usage (weight 16; 32 was too strong on the cluster). Simulator, 8 seeds at the knee: precise 72–85% mean with 0% worst "
     "seeds; v2 95–97%. Cluster knees, 2 runs each: mixed sizes 98.1 / 99.8% vs precise 78.9 / 83.8%; equal sizes 96.4 / 86.1% vs "
     "41.4 / 94.4% (120 s runs, later shown to be warm-up)."),
    ("Long runs: the cluster win was warm-up", "claim retracted",
     "240 s runs with 3 repeats, scored from 90 s: llm-d precise, KV-sticky v1 and v2 tie at 40 req/s mixed (97–99%) and all "
     "fail at 26 req/s equal. The step 10 cluster gap came from 120 s runs that include the warm-up from empty caches, where "
     "precise duplicates more prefill (first 30 s: 26–66% vs KV-sticky 60–72%). Speculative indexing narrows that. "
     "Recommendation: llm-d precise with speculative indexing."),
]


def steps_card():
    items = "".join(f'<li><b class="t">{e(t)}<span class="tag">{e(tag)}</span></b><span class="r">{e(r)}</span></li>'
                    for t, tag, r in STEPS)
    return card("Step by step: what we tried and what it bought",
                "Each step kept, changed or dropped something. Cluster results use emulated workers; simulator results use the same "
                "engine on a virtual clock.", f'<ol class="steps">{items}</ol>')


def kv_sections(kv_dirs, sim_dir):
    out = []
    docs = []
    for dd in kv_dirs:
        docs += [A.read(f) for f in sorted(glob.glob(str(pathlib.Path(dd) / "*" / "*.json*")))]
    arms = ["llmd-default", "llmd-precise", "kv-sticky"]
    docs = [d for d in docs if d["arm"] in arms]
    if docs:
        by = defaultdict(list)
        for d in docs:
            by[(d["rate"], d["arm"])].append((d, A.summarize(d)))
        rates = sorted({k[0] for k in by})
        panels = [{"title": f"{r:g} req/s", "fmt": f_pct, "xmax": 1.0,
                   "data": {a: agg([s for _, s in by[(r, a)]], lambda x: x["goodput"]) for a in arms}} for r in rates]
        rows = []
        for r in rates:
            for a in arms:
                for d, sm in sorted(by[(r, a)], key=lambda x: (x[0]["lane"], x[0]["repeat"])):
                    sp = sm["epp_split"]
                    rows.append([f"{r:g}", NAMES[a], d["lane"], d["repeat"], f_pct(sm["goodput"]), f_pct(sm["hit_rate"]),
                                 "one replica" if not sp or len(sp) < 2 or sp[1] == 0 else "split"])
        n = Counter((d["rate"], d["arm"]) for d in docs)
        out.append(card("Cluster: KV-cache events fix the split collapse",
                        "Same workload, prefill ×1, on the 4 lanes. The llm-d default (per-replica prefix index) against llm-d's precise "
                        "prefix scorer and our KV-sticky scorer, both reading the pods' KV-cache events. At 24 req/s every default run "
                        "had traffic split across its two EPP replicas and collapsed; the event-driven routers held. At 28 req/s every "
                        f"router is past capacity. Runs per bar: {min(n.values())}–{max(n.values())}.",
                        legend(arms) + "<figure>" + "".join(hbar_panels(panels[i:i + 3], arms, label_w=190) for i in range(0, len(panels), 3)) +
                        "<figcaption>Bars: mean goodput (TPOT ≤ 100 ms); dots: individual runs on different lanes.</figcaption></figure>" +
                        table(["req/s", "arm", "lane", "repeat", "goodput", "hit rate", "EPP replicas"], rows)))
    cf = pathlib.Path(sim_dir) / "capacity.json" if sim_dir else None
    if cf and cf.exists():
        cap = [c for c in json.loads(cf.read_text()) if c["policy"] in SIM_POLICY]
        carms = [a for a in ("hot-ring", "llmd-default", "llmd-precise", "kv-sticky") if any(SIM_POLICY[c["policy"]] == a for c in cap)]
        get = lambda mode, a: next((c for c in cap if c["epp_mode"] == mode and SIM_POLICY[c["policy"]] == a), None)
        panels = [{"title": t, "fmt": f_rps, "xmax": 30.0, "none": "—",
                   "data": {a: ((get(m, a) or {}).get("capacity"), []) for a in carms}}
                  for t, m in (("one EPP replica active", "one"), ("traffic split across 2 replicas", "split"))]
        rows = [[NAMES[SIM_POLICY[c["policy"]]], "one" if c["epp_mode"] == "one" else "split", f_rps(c["capacity"]),
                 ", ".join(f"{float(r):g}: {v * 100:.0f}%" for r, v in sorted(c["min_by_rate"].items(), key=lambda kv: float(kv[0])))]
                for c in cap]
        out.append(card("Simulator: capacity at ≥ 95% goodput",
                        "Highest request rate where the worst of 3 seeds keeps ≥ 95% goodput (prefill ×1, one layout). This is the "
                        "headline metric chosen in step 3. Shared cache state (KV events) is what lifts capacity when traffic splits.",
                        legend(carms) + "<figure>" + hbar_panels(panels, carms, label_w=230) +
                        "<figcaption>Longer is better. The cluster confirms the ordering default ≪ event-driven at 24 req/s, but every "
                        "router fails at 28 req/s there, below the simulator's estimate for KV-sticky.</figcaption></figure>" +
                        table(["router", "EPP", "capacity", "worst-seed goodput by rate"], rows)))
    return "".join(out)


SIM_SCEN = [("lightuni", "equal sizes, 24 req/s"), ("lightmix", "mixed sizes, 40 req/s"),
            ("kneeuni", "equal sizes, 28 req/s"), ("kneemix", "mixed sizes, 44 req/s"), ("kneerev", "mixed, hot prompt long, 44 req/s")]
SIM_V2 = {"llmd-precise": "llmd-precise", "kvs-lf1e6-l-k16": "kv-sticky2"}


def beat_precise_sections(sim_file, cluster_dirs):
    """Simulator sweep (one JSON line per scenario/policy/seed) and cluster A/B dirs with rate subdirs."""
    out = []
    p = pathlib.Path(sim_file) if sim_file else None
    if p and p.exists():
        rows = [json.loads(l) for l in p.read_text().splitlines() if l.strip()]
        g = defaultdict(list)
        for r in rows:
            g[(r["sc"], r["pol"])].append(r)
        arms = list(SIM_V2.values())
        inv = {v: k for k, v in SIM_V2.items()}
        scen = [(s, t) for s, t in SIM_SCEN if any((s, inv[a]) in g for a in arms)]
        panels = [{"title": t, "fmt": f_pct, "xmax": 1.0,
                   "data": {a: agg(g[(s, inv[a])], lambda r: r["gp"]) if g[(s, inv[a])] else (None, []) for a in arms}}
                  for s, t in scen]
        pols = list(dict.fromkeys(r["pol"] for r in rows))
        pname = lambda pol: NAMES.get(SIM_V2.get(pol), "") or {"kvs-lf1e6-l-k8": "v2, KV weight 8",
                                                               "kvs-lf1e6-l-k32": "v2, KV weight 32"}.get(pol, pol)
        trows = [[t, pname(pol), len(g[(s, pol)]), f_pct(statistics.mean(r["gp"] for r in g[(s, pol)])),
                  f_pct(min(r["gp"] for r in g[(s, pol)])), f_pct(statistics.mean(r["hit"] for r in g[(s, pol)]))]
                 for s, t in scen for pol in pols if g[(s, pol)]]
        out.append(card("Beating llm-d precise: its weakness near capacity (simulator)",
                        "Steady state: 210 s runs scored from 90 s, 8 seeds, 4 pods, one EPP replica. “Mixed sizes”: prompts of 400, "
                        "1,600, 3,200 and 8,000 tokens (weights 4:3:2:1), each prompt key keeps one size. Below the knee the two are "
                        "tied. At the knee precise collapses on some seeds: as queues form its queue score pulls prompts off the pod "
                        "that caches them, hits fall (about 86% → 75%), prefill work outgrows capacity and the backlog never drains. "
                        "KV-sticky v2 keeps each prompt on its cache holder unless that pod is overloaded, counts its own picks "
                        "between 50 ms metric scrapes so bursts of new prompts don't pile onto one idle-looking pod, and adds "
                        "16 × KV usage to the load.",
                        legend(arms) + "<figure><p class='pill'>Below the knee</p>" + hbar_panels(panels[:2], arms, label_w=190) +
                        "<p class='pill'>At the knee</p>" + hbar_panels(panels[2:], arms, label_w=190) +
                        "<figcaption>Bars: mean goodput over seeds; dots: individual seeds. The dots at 0% are precise's collapses."
                        "</figcaption></figure>" +
                        table(["scenario", "router", "seeds", "mean goodput", "worst seed", "hit rate"], trows)))
    docs = []
    for label, dd in cluster_dirs:
        for f in sorted(glob.glob(str(pathlib.Path(dd) / "*" / "*.json*")) + glob.glob(str(pathlib.Path(dd) / "*.json*"))):
            d = A.read(f)
            d["_wl"] = label
            docs.append(d)
    arms = [a for a in ("llmd-precise", "kv-sticky2", "kv-sticky", "kv-sticky-local", "kv-sticky-kv16") if any(d["arm"] == a for d in docs)]
    if docs:
        by = defaultdict(list)
        for d in docs:
            by[(d["_wl"], d["rate"], d["arm"])].append(A.summarize(d))
        keys = sorted({(k[0], k[1]) for k in by}, key=lambda k: ([l for l, _ in cluster_dirs].index(k[0]), k[1]))
        panels = [{"title": f"{wl}, {r:g} req/s", "fmt": f_pct, "xmax": 1.0,
                   "data": {a: agg(by[(wl, r, a)], lambda x: x["goodput"]) if by[(wl, r, a)] else (None, []) for a in arms}}
                  for wl, r in keys]
        trows = [[wl, f"{r:g}", NAMES[a], len(by[(wl, r, a)]), f_pct(statistics.mean(s["goodput"] for s in by[(wl, r, a)])),
                  f_pct(min(s["goodput"] for s in by[(wl, r, a)])), f_pct(statistics.mean(s["hit_rate"] for s in by[(wl, r, a)]))]
                 for wl, r in keys for a in arms if by[(wl, r, a)]]
        groups = []                      # consecutive panels that ran the same arms share one chart, 2 panels per row
        for (wl, r), pn in zip(keys, panels):
            ran = tuple(a for a in arms if by[(wl, r, a)])
            if groups and groups[-1][0] == ran and len(groups[-1][1]) < 2:
                groups[-1][1].append(pn)
            else:
                groups.append((ran, [pn]))
        figs = "".join(hbar_panels(ps, list(ran), label_w=190) for ran, ps in groups)
        out.append(card("Beating llm-d precise: cluster check",
                        "120 s runs from empty caches, scored from 30 s, so they include the warm-up (see “Long runs” above: in steady state the "
                        "routers tie). Same seed per rate on 3 lanes, arms rotated across lanes, 2 runs per bar. Labels "
                        "give the workload and KV-sticky v2's KV weight. Ablation: v1 plus one of v2's two changes. KV-event fault "
                        "runs: 22 req/s, equal sizes, events delayed or dropped by the emulator.",
                        legend(arms) + "<figure>" + figs + "<figcaption>Bars: mean goodput; dots: individual runs.</figcaption></figure>" +
                        table(["workload", "req/s", "router", "runs", "mean goodput", "worst run", "hit rate"], trows)))
    return "".join(out)


def window_goodput(d, lo, hi=1e9):
    rs = [r for r in d["loadgen"]["requests"] if lo <= r["at"] < hi]
    return sum(1 for r in rs if A.is_good(r)) / len(rs) if rs else None


def steady_section(dirs):
    """Long runs (240 s, 3 repeats): steady state scored from 90 s next to the warm-up (first 60 s from empty caches)."""
    docs = []
    for label, dd in dirs:
        for f in sorted(glob.glob(str(pathlib.Path(dd) / "*" / "*.json*")) + glob.glob(str(pathlib.Path(dd) / "*.json*"))):
            d = A.read(f)
            d["_wl"] = label
            docs.append(d)
    if not docs:
        return ""
    order = ("llmd-precise", "llmd-precise-spec", "kv-sticky2", "kv-sticky")
    by = defaultdict(list)
    for d in docs:
        by[(d["_wl"], d["arm"])].append(d)
    labels = [l for l, _ in dirs if any(k[0] == l for k in by)]
    figs, rows = [], []
    for wl in labels:
        arms = [a for a in order if by[(wl, a)]]
        mk = lambda title, lo, hi: {"title": title, "fmt": f_pct, "xmax": 1.0, "data": {
            a: (statistics.mean(v), v) for a in arms for v in [[window_goodput(d, lo, hi) for d in by[(wl, a)]]]}}
        figs.append(f"<p class='pill'>{e(wl)}</p>" + hbar_panels([mk("steady state (from 90 s)", 90, 1e9),
                                                                 mk("warm-up (first 60 s)", 0, 60)], arms, label_w=250))
        for a in arms:
            ss = [window_goodput(d, 90) for d in by[(wl, a)]]
            wu = [window_goodput(d, 0, 60) for d in by[(wl, a)]]
            rows.append([wl, NAMES[a], len(ss), " / ".join(f_pct(x) for x in ss), " / ".join(f_pct(x) for x in wu)])
    return card("Long runs: steady state vs warm-up",
                "240 s runs from empty caches, 3 repeats (2 for the speculative-indexing mixed batch: one round was lost to a network outage), arms rotated across 3 lanes. The 120 s runs above score from 30 s, "
                "so they mix the warm-up into the result. Scored from 90 s, the routers tie where any of them holds, and all fail "
                "past capacity. The difference is the first minute: while every prompt is uncached, llm-d precise without "
                "speculative indexing duplicates more prefill (repeats of a new prompt look uncached until its KV events arrive).",
                legend([a for a in order if any(k[1] == a for k in by)]) + "<figure>" + "".join(figs) +
                "<figcaption>Bars: mean over runs; dots: individual runs.</figcaption></figure>" +
                table(["workload", "router", "runs", "goodput from 90 s", "goodput first 60 s"], rows))


def disruption_section(files):
    from . import disruption as D
    ss = []
    for f in files:
        d = A.read(f)
        sc = D.score(d)
        sc["n_after"] = sum(1 for r in d["loadgen"]["requests"] if r["at"] >= sc["t_inject"])
        ss.append(sc)
    if not ss:
        return ""
    arms = [a for a in ("ring-lf2.0", "llmd-precise", "kv-sticky") if any(s["arm"] == a for s in ss)]
    scen = list(dict.fromkeys(s["scenario"] for s in ss))
    by = defaultdict(list)
    for s in ss:
        by[(s["scenario"], s["arm"])].append(s)
    mk = lambda key: [{"title": sc, "fmt": f_pct, "xmax": 1.0,
                       "data": {a: agg(by[(sc, a)], lambda s: s[key]) if by[(sc, a)] else (None, []) for a in arms}} for sc in scen]
    rows3 = lambda ps: "".join(hbar_panels(ps[i:i + 3], arms, label_w=190) for i in range(0, len(ps), 3))
    rows = [[sc, NAMES[a], f_pct(s["baseline"]), f_pct(s["after"]), f_pct(s["dip"]), f"{s['recovery_s']:.0f} s",
             f"{s['errors_after']} ({100 * s['errors_after'] / max(1, s['n_after']):.2f}%)"]
            for sc in scen for a in arms for s in by[(sc, a)]]
    return card("Disruptions: who recovers fastest",
                "Cluster, 2 runs per cell, event at about 95 s of a 240 s run. kill-one: delete one of the two EPP (endpoint picker) "
                "pods. restart-all: rolling restart of the EPP. These two run at 20 req/s. scale-down / scale-up: workers 4→3 and "
                "4→5. worker-rollout: rolling restart of the workers, one pod at a time. These three run at 16 req/s. "
                "“After”: goodput of every request that arrived after the event. “Worst 5 s”: the lowest 5-second window. "
                "“Recovery”: time until goodput is back within tolerance of the baseline.",
                legend(arms) + "<figure><p class='pill'>Goodput after the event</p>" + rows3(mk("after")) +
                "<p class='pill'>Worst 5-second window</p>" + rows3(mk("dip")) +
                "<figcaption>The ring wins no scenario. After scale-down it falls to 70% and 86%: removing a pod moves its keys "
                "onto pods that are already full. KV-sticky holds best through the EPP restart; precise held better in one worker-rollout run. Errors (table) occur only "
                "when an EPP replica dies: Envoy fails the requests that EPP was processing, even mid-response (at most 1.4% of "
                "requests after the event); none failed before the first byte, and the worker events had none."
                "</figcaption></figure>" +
                table(["scenario", "router", "baseline", "after", "worst 5 s", "recovery", "errors after the event"], rows))


def latest_sections(par_dir, iso_dir, sim_dir):
    """Sections for the work after the original comparison: newest first. Missing inputs are skipped, not faked."""
    out = []
    # step 2
    docs = [A.read(f) for f in sorted(glob.glob(str(pathlib.Path(par_dir) / "*.json*")))] if par_dir else []
    if docs:
        arms3 = [a for a in ("llmd-default", "ring-plain", "ring-lf1.25") if any(d["arm"] == a for d in docs)]
        by = defaultdict(list)
        for d in docs:
            by[((d.get("emu_overrides") or {}).get("prefill_scale", 1), d["arm"])].append((d, A.summarize(d)))
        scales = sorted({k[0] for k in by})
        panels = [{"title": f"prefill cost ×{sc:g}", "fmt": f_pct, "xmax": 1.0,
                   "data": {a: agg([s for _, s in by[(sc, a)]], lambda r: r["goodput"]) for a in arms3}} for sc in scales]
        rows = []
        for sc in scales:
            for a in arms3:
                for d, sm in sorted(by[(sc, a)], key=lambda x: x[0]["lane"]):
                    sp = sm["epp_split"]
                    rows.append([f"×{sc:g}", NAMES[a], d["lane"], f_pct(sm["goodput"]), f_pct(sm["hit_rate"]),
                                 "one replica" if not sp or len(sp) < 2 or sp[1] == 0 else "split"])
        out.append(card("Step 2: does the ranking survive a different cost model?",
                        "Prefill (prompt-processing) cost per token at ×0.5, ×1 and ×2, at a fixed 20 req/s. Each experiment ran on all "
                        "4 lanes (4 ring layouts), so dots are layouts. At ×0.5 every router passes; at ×2, 20 req/s is beyond every "
                        "router's capacity, so the ordering there (unbounded ring least bad, because it keeps the most cache hits) says "
                        "nothing about a sustainable load. Comparisons across cost settings need capacity at the SLO, not one fixed rate.",
                        legend(arms3) + "<figure>" + hbar_panels(panels, arms3) +
                        "<figcaption>Bars: mean of the 4 layouts; dots: individual runs. The llm-d default's 47.7% run at ×1 is the one where "
                        "traffic split across the two EPP replicas.</figcaption></figure>" +
                        table(["prefill", "arm", "lane", "goodput", "hit rate", "EPP replicas"], rows)))
        # default split spread
        d_split = [(d, sm) for (sc, a), v in by.items() if a == "llmd-default" and sc == 1 for d, sm in v]
        trows = []
        for d, sm in sorted(d_split, key=lambda x: x[0]["lane"]):
            rs = [r for r in d["loadgen"]["requests"] if r.get("served_by")]
            ppk = defaultdict(set)
            for r in rs:
                ppk[r["key"]].add(r["served_by"])
            top = [k for k, _ in Counter(r["key"] for r in rs).most_common(10)]
            hot = Counter(r["served_by"] for r in rs if r["key"] == 0)
            sp = sm["epp_split"]
            trows.append([d["lane"], "split" if sp and len(sp) > 1 and sp[1] > 0 else "one replica", f_pct(sm["goodput"]),
                          f_pct(sm["hit_rate"]), f"{sum(len(ppk[k]) for k in top) / 10:.1f}", " / ".join(str(n) for _, n in hot.most_common())])
        if trows:
            out.append(card("Why the llm-d default collapses when traffic splits",
                            "Same workload, prefill ×1. With both EPP replicas active, the default scorer spread its popular keys over "
                            "almost every pod, so each pod caches the same prompts and the hit rate falls. Our simulator's model of the split "
                            "(each replica keeping its own prefix map) predicts only 1.7 pods per key and ~96% goodput, so the exact mechanism "
                            "is not pinned down, but giving every replica the same cache state (KV events, above) removes the collapse.",
                            '<div style="overflow-x:auto"><table><tr>' + "".join(f"<th>{c}</th>" for c in
                            ["lane", "EPP replicas", "goodput", "hit rate", "pods per top-10 key", "hot-key requests per pod"]) + "</tr>"
                            + "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in r) + "</tr>" for r in trows) + "</table></div>"))
    # layouts
    sim_dir = pathlib.Path(sim_dir) if sim_dir else None
    lay = []
    if sim_dir:
        for pol, label in LAYOUT_ROWS:
            f = sim_dir / f"layouts-{pol}.json"
            if f.exists():
                lay.append((label, [r["goodput"] for r in json.loads(f.read_text())]))
    if lay:
        n = max(len(v) for _, v in lay)
        out.append(card("The ring's result depends on the pod layout",
                        f"Simulator, prefill ×1, 20 req/s: the same workload on {n} random sets of pod names (ring layouts). "
                        "On the cluster, 4 lanes gave the unbounded ring 90.6–98.7%; across many layouts it ranges far wider, and "
                        "collapses when the hot key's pod also attracts other popular keys. Bounding the load removes most of that tail; "
                        "hot-key copies (plan step 4.2) trim it further. The llm-d default does not depend on pod names (single active EPP).",
                        "<figure>" + dist_chart(lay) + "<figcaption>Faint dots: one layout each. Thick line: 10th–90th percentile. "
                        "Tick and label: median. Higher is better.</figcaption></figure>" +
                        table(["policy", "min", "p10", "median", "p90", "max", "mean"],
                              [[l, f_pct(min(v)), f_pct(q(v, .1)), f_pct(statistics.median(v)), f_pct(q(v, .9)), f_pct(max(v)),
                                f_pct(statistics.mean(v))] for l, v in lay])))
    # validation
    vf = sim_dir / "validation.json" if sim_dir else None
    if vf and vf.exists():
        pts = json.loads(vf.read_text())
        varms = [a for a in ARMS if any(p["arm"] == a for p in pts)]
        out.append(card("Can the simulator stand in for the cluster?",
                        f"<code>sim/emusim.py</code> runs the same workload and routers on the emulator's own engine with a virtual clock "
                        f"(~1.6 s per 120 s run). Each dot re-simulates one cluster run ({len(pts)} runs, all three prefill costs). Ring "
                        "routers sit on the diagonal. The llm-d default matches when one EPP replica handles traffic, but not its collapsed "
                        "split-traffic runs (dots far above the line), and random routing under overload is optimistic.",
                        legend(varms) + "<figure>" + scatter_chart(pts, varms) + "</figure>" +
                        table(["run", "arm", "prefill", "EPP", "cluster", "sim"],
                              [[p["file"], NAMES[p["arm"]], f"×{p['scale']:g}", p["epp"], f_pct(p["cluster"]), f_pct(p["sim"])] for p in pts])))
    # interference
    iso = [A.read(f) for f in sorted(glob.glob(str(pathlib.Path(iso_dir) / "*" / "*.json*")))] if iso_dir else []
    iso.sort(key=lambda d: (len(d.get("concurrent", {})) != 1, d["lane"]))   # the solo run first
    if iso:
        rows = []
        for d in iso:
            sm = A.summarize(d)
            rows.append(["alone" if "/solo/" in str(d.get("_f", "")) or len(d.get("concurrent", {})) == 1 else "with 3 other lanes",
                         d["lane"], f_pct(sm["goodput"]), f_s(sm["ttft"]["p50"]), f_s(sm["ttft"]["p95"]),
                         f"{sm['tpot']['p50'] * 1000:.1f} ms", f"{sm['tpot']['p95'] * 1000:.1f} ms"])
        out.append(card("Parallel lanes don't disturb each other",
                        "Benchmarks now run on 4 isolated lanes at once (own emulator pods, endpoint picker and route behind the shared "
                        "gateway). Check: the unbounded ring on lane a, alone and with the other three lanes loaded. The other lanes' "
                        "results differ only because their pod names, and so their ring layouts, differ.",
                        '<div style="overflow-x:auto"><table><tr>' + "".join(f"<th>{c}</th>" for c in
                        ["run", "lane", "goodput", "TTFT p50", "TTFT p95", "TPOT p50", "TPOT p95"]) + "</tr>"
                        + "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in r) + "</tr>" for r in rows) + "</table></div>"))
    return "".join(out)


def sim_rows():
    from sim.sim1 import run
    out = []
    for kind, lf, arm in (("plain", 1.25, "ring-plain"), ("bounded", 1.1, "ring-lf1.1"), ("bounded", 1.25, "ring-lf1.25"), ("bounded", 2.0, "ring-lf2.0")):
        s = run(kind=kind, load_factor=lf)
        out.append((arm, s["goodput"]))
    return out


def build(r20, r14, notes="", latest=""):
    g20 = A.by_arm(r20, ARMS)
    g14 = A.by_arm(r14, ARMS)
    arms = list(g20)
    rate20 = r20[0]["rate"] if r20 else "?"
    rate14 = r14[0]["rate"] if r14 else None
    M = lambda groups, f: {a: agg(groups[a], f) if a in groups else (None, []) for a in arms}
    sections = []

    # 1 goodput
    gp = {"title": f"goodput at {rate20:g} req/s", "data": M(g20, lambda r: r["goodput"]), "fmt": f_pct, "xmax": 1.0}
    panels = [gp]
    if g14:
        panels.insert(0, {"title": f"goodput at {rate14:g} req/s", "data": M(g14, lambda r: r["goodput"]), "fmt": f_pct, "xmax": 1.0})
    sections.append(("Goodput", f"Share of requests that completed within the SLOs (TTFT ≤ {A.SLO_TTFT:g} s, mean TPOT ≤ {A.SLO_TPOT * 1000:.0f} ms, HTTP 200, stream finished).",
                     hbar_panels(panels, arms),
                     "Bars are the mean of the runs; dark dots are individual runs. Higher is better.",
                     table(["arm"] + [p["title"] for p in panels], [[NAMES[a]] + [f_pct(p["data"][a][0]) if p["data"][a][0] is not None else "not run" for p in panels] for a in arms])))

    # 2 TTFT percentiles
    tp = [{"title": f"TTFT {q}", "data": M(g20, lambda r, q=q: r["ttft"][q]), "fmt": f_s,
           "xmax": nice_max(max([agg(g20[a], lambda r, q=q: r["ttft"][q])[0] or 0 for a in arms]))} for q in ("p50", "p95", "p99")]
    sections.append((f"Time to first token at {rate20:g} req/s", "Lower is better. Each panel has its own scale.",
                     hbar_panels(tp, arms), "", table(["arm"] + [p["title"] for p in tp], [[NAMES[a]] + [f_s(p["data"][a][0]) for p in tp] for a in arms])))

    # 3 CDF
    sections.append((f"TTFT distribution at {rate20:g} req/s", "Cumulative share of requests that had received a first token by each time. Dots mark p50, p95 and p99. Further left is better.",
                     legend(arms) + cdf_chart(g20, arms), "", ""))

    # 4 cache / balance / spill
    pn = [{"title": "prefix-cache hit rate", "data": M(g20, lambda r: r["hit_rate"]), "fmt": f_pct, "xmax": 1.0},
          {"title": "busiest pod vs average", "data": M(g20, lambda r: r["imbalance"]), "fmt": f_x,
           "xmax": nice_max(max(agg(g20[a], lambda r: r["imbalance"])[0] or 0 for a in arms) )},
          {"title": "requests that spilled", "data": M(g20, lambda r: r["spill_rate"]), "fmt": f_pct, "none": "n/a (no ring)", "xmax": nice_max(max([agg(g20[a], lambda r: r["spill_rate"])[0] or 0 for a in arms]) or .1)}]
    sections.append(("Cache reuse, balance and spilling", "Hit rate is from the emulator pods' own counters (whole run). “Busiest pod vs average” is the largest pod's request count divided by the mean (1.00× is perfectly even). Spill rate is only defined for the ring arms (the plugin's own counter); other arms show “n/a”.",
                     hbar_panels(pn, arms), "",
                     table(["arm", "hit rate", "busiest / avg", "spill rate"], [[NAMES[a]] + [f(pn[k]["data"][a][0]) if pn[k]["data"][a][0] is not None else "n/a" for k, f in enumerate((f_pct, f_x, f_pct))] for a in arms])))

    # 5 pod shares
    sections.append(("How requests were spread across the four pods", "One dot per pod and repeat, sorted so the lightest-loaded pod is leftmost. Plain ring is unbounded, so its hot key piles onto one pod.",
                     podshare_chart(g20, arms), "", ""))

    # 6 timeline
    sections.append((f"Goodput over time at {rate20:g} req/s", "Goodput per 10 s of arrivals (mean of repeats). The grey band is the cache warm-up excluded from the headline numbers.",
                     timeline_grid(g20, arms), "", ""))

    body = "".join(f'<section class="card"><h2 style="margin-top:0">{e(t)}</h2><p class="sub" style="margin-bottom:8px">{e(sub)}</p><figure>{svg}'
                   f'{("<figcaption>" + e(cap) + "</figcaption>") if cap else ""}</figure>{tbl}</section>' for t, sub, svg, cap, tbl in sections)

    # full table
    rows = []
    for a in arms:
        rs = g20[a]
        g = lambda f: agg(rs, f)[0]
        rows.append([NAMES[a], len(rs), f_pct(g(lambda r: r["goodput"])), "–".join(f"{v * 100:.1f}" for v in (min(r["goodput"] for r in rs), max(r["goodput"] for r in rs))) + "%",
                     sum(r["errors"] for r in rs), f_s(g(lambda r: r["ttft"]["p50"])), f_s(g(lambda r: r["ttft"]["p95"])), f_s(g(lambda r: r["ttft"]["p99"])),
                     f"{g(lambda r: r['tpot']['p50']) * 1000:.0f} ms", f"{g(lambda r: r['tpot']['p95']) * 1000:.0f} ms", f_s(g(lambda r: r["e2e"]["p95"])),
                     f_pct(g(lambda r: r["hit_rate"])), f_x(g(lambda r: r["imbalance"])),
                     f_pct(g(lambda r: r["spill_rate"])) if g(lambda r: r["spill_rate"]) is not None else "n/a",
                     f"{sum(r['overflow'] or 0 for r in rs):.0f}" if rs[0]["overflow"] is not None else "n/a"])
    full = ('<section class="card"><h2 style="margin-top:0">All numbers</h2><div style="overflow-x:auto"><table><tr>' + "".join(f"<th>{c}</th>" for c in
            ["arm", "runs", "goodput", "range", "errors", "TTFT p50", "p95", "p99", "TPOT p50", "p95", "e2e p95", "hit rate", "busiest/avg", "spill", "overflow"])
            + "</tr>" + "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in r) + "</tr>" for r in rows) + f"</table></div><p class='pill'>Window: requests arriving at t ≥ {A.WARM:g} s. Errors are counted in the window across all repeats.</p></section>")

    def split_txt(r):
        sp = r["epp_split"]
        if not sp:
            return "not recorded"
        if len(sp) < 2 or sp[1] == 0:
            return "one replica"
        return f"split {sp[0] / sum(sp) * 100:.0f} / {sp[1] / sum(sp) * 100:.0f}"
    runrows = [[NAMES[a], r["repeat"] + 1, f_pct(r["goodput"]), f_pct(r["hit_rate"]), split_txt(r)]
               for a in arms for r in sorted(g20[a], key=lambda r: r["repeat"])]
    runs = ('<section class="card"><h2 style="margin-top:0">Run by run, and the EPP replica split</h2>'
            '<p class="sub">The EPP ran as 2 replicas. Envoy holds long-lived gRPC connections to them, and after each EPP restart it '
            'either sent every request to one replica or split them about evenly. The llm-d prefix scorer keeps its map of “which pod holds '
            'which prompt” per replica, so a split halves what each map sees. The ring computes placement from the key alone, so it is unaffected. '
            '“not recorded”: the run predates the per-replica counter.</p><div style="overflow-x:auto"><table><tr>'
            + "".join(f"<th>{c}</th>" for c in ["arm", "run", "goodput", "hit rate", "EPP replicas"]) + "</tr>"
            + "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in r) + "</tr>" for r in runrows) + "</table></div></section>")

    sims = ""   # sim1 (abstract units) is retired for policy ranking; sim/emusim.py replaces it (see latest sections)
    try:
        if True:
            raise RuntimeError("sim1 comparison retired")
        sr = dict(sim_rows())
        sims = ('<section class="card"><h2 style="margin-top:0">Simulator vs cluster</h2><p class="sub">The repo’s discrete-event simulator (<code>sim1</code>, abstract time units, its own SLO) next to the cluster result for the same router settings. '
                'Magnitudes are not comparable; compare the ordering.</p><table><tr><th>arm</th><th>sim1 goodput</th><th>cluster goodput</th></tr>'
                + "".join(f"<tr><td>{e(NAMES[a])}</td><td>{sr[a] * 100:.1f}%</td><td>{f_pct(agg(g20[a], lambda r: r['goodput'])[0]) if a in g20 else 'not run'}</td></tr>" for a in sr)
                + "</table></section>")
    except Exception as ex:   # simulator not importable: omit rather than fake it
        sims = f"<!-- simulator comparison omitted: {e(str(ex))} -->"

    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Router comparison on a KServe-style LLM serving path</title><style>{CSS}</style></head><body><div class="viz"><main>
<h1>Which router keeps goodput up?</h1><p class="sub">From consistent hashing to KV-cache events: our routers against llm-d's scorers, behind a real gateway and endpoint picker. Slides: <a href="slides/goodput.html">Routing for goodput</a> · <a href="demo/">router demo</a>.</p>
{notes}{latest}<h2>Original comparison (one ring layout, prefill ×1)</h2><p class="sub">The first benchmark: every router on the same 4 pods and the same seed, before the lanes and the simulator existed.</p>{body}{full}{runs}{sims}
</main></div><div id="tip" role="tooltip"></div><script>{JS}</script></body></html>"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--r20", default="results/bench/r20")
    ap.add_argument("--r14", default="results/bench/r14")
    ap.add_argument("--notes", default="bench/report_notes.html")
    ap.add_argument("--par", default="results/bench/par")
    ap.add_argument("--iso", default="results/bench/iso")
    ap.add_argument("--sim", default="results/sim")
    ap.add_argument("--kv", default="results/bench/kv-ab,results/bench/kv-rep", help="KV-event A/B dirs (rate subdirs)")
    ap.add_argument("--failover", default="results/bench/failover", help="disruption runs (bench.disruption)")
    ap.add_argument("--vs-sim", default="results/sim/vsprecise/s7.jsonl", help="steady-state sweep vs llm-d precise")
    ap.add_argument("--vs-cluster", default=";".join([
        "mixed sizes, v2 KV weight 32=results/bench/v2-mix", "equal sizes, v2 KV weight 32=results/bench/v2-uni",
        "mixed sizes, v2 KV weight 16=results/bench/v2k16-mix", "equal sizes, v2 KV weight 16=results/bench/v2k16-uni",
        "mixed sizes, ablation=results/bench/abl-mix", "KV events 0.5 s late=results/bench/kv-lag2/d0.5",
        "KV events 2 s late=results/bench/kv-lag2/d2", "50% of KV events lost=results/bench/kv-lag2/drop50"]),
        help="label=dir pairs separated by ';' (dirs hold rate subdirs or run files)")
    ap.add_argument("--long", default=";".join([
        "mixed sizes, 40 req/s=results/bench/long-mix", "mixed sizes, 40 req/s (with speculative indexing arm)=results/bench/spec-mix",
        "equal sizes, 24 req/s=results/bench/spec-uni", "equal sizes, 26 req/s=results/bench/long-uni"]),
        help="label=dir pairs separated by ';' for 240 s runs")
    ap.add_argument("--out", default="docs/index.html")
    a = ap.parse_args()
    r20, r14 = A.load_dir(a.r20), (A.load_dir(a.r14) if pathlib.Path(a.r14).exists() else [])
    notes = pathlib.Path(a.notes).read_text() if pathlib.Path(a.notes).exists() else ""
    out = pathlib.Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    vs = [tuple(x.rsplit("=", 1)) for x in a.vs_cluster.split(";") if "=" in x]
    lg = [tuple(x.rsplit("=", 1)) for x in a.long.split(";") if "=" in x]
    latest = (steps_card() + steady_section([(l, d) for l, d in lg if pathlib.Path(d).exists()]) + beat_precise_sections(a.vs_sim, [(l, d) for l, d in vs if pathlib.Path(d).exists()]) +
              disruption_section(sorted(glob.glob(str(pathlib.Path(a.failover) / "*.json*")))) + kv_sections([d for d in a.kv.split(",") if d], a.sim) + latest_sections(a.par, a.iso, a.sim))
    out.write_text(build(r20, r14, notes, latest))
    summ = pathlib.Path(a.r20).parent / "summary.json"
    summ.write_text(json.dumps({"r20": r20, "r14": r14}, indent=1))
    print(f"wrote {out} ({out.stat().st_size // 1024} KB) and {summ}")


if __name__ == "__main__":
    main()
