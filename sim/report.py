"""Summaries and the per-replica table."""
import math

from .engine import DEADLINE


def pct(sorted_vals, p):
    """Nearest-rank percentile."""
    if not sorted_vals:
        return float("nan")
    return sorted_vals[max(0, math.ceil(p / 100 * len(sorted_vals)) - 1)]


def summarize(reps, reqs, moves):
    rows = []
    for rep in reps.values():
        lat = sorted(r.finish - r.arrive for r in rep.done)
        span = max(rep.end - rep.joined, 1e-9)
        rows.append({
            "replica": rep.name,
            "requests": len(rep.done),
            "hit%": 100 * sum(r.hit for r in rep.done) / max(len(rep.done), 1),
            "spilled": sum(r.spilled for r in rep.done),
            "p50": pct(lat, 50),
            "p99": pct(lat, 99),
            "util%": 100 * rep.busy_time / (rep.slots * span),
            "max_queue": rep.max_queue,
        })
    lat = sorted(r.finish - r.arrive for r in reqs)
    total = {
        "replica": "TOTAL",
        "requests": len(reqs),
        "hit%": 100 * sum(r.hit for r in reqs) / len(reqs),
        "spilled": sum(r.spilled for r in reqs),
        "p50": pct(lat, 50),
        "p99": pct(lat, 99),
        "util%": float("nan"),
        "max_queue": max(rep.max_queue for rep in reps.values()),
    }
    good = sum((r.finish - r.arrive) <= DEADLINE for r in reqs)
    return {
        "rows": rows,
        "total": total,
        "goodput": good / len(reqs),
        "key_moves": [{"event": e, "node": n, "moved_fraction": f} for e, n, f in moves],
    }


def render(s, title=""):
    cols = ["replica", "requests", "hit%", "spilled", "p50", "p99", "util%", "max_queue"]
    fmt = {"hit%": "{:.1f}", "p50": "{:.1f}", "p99": "{:.1f}", "util%": "{:.1f}"}
    lines = []
    if title:
        lines.append(f"### {title}")
    lines.append("| " + " | ".join(cols) + " |")
    lines.append("|" + "|".join("---" for _ in cols) + "|")
    for row in s["rows"] + [s["total"]]:
        cells = []
        for c in cols:
            v = row[c]
            if isinstance(v, float) and math.isnan(v):
                cells.append("-")
            else:
                cells.append(fmt.get(c, "{}").format(v))
        lines.append("| " + " | ".join(cells) + " |")
    lines.append("")
    lines.append(f"**goodput = {s['goodput']:.4f}**  (finished within {DEADLINE:g} time units)")
    for m in s["key_moves"]:
        lines.append(f"- {m['event']} {m['node']}: {100 * m['moved_fraction']:.1f}% of keys changed home replica")
    return "\n".join(lines)
