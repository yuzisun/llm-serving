"""Score one E1/E2 run (bench/chaos.py output): goodput before vs after the fault, the dip, recovery time, errors,
requests the EPP still sent to a pod that was already going away, and the cold-cache penalty.

    uv run python -m bench.disruption results/chaos/*.json

Times are seconds since load started (loadgen t0_wall). Pod events come from polling about once a second, so their
times carry ~1 s of error, plus any clock skew between the laptop and the cluster node."""
import argparse
from collections import defaultdict

from . import analyze as A

WIN = 5.0          # seconds per window
TOLERANCE = 0.05   # a window is "degraded" if its goodput is more than 5 points below the pre-fault baseline


def hit(r):
    return r.get("prompt_tokens") and r.get("cached_tokens", 0) >= 0.5 * r["prompt_tokens"]


def unready_intervals(doc, t0):
    """pod -> [(start, end)] (relative seconds) when a pod that had been ready was unready, deleting or gone.
    end is None if it never came back (deleted, or still out at the end of the run)."""
    out, state = defaultdict(list), {}
    for e in sorted(doc["pod_events"], key=lambda e: e["t"]):
        t, pod, up = e["t"] - t0, e["pod"], e["ready"] and not e.get("deleting")
        prev = state.get(pod)
        if prev == "up" and not up:
            out[pod].append([t, None])
        elif prev == "down" and up and out[pod]:
            out[pod][-1][1] = t
        if up or prev is not None:
            state[pod] = "up" if up else "down"
    return {p: [tuple(iv) for iv in ivs] for p, ivs in out.items()}


def inside(t, ivs):
    """Start of the interval containing t, else None."""
    for a, b in ivs:
        if t >= a and (b is None or t < b):
            return a
    return None


def score(doc, warm=A.WARM):
    reqs = doc["loadgen"]["requests"]
    t0 = doc["loadgen"]["t0_wall"]
    ti = doc["t_inject"] - t0
    good = lambda r: A.is_good(r) if r.get("complete") else False
    before = [r for r in reqs if warm <= r["at"] < ti]
    after = [r for r in reqs if r["at"] >= ti]
    base = sum(map(good, before)) / len(before) if before else None
    wins = defaultdict(list)
    for r in reqs:
        wins[int(r["at"] // WIN)].append(r)
    series = []
    for w in sorted(wins):
        rs = wins[w]
        series.append({"t": w * WIN, "n": len(rs), "goodput": sum(map(good, rs)) / len(rs),
                       "errors": sum(1 for r in rs if not r.get("complete")),
                       "hit": sum(1 for r in rs if hit(r)) / len(rs)})
    post = [s for s in series if s["t"] + WIN > ti]
    degraded = [s for s in post if base is not None and s["goodput"] < base - TOLERANCE]
    last_bad = max((s["t"] + WIN for s in degraded), default=None)
    down = unready_intervals(doc, t0)
    # Late-routed: the request reached a pod while that pod was unready / terminating (the EPP had not caught up).
    late = [(r, inside(r["at"], down.get(r.get("served_by"), []))) for r in reqs]
    late = [(r, a) for r, a in late if a is not None]
    errs = [r for r in after if not r.get("complete")]
    hit_rate = lambda rs: sum(1 for r in rs if hit(r)) / len(rs) if rs else None
    return {
        "scenario": doc["scenario"], "arm": doc["arm"], "prestop_sleep": doc.get("prestop_sleep", 0),
        "t_inject": ti, "rollout_s": doc["rollout_done"] - doc["t_inject"] if "rollout_done" in doc else None,
        "baseline": base, "after": sum(map(good, after)) / len(after) if after else None,
        "dip": min((s["goodput"] for s in post), default=None),
        "recovery_s": max(0.0, last_bad - ti) if last_bad is not None else 0.0,
        "lost_good": sum(base - s["goodput"] for s in degraded) * WIN if degraded else 0.0,   # request-seconds-ish
        "errors_after": len(errs), "errors_no_byte": sum(1 for r in errs if r.get("status") is None),
        "errors_mid_stream": sum(1 for r in errs if r.get("status") == 200),
        "errors_status": sorted({r.get("status") for r in errs if r.get("status") not in (None, 200)}),
        "late_routed": len(late), "late_routed_failed": sum(1 for r, _ in late if not r.get("complete")),
        "routing_lag_s": max((r["at"] - a for r, a in late), default=0.0),
        "hit_before": hit_rate(before), "hit_after_60s": hit_rate([r for r in after if r["at"] < ti + 60]),
        "unready": down, "series": series,
    }


def pct(x):
    return "-" if x is None else f"{100 * x:.1f}%"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("files", nargs="+")
    a = ap.parse_args()
    print("| scenario | arm | preStop | baseline | after | dip (5 s) | recovery | errors (no byte / mid-stream) "
          "| late-routed (failed) | routing lag | hit before → first 60 s |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for f in a.files:
        s = score(A.read(f))
        print(f"| {s['scenario']} | {s['arm']} | {s['prestop_sleep']} s | {pct(s['baseline'])} | {pct(s['after'])} "
              f"| {pct(s['dip'])} | {s['recovery_s']:.0f} s | {s['errors_after']} ({s['errors_no_byte']} / "
              f"{s['errors_mid_stream']}) | {s['late_routed']} ({s['late_routed_failed']}) | {s['routing_lag_s']:.1f} s "
              f"| {pct(s['hit_before'])} → {pct(s['hit_after_60s'])} |")


if __name__ == "__main__":
    main()
