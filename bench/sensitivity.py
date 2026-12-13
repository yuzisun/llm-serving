"""Step 2 of docs/GOODPUT-PLAN.md: goodput per arm and prefill-cost scale, re-scored at several TPOT thresholds,
plus the per-request attribution (off-home share, hit rates, prefill decoded alongside).

    uv run python -m bench.sensitivity results/bench/sens
"""
import argparse
import glob
import pathlib
from collections import defaultdict

from . import analyze as A

TPOTS = (0.100, 0.150, 0.200)


def goodput(doc, tpot, warm=A.WARM):
    win = [r for r in doc["loadgen"]["requests"] if r["at"] >= warm]
    good = sum(1 for r in win if r.get("complete") and r["ttft"] <= A.SLO_TTFT and r.get("tpot", 0.0) <= tpot)
    return good / len(win) if win else None


def rows(path):
    out = []
    for f in sorted(glob.glob(str(pathlib.Path(path) / "*.json*"))):
        d = A.read(f)
        s = A.summarize(d)
        out.append({"arm": d["arm"], "tag": d.get("tag", ""), "repeat": d["repeat"],
                    "scale": (d.get("emu_overrides") or {}).get("prefill_scale", 1),
                    "gp": [goodput(d, t) for t in TPOTS], "split": s["epp_split"], "hit": s["hit_rate"],
                    "att": s["attribution"]})
    return out


def pct(x):
    return "-" if x is None else f"{100 * x:.1f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("path")
    a = ap.parse_args()
    rs = rows(a.path)
    print("| scale | arm | " + " | ".join(f"TPOT<={int(t * 1000)}ms" for t in TPOTS) + " | hit | off-home | EPP split |")
    print("|---|---|" + "---|" * (len(TPOTS) + 3))
    groups = defaultdict(list)
    for r in rs:
        groups[(r["scale"], r["arm"])].append(r)
    for (scale, arm), g in sorted(groups.items()):
        cells = [", ".join(pct(r["gp"][i]) for r in g) for i in range(len(TPOTS))]
        off = ", ".join(pct(r["att"]["off_home"]) if r["att"] else "-" for r in g)
        split = "; ".join("/".join(map(str, r["split"])) if r["split"] else "-" for r in g)
        print(f"| x{scale} | {arm} | " + " | ".join(cells) + f" | {', '.join(pct(r['hit']) for r in g)} | {off} | {split} |")
    print("\nAttribution (per run): hit at home / off home; mean co-prefill tokens for TPOT>100ms vs <=100ms")
    for r in rs:
        t = r["att"]
        if t:
            print(f"  x{r['scale']} {r['arm']} r{r['repeat']}: home {pct(t['home_hit'])} / off {pct(t['off_home_hit'])}; "
                  f"co-prefill bad {t['co_prefill_bad_tpot'] or 0:.0f} vs ok {t['co_prefill_ok_tpot'] or 0:.0f}")


if __name__ == "__main__":
    main()
