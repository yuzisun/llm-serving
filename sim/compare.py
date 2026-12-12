"""Compare routers on the sim1 workload: plain ring vs bounded load across load factors.

    uv run python -m sim.compare [--rate 2.5] [--seeds 5]
"""
import argparse
import statistics as st

from .sim1 import run


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=2.5)
    ap.add_argument("--seeds", type=int, default=5)
    a = ap.parse_args()
    arms = [("plain ring", "plain", 1.0)] + [(f"bounded lf={lf}", "bounded", lf)
                                              for lf in (1.0, 1.1, 1.25, 1.5, 2.0)]
    print(f"rate={a.rate}, mean over seeds 0..{a.seeds - 1}\n")
    print("| router | goodput | hit% | spilled% | p99 | max_queue | moved@remove | moved@add |")
    print("|---|---|---|---|---|---|---|---|")
    for label, kind, lf in arms:
        rs = [run(kind, lf, a.rate, seed=s) for s in range(a.seeds)]
        m = lambda f: st.mean(f(r) for r in rs)  # noqa: E731
        print(f"| {label} | {m(lambda r: r['goodput']):.4f} | {m(lambda r: r['total']['hit%']):.1f} "
              f"| {m(lambda r: 100 * r['total']['spilled'] / r['total']['requests']):.1f} "
              f"| {m(lambda r: r['total']['p99']):.1f} | {m(lambda r: r['total']['max_queue']):.0f} "
              f"| {100 * m(lambda r: r['key_moves'][0]['moved_fraction']):.1f}% "
              f"| {100 * m(lambda r: r['key_moves'][1]['moved_fraction']):.1f}% |")


if __name__ == "__main__":
    main()
