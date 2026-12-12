"""sim1: 20K requests, r1-r4 at weight 1; r2 removed partway through, r5 joins later.

    uv run python -m sim.sim1 [--rate 2.5] [--load-factor 1.25] [--router bounded|plain]
"""
import argparse
import json
import pathlib

from router.bounded import BoundedLoadRouter
from router.ring import VirtualNodeRouter

from .engine import simulate
from .report import render, summarize
from .workload import generate, make_keys

N_REQUESTS = 20_000
N_KEYS = 2000
REMOVE_AT, ADD_AT = 8_000, 14_000  # arrival indexes


def make_router(kind="bounded", load_factor=1.25, vnodes=100):
    if kind == "plain":
        return VirtualNodeRouter(vnodes=vnodes)
    return BoundedLoadRouter(vnodes=vnodes, load_factor=load_factor)


def run(kind="bounded", load_factor=1.25, rate=2.5, seed=0, vnodes=100):
    arrivals = generate(N_REQUESTS, rate, seed=seed, n_keys=N_KEYS)
    router = make_router(kind, load_factor, vnodes)
    initial = [(f"r{i}", 1) for i in range(1, 5)]
    events = {REMOVE_AT: ("remove", "r2"), ADD_AT: ("add", "r5", 1)}
    reps, reqs, moves = simulate(router, arrivals, initial, events, keys=make_keys(N_KEYS))
    return summarize(reps, reqs, moves)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--router", choices=["bounded", "plain"], default="bounded")
    ap.add_argument("--load-factor", type=float, default=1.25)
    ap.add_argument("--rate", type=float, default=2.5, help="mean arrivals per time unit")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--out", default="results/sim1.json")
    a = ap.parse_args()
    s = run(a.router, a.load_factor, a.rate, a.seed)
    title = f"sim1: {a.router} router, load_factor={a.load_factor}, rate={a.rate}, seed={a.seed}"
    print(render(s, title))
    out = pathlib.Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(s, indent=2, default=str))


if __name__ == "__main__":
    main()
