"""Driver for the browser demo (docs/demo/): one router arm on the simulator, with mid-run events.

The demo page runs this module in the browser (Pyodide) with the same engine, workload and router code as
`sim/emusim.py`, so its numbers are simulator numbers: placeholder timings, no network or gateway latency.

Events (each at time `t` in seconds):
  worker-restart  pod `pod` restarts under the same name: requests on it fail, its prefix cache is empty
                  (KV-sticky v1 and v2 see the cache go, because they read KV events; the default's own index
                  still believes the pod holds the blocks; the ring keeps sending the same keys there)
  epp-restart     EPP replica 0 is replaced: its in-memory routing state is lost (the default's prefix index,
                  KV-sticky's recent picks and local accounting, the ring's load counters); shared state from KV events survives
  burst           extra Poisson traffic at `rate` req/s from `t` to `until`

    uv run python -m sim.demo --arms ring-lf2.0,llmd-default --events '[{"kind":"worker-restart","t":60,"pod":0}]'
"""
import argparse
import heapq
import json

from bench.loadgen import schedule
from emulator.model import Engine, tokenize

from .emusim import KVSticky, LlmdDefault, Ring, Sim, base_params

ARMS = {"ring-plain": "ring-plain", "ring-lf2.0": "ring-lf2.0", "llmd-default": "llmd-default",
        "kv-sticky": "kvs-lf1e6", "kv-sticky2": "kvs-lf1e6-l-k16", "random": "random"}
KV_ARMS = {"kv-sticky", "kv-sticky2"}


def policy_name(arm, kv_delay):
    if arm not in ARMS:                 # a raw simulator policy name (e.g. "cost-h0.5")
        return arm
    p = ARMS[arm]
    return f"{p}-e{kv_delay:g}" if arm in KV_ARMS else p


def lose_state(policy, epp, pods):
    """What a replaced EPP replica forgets."""
    if isinstance(policy, LlmdDefault):
        policy.index[epp] = {p: set() for p in pods}
    elif isinstance(policy, KVSticky):
        policy.pending[epp] = {}
        policy.recent[epp] = []
    elif isinstance(policy, Ring):
        old = policy.r[epp]
        new = type(old).__new__(type(old))
        new.__dict__.update(old.__dict__)
        new._assigned, new._load = {}, {n: 0 for n in old._load}    # same ring, empty counters
        policy.r[epp] = new


def run(arm, pods=4, rate=20.0, duration=120.0, scale=1.0, n_epp=2, split=True, seed=0, kv_delay=0.05,
        events=(), sample_s=1.0, prompt_mix="", max_tokens=32, keys=300, hot_share=0.25):
    names = [f"emu-{i}" for i in range(pods)]
    sim = Sim(names, base_params(scale), policy_name(arm, kv_delay), rate=rate, duration=duration, seed=seed,
              n_epp=n_epp, epp_mode="split" if split else "one", prompt_mix=prompt_mix, max_tokens=max_tokens,
              keys=keys, hot_share=hot_share)
    sched = list(sim.sched)
    for e in events:
        if e["kind"] == "burst":
            extra = schedule(keys, hot_share, 1.1, e["rate"], min(e["until"], duration), seed + 1000)
            sched += [(at, k) for at, k in extra if at >= e["t"]]
    sched.sort()
    sim.sched = sched

    heap, n = [], 0

    def push(t, kind, x):
        nonlocal n
        heapq.heappush(heap, (t, n, kind, x))
        n += 1

    for i, (at, _) in enumerate(sched):
        push(at, "arr", i)
    for e in events:
        if e["kind"] in ("worker-restart", "epp-restart"):
            push(e["t"], e["kind"], e)
    t = 0.0
    while t <= duration:
        push(t, "sample", None)
        t += sample_s

    stepping = {p: False for p in names}
    meta, seqs, active, failed = {}, {}, {p: set() for p in names}, {}
    samples = {"t": [], "load": [], "kv": []}

    def start(p, t):
        dt, evs = sim.engines[p].step(t)
        if dt == 0.0:
            stepping[p] = False
            return
        stepping[p] = True
        push(t + dt + sim.o_step + sim.o_ev * len(evs), "step", (p, evs))

    while heap:
        t, _, kind, x = heapq.heappop(heap)
        if kind == "arr":
            at, k = sched[x]
            ki = sim.key(k)
            epp = sim.epp_for(x)
            rid = f"r{x}"
            p = sim.policy.choose(rid, ki, epp, t, sim)
            toks = ki["toks"] + tokenize(f"\nQuestion {x}: summarise.")
            seqs[rid] = sim.engines[p].add(rid, toks, sim.max_tokens, t)
            meta[rid] = (x, at, p, epp)
            active[p].add(rid)
            if not stepping[p]:
                start(p, t)
        elif kind == "step":
            p, evs = x
            for ev in evs:
                rid = ev.seq.id
                if ev.done and rid not in failed:
                    active[p].discard(rid)
                    sim.policy.release(rid, meta[rid][3])
            start(p, t)
        elif kind == "sample":
            samples["t"].append(round(t, 3))
            samples["load"].append([len(sim.engines[p].waiting) + sim.engines[p].running for p in names])
            samples["kv"].append([round(sim.engines[p].kv_usage, 4) for p in names])
        elif kind == "worker-restart":
            p = names[x.get("pod", 0) % pods]
            for rid in active[p]:
                failed[rid] = t
                try:
                    sim.policy.release(rid, meta[rid][3])
                except KeyError:
                    pass
            active[p] = set()
            sim.engines[p] = Engine(sim.params)       # same name, empty cache; a pending step just restarts it
        elif kind == "epp-restart":
            lose_state(sim.policy, 0, names)
            if isinstance(sim.policy, Ring):           # releases for requests the old replica placed are no-ops
                old_release = sim.policy.release

                def release(rid, epp, _old=old_release):
                    try:
                        _old(rid, epp)
                    except KeyError:
                        pass
                sim.policy.release = release

    reqs = {"at": [], "ttft": [], "tpot": [], "done": [], "pod": [], "cached": [], "epp": []}
    for rid, (i, at, p, epp) in sorted(meta.items(), key=lambda kv: kv[1][0]):
        s = seqs[rid]
        ok = s.finished is not None and rid not in failed
        reqs["at"].append(round(at, 4))
        reqs["ttft"].append(round(s.first_token - at, 4) if ok else None)
        reqs["tpot"].append(round((s.finished - s.first_token) / (s.out - 1), 5) if ok and s.out > 1 else None)
        reqs["done"].append(round((s.finished if ok else failed.get(rid, duration)) - at, 4))
        reqs["pod"].append(names.index(p))
        reqs["cached"].append(round(s.cached_tokens / len(s.tokens), 3))
        reqs["epp"].append(epp)
    return {"arm": arm, "pods": names, "rate": rate, "duration": duration, "requests": reqs, "samples": samples,
            "events": list(events)}


def run_json(config_json):
    """Entry point for the page: JSON config in, JSON result out."""
    c = json.loads(config_json)
    arm = c.pop("arm")
    return json.dumps(run(arm, **c), separators=(",", ":"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arms", default="llmd-default,ring-lf2.0,kv-sticky,kv-sticky2")
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--epp", type=int, default=2)
    ap.add_argument("--events", default="[]")
    a = ap.parse_args()
    from bench.analyze import SLO_TPOT, SLO_TTFT, WARM
    for arm in a.arms.split(","):
        d = run(arm, rate=a.rate, duration=a.duration, n_epp=a.epp, events=json.loads(a.events))
        r = d["requests"]
        win = [i for i, at in enumerate(r["at"]) if at >= WARM]
        good = sum(1 for i in win if r["ttft"][i] is not None and r["ttft"][i] <= SLO_TTFT
                   and (r["tpot"][i] or 0) <= SLO_TPOT)
        print(f"{arm:14s} goodput {good / len(win):.3f}  requests {len(r['at'])}")


if __name__ == "__main__":
    main()
