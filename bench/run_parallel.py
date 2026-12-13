"""Run benchmark experiments in parallel, one per lane (bench/lanes.py). An experiment is (arm, prefill scale).
Each repeat rotates experiments across lanes, so every experiment sees different lanes (ring layouts) over repeats.
Within a round, all lanes run load at the same time with the same seed.

    uv run python -m bench.run_parallel --lanes a,b,c,d --arms llmd-default,ring-plain,ring-lf1.25 \
        --scales 1,0.5,2 --rate 20 --duration 120 --repeats 2 --out results/bench/par
Output files have the same shape as bench/run_arms.py (plus lane/round fields), so analyze/sensitivity read them."""
import argparse
import itertools
import json
import pathlib
import threading
import time
import traceback

from . import run_arms as R

HEADER = "x-bench-lane"


def schedule(experiments, lanes, repeats, offset=0):
    """[(round, [(lane, repeat, experiment), ...])]. Experiment k of repeat r runs on lane (k + r) % len(lanes), so it
    visits different lanes (ring layouts) across repeats. Jobs are packed first-fit into rounds, at most one per lane."""
    n, rounds = len(lanes), []
    for rep in range(offset, offset + repeats):
        for k, exp in enumerate(experiments):
            lane = lanes[(k + rep) % n]
            for slots in rounds:
                if all(l != lane for l, _, _ in slots):
                    slots.append((lane, rep, exp))
                    break
            else:
                rounds.append([(lane, rep, exp)])
    return list(enumerate(rounds))


def tag_for(scale):
    return f"p{scale:g}x".replace(".", "")


def prepare(lane, idx, exp, emu, state, workers=None):
    arm, scale = exp
    ok = R.apply_arm(arm, configmap=f"epp-config-{lane}", deploy=f"epp-{lane}")
    pods = R.live_pods(f"app=bench-emu,lane={lane}")
    if workers and len(pods) != workers:     # e.g. left at 3 by a scale-down experiment
        R.sh(f"kubectl scale statefulset emu-{lane} --replicas={workers} && "
             f"kubectl rollout status statefulset/emu-{lane} --timeout=300s")
        end = time.time() + 300
        while len(pods := R.live_pods(f"app=bench-emu,lane={lane}")) != workers and time.time() < end:
            time.sleep(2)
        if len(pods) != workers:
            raise RuntimeError(f"lane {lane}: {len(pods)} workers, want {workers}")
    params = R.reset_emulators(pods, {**emu, "prefill_scale": scale})
    epps = R.live_pods(f"app=bench-epp,lane={lane}")
    state.update(ok=ok, pods=pods, params=params, epps=epps,
                 epp_before=R.scrape_epp(epps, port_base=21000 + 20 * idx))


def collect(lane, idx, a, state):
    state["res"] = R.wait_job(f"bench-{lane}", a.duration)
    time.sleep(3)
    pods = R.live_pods(f"app=bench-emu,lane={lane}")
    state["counters"] = {p: R.pod_counters(p) for p in pods}
    state["epp_after"] = R.scrape_epp(R.live_pods(f"app=bench-epp,lane={lane}"), port_base=21000 + 20 * idx)


def run_threads(fns):
    errors = {}

    def wrap(key, fn):
        try:
            fn()
        except Exception:
            errors[key] = traceback.format_exc()
    ts = [threading.Thread(target=wrap, args=(k, f)) for k, f in fns.items()]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lanes", default="a,b,c,d")
    ap.add_argument("--arms", required=True)
    ap.add_argument("--scales", default="1", help="prefill cost multipliers, e.g. 1,0.5,2")
    ap.add_argument("--rate", type=float, required=True)
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--repeats", type=int, default=1)
    ap.add_argument("--repeat-offset", type=int, default=0)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--emu", default="{}", help="extra JSON emulator overrides applied at reset")
    ap.add_argument("--workers", type=int, default=4, help="worker pods per lane, enforced before every round")
    ap.add_argument("--loadgen-args", default="", help='extra load generator flags, e.g. "--prompt-mix 400:4,1600:3"')
    ap.add_argument("--out", default="results/bench/par")
    ap.add_argument("--dry-run", action="store_true", help="print the schedule only")
    a = ap.parse_args()
    lanes = a.lanes.split(",")
    exps = list(itertools.product(a.arms.split(","), [float(s) for s in a.scales.split(",")]))
    plan = schedule(exps, lanes, a.repeats, a.repeat_offset)
    for rnd, slots in plan:
        print(f"round {rnd}: " + ", ".join(f"{l}={arm}@x{s:g}/r{rep}" for l, rep, (arm, s) in slots), flush=True)
    if a.dry_run:
        return
    R.sh("scripts/guard-context.sh")
    emu = json.loads(a.emu)
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for rnd, slots in plan:
        t0 = time.time()
        states = {l: {} for l, _, _ in slots}
        idx = {l: lanes.index(l) for l, _, _ in slots}
        errs = run_threads({l: (lambda l=l, e=e: prepare(l, idx[l], e, emu, states[l], a.workers)) for l, _, e in slots})
        live = [(l, e) for l, _, e in slots if l not in errs]
        for l, e in live:   # start together: same seed, overlapping load
            R.start_job(f"bench-{l}", a.rate, a.duration, a.seed, ["--header", f"{HEADER}: {l}", *a.loadgen_args.split()])
        errs.update(run_threads({l: (lambda l=l: collect(l, idx[l], a, states[l])) for l, _ in live}))
        concurrent = {l: f"{arm}@x{s:g}" for l, _, (arm, s) in slots}
        for l, rep, (arm, scale) in slots:
            if l in errs:
                print(f"[r{rep} {l} {arm} x{scale:g}] FAILED\n{errs[l]}", flush=True)
                continue
            st = states[l]
            doc = {"arm": arm, "repeat": rep, "round": rnd, "lane": l, "concurrent": concurrent,
                   "config_parsed": st["ok"], "rate": a.rate, "duration": a.duration, "seed": a.seed,
                   "emu_overrides": {**emu, "prefill_scale": scale}, "emu_params": st["params"], "tag": tag_for(scale),
                   "pods": st["counters"], "epp_before": st["epp_before"], "epp_after": st["epp_after"],
                   "loadgen": st["res"]}
            f = out / f"{arm}-{tag_for(scale)}-r{rep}.json"
            f.write_text(json.dumps(doc))
            reqs = st["res"]["requests"]
            print(f"[r{rep} {l} {arm} x{scale:g}] {len(reqs)} reqs, {sum(1 for r in reqs if r.get('complete'))} complete",
                  flush=True)
        print(f"round {rnd}/{len(plan)} done in {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
