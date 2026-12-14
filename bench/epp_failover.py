"""Membership and failover events on the parallel lanes: how does each router ride through them?

Each round runs one arm per lane under steady load and, `--at` seconds in, applies the same event to every lane:
  kill-one     delete one of the lane's two EPP pods (its replacement starts with an empty index)
  restart-all  `kubectl rollout restart` of the lane's EPP (every replica replaced, rolling, no gap)
  scale-up     worker StatefulSet 4 -> 5 (a cold pod joins)
  scale-down   worker StatefulSet 4 -> 3 (the highest ordinal drains on SIGTERM and leaves)
  worker-rollout  rolling restart of the worker StatefulSet (E1): one pod at a time, same names, empty caches
Every lane is put back to `--workers` pods before each round.
The ring needs no state to route; event-driven routers rebuild their index only as blocks are stored again, and the
default rebuilds its prefix map from its own picks. Arms rotate across lanes over repeats.

    uv run python -m bench.epp_failover --scenario restart-all --arms ring-lf2.0,llmd-default,llmd-precise,kv-sticky \
        --rate 20 --duration 240 --at 90 --repeats 2 --out results/bench/failover
Output docs are bench/chaos.py-shaped, so `python -m bench.disruption <files>` scores them (pod_events are EPP pods)."""
import argparse
import json
import pathlib
import threading
import time

from . import run_arms as R
from .chaos import wait_loadgen_running
from .run_parallel import HEADER, prepare, run_threads


class EPPWatcher(threading.Thread):
    """Polls one lane's EPP and worker pods about once a second; records (wall time, pod, ready, deleting) on change."""

    def __init__(self, lane):
        super().__init__(daemon=True)
        self.lane, self.events, self.stop, self.last = lane, [], threading.Event(), {}

    def run(self):
        while not self.stop.is_set():
            try:
                items = json.loads(R.sh(f"kubectl get pods -l 'app in (bench-epp,bench-emu)',lane={self.lane} -o json"))["items"]
            except Exception:
                time.sleep(1)
                continue
            now, seen = time.time(), set()
            for i in items:
                name = i["metadata"]["name"]
                seen.add(name)
                cs = i["status"].get("containerStatuses", [])
                st = {"ready": bool(cs) and all(c.get("ready") for c in cs), "deleting": "deletionTimestamp" in i["metadata"]}
                if self.last.get(name) != st:
                    self.events.append({"t": now, "pod": name, **st})
                    self.last[name] = st
            for name in set(self.last) - seen:
                self.events.append({"t": now, "pod": name, "ready": False, "deleting": True, "gone": True})
                del self.last[name]
            time.sleep(1)


def set_workers(lane, n):
    R.sh(f"kubectl scale statefulset emu-{lane} --replicas={n} && kubectl rollout status statefulset/emu-{lane} --timeout=300s")
    end = time.time() + 300
    while len(R.live_pods(f"app=bench-emu,lane={lane}")) != n and time.time() < end:
        time.sleep(2)


def inject(scenario, lane, workers=4):
    if scenario == "kill-one":
        pod = R.live_pods(f"app=bench-epp,lane={lane}")[0]
        R.sh(f"kubectl delete pod {pod} --wait=false")
    elif scenario == "restart-all":
        R.sh(f"kubectl rollout restart deploy/epp-{lane}")
    elif scenario == "scale-up":
        R.sh(f"kubectl scale statefulset emu-{lane} --replicas={workers + 1}")
    elif scenario == "scale-down":
        R.sh(f"kubectl scale statefulset emu-{lane} --replicas={workers - 1}")
    elif scenario == "worker-rollout":
        R.sh(f"kubectl rollout restart statefulset/emu-{lane}")
    elif scenario != "none":
        raise ValueError(scenario)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True, choices=["kill-one", "restart-all", "scale-up", "scale-down", "worker-rollout", "none"])
    ap.add_argument("--workers", type=int, default=4, help="worker pods per lane at the start of every round")
    ap.add_argument("--lanes", default="a,b,c,d")
    ap.add_argument("--arms", required=True)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--duration", type=float, default=240)
    ap.add_argument("--at", type=float, default=90)
    ap.add_argument("--repeats", type=int, default=1)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--emu", default="{}")
    ap.add_argument("--out", default="results/bench/failover")
    a = ap.parse_args()
    lanes, arms = a.lanes.split(","), a.arms.split(",")
    if len(arms) > len(lanes):
        raise SystemExit("need at least one lane per arm")
    R.sh("scripts/guard-context.sh")
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    emu = json.loads(a.emu)
    for rep in range(a.repeats):
        slots = [(lanes[(k + rep) % len(lanes)], arm) for k, arm in enumerate(arms)]
        print(f"repeat {rep}: " + ", ".join(f"{l}={arm}" for l, arm in slots), flush=True)
        run_threads({l: (lambda l=l: set_workers(l, a.workers)) for l, _ in slots})
        states = {l: {} for l, _ in slots}
        errs = run_threads({l: (lambda l=l, arm=arm: prepare(l, lanes.index(l), (arm, 1.0), emu, states[l])) for l, arm in slots})
        live = [(l, arm) for l, arm in slots if l not in errs]
        watchers = {l: EPPWatcher(l) for l, _ in live}
        for w in watchers.values():
            w.start()
        for l, _ in live:
            R.start_job(f"bench-{l}", a.rate, a.duration, a.seed, ["--header", f"{HEADER}: {l}"])
        for l, _ in live:
            wait_loadgen_running(f"bench-{l}", timeout=600)    # a pod may wait for node auto-provisioning
        time.sleep(a.at + 2)
        t_inject, done = {}, {}
        for l, _ in live:
            t_inject[l] = time.time()
            inject(a.scenario, l, a.workers)
        rollout = {"restart-all": "deploy/epp-{}", "worker-rollout": "statefulset/emu-{}"}.get(a.scenario)
        if rollout:
            def wait_rollout(l):
                R.sh(f"kubectl rollout status {rollout.format(l)} --timeout=900s", check=False)
                done[l] = time.time()
            for l, _ in live:
                threading.Thread(target=wait_rollout, args=(l,), daemon=True).start()
        res = {}
        errs.update(run_threads({l: (lambda l=l: res.__setitem__(l, R.wait_job(f"bench-{l}", a.duration + a.at))) for l, _ in live}))
        time.sleep(3)
        for w in watchers.values():
            w.stop.set()
        for l, arm in slots:
            if l in errs:
                print(f"[r{rep} {l} {arm}] FAILED\n{errs[l]}", flush=True)
                continue
            doc = {"scenario": a.scenario, "arm": arm, "lane": l, "repeat": rep, "rate": a.rate, "duration": a.duration,
                   "config_parsed": states[l]["ok"], "emu_overrides": emu, "t_inject": t_inject[l],
                   "pod_events": watchers[l].events, "loadgen": res[l], "workers_before": a.workers,
                   **({"rollout_done": done[l]} if l in done else {}),
                   "pods": {p: R.pod_counters(p) for p in R.live_pods(f"app=bench-emu,lane={l}")}}
            f = out / f"{a.scenario}-{arm}-r{rep}.json"
            f.write_text(json.dumps(doc))
            reqs = res[l]["requests"]
            print(f"[r{rep} {l} {arm}] {len(reqs)} reqs, {sum(1 for r in reqs if r.get('complete'))} complete -> {f}", flush=True)


if __name__ == "__main__":
    main()
