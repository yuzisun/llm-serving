"""E1/E2 disruption experiments on the emulated pool: run steady load through the gateway, inject one fault, and record
when each worker pod goes unready, disappears or comes back, so bench/disruption.py can line requests up against it.

Scenarios (the victim is the ring home of the hot key, so the fault hits the busiest cache):
  rollout     E1: `kubectl rollout restart deploy/vllm-emulator` (maxSurge 0, maxUnavailable 1)
  delete-pod  E2: delete the victim pod; the replacement has a new name, so ring keys move
  crash       E2: the victim's process exits (/admin/crash); the container restarts under the same pod name

    uv run python -m bench.chaos --scenario rollout --arm ring-lf1.25 --rate 14 --duration 240 --at 60 \
        [--prestop-sleep 10] --out results/chaos
Needs kubectl on the llm-serving context (scripts/guard-context.sh is run first)."""
import argparse
import json
import pathlib
import re
import subprocess
import threading
import time

from . import analyze as A
from . import run_arms as R

DEPLOY = "vllm-emulator"


class PodWatcher(threading.Thread):
    """Polls the emulator pods about once a second; records (wall time, pod, ready, deleting, restarts) on change."""

    def __init__(self):
        super().__init__(daemon=True)
        self.events, self.stop, self.last = [], threading.Event(), {}

    def run(self):
        while not self.stop.is_set():
            try:
                items = json.loads(R.sh(f"kubectl get pods -l app={DEPLOY} -o json"))["items"]
            except Exception:
                time.sleep(1)
                continue
            now, seen = time.time(), set()
            for i in items:
                name = i["metadata"]["name"]
                seen.add(name)
                cs = i["status"].get("containerStatuses", [])
                st = {"ready": bool(cs) and all(c.get("ready") for c in cs),
                      "deleting": "deletionTimestamp" in i["metadata"],
                      "restarts": sum(c.get("restartCount", 0) for c in cs)}
                if self.last.get(name) != st:
                    self.events.append({"t": now, "pod": name, **st})
                    self.last[name] = st
            for name in set(self.last) - seen:
                self.events.append({"t": now, "pod": name, "ready": False, "deleting": True, "gone": True})
                del self.last[name]
            time.sleep(1)


def set_prestop(seconds):
    """Native preStop sleep (k8s >= 1.32): keeps the old pod accepting while endpoint removal propagates."""
    hook = {"preStop": {"sleep": {"seconds": seconds}}} if seconds else None
    patch = {"spec": {"template": {"spec": {"containers": [{"name": "emulator", "lifecycle": hook}]}}}}
    R.sh(f"kubectl patch deploy {DEPLOY} --type strategic -p '{json.dumps(patch)}'")
    R.sh(f"kubectl rollout status deploy/{DEPLOY} --timeout=600s")


def hot_key_home(pods):
    from .loadgen import key_prefix
    return A.home_pod(A.ring_for(tuple(sorted(pods))), A.router_key(key_prefix(0, 12800)))


def wait_loadgen_running(name, timeout=180):
    end = time.time() + timeout
    while time.time() < end:
        phase = R.sh(f"kubectl get pods -l job-name={name} -o jsonpath='{{.items[0].status.phase}}'", check=False)
        if phase.strip() in ("Running", "Succeeded"):
            return
        time.sleep(1)
    raise TimeoutError(f"loadgen {name} not running")


def inject(scenario, victim):
    if scenario == "rollout":
        R.sh(f"kubectl rollout restart deploy/{DEPLOY}")
    elif scenario == "delete-pod":
        R.sh(f"kubectl delete pod {victim} --wait=false")
    elif scenario == "crash":
        code = "import urllib.request as u;u.urlopen(u.Request('http://localhost:8000/admin/crash',data=b''))"
        subprocess.run(["kubectl", "exec", victim, "--", "python", "-c", code], capture_output=True, text=True)
    else:
        raise ValueError(scenario)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True, choices=["rollout", "delete-pod", "crash", "none"])
    ap.add_argument("--arm", default="ring-lf1.25")
    ap.add_argument("--rate", type=float, default=14, help="~70%% of the pool's sustainable rate (20 req/s is ~saturated)")
    ap.add_argument("--duration", type=float, default=240)
    ap.add_argument("--at", type=float, default=60, help="seconds after load starts to inject the fault")
    ap.add_argument("--prestop-sleep", type=int, default=0)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--repeat", type=int, default=0)
    ap.add_argument("--out", default="results/chaos")
    a = ap.parse_args()
    R.sh("scripts/guard-context.sh")
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    set_prestop(a.prestop_sleep)
    ok = R.apply_arm(a.arm)
    pods = R.emulator_pods()
    R.reset_emulators(pods)
    victim = hot_key_home(pods)
    watcher = PodWatcher()
    watcher.start()
    name = f"chaos-{a.scenario}"
    R.start_job(name, a.rate, a.duration, a.seed)
    wait_loadgen_running(name)
    time.sleep(a.at + 2)   # +2 s: the loadgen process starts a little after its pod turns Running
    t_inject = time.time()
    if a.scenario != "none":
        inject(a.scenario, victim)
    done = {}
    if a.scenario == "rollout":
        def wait_rollout():
            R.sh(f"kubectl rollout status deploy/{DEPLOY} --timeout=900s", check=False)
            done["rollout_done"] = time.time()
        threading.Thread(target=wait_rollout, daemon=True).start()
    res = R.wait_job(name, a.duration + a.at)
    time.sleep(3)
    watcher.stop.set()
    tag = f"{a.scenario}{'-ps' + str(a.prestop_sleep) if a.prestop_sleep else ''}-{re.sub('[^a-z0-9]', '-', a.arm)}"
    doc = {"scenario": a.scenario, "arm": a.arm, "config_parsed": ok, "rate": a.rate, "duration": a.duration,
           "prestop_sleep": a.prestop_sleep, "repeat": a.repeat, "victim": victim, "pods_before": pods,
           "t_inject": t_inject, **done, "pod_events": watcher.events, "loadgen": res,
           "pods": {p: R.pod_counters(p) for p in R.emulator_pods()}}
    f = out / f"{tag}-r{a.repeat}.json"
    f.write_text(json.dumps(doc))
    reqs = res["requests"]
    print(f"[{tag} r{a.repeat}] {len(reqs)} reqs, {sum(1 for r in reqs if r.get('complete'))} complete -> {f}", flush=True)


if __name__ == "__main__":
    main()
