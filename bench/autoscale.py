"""Worker autoscaling under a load step (E4): KEDA scales one lane's workers on in-flight requests; a second lane
stays at a fixed size as the control. Both run the same router and the same ramped load, and the SLO is monitored live.

    uv run python -m bench.autoscale run --auto-lane b --fixed-lane a --arm kv-sticky2 \
        --ramp 0:12,180:28,480:12 --duration 780 --min 4 --max 8 --target 4 --out results/bench/autoscale
    uv run python -m bench.autoscale score results/bench/autoscale/*.json

Scaling signal: total in-flight requests (running + waiting) over the lane's ready workers, served by
bench/lane_metrics.py and read by KEDA's metrics-api scaler; HPA replicas = ceil(total / target), within [min, max].
Every 10 s the driver prints, per lane, the goodput of requests that finished in the last window (from the load
generator's --progress lines), TTFT p95, requests in flight and the worker count. The ScaledObject and the metrics
Deployment are deleted afterwards and the lane is put back to --min workers."""
import argparse
import glob
import json
import pathlib
import statistics
import threading
import time

from . import analyze as A
from . import run_arms as R
from .chaos import wait_loadgen_running
from .epp_failover import EPPWatcher, set_workers
from .loadgen import parse_ramp
from .run_parallel import HEADER, run_threads


def metrics_yaml(lane, image):
    return f"""apiVersion: apps/v1
kind: Deployment
metadata: {{name: emu-metrics-{lane}, labels: {{app: emu-metrics, lane: "{lane}"}}}}
spec:
  replicas: 1
  selector: {{matchLabels: {{app: emu-metrics, lane: "{lane}"}}}}
  template:
    metadata: {{labels: {{app: emu-metrics, lane: "{lane}"}}}}
    spec:
      containers:
      - name: metrics
        image: {image}
        command: [python, -m, bench.lane_metrics, --service, emu-{lane}.default.svc.cluster.local, --port, "8080"]
        ports: [{{name: http, containerPort: 8080}}]
        readinessProbe: {{httpGet: {{path: /healthz, port: http}}, periodSeconds: 5}}
        resources: {{requests: {{cpu: 100m, memory: 128Mi}}, limits: {{memory: 128Mi}}}}
---
apiVersion: v1
kind: Service
metadata: {{name: emu-metrics-{lane}}}
spec:
  selector: {{app: emu-metrics, lane: "{lane}"}}
  ports: [{{name: http, port: 8080, targetPort: 8080}}]
"""


def scaledobject_yaml(lane, lo, hi, target, metric, down_window):
    return f"""apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: {{name: emu-{lane}-scaler}}
spec:
  scaleTargetRef: {{apiVersion: apps/v1, kind: StatefulSet, name: emu-{lane}}}
  pollingInterval: 5
  minReplicaCount: {lo}
  maxReplicaCount: {hi}
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp: {{stabilizationWindowSeconds: 0, policies: [{{type: Pods, value: 4, periodSeconds: 15}}]}}
        scaleDown: {{stabilizationWindowSeconds: {down_window}, policies: [{{type: Pods, value: 1, periodSeconds: 30}}]}}
  triggers:
  - type: metrics-api
    metricType: AverageValue
    metadata:
      url: "http://emu-metrics-{lane}.default.svc.cluster.local:8080/load"
      valueLocation: "{metric}"
      targetValue: "{target}"
"""


def prepare(lane, arm, state):
    """Apply the router config and reset the workers' caches (no EPP metric snapshot: not needed here)."""
    state["ok"] = R.apply_arm(arm, configmap=f"epp-config-{lane}", deploy=f"epp-{lane}")
    state["params"] = R.reset_emulators(R.live_pods(f"app=bench-emu,lane={lane}"), {"prefill_scale": 1.0})


def lane_load(lane):
    try:
        return json.loads(R.sh(f"kubectl get --raw /api/v1/namespaces/default/services/emu-metrics-{lane}:8080/proxy/load",
                               check=False, retries=1))
    except Exception:
        return None


def replicas(lane):
    try:
        st = json.loads(R.sh(f"kubectl get statefulset emu-{lane} -o json", retries=1))
        return {"spec": st["spec"]["replicas"], "ready": st["status"].get("readyReplicas", 0)}
    except Exception:
        return None


def last_progress(job):
    try:
        lines = R.sh(f"kubectl logs job/{job} --since=15s", check=False, retries=1).splitlines()
    except Exception:
        return None
    p = [l for l in lines if l.startswith("progress ")]
    return json.loads(p[-1][9:]) if p else None


class Sampler(threading.Thread):
    """Every `every` s: worker counts, lane load and the latest live SLO window per lane; prints one monitor line."""

    def __init__(self, lanes, auto_lane, every=10.0):
        super().__init__(daemon=True)
        self.lanes, self.auto, self.every, self.rows, self.stop = lanes, auto_lane, every, [], threading.Event()
        self.t0 = time.time()

    def run(self):
        while not self.stop.is_set():
            row = {"t": time.time()}
            for l in self.lanes:
                row[l] = {"replicas": replicas(l), "progress": last_progress(f"bench-{l}")}
            row[self.auto]["load"] = lane_load(self.auto)
            self.rows.append(row)
            cells = []
            for l in self.lanes:
                c, p, rp = row[l], row[l]["progress"] or {}, row[l]["replicas"] or {}
                gp = "  –  " if p.get("goodput") is None else f"{p['goodput'] * 100:5.1f}%"
                ttft = "–" if p.get("ttft_p95") is None else f"{p['ttft_p95']:.2f}s"
                tag = "auto " if l == self.auto else "fixed"
                cells.append(f"{tag} {l}: pods {rp.get('ready', '?')}/{rp.get('spec', '?')} goodput {gp} "
                             f"ttft95 {ttft} inflight {p.get('in_flight', '–')}")
            ld = row[self.auto].get("load") or {}
            print(f"[{row['t'] - self.t0:6.0f}s] " + " | ".join(cells) + f" | signal in_flight={ld.get('in_flight', '–')}", flush=True)
            self.stop.wait(self.every)


def run(a):
    R.sh("scripts/guard-context.sh")
    lanes = [a.auto_lane] + ([a.fixed_lane] if a.fixed_lane else [])
    steps = parse_ramp(a.ramp)
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    so = scaledobject_yaml(a.auto_lane, a.min, a.max, a.target, a.metric, a.down_window)
    for rep in range(a.repeat_offset, a.repeat_offset + a.repeats):
        print(f"repeat {rep}: auto={a.auto_lane} fixed={a.fixed_lane or '-'} arm={a.arm} ramp={a.ramp}", flush=True)
        R.sh(f"kubectl delete scaledobject emu-{a.auto_lane}-scaler --ignore-not-found", check=False)
        run_threads({l: (lambda l=l: set_workers(l, a.min)) for l in lanes})
        states = {l: {} for l in lanes}
        errs = run_threads({l: (lambda l=l: prepare(l, a.arm, states[l])) for l in lanes})
        if errs:
            raise SystemExit(f"prepare failed: {errs}")
        R.sh("kubectl apply -f -", input=metrics_yaml(a.auto_lane, R.NS_IMG))
        R.sh(f"kubectl rollout status deploy/emu-metrics-{a.auto_lane} --timeout=300s")
        R.sh("kubectl apply -f -", input=so)
        watchers = {l: EPPWatcher(l) for l in lanes}
        for w in watchers.values():
            w.start()
        extra = ["--ramp", a.ramp, "--progress", str(a.every)]
        for l in lanes:
            R.start_job(f"bench-{l}", steps[0][1], a.duration, a.seed, extra + ["--header", f"{HEADER}: {l}"])
        for l in lanes:
            wait_loadgen_running(f"bench-{l}", timeout=600)
        sampler = Sampler(lanes, a.auto_lane, a.every)
        sampler.start()
        res = {}
        errs = run_threads({l: (lambda l=l: res.__setitem__(l, R.wait_job(f"bench-{l}", a.duration))) for l in lanes})
        sampler.stop.set()
        for w in watchers.values():
            w.stop.set()
        hpa = R.sh(f"kubectl get hpa keda-hpa-emu-{a.auto_lane}-scaler -o json", check=False, retries=1)
        R.sh(f"kubectl delete scaledobject emu-{a.auto_lane}-scaler --ignore-not-found", check=False)
        R.sh(f"kubectl delete deploy/emu-metrics-{a.auto_lane} svc/emu-metrics-{a.auto_lane} --ignore-not-found", check=False)
        for l in lanes:
            if l in errs:
                print(f"[r{rep} {l}] FAILED\n{errs[l]}", flush=True)
                continue
            doc = {"scenario": "autoscale", "autoscaled": l == a.auto_lane, "arm": a.arm, "lane": l, "repeat": rep,
                   "ramp": steps, "rate": max(r for _, r in steps), "duration": a.duration,
                   "scaler": {"min": a.min, "max": a.max, "target": a.target, "metric": a.metric,
                              "down_window": a.down_window} if l == a.auto_lane else None,
                   "timeline": [{"t": r["t"], **r[l]} for r in sampler.rows], "pod_events": watchers[l].events,
                   "hpa": json.loads(hpa) if l == a.auto_lane and hpa.strip().startswith("{") else None,
                   "loadgen": res[l]}
            f = out / f"autoscale-{'auto' if l == a.auto_lane else 'fixed'}-{a.arm}-r{rep}.json"
            f.write_text(json.dumps(doc))
            reqs = res[l]["requests"]
            print(f"[r{rep} {l}] {len(reqs)} reqs, {sum(1 for r in reqs if r.get('complete'))} complete -> {f}", flush=True)
        set_workers(a.auto_lane, a.min)


def ready_series(doc):
    """(seconds from load start, ready workers) at every change, from the pod watcher. The watcher's first poll
    lists the pods one by one at the same instant; only the last count per instant is kept, and everything before
    the load started collapses to one starting point at t = 0."""
    t0, ready, by_t = doc["loadgen"]["t0_wall"], {}, {}
    for e in sorted(doc["pod_events"], key=lambda e: e["t"]):
        if not e["pod"].startswith("emu-"):
            continue
        ready[e["pod"]] = e["ready"] and not e.get("deleting")
        by_t[max(0.0, e["t"] - t0)] = sum(ready.values())
    out = []
    for t, n in sorted(by_t.items()):
        if not out or out[-1][1] != n:
            out.append((t, n))
    return out


def score(doc, window=10.0):
    reqs = doc["loadgen"]["requests"]
    steps, dur = [tuple(s) for s in doc["ramp"]], doc["duration"]
    phases = []
    for i, (t0, rate) in enumerate(steps):
        t1 = steps[i + 1][0] if i + 1 < len(steps) else dur
        rs = [r for r in reqs if t0 <= r["at"] < t1]
        phases.append({"from": t0, "to": t1, "rate": rate, "n": len(rs),
                       "goodput": sum(A.is_good(r) for r in rs) / len(rs) if rs else None,
                       "errors": sum(1 for r in rs if not r.get("complete")) / len(rs) if rs else None})
    wins = []
    for k in range(int(dur // window)):
        rs = [r for r in reqs if k * window <= r["at"] < (k + 1) * window]
        if rs:
            wins.append((k * window, sum(A.is_good(r) for r in rs) / len(rs)))
    rs_series = ready_series(doc)
    up_t = next((s[0] for s in steps if s[1] > steps[0][1]), None)
    first_new = next((t for t, n in rs_series if up_t is not None and t >= up_t and n > rs_series[0][1]), None) if rs_series else None
    peak = max((n for _, n in rs_series), default=None)
    below = [t for t, g in wins if g < 0.95]
    # pod-seconds over the load window: integral of ready workers
    ps, last_t, last_n = 0.0, 0.0, rs_series[0][1] if rs_series else 0
    for t, n in rs_series:
        t = max(0.0, min(t, dur))
        ps += last_n * (t - last_t)
        last_t, last_n = t, n
    ps += last_n * max(0.0, dur - last_t)
    return {"lane": doc["lane"], "autoscaled": doc["autoscaled"], "arm": doc["arm"], "repeat": doc["repeat"],
            "goodput": sum(A.is_good(r) for r in reqs) / len(reqs), "phases": phases,
            "windows_below_95": len(below), "first_below": below[0] if below else None, "last_below": below[-1] if below else None,
            "first_new_pod_ready_s": None if first_new is None or up_t is None else first_new - up_t,
            "peak_workers": peak, "pod_seconds": ps, "windows": wins, "ready_series": rs_series}


def pct(x):
    return "–" if x is None else f"{x * 100:.1f}%"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--auto-lane", default="b")
    r.add_argument("--fixed-lane", default="a", help="control lane at --min workers ('' for none)")
    r.add_argument("--arm", default="kv-sticky2")
    r.add_argument("--ramp", default="0:12,180:28,480:12")
    r.add_argument("--duration", type=float, default=780)
    r.add_argument("--min", type=int, default=4)
    r.add_argument("--max", type=int, default=8)
    r.add_argument("--target", type=float, default=4, help="in-flight requests per worker")
    r.add_argument("--metric", default="in_flight", choices=["in_flight", "waiting", "kv_usage"])
    r.add_argument("--down-window", type=int, default=120, help="HPA scale-down stabilization, s")
    r.add_argument("--every", type=float, default=10, help="monitor interval, s")
    r.add_argument("--repeats", type=int, default=1)
    r.add_argument("--repeat-offset", type=int, default=0)
    r.add_argument("--seed", type=int, default=0)
    r.add_argument("--out", default="results/bench/autoscale")
    s = sub.add_parser("score")
    s.add_argument("files", nargs="+")
    a = ap.parse_args()
    if a.cmd == "run":
        run(a)
        return
    rows = [score(A.read(f)) for p in a.files for f in sorted(glob.glob(p))]
    print("| lane | workers | repeat | goodput | per phase (rate: goodput) | 10 s windows < 95% | first new pod ready after step | peak workers | pod-seconds |")
    print("|---|---|---|---|---|---|---|---|---|")
    for x in rows:
        ph = ", ".join(f"{p['rate']:g}: {pct(p['goodput'])}" for p in x["phases"])
        lag = "–" if x["first_new_pod_ready_s"] is None else f"{x['first_new_pod_ready_s']:.0f} s"
        print(f"| {x['lane']} | {'auto' if x['autoscaled'] else 'fixed'} | {x['repeat']} | {pct(x['goodput'])} | {ph} "
              f"| {x['windows_below_95']} | {lag} | {x['peak_workers']} | {x['pod_seconds']:.0f} |")
    if len(rows) > 1:
        print("\nmean goodput by mode: " + ", ".join(
            f"{m}: {pct(statistics.mean(x['goodput'] for x in rows if x['autoscaled'] == (m == 'auto')))}"
            for m in ("auto", "fixed") if any(x["autoscaled"] == (m == "auto") for x in rows)))


if __name__ == "__main__":
    main()
