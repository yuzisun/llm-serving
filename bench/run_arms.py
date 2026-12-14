"""Run the router comparison on the cluster. One arm = swap the EPP config, reset emulator caches, run the
in-cluster load generator Job, then collect loadgen output plus per-pod and EPP counters.

    uv run python -m bench.run_arms --arms random,llmd-default,ring-plain,ring-lf1.25 --rate 12 --duration 150 \
        --repeats 2 --out results/bench
Needs kubectl on the llm-serving context (scripts/guard-context.sh is run first)."""
import argparse
import json
import pathlib
import re
import shlex
import subprocess
import time
import urllib.request

NS_IMG = "us-east4-docker.pkg.dev/kubeflow-dsun/llm-serving/loadgen:v7"   # v7: + --ramp load steps, --progress live SLO windows, lane_metrics
URL = "http://llm-gateway.default.svc.cluster.local/v1/chat/completions"
ARMS = pathlib.Path(__file__).with_name("arms")


TRANSIENT = ("Unable to connect", "connection refused", "i/o timeout", "TLS handshake", "EOF",
             "context deadline exceeded", "ServiceUnavailable", "the server is currently unable",
             "no such host", "proxyconnect", "failed to download openapi")


def sh(cmd, check=True, retries=10, **kw):
    """Run a shell command; retry (up to ~5 min) only when the API server is unreachable, and keep stderr in errors."""
    for attempt in range(retries + 1):
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, **kw)
        if r.returncode == 0 or not any(t in r.stderr for t in TRANSIENT) or attempt == retries:
            break
        time.sleep(min(5 * 2 ** attempt, 30))
    if check and r.returncode:
        raise ShError(r.returncode, cmd, r.stdout, r.stderr)
    return r.stdout


class ShError(subprocess.CalledProcessError):
    def __str__(self):
        return f"{super().__str__()}\n{(self.stderr or '').strip()[-800:]}"


def live_pods(label):
    items = json.loads(sh(f"kubectl get pods -l {label} -o json"))["items"]
    return sorted(i["metadata"]["name"] for i in items
                  if i["status"].get("phase") == "Running" and "deletionTimestamp" not in i["metadata"]
                  and all(c.get("ready") for c in i["status"].get("containerStatuses", [])))


def emulator_pods():
    return live_pods("app=vllm-emulator")


def pod_py(pod, code):
    return sh(f"kubectl exec {pod} -- python -c \"{code}\"")


def reset_emulators(pods, overrides=None):
    """Fresh cache and counters on every pod; `overrides` (e.g. {"prefill_scale": 2}) changes the cost model in place,
    so sensitivity runs keep the same pods (and ring layout). Returns the params each pod reports."""
    code = ("import sys,urllib.request as u;print(u.urlopen(u.Request('http://localhost:8000/admin/reset',"
            "data=sys.argv[1].encode())).read().decode())")
    out = {}
    for p in pods:
        cmd = " ".join(shlex.quote(a) for a in ["kubectl", "exec", p, "--", "python", "-c", code, json.dumps(overrides or {})])
        for attempt in range(12):           # 409 = requests still in flight (e.g. a leftover loadgen): let them drain
            try:
                r = sh(cmd)
                break
            except subprocess.CalledProcessError as e:
                if "409" not in (e.stderr or "") or attempt == 11:
                    raise
                time.sleep(10)
        assert "reset" in r, r
        out[p] = json.loads(r).get("params")
    return out


def pod_counters(pod):
    t = pod_py(pod, "import urllib.request as u;print(u.urlopen('http://localhost:8000/metrics').read().decode())")
    def g(n, default=None):
        m = re.search(rf"^{re.escape(n)}\{{[^}}]*\}} (\S+)$", t, re.M)
        if m is None and default is not None:
            return default
        return float(m.group(1))
    return {"success": g("vllm:request_success_total"), "prefix_hits": g("vllm:prefix_cache_hits_total"),
            "prefix_queries": g("vllm:prefix_cache_queries_total"), "aborted": g("emulator:requests_aborted_total"),
            "queue_sum": g("vllm:request_queue_time_seconds_sum"), "queue_count": g("vllm:request_queue_time_seconds_count"),
            "prefill_tokens": g("emulator:prefill_tokens_total", -1.0), "prefill_s": g("emulator:prefill_seconds_total", -1.0)}


def epp_pods():
    return live_pods("app=epp")


EPP_HISTOGRAMS = tuple(f"llm_d_epp_{m}" for m in (
    "request_processing_duration_seconds", "response_processing_duration_seconds", "plugin_duration_seconds",
    "token_producer_render_duration_seconds", "kv_cache_events_processing_lag_seconds",
    "kv_cache_index_lookup_latency_seconds"))


def scrape_epp(pods=None, port_base=20100):
    out, procs = {}, []
    pods = epp_pods() if pods is None else pods
    for i, p in enumerate(pods):
        port = port_base + i
        procs.append(subprocess.Popen(f"kubectl port-forward pod/{p} {port}:9090", shell=True,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    time.sleep(4)
    try:
        for i, p in enumerate(pods):
            for attempt in range(4):
                try:
                    t = urllib.request.urlopen(f"http://localhost:{port_base + i}/metrics", timeout=10).read().decode()
                    break
                except Exception:
                    if attempt == 3:
                        raise
                    time.sleep(2)
            out[p] = {re.sub(r'\{.*', '', l.rsplit(" ", 1)[0]) + ("".join(re.findall(r'(?:hook|cause)="[^"]*"', l)) or ""): float(l.rsplit(" ", 1)[1])
                      for l in t.splitlines() if (l.startswith("router_") and "node_load" not in l)
                      or l.startswith("llm_d_epp_fairness_id_resolved_total")}
            # latency histograms keep their full label set (bench/ttft_breakdown.py diffs them before/after)
            out[p].update({l.rsplit(" ", 1)[0]: float(l.rsplit(" ", 1)[1])
                           for l in t.splitlines() if l.startswith(EPP_HISTOGRAMS)})
    finally:
        for pr in procs:
            pr.terminate()
    return out


def apply_arm(arm, configmap="epp-config", deploy="epp"):
    cfg = (ARMS / f"{arm}.yaml").read_text()
    sh(f"kubectl create configmap {configmap} --dry-run=client -o yaml --from-file=config.yaml=/dev/stdin | kubectl apply -f -",
       input=cfg)
    sh(f"kubectl rollout restart deploy/{deploy} && kubectl rollout status deploy/{deploy} --timeout=240s")
    time.sleep(8)
    logs = sh(f"kubectl logs deploy/{deploy} --tail=400", check=False)
    return "parsed config" in logs


def start_job(name, rate, duration, seed, extra_args=()):
    sh(f"kubectl delete job {name} --ignore-not-found --wait=true")
    job = f"""apiVersion: batch/v1
kind: Job
metadata: {{name: {name}}}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: {int(duration) + 240}
  ttlSecondsAfterFinished: 900
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: loadgen
        image: {NS_IMG}
        args: [--url, "{URL}", --rate, "{rate}", --duration, "{duration}", --seed, "{seed}"{"".join(f', "{x}"' for x in extra_args)}]
        resources: {{requests: {{cpu: "1", memory: 512Mi}}}}
"""
    sh("kubectl apply -f -", input=job)


def wait_job(name, duration):
    sh(f"kubectl wait --for=condition=complete job/{name} --timeout={int(duration) + 240}s", check=False)
    return json.loads(sh(f"kubectl logs job/{name}").strip().splitlines()[-1])


def run_job(name, rate, duration, seed):
    start_job(name, rate, duration, seed)
    return wait_job(name, duration)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arms", required=True)
    ap.add_argument("--rate", type=float, required=True)
    ap.add_argument("--duration", type=float, default=150)
    ap.add_argument("--repeats", type=int, default=1)
    ap.add_argument("--repeat-offset", type=int, default=0, help="first repeat index (to add repeats to an existing run)")
    ap.add_argument("--seed", type=int, default=0, help="same workload seed for every arm")
    ap.add_argument("--out", default="results/bench")
    ap.add_argument("--emu", default="{}", help='JSON emulator overrides applied at reset, e.g. \'{"prefill_scale": 2}\'')
    ap.add_argument("--tag", default="", help="suffix for output file names, e.g. p2x")
    a = ap.parse_args()
    emu = json.loads(a.emu)
    sh("scripts/guard-context.sh")
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    arms = a.arms.split(",")
    for rep in range(a.repeat_offset, a.repeat_offset + a.repeats):
        order = arms if rep % 2 == 0 else list(reversed(arms))   # alternate order to spread drift
        for arm in order:
            t0 = time.time()
            ok = apply_arm(arm)
            pods = emulator_pods()
            params = reset_emulators(pods, emu)
            epp_before = scrape_epp()
            res = run_job(f"bench-{re.sub('[^a-z0-9]', '-', arm)}", a.rate, a.duration, a.seed)
            time.sleep(3)
            doc = {"arm": arm, "repeat": rep, "config_parsed": ok, "rate": a.rate, "duration": a.duration,
                   "seed": a.seed, "emu_overrides": emu, "emu_params": params, "tag": a.tag, "pods": {p: pod_counters(p) for p in emulator_pods()},
                   "epp_before": epp_before, "epp_after": scrape_epp(), "loadgen": res}
            (out / f"{arm}{'-' + a.tag if a.tag else ''}-r{rep}.json").write_text(json.dumps(doc))
            reqs = res["requests"]
            good = sum(1 for r in reqs if r.get("complete"))
            print(f"[{arm} r{rep}] {len(reqs)} reqs, {good} complete, {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
