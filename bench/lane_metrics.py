"""Lane load for KEDA: scrape every ready worker of one lane and serve the totals as JSON (stdlib only).

KEDA's metrics-api scaler polls GET /load and reads one field. With metricType AverageValue the HPA sets
replicas = ceil(total / target), so the fields are totals across the lane's ready workers:
    in_flight   sum of vllm:num_requests_running + vllm:num_requests_waiting
    waiting     sum of vllm:num_requests_waiting
    kv_usage    sum of vllm:kv_cache_usage_perc (0..1 per pod)
    pods        ready workers found
Workers are found through the lane's headless Service (DNS returns ready pods only), so no RBAC is needed.

    python -m bench.lane_metrics --service emu-b.default.svc.cluster.local --port 8080
"""
import argparse
import json
import socket
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

FIELDS = {"vllm:num_requests_running": "running", "vllm:num_requests_waiting": "waiting", "vllm:kv_cache_usage_perc": "kv_usage"}


def parse(text):
    """Values of the gauges we use from one worker's Prometheus text."""
    out = {}
    for line in text.splitlines():
        name = line.split("{", 1)[0].split(" ", 1)[0]
        if name in FIELDS:
            out[FIELDS[name]] = out.get(FIELDS[name], 0.0) + float(line.rsplit(" ", 1)[1])
    return out


def totals(per_pod):
    t = {"pods": len(per_pod), "running": 0.0, "waiting": 0.0, "kv_usage": 0.0}
    for m in per_pod:
        for k in ("running", "waiting", "kv_usage"):
            t[k] += m.get(k, 0.0)
    t["in_flight"] = t["running"] + t["waiting"]
    return {k: round(v, 4) for k, v in t.items()}


def scrape(service, worker_port, timeout=2.0):
    try:
        ips = sorted({a[4][0] for a in socket.getaddrinfo(service, worker_port, proto=socket.IPPROTO_TCP)})
    except socket.gaierror:
        ips = []

    def one(ip):
        try:
            with urllib.request.urlopen(f"http://{ip}:{worker_port}/metrics", timeout=timeout) as r:
                return parse(r.read().decode())
        except OSError:
            return None
    with ThreadPoolExecutor(max_workers=16) as ex:
        return totals([m for m in ex.map(one, ips) if m is not None])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--service", required=True, help="the lane's headless Service, e.g. emu-b.default.svc.cluster.local")
    ap.add_argument("--worker-port", type=int, default=8000)
    ap.add_argument("--port", type=int, default=8080)
    a = ap.parse_args()

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/load", "/healthz"):
                self.send_error(404)
                return
            body = json.dumps(scrape(a.service, a.worker_port) if self.path == "/load" else {"ok": True}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    ThreadingHTTPServer(("", a.port), H).serve_forever()


if __name__ == "__main__":
    main()
