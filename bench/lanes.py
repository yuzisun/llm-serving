"""Isolated benchmark lanes: each lane is its own emulator StatefulSet, InferencePool, EPP and HTTPRoute behind the
shared gateway, selected by the request header `x-bench-lane: <lane>`. Lanes share nothing that holds state (caches,
prefix maps, load counters), so experiments in different lanes can run at the same time.

    uv run python -m bench.lanes up --lanes a,b,c,d        # create or update
    uv run python -m bench.lanes down --lanes a,b,c,d      # delete
    uv run python -m bench.lanes render --lanes a > /tmp/lanes.yaml

Pods are named emu-<lane>-0..N-1 (StatefulSet), so each lane keeps one fixed ring layout across runs. Layouts differ
between lanes because the names do; bench/run_parallel.py rotates experiments across lanes to average that out.
The lane pods use their own labels, so the original pool (deploy/emulated + deploy/gate) never selects them."""
import argparse
import subprocess

from .run_arms import ARMS

REG = "us-east4-docker.pkg.dev/kubeflow-dsun/llm-serving"
EMU_IMAGE = f"{REG}/vllm-emulator:v7"   # v7: + per-request worker timings (recv / prefill / server TTFT)
EPP_IMAGE = f"{REG}/llm-serving-epp:v3"   # v3: kv-sticky-scorer kvWeight + localAccounting
HEADER = "x-bench-lane"


def render(lane, workers=4, epp_replicas=2, arm="ring-plain"):
    cfg = "\n".join("    " + l for l in (ARMS / f"{arm}.yaml").read_text().splitlines())
    L = lane
    return f"""---
apiVersion: v1
kind: Service
metadata: {{name: emu-{L}, labels: {{app: bench-emu, lane: "{L}"}}}}
spec:
  clusterIP: None
  selector: {{app: bench-emu, lane: "{L}"}}
  ports: [{{name: http, port: 8000, targetPort: 8000}}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {{name: emu-{L}, labels: {{app: bench-emu, lane: "{L}"}}}}
spec:
  serviceName: emu-{L}
  replicas: {workers}
  podManagementPolicy: Parallel
  selector: {{matchLabels: {{app: bench-emu, lane: "{L}"}}}}
  template:
    metadata: {{labels: {{app: bench-emu, lane: "{L}"}}}}
    spec:
      terminationGracePeriodSeconds: 60
      containers:
      - name: emulator
        image: {EMU_IMAGE}
        args: [--startup-s, "0"]
        env: [{{name: POD_NAME, valueFrom: {{fieldRef: {{fieldPath: metadata.name}}}}}}, {{name: EMU_KV_EVENTS_PORT, value: "5557"}}]
        ports: [{{name: http, containerPort: 8000}}, {{name: kv-events, containerPort: 5557}}]
        resources: {{requests: {{cpu: "1", memory: 512Mi}}, limits: {{memory: 512Mi}}}}
        readinessProbe: {{httpGet: {{path: /ready, port: http}}, periodSeconds: 5}}
        livenessProbe: {{httpGet: {{path: /health, port: http}}, periodSeconds: 20, failureThreshold: 6}}
---
apiVersion: inference.networking.k8s.io/v1
kind: InferencePool
metadata: {{name: pool-{L}}}
spec:
  targetPorts: [{{number: 8000}}]
  appProtocol: http
  selector: {{matchLabels: {{app: bench-emu, lane: "{L}"}}}}
  endpointPickerRef: {{name: epp-{L}, port: {{number: 9002}}, failureMode: FailOpen}}
---
apiVersion: v1
kind: ConfigMap
metadata: {{name: epp-config-{L}}}
data:
  config.yaml: |
{cfg}
---
apiVersion: v1
kind: Service
metadata: {{name: epp-{L}}}
spec:
  selector: {{app: bench-epp, lane: "{L}"}}
  ports:
  - {{name: grpc-ext-proc, port: 9002, protocol: TCP, appProtocol: kubernetes.io/h2c}}
  - {{name: http-metrics, port: 9090, protocol: TCP}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {{name: epp-{L}, labels: {{app: bench-epp, lane: "{L}"}}}}
spec:
  replicas: {epp_replicas}
  strategy: {{type: RollingUpdate, rollingUpdate: {{maxSurge: 0, maxUnavailable: 1}}}}
  selector: {{matchLabels: {{app: bench-epp, lane: "{L}"}}}}
  template:
    metadata: {{labels: {{app: bench-epp, lane: "{L}"}}}}
    spec:
      serviceAccountName: epp
      terminationGracePeriodSeconds: 30
      containers:
      - name: epp
        image: {EPP_IMAGE}
        args: [--pool-name, pool-{L}, --pool-namespace, default, --pool-group, inference.networking.k8s.io,
               --zap-encoder, json, --config-file, /config/config.yaml, --grpc-health-port, "9003", --tracing=false,
               --metrics-endpoint-auth=false]
        ports: [{{name: grpc, containerPort: 9002}}, {{name: grpc-health, containerPort: 9003}}, {{name: metrics, containerPort: 9090}}]
        env:
        - {{name: NAMESPACE, valueFrom: {{fieldRef: {{fieldPath: metadata.namespace}}}}}}
        - {{name: POD_NAME, valueFrom: {{fieldRef: {{fieldPath: metadata.name}}}}}}
        resources: {{requests: {{cpu: 500m, memory: 512Mi}}, limits: {{memory: 1Gi}}}}
        startupProbe: {{grpc: {{port: 9003, service: liveness}}, periodSeconds: 5, failureThreshold: 60, timeoutSeconds: 5}}
        livenessProbe: {{grpc: {{port: 9003, service: liveness}}, periodSeconds: 10}}
        readinessProbe: {{grpc: {{port: 9003, service: readiness}}, periodSeconds: 2}}
        volumeMounts: [{{name: config, mountPath: /config}}]
      volumes: [{{name: config, configMap: {{name: epp-config-{L}}}}}]
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata: {{name: route-{L}}}
spec:
  parentRefs: [{{name: llm-gateway}}]
  rules:
  - matches: [{{path: {{type: PathPrefix, value: /}}, headers: [{{name: {HEADER}, value: "{L}"}}]}}]
    backendRefs: [{{group: inference.networking.k8s.io, kind: InferencePool, name: pool-{L}}}]
---
apiVersion: gateway.envoyproxy.io/v1alpha1
kind: BackendTrafficPolicy
metadata: {{name: route-{L}-timeouts}}
spec:
  targetRefs: [{{group: gateway.networking.k8s.io, kind: HTTPRoute, name: route-{L}}}]
  timeout:
    http: {{requestTimeout: 600s}}
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["up", "down", "render"])
    ap.add_argument("--lanes", default="a,b,c,d")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--epp-replicas", type=int, default=2)
    a = ap.parse_args()
    docs = "".join(render(l, a.workers, a.epp_replicas) for l in a.lanes.split(","))
    if a.action == "render":
        print(docs)
        return
    subprocess.run("scripts/guard-context.sh", shell=True, check=True)
    verb = "apply -f -" if a.action == "up" else "delete --ignore-not-found -f -"
    subprocess.run(f"kubectl {verb}", shell=True, check=True, input=docs, text=True)
    if a.action == "up":
        for l in a.lanes.split(","):
            subprocess.run(f"kubectl rollout status statefulset/emu-{l} --timeout=900s && "
                           f"kubectl rollout status deploy/epp-{l} --timeout=600s", shell=True, check=True)


if __name__ == "__main__":
    main()
