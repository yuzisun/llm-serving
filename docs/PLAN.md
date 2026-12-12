# Plan: Reproducible LLM serving cluster (KServe LLMInferenceService + vLLM) with bounded-load consistent-hash routing

> **Revision 2:** The project has only **1× L4 GPU** of quota, so the model target changes from Qwen3 ~35B to a **small model on the L4**. Multi-replica behaviour (routing, autoscaling, rollouts) is validated with replicas calibrated against the real L4 numbers. See "Constraints found" and "Replica strategy".

## Context
The repo `/Users/dsun20/github/llm-serving` holds only this plan. The goal is a small cluster that anyone can rebuild, serving a small Qwen3 model with vLLM on GKE (`llm-serving`, `us-east4`, project `kubeflow-dsun`). It has three parts:
1. A router that balances cache reuse, load, and stability. The algorithm is a VirtualNodeRouter plus a BoundedLoadRouter, checked in a discrete-event simulator (`sim1`, 20K requests).
2. A KServe LLMInferenceService running vLLM replicas behind a gateway and endpoint picker. Replicas autoscale on LLM metrics.
3. A repeatable baseline under sustained traffic, with end-to-end tracing, and experiments for rollouts, restarts and failures. GPUs are scarce, so there is **no surge or blue-green capacity**. Everything is tuned for **goodput**: the share of requests that meet the TTFT and TPOT SLOs without errors.

## Constraints found (read-only inventory, 2026-12-12)
- Cluster `llm-serving`, `us-east4` (zones a/b/c), GKE 1.37.1, default compute class `autopilot`, node auto-provisioning on spot `ek-standard-8` CPU nodes, 1 node, **no GPU node pool**. Managed Prometheus is on. GCS FUSE CSI is available.
- Quota in `us-east4`: **L4 = 1**, T4/V100/P100/P4 = 1 each, **A100/H100 = 0**, **`GPUS_ALL_REGIONS` = 0** (this may block even the one L4 until it is raised), CPUs 200.
- `kubectl` is **blocked** from the laptop: the Bloomberg proxy breaks TLS verification for the API endpoint, and bypassing the proxy times out. This must be fixed before any in-cluster work (Phase 0).
- Account: `gcloud` is logged in as `dansun1981@gmail.com`; the kubectl context is `gke_kubeflow-dsun_us-east4_llm-serving`. Work context `ai-gateway-qa-01-ob` must never be touched by this project.

## Model choice (fits one 24 GB L4)
- **Primary:** `Qwen/Qwen3-8B` in FP8, or AWQ-int4 if FP8 is not supported on the L4 (Ada supports FP8). About 8–9 GB of weights leaves about 10 GB for KV cache at `--gpu-memory-utilization 0.90`, with `--max-model-len 8192`.
- **Fallback / cheap smoke test:** `Qwen/Qwen3-0.6B` or `Qwen3-1.7B`.
- The model is an overlay value, so a bigger model is a config change if quota is ever raised. The 35B overlay is kept as a documented, untested stub.

## Replica strategy (one GPU, but the router and autoscaler need many replicas)
1. **Real replica (1×):** one vLLM pod on the L4. This is the source of truth for per-replica numbers: tokens/s/user, tokens/s/GPU, TTFT, TPOT, prefix-cache hit rate, and the concurrency curve.
2. **Calibration:** E0 on the real replica fits a latency model: prefill time vs. uncached prompt tokens, decode time per token vs. batch size, and the saturation point.
3. **Emulated replicas (N×, CPU nodes):** a `vllm-emulator` server speaks the OpenAI streaming API and exposes the same `vllm:*` Prometheus metrics (queue depth, KV usage, prefix-cache hits) and OTel spans. It uses the calibrated model, an LRU prefix cache, and the same slot/queue behaviour as the simulator. Router, autoscaling, rollout, restart and failure experiments run against 4–8 of these through the **real** gateway, EPP, KEDA and probes.
4. **Optional stretch:** GPU time-slicing of the L4 (several small-model pods sharing the GPU) to get real multi-replica vLLM. Only if Autopilot allows it. Per-GPU throughput numbers from that mode are not comparable and are labelled as such.
5. Every results table says which replica type produced it (`real-L4` or `emulated`). Rollout and restart numbers for the single real replica show a full outage, because N=1. That is reported honestly and is not counted as the HA result.

## Repo layout
```
pyproject.toml, uv.lock, Makefile, README.md
router/            ring.py (VirtualNodeRouter), bounded.py (BoundedLoadRouter), hashing.py
sim/               workload.py, engine.py (discrete-event), report.py, sim1.py
epp-plugin/        Go module: bounded-load CH plugin + custom EPP main + Dockerfile + testdata/ (parity vectors)
emulator/          vllm_emulator.py (OpenAI streaming + vllm:* metrics + OTel), calibration.json, Dockerfile
tests/             test_ring.py, test_bounded.py, test_sim.py, test_emulator.py
deploy/            kustomize: base/ (LLMInferenceService, EPP config, KEDA, PDB),
                   overlays/l4-real (Qwen3-8B FP8), overlays/emulated (N CPU replicas),
                   overlays/qwen3-35b (untested stub)
platform/          helm values + install scripts: cert-manager, Gateway API + Inference Extension CRDs,
                   KServe (LLMInferenceService controller), KEDA, OTel collector, Tempo
bench/             loadgen.py (async streaming client), experiments/*.yaml, chaos.py, analyze.py
observability/     grafana dashboards (JSON), PrometheusRules (SLO burn), otel-collector config
scripts/           guard-context.sh, bootstrap.sh, teardown.sh
docs/              PLAN.md, RESULTS.md (baseline + experiment reports), RUNBOOK.md (rollout/rollback)
```

## Phase 1: Router and simulator (runs locally, no cluster)
**`router/ring.py`, `VirtualNodeRouter(vnodes=100, hash_fn=blake2b_64)`**
- `hash_fn` is deterministic. It is never Python's `hash()`, so runs are reproducible.
- The ring is a sorted list of `(pos, node)` with `bisect`.
- `add_node(node, weight)` inserts the positions `hash_fn(f"{node}#{i}")` for `i in range(vnodes*weight)`.
- `remove_node` deletes that node's positions.
- `route(key)` returns the first vnode clockwise from `hash_fn(key)`, wrapping around.
- `acquire(request_id, key)` returns `route(key)`. It records `request_id → node` and does `load[node] += 1`.
- `release(request_id)` pops the mapping and decrements the load only if that node is still a member.
- `load(node)`.

**`router/bounded.py`, `BoundedLoadRouter(VirtualNodeRouter, load_factor≥1)`**
- `route` is inherited unchanged.
- `acquire`:
  - `active = sum(load of current nodes) + 1`, `N = len(nodes)`, `cap = ceil(load_factor*active/N)`.
  - Walk clockwise from `route(key)`'s ring index, skipping vnodes of nodes already checked. Pick the first node with `load < cap`. One always exists, because the total load is below `N*cap`.
  - Record the node. A spill is when the chosen node ≠ `route(key)`.
- `remove_node`: drop the node's load from the totals. Its `request_id`s stay in the map, tagged as orphaned, so a later `release` is a safe no-op on the load.
- `ValueError` if `load_factor < 1`.

**`sim/` discrete-event simulator (heapq of arrival and finish events)**
- Replicas: `slots = 4*weight`, a FIFO queue, an LRU cache of `25*weight` keys. A hit takes 2 time units, a miss takes 8, and a miss inserts the key into the cache. A request counts as "good" if it finishes within 12 time units of arriving.
- The router owns all placement. A queued request is already acquired, so it counts toward load. `release` happens at finish.
- Workload, seeded:
  - One hot key gets 25% of traffic. The remaining 75% is Zipf (s≈1.1) over about 2,000 keys, from popular to rare.
  - Poisson arrivals at about 80% of the estimated cluster capacity. This is a CLI flag.
- Topology: r1–r4 start with weight 1. r2 is removed at request 8,000 and drains its in-flight and queued work. r5 joins cold at request 14,000.
- `make_router()` returns `BoundedLoadRouter(vnodes=100, load_factor=1.25)`.
- The report has one row per replica plus a total: `requests, hit%, spilled, p50, p99 latency, util%, max_queue`. It also prints **goodput**, the fraction of good requests. Output is a markdown table plus `results/sim1.json`.
- Comparison runs, which happen **after** the baseline is recorded:
  - plain `VirtualNodeRouter`, which gives the cache-only extreme
  - `load_factor` ∈ {1.0, 1.1, 1.25, 1.5, 2.0}
  - a key-movement count for the remove and add events, as a stability metric

**Tests (pytest)**
- Determinism.
- About 1/N of keys move on add or remove, and keys on unaffected nodes never move.
- At acquire time, the load on the chosen node stays within `cap`.
- Spill walks clockwise.
- Releasing after `remove_node` works and does not corrupt `active`.
- `load_factor < 1` is rejected.
- The sim conserves requests: completed = issued.

## Phase 0: Cluster access (blockers, in order)
1. ✅ gcloud installed; Python 3.12 and the corporate CA bundle configured; logged in as dansun1981@gmail.com.
2. ✅ `get-credentials` done; read-only inventory done (see "Constraints found").
3. **kubectl access:** find a working path through the proxy (check how `~/gke_inference` reaches its clusters: internal ingress/DNS endpoint, trusting the cluster CA for kubectl, or running kubectl from a VM or Cloud Shell inside GCP). Success means `kubectl get nodes` works.
4. **GPU quota:** request `GPUS_ALL_REGIONS ≥ 1` (and L4 ≥ 1, already granted in `us-east4`). Ask for L4 ×4 if the stretch goal of real multi-replica matters.
5. `scripts/guard-context.sh` aborts unless the context is `gke_kubeflow-dsun_us-east4_llm-serving`. Every Makefile target that touches the cluster calls it first.
6. An L4 node comes from a GPU ComputeClass or an Autopilot `nvidia-l4` nodeSelector, in a zone where the quota applies.

## Phase 2: Platform and serving
- **Platform**, using pinned versions via helm and kustomize:
  - cert-manager
  - Gateway API and Gateway API Inference Extension CRDs
  - a gateway implementation: the GKE Gateway controller, which supports InferencePool natively, with Envoy Gateway as a fallback
  - KServe with the LLMInferenceService controller (llm-d based)
  - KEDA
  - metrics via GKE Managed Prometheus (already on; PodMonitoring for vLLM, emulator and EPP) and the DCGM metrics GKE exposes for the L4
  - OTel collector, exporting to Cloud Trace (no extra storage to run)
- **`deploy/overlays/l4-real`:**
  - `model.uri: hf://Qwen/Qwen3-8B` (FP8) and a vLLM container
  - flags: `--enable-prefix-caching --max-num-seqs --max-model-len 8192 --gpu-memory-utilization 0.90 --otlp-traces-endpoint`
  - `router: {gateway, route, scheduler}`, where the EPP is the endpoint picker
  - The weights are pre-staged on GCS (GCS FUSE) or a PD snapshot, so a restart doesn't re-download. This is the biggest lever on recovery time.
- **`deploy/overlays/emulated`:** the same LLMInferenceService/InferencePool shape with N emulator pods on CPU nodes, so the gateway, EPP, probes and KEDA see the same interfaces.
- **Routing in the cluster:**
  - Baseline: the default EPP scorers, which are prefix-cache, queue and kv-utilization.
  - Then a **bounded-load consistent-hash EPP plugin** in Go, implementing the Phase 1 algorithm. How it plugs into the KServe data path is described in "Integrating the router into the KServe data path" below.
  - The two are compared under the same load, on emulated replicas. The Python router is the reference implementation and the plugin is cross-checked against it on recorded traces.
- **Autoscaling** with a KEDA ScaledObject on Prometheus:
  - metrics: `vllm:num_requests_waiting` per replica, with a guard on `vllm:kv_cache_usage_perc`
  - `minReplicas ≥ 2` for HA on the emulated overlay. `maxReplicas` is bounded by the GPU quota (1 for `l4-real`).
  - a long scale-down stabilization (about 10 min), because a cold start costs minutes
  - emulated replicas add a realistic startup delay (the measured model-load time of the real replica)
- **HA and reliability:**
  - replicas spread with topology spread across zones/nodes where quota allows
  - PDB `maxUnavailable: 1`
  - a startupProbe sized for model load; readiness checks that the model is actually loaded, liveness is lenient
  - `preStop` drain: fail readiness, the EPP stops picking the pod, wait for in-flight streams up to `terminationGracePeriodSeconds`
  - the gateway retries only on connect failure or 503 before the first byte, never mid-stream
  - EPP runs with 2 replicas

## Integrating the router into the KServe data path

**Where the router sits.** An LLMInferenceService (llm-d based) serves traffic like this:

```mermaid
flowchart LR
    C["Client / loadgen<br/>(traceparent, x-prefix-key)"]

    subgraph KS["KServe LLMInferenceService  (namespace: llm)"]
        direction LR
        GW["Gateway (Envoy)<br/>Gateway API"]
        RT["HTTPRoute"]
        IP["InferencePool<br/>(selects vLLM pods)"]

        subgraph EPP["Scheduler = custom EPP  (2 replicas)"]
            direction TB
            F["Filters<br/>health, KV-saturation"]
            BL["bounded-load-ch plugin<br/>ring + per-pod load<br/>route / acquire / release"]
            F --> BL
        end

        subgraph W["Workload: vLLM pods (prefix caching on)"]
            direction TB
            P1["pod A<br/>slots + KV cache"]
            P2["pod B<br/>slots + KV cache"]
            P3["pod C<br/>slots + KV cache"]
        end
    end

    OBS["Prometheus (GMP) / OTel → Cloud Trace"]

    C -->|"1. HTTPS request"| GW
    GW --> RT --> IP
    GW <-->|"2. ext_proc: headers + body"| EPP
    EPP -->|"3. chosen pod in header"| GW
    GW -->|"4. proxy + stream tokens"| P1
    P1 -.->|"5. response end → release"| EPP
    W -.->|"/metrics scrape<br/>queue, KV usage"| EPP
    IP -.->|"pod Ready / NotReady →<br/>add_node / remove_node"| BL
    W -.->|"vllm:* metrics, spans"| OBS
    EPP -.->|"router_* metrics, spans"| OBS
    GW -.->|"upstream timings, spans"| OBS
```

Lifecycle of one request, showing when `acquire` and `release` fire:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway (Envoy)
    participant E as EPP + bounded-load-ch
    participant V as vLLM pod (chosen)

    C->>G: POST /v1/chat/completions (stream)
    G->>E: ext_proc: headers + body
    E->>E: key = x-prefix-key or hash(prompt prefix)
    E->>E: filters, then route(key) → home pod
    E->>E: acquire(request_id, key): walk clockwise to first pod with load below cap
    E-->>G: target pod (home, or spill)
    G->>V: forward request
    V-->>G: stream tokens (TTFT, TPOT)
    G-->>C: stream tokens
    V-->>G: end of stream
    G->>E: ext_proc: response complete
    E->>E: release(request_id): load(pod) -= 1
    Note over E,V: Pod NotReady / Terminating triggers remove_node.<br/>In-flight requests on it still finish and release safely.
```

The EPP is the only component that chooses a replica. It sees the request body, so it can read the prompt, and it has the live pod set and metrics. So the router is a **plugin inside a custom EPP image**, referenced from the LLMInferenceService `router.scheduler` section. Envoy's built-in ring-hash is not used: it would bypass the EPP, and it can't see the prompt or vLLM queue state.

**How `BoundedLoadRouter` maps onto the EPP plugin framework** (Gateway API Inference Extension / llm-d scheduler):

| Router call | EPP hook | Detail |
|---|---|---|
| `add_node(node, weight)` | endpoint added / pod turns Ready | Sync from the pod set the EPP datastore already tracks. `weight=1` for identical replicas. |
| `remove_node(node)` | pod NotReady, Terminating, or deleted | Fires at the start of the `preStop` drain, so the ring stops sending new keys while in-flight streams finish. |
| `route(key)` | inside the picker | The key's home pod. Kept so spill can be reported. |
| `acquire(request_id, key)` | **Picker** (choose) + **PreRequest** (commit) | Candidates come from the earlier filters (health, saturation). The picker starts at `route(key)` and walks clockwise to the first candidate with `load < cap`. `request_id` is the Envoy/EPP request id. |
| `release(request_id)` | **ResponseComplete** (and on stream error/cancel) | Fires when the response stream ends, not at first byte, so a request holds its load for its whole decode. A timeout reaper releases leaked ids. |
| `load(node)` | in-memory counter per pod | Counts in-flight requests, running plus queued, as in the simulator. |

**Request key.** In order of preference:
1. the `x-prefix-key` header, if the client or an upstream filter sets it
2. a hash of the first K characters of the system prompt and leading messages, or the first N tokens, read from the parsed body
3. no key (empty or very short prompt): skip the hash path and fall back to the default queue/KV scorers

**Composing with the default scorers.** The scheduling profile is `filters (health, KV-saturation guard) → bounded-load picker`. The clockwise walk only considers pods that survived the filters, so an overloaded or unhealthy home pod spills the same way as one over its cap. A weighted-scorer variant (hash affinity score blended with the queue and KV scorers) is the E5 comparison arm.

**Illustrative config** (exact `apiVersion`, plugin type names, and fields follow the pinned EPP version, verified against the installed CRD once kubectl works):
```yaml
apiVersion: inference.networking.x-k8s.io/v1alpha1
kind: EndpointPickerConfig
plugins:
- {type: kv-saturation-filter, name: sat}
- type: bounded-load-ch
  name: blch
  parameters: {vnodes: 100, loadFactor: 1.25, keyHeader: x-prefix-key, keyFromPromptChars: 512, releaseTimeout: 10m}
schedulingProfiles:
- name: default
  plugins: [{pluginRef: sat}, {pluginRef: blch}]
```

**Wiring it into the LLMInferenceService:**
1. Build `epp-plugin/`: the upstream EPP `main` with `plugins.Register("bounded-load-ch", ...)`, packaged as an image in Artifact Registry.
2. Set `spec.router.scheduler.template` to the custom image, and mount the config above as a ConfigMap passed via the EPP `--config-file` flag. The `scheduler` field names are confirmed with `kubectl explain llminferenceservice.spec.router.scheduler` after Phase 0.
3. Keep the rest of the LLMInferenceService (`model`, `replicas`, `template`, gateway and route refs) identical between the default-EPP arm and the bounded-load arm, so only the scheduler image/config differs.
4. EPP runs with 2 replicas, each with its own in-memory load counters. See the open points below.

**Design points to get right:**
- **Hash parity.** Go uses `blake2b` (8-byte digest, via `golang.org/x/crypto/blake2b`), the same as the Python `hash64`, so a key lands on the same vnode in both. Shared test vectors (`epp-plugin/testdata/hash_vectors.json`) pin this.
- **Stable node identity.** Using the pod name as the node id means a replaced pod gets a new id, so its keys scatter to other pods. A stable replica identity (a StatefulSet-style ordinal, or an EPP-assigned slot id that a replacement pod inherits) would send the keys back to the same position, with a cold cache and no effect on the other pods. Whether the LLMInferenceService workload supports that is checked in Phase 2. If not, the pod-name approach is used and the extra key movement is measured in E1.
- **Two EPP replicas.** Ring placement is deterministic, so both agree on every key's home. The load counters only see each EPP's own share of traffic, so the `cap` is approximate. Mitigation: blend the vLLM-scraped `num_requests_running + waiting` into the load, with a measured staleness bound. E5 compares local-count and scraped-load variants.
- **Fail-open.** If the plugin errors, has an empty ring, or the key is missing, the EPP falls back to the default scorers rather than failing the request.
- **Observability.** The plugin exports `router_spill_total`, `router_home_hit_total`, `router_node_load`, `router_cap`, `router_ring_nodes`, and `router_key_moves_total` (keys whose home changed on a membership event). It adds an OTel span attribute for the chosen pod, the home pod, and whether the request spilled.

**Testing the plugin:**
- Go unit tests mirror `tests/` (cap, clockwise walk, release after removal).
- **Trace parity:** the EPP logs `(event, request_id, key, node)` for membership, acquire and release. A script replays that log through the Python `BoundedLoadRouter` and asserts identical node choices. The same replay runs against `sim1` traces.

## Phase 3: Rollouts with no spare GPUs
- Rolling update with `maxSurge: 0, maxUnavailable: 1`. Capacity drops to N-1 during the rollout, never below. On the single real replica this is a full outage by definition, and it is measured as such (recovery time = pod restart + model load + warmup).
- **In-place canary** (emulated replicas): update one replica, hold it for T minutes, and gate on SLO metrics (TTFT/TPOT p95, error rate, versus the other replicas). If the gate passes, continue one pod at a time. Otherwise roll back automatically. A script drives this; Argo Rollouts is optional.
- **Protecting goodput at N-1:**
  - InferenceObjective / criticality-based shedding at the EPP: sheddable traffic gets a fast 429 instead of blowing the latency of critical traffic
  - pre-pulled images and pre-staged weights to shorten the window
  - rollouts scheduled during low-traffic windows
- `docs/RUNBOOK.md` covers the rollout, rollback and failure playbooks.

## Phase 4: Baseline and experiments under sustained traffic
**Load generator, `bench/loadgen.py`:**
- an async OpenAI-compatible streaming client, run as a Job on a CPU node, not on the laptop
- the prompt mix mirrors the sim: a hot shared prefix at 25% plus Zipf prefixes, with configurable input and output lengths
- it injects W3C `traceparent` headers
- per request it records TTFT, TPOT, e2e time, tokens, status, the chosen pod (response header) and the trace id

**SLOs** (proposed for Qwen3-8B on L4, to be tightened or loosened after E0): TTFT p95 ≤ 1.0 s, TPOT p95 ≤ 60 ms, error rate < 0.5%. **Goodput** is the share of requests that meet both SLOs without an error.

| Exp | Replicas | What | Key outputs |
|---|---|---|---|
| E0 | real-L4 | Steady state: concurrency sweep 1/2/4/8/16/32/64, 10 min per level, 3 repeats. Also fits the emulator calibration. | tok/s/user, tok/s/GPU, TTFT, TPOT, p50/p95/p99, queue time, GPU util, KV usage, prefix hit rate, goodput |
| E0e | emulated | Same sweep on the emulator, to check it matches E0 within a stated tolerance | calibration error |
| E1 | emulated (+ real-L4 as an N=1 outage case) | Rolling update at about 70% load | SLO violations during the rollout, goodput dip, time to recover |
| E2 | emulated + real-L4 | Worker restart (`kubectl delete pod`) and vLLM process kill | errors, retries, how long the EPP takes to stop routing to the pod, cold-cache penalty, recovery time |
| E3 | emulated | Node drain / node loss | same as E2, plus reschedule time and model-load time |
| E4 | emulated | Autoscale ramp (2× step and back) | scale-up lag, SLO violations during the ramp, flapping |
| E5 | emulated | Router comparison: round-robin vs default EPP vs bounded-load CH (load_factor sweep) | hit rate, spill, imbalance, goodput |

**Tracing across the whole serving path:**
- OTel spans from the client, gateway (Envoy), EPP (scheduling decision and scores), and vLLM or the emulator (queue, prefill, decode)
- Prometheus metrics for:
  - routing latency
  - queue time (`vllm:request_queue_time_seconds`)
  - network and serialization (Envoy upstream timings)
  - preprocessing and tokenization
  - streaming (inter-token gaps)
  - health-check state changes
  - orchestration (pod lifecycle timestamps from kube events → recovery timeline)
- Grafana dashboards are committed. `bench/analyze.py` joins loadgen records, Prometheus and kube events into `docs/RESULTS.md`.

## Execution order and checkpoints
1. Phase 1: router, sim and tests. **Report the sim1 baseline to you** before trying any router tuning. This does not depend on the cluster.
2. Phase 0 blockers: kubectl path and `GPUS_ALL_REGIONS` quota. Confirm the model (Qwen3-8B FP8) once an L4 node can be scheduled.
3. Phase 2 with Qwen3-0.6B on the L4 as a smoke test, then Qwen3-8B. Then the emulator and the emulated overlay.
4. E0 baseline on the real L4 is recorded and committed, with the emulator calibration. Only after that come E1–E5 and the router/EPP plugin changes, each compared against the baseline.
5. `scripts/teardown.sh` scales the GPU pod to 0 between sessions to control cost.

## Verification
- `uv run pytest`: router invariants, sim conservation, emulator API/metrics shape.
- `go test ./epp-plugin/...` and the trace-parity replay (Go plugin log vs. Python reference): identical placements.
- `uv run python -m sim.sim1`: prints the per-replica table and goodput. The same seed must give identical output.
- Cluster:
  - `make guard` checks the context
  - `kubectl get llminferenceservice`: Ready
  - a curl through the gateway streams tokens from the real L4 replica
  - the trace for that request shows up in Cloud Trace with gateway → EPP → vLLM spans
  - KEDA scales the emulated pool up under the E4 ramp
- Each experiment writes raw JSON to `results/` and a summary to `docs/RESULTS.md`, labelled `real-L4` or `emulated`, so it can be reproduced from the Makefile target.
