# Plan: Reproducible LLM serving cluster (KServe LLMInferenceService + vLLM) with bounded-load consistent-hash routing

## Context
The repo `/Users/dsun20/github/llm-serving` is empty and has no commits. The goal is a small cluster that anyone can rebuild, serving a Qwen3 ~35B-class model on GKE (`llm-serving` cluster, project `kubeflow-dsun`). It has three parts:
1. A router that balances cache reuse, load, and stability. The algorithm is a VirtualNodeRouter plus a BoundedLoadRouter, checked in a discrete-event simulator (`sim1`, 20K requests).
2. A KServe LLMInferenceService running vLLM replicas behind a gateway and endpoint picker. Replicas autoscale on LLM metrics.
3. A repeatable baseline under sustained traffic, with end-to-end tracing, and experiments for rollouts, restarts and failures. GPUs are scarce, so there is **no surge or blue-green capacity**. Everything is tuned for **goodput**: the share of requests that meet the TTFT and TPOT SLOs without errors.

Environment facts found:
- `gcloud` is **not installed**.
- The current kubectl context is `ai-gateway-qa-01-ob`, a different cluster. **All scripts will refuse to run unless the context is the GKE `llm-serving` one.**
- `uv` has Python 3.12. `kubectl` and `helm` are present. `kind` is not needed.

## Repo layout
```
pyproject.toml, uv.lock, Makefile, README.md
router/            ring.py (VirtualNodeRouter), bounded.py (BoundedLoadRouter), hashing.py
sim/               workload.py, engine.py (discrete-event), report.py, sim1.py
tests/             test_ring.py, test_bounded.py, test_sim.py
deploy/            kustomize: base/ (LLMInferenceService, EPP config, KEDA, PDB),
                   overlays/dev-small (Qwen3-0.6B/8B), overlays/qwen3-35b (target)
platform/          helm values + install scripts: cert-manager, Gateway API + Inference Extension CRDs,
                   KServe (LLMInferenceService controller), KEDA, kube-prometheus-stack, OTel collector, Tempo
bench/             loadgen.py (async streaming client), experiments/*.yaml, chaos.py, analyze.py
observability/     grafana dashboards (JSON), PrometheusRules (SLO burn), otel-collector config
scripts/           guard-context.sh, bootstrap.sh, teardown.sh
docs/              RESULTS.md (baseline + experiment reports), RUNBOOK.md (rollout/rollback)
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

## Phase 0: Cluster access (needs you, done once)
1. Install the gcloud SDK (`brew install --cask google-cloud-sdk`). Then run `! gcloud auth login` as dansun1981@gmail.com and `gcloud config set project kubeflow-dsun`.
2. `gcloud container clusters get-credentials llm-serving --project kubeflow-dsun` creates the context `gke_kubeflow-dsun_<loc>_llm-serving`.
3. `scripts/guard-context.sh` aborts if the context does not match. Every Makefile target that touches the cluster calls it first, and the work context `ai-gateway-qa-01-ob` is never touched.
4. Read-only inventory:
   - node pools, GPU type and count, quota (`gcloud compute regions describe`)
   - whether the GKE Gateway API and Managed Prometheus are enabled

   This decides the model profile:
   - **Target:** Qwen3 ~35B-class (Qwen3-30B-A3B / Qwen3.5-35B-A3B) in **FP8**, on 1× H100/A100-80GB per replica, or TP=2 on 2× L4.
   - **dev-small:** Qwen3-8B (or 0.6B) on 1× L4, to validate the pipeline cheaply first.

## Phase 2: Platform and serving
- **Platform**, using pinned versions via helm and kustomize:
  - cert-manager
  - Gateway API and Gateway API Inference Extension CRDs
  - a gateway implementation: the GKE Gateway controller, which supports InferencePool natively, with Envoy Gateway as a fallback
  - KServe with the LLMInferenceService controller (llm-d based)
  - KEDA
  - kube-prometheus-stack with the DCGM exporter
  - OTel collector and Tempo, or Cloud Trace
- **`deploy/base/llminferenceservice.yaml`:**
  - `model.uri: hf://…` and a vLLM container
  - flags: `--enable-prefix-caching --max-num-seqs --gpu-memory-utilization 0.92 --otlp-traces-endpoint`
  - `router: {gateway, route, scheduler}`, where the EPP is the endpoint picker
  - The model weights are pre-staged on a Hyperdisk ML / GCS FUSE volume or an image-streaming cache, so a restart doesn't re-download about 35 GB. This is the biggest lever on recovery time.
- **Routing in the cluster:**
  - Baseline: the default EPP scorers, which are prefix-cache, queue and kv-utilization.
  - Then a **bounded-load consistent-hash EPP plugin** in Go, implementing the Phase 1 algorithm. The key is the hash of the first N prompt tokens or an `x-prefix-key` header.
  - The two are compared under the same load. The Python router is the reference implementation and the plugin is cross-checked against it on recorded traces.
- **Autoscaling** with a KEDA ScaledObject on Prometheus:
  - metrics: `vllm:num_requests_waiting` per replica, with a guard on `vllm:kv_cache_usage_perc`
  - `minReplicas ≥ 2` for HA, `maxReplicas` set to the GPU quota
  - a long scale-down stabilization (about 10 min), because a cold start costs minutes
  - the GPU node pool autoscaler, or NAP, adds nodes
- **HA and reliability:**
  - replicas spread with topology spread across zones/nodes where quota allows
  - PDB `maxUnavailable: 1`
  - a startupProbe sized for model load; readiness checks that the model is actually loaded, liveness is lenient
  - `preStop` drain: fail readiness, the EPP stops picking the pod, wait for in-flight streams up to `terminationGracePeriodSeconds`
  - the gateway retries only on connect failure or 503 before the first byte, never mid-stream
  - EPP runs with 2 replicas

## Phase 3: Rollouts with no spare GPUs
- Rolling update with `maxSurge: 0, maxUnavailable: 1`. Capacity drops to N-1 during the rollout, never below.
- **In-place canary:** update one replica, hold it for T minutes, and gate on SLO metrics (TTFT/TPOT p95, error rate, versus the other replicas). If the gate passes, continue one pod at a time. Otherwise roll back automatically. A script drives this; Argo Rollouts is optional.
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

**SLOs** (proposed, can be adjusted): TTFT p95 ≤ 1.0 s, TPOT p95 ≤ 60 ms, error rate < 0.5%. **Goodput** is the share of requests that meet both SLOs without an error.

| Exp | What | Key outputs |
|---|---|---|
| E0 | Steady state: concurrency sweep 1/4/16/32/64/128, 15 min per level, 3 repeats | tok/s/user, tok/s/GPU, TTFT, TPOT, p50/p95/p99, queue time, GPU util, KV usage, prefix hit rate, goodput |
| E1 | Rolling update at about 70% load | SLO violations during the rollout, goodput dip, time to recover |
| E2 | Worker restart (`kubectl delete pod`) and vLLM process kill | errors, retries, how long the EPP takes to stop routing to the pod, cold-cache penalty, recovery time |
| E3 | Node drain / GPU node loss | same as E2, plus reschedule and model-load time |
| E4 | Autoscale ramp (2× step and back) | scale-up lag, SLO violations during the ramp, flapping |
| E5 | Router comparison: round-robin vs default EPP vs bounded-load CH (load_factor sweep) | hit rate, spill, imbalance, goodput |

**Tracing across the whole serving path:**
- OTel spans from the client, gateway (Envoy), EPP (scheduling decision and scores), and vLLM (queue, prefill, decode)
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
1. Phase 1: router, sim and tests. **Report the sim1 baseline to you** before trying any router tuning.
2. Phase 0: needs your gcloud login. Inventory GPUs and quota, then confirm the model profile with you.
3. Phase 2 with dev-small, then E0 smoke at small scale. Then switch to the qwen3-35b overlay.
4. E0 baseline is recorded and committed. Only after that come E1–E5 and the router/EPP plugin changes, each compared against the baseline.
5. `scripts/teardown.sh` scales GPU replicas to 0 between sessions to control cost.

## Verification
- `uv run pytest`: router invariants and sim conservation.
- `uv run python -m sim.sim1`: prints the per-replica table and goodput. The same seed must give identical output.
- Cluster:
  - `make guard` checks the context
  - `kubectl get llminferenceservice`: Ready
  - a curl through the gateway streams tokens
  - the trace for that request shows up in Tempo/Cloud Trace with gateway → EPP → vLLM spans
  - KEDA scales up under the E4 ramp
- Each experiment writes raw JSON to `results/` and a summary to `docs/RESULTS.md`, so it can be reproduced from the Makefile target.
