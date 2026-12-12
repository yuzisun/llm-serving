# Plan: Reproducible vLLM serving cluster with this repo's router policy in a Gateway API EPP

> **Revision 5:** Use the Gateway API Inference Extension's InferencePool/protocol and an extensible EPP framework, with this repo's `VirtualNodeRouter` / `BoundedLoadRouter` algorithm implemented as the sole custom endpoint-selection policy. The gateway proxies streams; EPP hosts the policy. The maintained full EPP framework now lives in `llm-d/llm-d-router`, so reusing that framework is an explicit dependency, not adoption of its stock routing policy or the full llm-d serving stack. Keep the **1× L4 GPU** target and all validation, benchmarking, controller-ownership, and GPU-teardown gates.

## Context
The repo `/Users/dsun20/github/llm-serving` holds only this plan. The goal is a small cluster that anyone can rebuild, serving a small Qwen3 model with vLLM on GKE (`llm-serving`, `us-east4`, project `kubeflow-dsun`). It has three parts:
1. A repository-owned routing policy that balances cache reuse, load, and stability. Python `VirtualNodeRouter` and `BoundedLoadRouter` define the reference algorithm and discrete-event simulator (`sim1`, 20K requests). A native Go EPP plugin in this repo implements the same algorithm, verified by hash vectors and per-instance trace parity. It does not directly import the Python implementation.
2. vLLM workers managed by KServe where compatible, with Kubernetes endpoint discovery and LLM-metric autoscaling. The gateway uses the custom EPP's decision to select a worker. The request path is `client → gateway → chosen worker`, with a scheduling call from the gateway to `EPP framework + repo plugin`.
3. A repeatable baseline under sustained traffic, with end-to-end tracing, and experiments for rollouts, restarts and failures. GPUs are scarce, so there is **no surge or blue-green capacity**. Everything is tuned for **goodput**: successful requests meeting per-request TTFT and TPOT thresholds, reported both as a share of all offered requests and as requests/s. Aggregate percentile SLOs are assessed separately.

## Constraints found (read-only inventory, 2026-12-12)
- Cluster `llm-serving`, `us-east4` (zones a/b/c), GKE 1.37.1, default compute class `autopilot`, node auto-provisioning on spot `ek-standard-8` CPU nodes, 1 node, **no GPU node pool**. Managed Prometheus is on. GCS FUSE CSI is available.
- Quota in `us-east4`: **L4 = 1**, T4/V100/P100/P4 = 1 each, **A100/H100 = 0**, **`GPUS_ALL_REGIONS` = 0** (this may block even the one L4 until it is raised), CPUs 200.
- `kubectl` is **blocked** from the laptop: the Bloomberg proxy breaks TLS verification for the API endpoint, and bypassing the proxy times out. This must be fixed before any in-cluster work (Phase 0).
- Account: `gcloud` is logged in as `dansun1981@gmail.com`; the kubectl context is `gke_kubeflow-dsun_us-east4_llm-serving`. Work context `ai-gateway-qa-01-ob` must never be touched by this project.

## Model choice (target: one 24 GB L4; fit must be measured)
- **Primary:** Qwen3-8B using a verified, prequantized FP8 checkpoint and a pinned vLLM version with compatible L4 kernels. The ordinary `hf://Qwen/Qwen3-8B` checkpoint is not an FP8 artifact; Ada's FP8 hardware support alone does not convert its weights or establish loader/kernel compatibility. A verified AWQ-int4 checkpoint is the fallback if FP8 loading or performance fails acceptance.
- Before the 8B deployment, record the exact checkpoint URI, immutable revision/checksums, quantization metadata, tokenizer/chat-template revision, image digest, weight dtype, KV-cache dtype, and complete launch arguments in `deploy/model-lock.yaml`. Any runtime quantization alternative needs its own explicit flags and memory/startup validation before replacing the prequantized path.
- **Memory-fit gate:** roughly 8–9 GB of FP8 weights is an estimate, not a measured KV budget. Record peak startup memory, steady-state weights/runtime/CUDA-graph overhead, and vLLM's usable KV blocks at `--gpu-memory-utilization 0.90`. Demonstrate startup, an 8192-token total-context request, and the chosen concurrent workload without OOM or silent context truncation. Set `--max-num-seqs` from those measurements. If fit fails, explicitly lower context/concurrency or select the fallback and repeat the gate.
- **Fallback / cheap smoke test:** `Qwen/Qwen3-0.6B` or `Qwen3-1.7B`.
- The model is an overlay value, so a bigger model is a config change if quota is ever raised. The 35B overlay is kept as a documented, untested stub.

## Replica strategy (one GPU, but the router and autoscaler need many replicas)
1. **Real replica (1×):** one vLLM pod on the L4. This is the source of truth for per-replica numbers: tokens/s/user, tokens/s/GPU, TTFT, TPOT, prefix-cache hit rate, and the concurrency curve.
2. **Calibration:** E0 includes independent variations in input length, output length, actual shared-prefix length, warm/cold cache state, concurrency, and arrival rate. Use targeted combinations of input lengths 128/1024/4096, output lengths 32/128/512, and prefix overlap 0/50/90%, rather than a full Cartesian product. Fit prefill cost against uncached tokens, decode cost against active sequences and context length, prefill/decode interference, KV pressure, and the saturation point. Reserve workload combinations and seeds for held-out validation before fitting.
3. **Emulated replicas (N×, CPU nodes):** a `vllm-emulator` server speaks the OpenAI streaming API and exposes the pinned vLLM metric names/units (queue depth, KV usage, prefix-cache hits) and OTel spans. Its cache is bounded in token blocks with nested-prefix reuse and eviction; startup, batching, queueing, and shared KV capacity use measured approximations. Phase 1's whole-key LRU and fixed slots remain a toy algorithm model, not the emulator's validation target. Experiments use 4–8 emulators through the **real** gateway, custom EPP, KEDA and probes.
4. **Optional stretch:** GPU time-slicing of the L4 (several small-model pods sharing the GPU) to get real multi-replica vLLM. Only if Autopilot allows it. Per-GPU throughput numbers from that mode are not comparable and are labelled as such.
5. Every results table says which replica type produced it (`real-L4` or `emulated`). Rollout and restart numbers for the single real replica show a full outage, because N=1. That is reported honestly and is not counted as the HA result.
6. **Emulator acceptance:** before fitting, freeze a validation manifest and tolerances. Initial targets on held-out workloads are median and p95 TTFT/TPOT error ≤20%, saturated throughput error ≤15%, and cached-token-fraction error ≤10 percentage points. Report errors by workload regime, including cold starts and overload, rather than only an overall average. Record the measured startup-time distribution instead of a single fixed delay.
7. **Limits on conclusions:** E0e must pass before emulated performance results support E1–E5 conclusions. E5 also varies calibrated parameters across their measured uncertainty ranges; report routing rankings as inconclusive if they change materially. Passing API/metrics tests is insufficient validation. Emulator results establish behavior under the validated model and infrastructure, not real multi-GPU performance or hardware HA.

## Repo layout
```
pyproject.toml, uv.lock, Makefile, README.md
router/            ring.py (VirtualNodeRouter), bounded.py (BoundedLoadRouter), hashing.py
sim/               workload.py, engine.py (discrete-event), report.py, sim1.py
epp-plugin/        Go module: repo-owned router algorithm + framework adapter + custom EPP main,
                   Dockerfile, testdata/ (hash and trace-parity vectors)
emulator/          vllm_emulator.py (OpenAI streaming + vllm:* metrics + OTel), calibration.json, Dockerfile
tests/             test_ring.py, test_bounded.py, test_sim.py, test_emulator.py, replay.py
deploy/            kustomize: base/ (custom EPP image/config, InferencePool/HTTPRoute, workers, KEDA, PDB),
                   overlays/l4-real (Qwen3-8B FP8), overlays/emulated (N CPU replicas),
                   overlays/qwen3-35b (untested stub), optional KServe worker integration,
                   model-lock.yaml
platform/          helm values + install scripts: cert-manager, Gateway API + InferencePool CRDs,
                   compatible gateway, KServe where supported, KEDA, OTel collector, versions.yaml
bench/             loadgen.py (async streaming client), experiments/*.yaml, chaos.py, analyze.py
observability/     grafana dashboards (JSON), PrometheusRules (SLO burn), otel-collector config
scripts/           guard-context.sh, bootstrap.sh, teardown.sh
docs/              PLAN.md, COMPATIBILITY.md (version matrix + gate evidence),
                   RESULTS.md (baseline + experiment reports), RUNBOOK.md (rollout/rollback/teardown)
```

## Phase 1: Router and simulator (runs locally, no cluster)
**`router/ring.py`, `VirtualNodeRouter(vnodes=100, hash_fn=blake2b_64)`**
- `hash_fn` is deterministic. It is never Python's `hash()`, so runs are reproducible.
- The ring is a sorted list of `(pos, node)` with `bisect`.
- `add_node(node, weight)` inserts the positions `hash_fn(f"{node}#{i}")` for `i in range(vnodes*weight)`.
- `remove_node` deletes that node's positions.
- `route(key)` returns the first vnode clockwise from `hash_fn(key)`, wrapping around.
- `acquire(request_id, key)` returns `route(key)`. It records `request_id → (node, membership_generation)` and does `load[node] += 1`. Duplicate acquisition of the same attempt id is idempotent; retain terminal tombstones for the maximum callback/retry lifetime so late callbacks cannot resurrect finished reservations.
- `release(request_id)` pops the mapping and decrements the load only if that membership generation is still current. Duplicate release is a no-op, including after removal and re-addition of the same node id.
- `load(node)`.

**`router/bounded.py`, `BoundedLoadRouter(VirtualNodeRouter, load_factor≥1)`**
- `route` is inherited unchanged.
- `acquire`:
  - Accept an optional eligible-node set `C`; by default it is all current members. Intersect it with current membership, then freeze membership, eligibility, and loads for one atomic admission. The initial bounded-load policy supports equal-capacity nodes (`weight=1`); heterogeneous capacity needs a separately specified weighted cap.
  - If `C` is empty, return a typed `NoEligibleEndpoint` result without acquiring. Otherwise `active_C = sum(load[node] for node in C) + 1`, `cap = ceil(load_factor*active_C/len(C))`. Ineligible nodes remain on the home ring but do not enter this cap calculation.
  - Walk clockwise from `route(key)`'s ring index, skipping ineligible nodes and vnodes of nodes already checked. Pick the first candidate with `load < cap`. A candidate exists for exact nonnegative integer counters on this frozen eligible set because `sum(load over C) < len(C)*cap`. A cap computed over the full ring does not provide that guarantee after filtering.
  - Selection, mapping insertion, and load increment form one critical section. The EPP picker reserves before returning a destination; any later PreRequest hook confirms without incrementing again. Failed scheduling/dispatch and terminal stream callbacks release exactly once. Do not hold the admission lock across network I/O. A spill is when the chosen node ≠ `route(key)`.
- `remove_node`: drop the node's load from the totals. Its `request_id`s stay in the map, tagged as orphaned, so a later `release` is a safe no-op on the load.
- `ValueError` if `load_factor < 1`.
- The cap is an **admission-time** bound on the selected node. Completion or eligibility changes can lower the next cap below existing loads; it is not a permanent invariant and does not imply a global bound across independent EPP processes.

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
- With N equal-weight nodes before the event, about 1/(N+1) of keys move on add and 1/N on remove. Added-node moves go only to the new node; removed-node moves come only from the removed node. Use a fixed large key corpus and statistical tolerances.
- At acquire time, the load on the chosen node stays within `cap` for the frozen eligible set.
- Spill walks clockwise.
- Filter regression at `load_factor=1.25`: with full-ring loads `[4, 0, 0, 0]` and only the first node eligible, the eligible-set cap permits admission; a full-ring cap of 2 would leave no candidate. An empty eligible set returns `NoEligibleEndpoint` without changing counters.
- Duplicate acquire/release, aborted placement, concurrent acquisitions, and release after remove/re-add preserve counters and membership generations.
- `load_factor < 1` is rejected.
- The sim conserves requests: completed = issued.

## Phase 0: Cluster access (blockers, in order)
1. ✅ gcloud installed; Python 3.12 and the corporate CA bundle configured; logged in as dansun1981@gmail.com.
2. ✅ `get-credentials` done; read-only inventory done (see "Constraints found").
3. **kubectl access:** find a working path through the proxy (check how `~/gke_inference` reaches its clusters: internal ingress/DNS endpoint, trusting the cluster CA for kubectl, or running kubectl from a VM or Cloud Shell inside GCP). Success means `kubectl get nodes` works.
4. **GPU quota:** request `GPUS_ALL_REGIONS ≥ 1` (and L4 ≥ 1, already granted in `us-east4`). Ask for L4 ×4 if the stretch goal of real multi-replica matters.
5. `scripts/guard-context.sh` aborts unless the context is `gke_kubeflow-dsun_us-east4_llm-serving`. Every Makefile target that touches the cluster calls it first.
6. An L4 node comes from a GPU ComputeClass or an Autopilot `nvidia-l4` nodeSelector, in a zone where the quota applies.

## Phase 2a: EPP integration and lifecycle gate (CPU-first)

- Pin the Gateway API, InferencePool API, EPP framework/module, custom EPP image, gateway, KEDA, vLLM, and optional KServe controller versions in `platform/versions.yaml`. Record the exact upstream repositories, releases/commits, config schema, and supported controller fields in `docs/COMPATIBILITY.md`.
- **Framework versus policy:** Gateway API Inference Extension defines InferencePool and the endpoint-picker protocol; the maintained full EPP plugin framework is now hosted in `llm-d/llm-d-router`. We explicitly reuse its framework/runtime while configuring the repo-owned picker as the final endpoint selector. We do not deploy the full llm-d serving/disaggregation stack or use its stock selection policy. Framework admission/queueing behavior is recorded and held constant across policy comparisons.
- **Upstream evidence checked 2026-12-12:** [GIE migration notice](https://github.com/kubernetes-sigs/gateway-api-inference-extension#new), [out-of-tree plugin guide](https://github.com/llm-d/llm-d-router/blob/main/docs/plugins-vs-builtins.md#registering-out-of-tree-plugins), [scheduling interfaces](https://github.com/llm-d/llm-d-router/blob/main/pkg/epp/framework/interface/scheduling/plugins.go), and [request lifecycle interfaces](https://github.com/llm-d/llm-d-router/blob/main/pkg/epp/framework/interface/requesthandling/plugins.go). These describe current upstream source, not an accepted deployment version. GIE's lightweight EPP is a conformance reference, not assumed to provide the full plugin framework. A future requirement for zero llm-d code would require a different framework or our own protocol-compatible EPP, not just a profile change.
- On CPU streaming workers, prove `HTTPRoute → InferencePool → custom EPP selection → chosen worker` with the selected gateway. The gateway owns HTTP/SSE proxying and backpressure; the EPP receives ext_proc scheduling/lifecycle events. Verify request-body access, `traceparent`, chosen-pod response headers, and stream delivery without full-response buffering. Configure compatible body-processing modes and idle/total deadlines.
- Build a minimal custom Go EPP binary with an out-of-tree test plugin. Verify registration and explicit activation of the custom picker. Dump the resolved profile to prove no stock scorer/picker or extra scheduling profile changes its decision. The current `Picker.Pick(ctx, scoredEndpoints)` interface does not receive the request directly: prove a request-scoped key/attempt-id handoff or request-aware profile adapter; never bridge concurrent requests through a shared mutable "current request" field.
- Prove endpoint discovery, Pod UID identity, Ready/terminating filtering, initial synchronization, watch reconnect/relist, and removal propagation using the framework's datastore. Confirm request-scoped candidate snapshots are copied into owned identities rather than retaining framework-reused endpoint objects.
- Demonstrate that reservations survive response headers/first token and are released on final stream termination. Current upstream exposes `PreRequest`, `ResponseBodyProcessor` with `EndOfStream`/`TerminationCause`, and `RequestAbandoned` for applicable early state. Wire the pinned equivalents and exercise successful EOS, connect failure, 503, post-pick/pre-dispatch abort, mid-stream reset, client cancellation, deadline expiry, duplicate notifications, and EPP restart. Verify cleanup reaches the EPP process owning the reservation. A nominal "ResponseComplete" extension-point label alone is not lifecycle proof.
- Configure state retention/liveness for the full request deadline. A framework scratch-state janitor must not evict live reservations before a long stream ends. Gateway-enforced cancellation and verified terminal cleanup are required; an arbitrary release timer cannot replace them.
- **KServe boundary:** prefer LLMInferenceService worker lifecycle plus a supported custom scheduler image/config referencing this repo's EPP. Verify it does not restore a stock scheduler/profile. If unsupported, use a plain worker Deployment with a separately managed InferencePool/custom EPP; preserve the same gateway/EPP path.
- Verify the selected worker owner's scale subresource, zero-replica behavior, and staged-rollout mechanism. KEDA targets a plain Deployment directly or a supported KServe parent scale interface; no competing writes to a reconciled child.
- **Exit:** commit version/provenance evidence, minimal manifests, lifecycle/discovery results, resolved custom scheduling profile, and the controller decision before GPU deployment or performance experiments.

## Phase 2b: Platform and serving

- **Platform**, using pinned versions via helm and kustomize:
  - cert-manager, Gateway API and InferencePool CRDs
  - a gateway with verified InferencePool/ext_proc and streaming support; prefer GKE Gateway only after the gate, otherwise validate Envoy Gateway
  - the KServe LLMInferenceService controller where custom EPP ownership is supported
  - custom EPP image built from this repo's plugin plus the pinned framework dependency
  - KEDA, GKE Managed Prometheus PodMonitoring for vLLM/emulator/EPP, available L4 DCGM metrics, and an OTel collector exporting to Cloud Trace
- **`deploy/overlays/l4-real`:**
  - model location is the verified quantized checkpoint from `deploy/model-lock.yaml`, staged at an immutable revision, with the pinned vLLM image
  - flags include `--enable-prefix-caching --max-num-seqs <measured-limit> --max-model-len 8192 --gpu-memory-utilization 0.90 --otlp-traces-endpoint <collector>` plus validated quantization/KV-dtype settings; store fully resolved arguments
  - the HTTPRoute references the worker InferencePool, whose endpoint-picker reference points to the custom EPP; the gateway forwards to its chosen worker
  - weights are pre-staged on GCS (GCS FUSE) or a PD snapshot to avoid a download on every restart
- **`deploy/overlays/emulated`:** the same gateway, InferencePool, custom EPP, probes, and worker-management shape, replacing vLLM workers with N CPU emulator pods.
- **Routing in the cluster:**
  - baseline: the repo's `BoundedLoadRouter(vnodes=100, load_factor=1.25)` algorithm in the custom EPP plugin, before tuning
  - comparison policies owned by this repo: plain `VirtualNodeRouter`, round-robin, and the bounded-load factor sweep
  - all arms use the same framework image, gateway behavior, filters, discovery, lifecycle accounting, and two-EPP topology; only the selected repo policy/configuration changes
- **Autoscaling**, initially only for the emulated overlay:
  - KEDA/HPA writes to the supported worker scale target selected in Phase 2a. Do not scale a child Deployment while KServe independently restores its replicas. Steady-state manifests must not keep resetting the live autoscaler's count.
  - Use total running + waiting requests across Ready selected workers, deduplicated by namespace/pod, with a per-replica target `C_slo` from E0's SLO-compliant concurrency curve. Commit exact PromQL/labels. Return one scalar with KEDA `AverageValue` threshold `C_slo`, so desired replicas track total outstanding requests divided by the target, subject to bounds. Waiting-only depth remains a diagnostic.
  - KV utilization is an **admission filter and alert**, not a second scaling trigger or AND gate. A later KV-trigger experiment must test KEDA/HPA's maximum-of-desired-replicas semantics explicitly.
  - Verify GMP endpoint and Workload Identity/IAM authentication. Record ingestion/polling/decision lag and freeze a freshness limit before E4. Missing/stale/partial metrics are errors, not zero demand. Test series loss, authentication failure, and empty results. After three consecutive scaler failures, use a verified fallback of 8 emulated workers and alert; verify normal-scaling recovery.
  - `minReplicas=2`, `maxReplicas=8` for emulated workers; one fixed worker and no worker HPA on real-L4. EPP remains at two fixed replicas across comparisons.
  - Start with about 10 min scale-down stabilization; record polling/scale-up settings. Sample emulated startup delays from the real model-load distribution and validate through E4.
- **HA and reliability:**
  - require at least two worker nodes, with enforced node spread for workers and EPP replicas; add zone spread where possible. The inventoried single spot CPU node does not provide HA
  - worker/EPP PDBs with `maxUnavailable: 1`, startup/readiness probes for model load or datastore synchronization, and lenient liveness
  - worker drain fails readiness, allows measured endpoint/EPP propagation time, then drains streams within its termination grace; verify arrivals during propagation
  - EPP shutdown fails readiness and drains ext_proc sessions so active requests retain lifecycle accounting where supported; test gateway reconnection and interrupted streams
  - use one verified retry owner: ingress and EPP integration must not independently retry the same attempt. Allow only bounded, recorded connect-failure or explicit retryable-503 retries before response bytes; never retry mid-stream. If the gateway cannot expose a distinct attempt lifecycle, disable transparent retries for baseline experiments

## Repo-owned routing policy inside the EPP framework

**Architecture boundary:** the gateway proxies tokens; the EPP framework supplies protocol handling, discovery, request lifecycle, and scheduling extension points; this repo's plugin supplies the ring, eligible-set cap, final endpoint selection, and reservation state. A separate Python streaming proxy is not required. Python is the reference/simulator, and Go is the native serving implementation of the same repo-owned algorithm.

```mermaid
flowchart LR
    C["Client / loadgen<br/>(traceparent, x-prefix-key)"]
    GW["Gateway<br/>HTTPRoute → InferencePool"]
    subgraph E["Custom EPP (2 replicas)"]
        FW["Pinned EPP framework<br/>ext_proc + datastore + lifecycle"]
        BL["Repo plugin<br/>VirtualNodeRouter / BoundedLoadRouter<br/>atomic select + reserve + release"]
        FW --> BL
    end
    W["Workers: vLLM or emulator<br/>prefix caching + metrics"]
    K["Worker lifecycle owner<br/>KServe where compatible, else Deployment"]
    OBS["GMP / OTel → Cloud Trace"]

    C <-->|"HTTPS / SSE"| GW
    GW <-->|"scheduling + stream lifecycle"| FW
    GW <-->|"direct request + token stream"| W
    W -.->|"endpoint state + metrics"| FW
    K -.->|"create / scale / replace workers"| W
    E -.->|"policy and framework metrics / spans"| OBS
    W -.->|"worker metrics / spans"| OBS
    GW -.->|"gateway timings / spans"| OBS
```

Lifecycle of one request, subject to the Phase 2a runtime proof:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant E as EPP framework
    participant R as Repo policy plugin
    participant V as Chosen worker

    C->>G: POST /v1/chat/completions (stream)
    G->>E: ext_proc request metadata/body
    E->>R: request-scoped key + filtered candidates
    R->>R: atomic acquire(attempt_id, key, eligible)
    R-->>E: chosen endpoint + reservation
    E-->>G: selected worker
    G->>V: forward request
    V-->>G: stream tokens
    G-->>C: stream tokens
    G->>E: stream termination or verified abort
    E->>R: final lifecycle callback
    R->>R: idempotent release(attempt_id)
    Note over E,R: First-byte callbacks do not release.<br/>Pre-dispatch abort and cancellation clean up reservations too.
```

**Plugin contract** (pin exact interfaces in Phase 2a):

| Router operation | EPP integration |
|---|---|
| Add/remove endpoint | Sync Pod UID-backed node identities from the framework datastore. Copy identifiers and membership generations; remove eligibility on observed NotReady/terminating/deleted state. |
| Extract request key | A request-data producer/adapter reads `x-prefix-key`, otherwise a deterministic hash of configured leading prompt/messages (initially 512 characters). Pass key/attempt id to the final picker through a verified request-scoped mechanism. |
| `acquire(attempt_id, key, C)` | The repo-owned final Picker selects and reserves atomically over the eligible-set cap. A subsequent PreRequest confirms without incrementing again. Only one active selection profile is allowed initially; no shadow picks that reserve without dispatch. |
| `release(attempt_id)` | Use the pinned terminal-body/abort callbacks, such as `ResponseBodyProcessor` when `EndOfStream=true`, including verified cancel/error handling. Release applicable pre-dispatch state through the supported abandonment/abort path. Duplicate notifications are safe. |
| Deadline/state retention | Enforce a 10 min maximum request duration at the gateway; verify cancellation cleanup and initial 30 s cleanup grace. Keep live reservation state until terminal cleanup; do not let a scratch-state TTL or watchdog silently free an active stream. |
| No key | Repo least-outstanding fallback among eligible workers below the local cap, with deterministic ties and the same atomic reservation/release lifecycle. |
| No eligible worker | Fast 429 for saturation or required metric unavailability, or 503 for no healthy backend; record reason and count against offered-load goodput. Do not broaden the candidate set or let a stock picker override the result. |
| Internal policy failure | Recorded 503; no silent fallback to another endpoint-selection policy. |

**Configuration and build:**

- Compile the repo-owned Go plugin into a custom EPP binary using the pinned framework's documented out-of-tree registration API. Reference the plugin in a single scheduling profile. EndpointPickerConfig is an implementation-specific configuration document, not a standardized InferencePool policy API or necessarily a Kubernetes CRD.
- Set the custom image/config through supported KServe scheduler fields, or manage EPP separately with its Service referenced by InferencePool. The exact CRD versions/fields and framework config schema are Phase 2a outputs.
- Health/non-termination is mandatory. Apply the KV guard using fresh metrics; freeze metric age/thresholds from the pilot. Missing/stale KV data excludes an endpoint when the guard is enabled; health-only smoke tests are explicit and recorded.
- Configure only the required framework filters/producers and this repo's final picker. Record implicit builtins/admission behavior; verify config resolution and decision traces rather than assuming an empty scorer list disables every stock behavior.

**Implementation parity and guarantees:**

- The native EPP plugin is Go, so the Python classes are a reference, not directly loadable plugins. Maintain deterministic BLAKE2b-64 digest/encoding/byte-order vectors and per-instance decision traces across both implementations. Calling Python over RPC would be a separate design with latency/availability costs, not an implicit part of this plan.
- EPP instances agree on key homes only for identical node/weight sets. Use Pod UIDs initially; optional stable slots require proven ownership. Measure membership convergence and replacement key movement in E1.
- The cap uses **local counters only**. Scraped worker-global metrics feed eligibility/diagnostics and are never added to local counters. There is **no exact cluster-wide cap** across independent EPP instances. Report per-instance traffic skew, worker-global load, metric/membership staleness, and restart accounting resets. A synchronized/mixed-counter policy needs a separate specification and validation.
- Export `router_spill_total`, `router_home_hit_total`, `router_node_load`, `router_cap`, `router_ring_nodes`, `router_key_moves_total`, rejections, abort rollbacks, cleanup failures, retries, and counter resets by reason. Label local cap/load by EPP process generation; measure key movement over a fixed probe corpus. Spans include repo policy, chosen/home worker, spill, EPP instance, and attempt id.

**Verification:**

- Python and Go tests cover identical eligible-set cap, atomic admission, idempotency, and membership-generation cases; run the Go race detector. Framework-adapter tests cover request-state isolation and post-pick aborts, not only the pure ring implementation.
- Serialize events per EPP process generation with attempt/logical request ids, exact routing hash, membership generations, eligible snapshot, policy, reserve/release/reset, and chosen/home endpoints. Replay hashes directly through Python and require identical choices/counter transitions for the same local history. Different EPP histories are not merged into an exact global reference. Comparison-policy occupancy remains replayable without claiming the bounded-load guarantee for those arms.
- Cluster tests prove the gateway honors the repo plugin's endpoint decision and excludes unready/terminating workers. Drain a steady run to zero reservations; separately kill EPP and measure interrupted sessions, gateway convergence, and restart-related global-load error. These lifecycle tests cannot be replaced by deterministic replay.

## Phase 3: Rollouts with no spare GPUs
- Rolling update with the controller-supported equivalent of `maxSurge: 0, maxUnavailable: 1`. With fixed N and no concurrent disruptions, the rollout controller should retain at least N-1 Ready workers; this is not a guarantee against node loss, crashes, autoscaler changes, or application stalls. PDBs do not enforce Deployment rollout budgets. On the single real replica this is a full outage, measured as pod restart + model load + warmup.
- **Controller ownership:** freeze autoscaling at the recorded N for E1 through its supported control surface, restore it afterward, and verify the selected worker owner does not undo the rollout driver's state. E4 tests autoscaling separately. Do not patch child workloads behind a reconciling parent.
- **Gated in-place canary** (emulated replicas): choose a supported partition/pause mechanism or a compatible rollout controller in Phase 2a. Before calling it a canary, prove it holds at exactly one updated replica for 5 min with no surge despite normal reconciliations. A script that changes a Deployment template and observes it is insufficient; a normal rolling Deployment continues automatically. If no compatible mechanism exists, record the canary as unsupported and limit E1 to ordinary rolling updates until a validated mechanism is available.
- Freeze the canary hold duration, minimum sample count, and absolute SLO/regression thresholds in the experiment manifest before running it. Compare matched prompt/length/cache-state cohorts and include the initial cold-cache window. On failure, stop advancement and invoke the verified rollback mechanism, including its own no-surge capacity/recovery measurements.
- **Protecting goodput at N-1:**
  - repo EPP admission plugin: a configured request-priority policy sheds eligible lower-priority traffic with a fast 429 before dispatch when the measured safe worker-capacity budget is exhausted; define and test this separately from the relative balancing cap and framework flow control
  - pre-pulled images and pre-staged weights to shorten the window
  - rollouts scheduled during low-traffic windows
- `docs/RUNBOOK.md` covers controller ownership, rollout holds, rollback, failure playbooks, and autoscaler restoration.

## Phase 4: Baseline and experiments under sustained traffic
**Load generator, `bench/loadgen.py`:**
- an async OpenAI-compatible streaming client, run as a Job on a CPU node, not on the laptop
- the prompt mix mirrors the sim: a hot shared prefix at 25% plus Zipf prefixes, with configurable input and output lengths. Shared prefixes must be identical token sequences after applying the pinned tokenizer/chat template, not merely identical routing headers. Fix and record Qwen thinking mode and generation parameters
- E1–E5 use an **open-loop**, seeded arrival schedule independent of completion (Poisson by default). E0's concurrency sweep is explicitly closed-loop and is supplemented by open-loop rate sweeps around the measured saturation point. For router comparisons, replay the same arrival/prompt traces at the same absolute offered request rates, with matched starting cache state; do not retune offered load separately for each router
- record every scheduled logical request, scheduled arrival, actual dispatch, first generated content/reasoning delta, last generated delta, completion, attempt ids, retry history, deadline, and final outcome. Keep CPU/memory/connection capacity sufficient for the target offered rate; report dispatch lag and invalidate performance runs that exceed the predeclared generator-lag budget (initially p99 ≤1% of the TTFT threshold)
- it injects W3C `traceparent` headers
- per request it records token usage, TTFT, TPOT, e2e time, status, chosen pod (response header), and trace id. Streaming SSE chunks can contain zero or multiple tokens; use validated completion-token usage for counts, not chunk counts. Record inter-chunk gaps separately from token timing
- retries do not create new offered logical requests or reset latency clocks. Stop new arrivals at the observation-window boundary, then wait for every scheduled request to complete or reach its enforced deadline; do not drop slow tail requests from the results

**Metric and SLO contract:**
- Proposed aggregate SLOs for Qwen3-8B on L4 are TTFT p95 ≤1.0 s, per-request TPOT p95 ≤60 ms, and error rate <0.5%. E0 may set revised thresholds, which are frozen before E0e and E1–E5; do not move them per router or after observing experiment results.
- Per-request TTFT is time from scheduled arrival to the first nonempty generated content/reasoning delta; also report send-to-first-token time and dispatch lag separately. Headers, role-only deltas, and keepalives do not count. Retry delay remains included. Per-request TPOT is `(last_generated_delta_time - first_generated_delta_time) / (generated_tokens - 1)`, an average per request, not a percentile of individual token gaps. Benchmark requests expect at least two generated tokens; fewer are recorded as incomplete for goodput and excluded from TPOT quantiles with their counts shown.
- A good request completes its expected stream without error or deadline expiry and satisfies **individual** TTFT ≤1.0 s and TPOT ≤60 ms (or the frozen post-E0 thresholds). Report `goodput_fraction = good_logical_requests / all_scheduled_logical_requests` and `goodput_rps = good_logical_requests / offered_load_window_seconds`, crediting requests by scheduled arrival cohort. 429s, 503s, client/gateway timeouts, incomplete streams, and undispatched arrivals remain in the denominator. Report first-attempt failures and retry amplification in addition to final logical-request outcomes.
- Aggregate percentiles describe completed requests with defined measurements; always show their sample counts alongside offered-request error, timeout, and threshold-violation rates. This prevents successful-request percentiles from hiding rejected or unfinished traffic.
- E1–E5 performance comparisons use at least three matched-seed repeats and report confidence intervals, actual offered/achieved rates, initial cache state, and Ready capacity. Choose rates from the frozen untuned repo-router baseline; measure N-1 capacity explicitly before interpreting rollout load as sustainable.

| Exp | Replicas | What | Key outputs |
|---|---|---|---|
| E0 | real-L4 | Closed-loop concurrency sweep 1/2/4/8/16/32/64, 10 min per level, 3 repeats; add targeted length/prefix/cache/KV calibration trials and open-loop rates around saturation. Freeze held-out trials before fitting. | tok/s/user, tok/s/GPU, TTFT, TPOT, p50/p95/p99, queue time, GPU util, KV usage, cached-token fraction, goodput, memory fit, startup distribution, fitted uncertainty |
| E0e | emulated | Reproduce E0 training regimes, then evaluate untouched workload combinations/seeds against the frozen tolerances. | held-out errors by regime, accepted domain, failed tolerances |
| E1 | emulated (+ real-L4 as an N=1 outage case) | Rolling update at about 70% of baseline N-replica capacity, fixed offered RPS and frozen replica count; gated canary only after its controller gate passes. | actual Ready capacity, SLO violations, goodput dip, hold/rollback behavior, recovery time |
| E2 | emulated + real-L4 | Worker restart (`kubectl delete pod`) and vLLM process kill; separately kill one custom-EPP pod. | errors, retries, endpoint/gateway convergence, interrupted ext_proc sessions/streams, cold-cache penalty, accounting reset, recovery time |
| E3 | emulated | Node drain / node loss after verifying distinct-node worker and EPP placement. | same as E2, plus reschedule time, model-load time, surviving capacity |
| E4 | emulated | Open-loop 2× offered-RPS step and back, plus stale/missing/partial metrics and authentication-failure cases. | ingestion/polling/scale-up lag, desired vs Ready replicas, fallback/recovery, SLO violations, flapping |
| E5 | emulated | Repo EPP policies: round-robin vs plain VirtualNodeRouter vs BoundedLoadRouter (load_factor sweep), using matched traces/cache state, fixed framework/two-EPP topology, and calibration-uncertainty sensitivity runs. | hit rate, spill, rejection rate, per-EPP and global worker imbalance, goodput, confidence intervals, ranking stability |

**Tracing across the whole serving path:**
- OTel spans from the client, gateway, EPP framework plus repo plugin (selection, admission, lifecycle accounting), and vLLM or the emulator (queue, prefill, decode)
- Prometheus metrics for:
  - routing latency
  - queue time (`vllm:request_queue_time_seconds`)
  - network and serialization (gateway upstream timings and EPP ext_proc overhead)
  - preprocessing and tokenization
  - streaming (client inter-chunk gaps; per-token timings only where the backend actually exposes them)
  - health-check state changes
  - orchestration (pod lifecycle timestamps from kube events → recovery timeline)
- Grafana dashboards are committed. `bench/analyze.py` joins loadgen records, Prometheus and kube events into `docs/RESULTS.md`.

## Session shutdown and GPU cost verification
`scripts/teardown.sh` must stop the workload and verify GPU capacity removal; scaling a pod or Deployment alone is insufficient.
1. Run the context guard and use explicit `--project=kubeflow-dsun`, cluster, and region for cloud operations. Save the desired serving/autoscaler configuration needed for the next session; stop load generators.
2. Disable/remove project ScaledObjects and their HPAs through the supported controller path and wait for them to disappear. Reconcile the selected worker owner (KServe resource or plain Deployment) to zero if supported; otherwise delete the project worker resource using its saved manifest for recreation. Do not rely on scaling a child workload that its parent can recreate.
3. Wait for GPU pods to terminate and verify they stay absent across at least two observed controller reconciliation periods. Confirm no other project-owned workload still requests a GPU.
4. Check both Kubernetes nodes and the cluster's GKE/GCE inventory for accelerator-bearing nodes/VMs. Wait for managed GPU-node removal; if a project-owned pool minimum or provisioning policy retains them, use the supported scale-down/removal mechanism verified in Phase 2a. Scope removal to this project's cluster resources.
5. Success requires no remaining project GPU pods **and** no accelerator-bearing nodes/VMs for this serving cluster. After a bounded wait (initially 20 min), report remaining resource ids and exit nonzero if GPU capacity remains; do not claim GPU spending stopped. Record the final inventory and timestamp. CPU, storage, and other retained resources are listed separately.

## Execution order and checkpoints
1. Phase 1: router, sim and tests. **Report the sim1 baseline to you** before trying any router tuning. This does not depend on the cluster.
2. Phase 0: resolve kubectl access and quota. After access works, the CPU-only Phase 2a compatibility/lifecycle/controller gate can proceed even if GPU quota or availability is still pending. Verify GPU provisioning and teardown controls when an L4 becomes available.
3. Phase 2b: implement the native Go version of the Phase 1 algorithm in this repo's EPP plugin, pass Python/Go parity and CPU lifecycle tests, and deploy its custom EPP image. Smoke-test Qwen3-0.6B on the L4, then pass the checkpoint/quantization/memory gate for the 8B overlay. Record the untuned repo-policy E0 baseline, model lock, and metric thresholds before router tuning.
4. Fit the emulator using E0 training trials, then pass E0e on held-out workloads and commit calibration/uncertainty results. Install the emulated overlay, verify failure-domain placement, and exercise scaler authentication/ownership. Record the same repo router's N-replica open-loop baseline and N-1 capacity before comparative performance experiments.
5. Verify per-EPP trace parity and gateway/EPP streaming lifecycle handling, then run E1–E5 against the frozen baseline, changing only repository policy/configuration for routing comparisons. Canary results require the staged-rollout gate; E5 conclusions require ranking stability across calibration uncertainty.
6. At every session end, run the guarded teardown and retain its GPU-capacity verification result. Shutdown support must be ready before the first GPU smoke test, not deferred until experiments finish.

## Verification
- `uv run pytest`: Python router invariants, sim conservation, hash/trace reference vectors, and emulator API/metrics shape. Emulator correctness also requires E0e performance validation.
- In `epp-plugin/`, run `go test -race ./...` and per-EPP replay against Python: identical local bounded-load decisions/counter transitions for identical snapshots/events, plus adapter request-isolation and lifecycle tests.
- `uv run python -m sim.sim1`: prints the per-replica table and goodput. The same seed must give identical output.
- Cluster:
  - `make guard` checks the context
  - Phase 2a compatibility and streaming lifecycle evidence is committed for the exact deployed versions, including failure/cancel/deadline cases
  - the custom EPP Deployment, InferencePool, and worker owner report Ready; supported custom scheduler image/config ownership is recorded
  - the pinned quantized checkpoint passes the memory-fit gate; a curl through the gateway uses the repo EPP policy and streams tokens from the real L4 worker
  - Cloud Trace shows gateway scheduling calls to EPP and the gateway's chosen-worker request; the selected Pod UID/IP matches the repo plugin decision, with no stock picker overriding it
  - KEDA scales the emulated pool under E4's offered-rate ramp and handles missing/stale metrics through the verified fallback without controller conflicts
  - E1 retains its expected Ready capacity during an ordinary rollout; a gated canary, if supported, holds one updated replica and rolls back on a deliberately failed gate
  - shutdown leaves no project GPU pods or accelerator-bearing nodes/VMs and records the cloud inventory evidence
- Each experiment writes raw request/attempt outcomes, resolved configuration, version/model/calibration ids, seeds, offered arrival traces, placement, and metric freshness to `results/`, plus a summary in `docs/RESULTS.md`. Label results `real-L4` or `emulated`, include E0e's accepted domain and uncertainty for emulated performance claims, and reproduce each run from a Makefile target.
