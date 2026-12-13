# llm-serving

A small, reproducible LLM inference serving cluster on GKE: **vLLM** replicas behind a **KServe `LLMInferenceService`**, with a cache-aware, load-bounded router and autoscaling driven by LLM metrics. The aim is to maximize **goodput**, the share of requests that meet their TTFT/TPOT SLOs without errors, and to measure it under sustained traffic, including rollouts and failures.

> **Status: planning.** Only the plan exists so far (`docs/PLAN.md`). Nothing described below is implemented yet.

## Live pages

- [Router demo](https://yuzisun.github.io/llm-serving/demo/): run the experiments in your browser (the simulator, via Pyodide) and watch each router against your SLO targets. Links like `demo/#preset=2` run one experiment directly.
- [Cluster results](https://yuzisun.github.io/llm-serving/) and [slides](https://yuzisun.github.io/llm-serving/slides/goodput.html).

## The problem

Every replica serves identical copies of the model and keeps a KV cache of recent prompt prefixes. A request whose prefix is already cached runs several times faster. Each request carries a **key** (a hash of its prompt prefix), and the router must pick a replica for it:

1. **Cache reuse:** the same key goes to the same replica.
2. **Balanced load:** no replica is swamped while others sit idle.
3. **Stability:** when replicas are added or removed, few keys move, because a moved key starts with a cold cache.

## Approach

- **Router:** consistent hashing with virtual nodes (`VirtualNodeRouter`), plus bounded loads (`BoundedLoadRouter`). Each node's load is capped at `ceil(load_factor × active / N)`, and overflow spills clockwise around the ring.
- **Simulator (`sim1`):** replays 20K requests against 4 replicas, removes one partway through and adds another later. It reports hit rate, spills, p50/p99 latency, utilization, max queue depth, and goodput.
- **Serving:** the router runs as a plugin in a custom endpoint picker (EPP): Gateway → InferencePool → EPP → workers. Workers are CPU emulators of vLLM (see below).
- **Autoscaling:** KEDA scales replicas on vLLM metrics such as queue depth and KV-cache usage.
- **Rollouts without spare capacity:** rolling updates with no surge capacity, using an in-place canary gated on SLO metrics.
- **Measurement:** a repeatable baseline under sustained traffic (TTFT, TPOT, p50/p95/p99, queueing, cache hit rate, goodput, error rate), then rollout, restart and failure experiments.

## Environment and limits

- Cluster: GKE `llm-serving`, `us-east4`, project `kubeflow-dsun`.
- **No GPU.** L4 capacity was never obtained, so every worker is a CPU emulator of vLLM with **placeholder timings**. No calibration against real hardware is planned.
- Results compare routing policies under the emulator's cost model. A ranking counts only if it holds across a range of cost parameters (prefill cost ×0.5–×2) and ring layouts; see `docs/PLAN.md` (Revision 6).

## Planned layout

```
router/        VirtualNodeRouter, BoundedLoadRouter
sim/           discrete-event simulator, sim1
epp-plugin/    Go plugin for the KServe endpoint picker
emulator/      vLLM-compatible emulator for multi-replica tests
deploy/        emulated workers, gateway/EPP manifests
platform/      cert-manager, Gateway API, KServe, KEDA, OTel
bench/         load generator, chaos, analysis
observability/ dashboards and SLO alert rules
docs/          PLAN.md, RESULTS.md, RUNBOOK.md
```

## Docs

- [`docs/PLAN.md`](docs/PLAN.md): the full implementation plan, including the KServe data-path diagrams, experiments and SLOs.
