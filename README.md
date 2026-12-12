# llm-serving

A small, reproducible LLM inference serving cluster on GKE: **vLLM** replicas behind a **KServe `LLMInferenceService`**, with a cache-aware, load-bounded router and autoscaling driven by LLM metrics. The aim is to maximize **goodput**, the share of requests that meet their TTFT/TPOT SLOs without errors, and to measure it under sustained traffic, including rollouts and failures.

> **Status: planning.** Only the plan exists so far (`docs/PLAN.md`). Nothing described below is implemented yet.

## The problem

Every replica serves identical copies of the model and keeps a KV cache of recent prompt prefixes. A request whose prefix is already cached runs several times faster. Each request carries a **key** (a hash of its prompt prefix), and the router must pick a replica for it:

1. **Cache reuse:** the same key goes to the same replica.
2. **Balanced load:** no replica is swamped while others sit idle.
3. **Stability:** when replicas are added or removed, few keys move, because a moved key starts with a cold cache.

## Approach

- **Router:** consistent hashing with virtual nodes (`VirtualNodeRouter`), plus bounded loads (`BoundedLoadRouter`). Each node's load is capped at `ceil(load_factor × active / N)`, and overflow spills clockwise around the ring.
- **Simulator (`sim1`):** replays 20K requests against 4 replicas, removes one partway through and adds another later. It reports hit rate, spills, p50/p99 latency, utilization, max queue depth, and goodput.
- **Serving:** the router runs as a plugin in a custom endpoint picker (EPP) in the KServe data path: Gateway → InferencePool → EPP → vLLM pods.
- **Autoscaling:** KEDA scales replicas on vLLM metrics such as queue depth and KV-cache usage.
- **Rollouts without spare GPUs:** rolling updates with no surge capacity, using an in-place canary gated on SLO metrics.
- **Measurement:** a repeatable baseline under sustained traffic (tokens/s/user, tokens/s/GPU, TTFT, TPOT, p50/p95/p99, queueing, utilization, error rate), then rollout, restart and failure experiments, with requests traced across gateway, EPP and vLLM.

## Environment and limits

- Cluster: GKE `llm-serving`, `us-east4`, project `kubeflow-dsun`.
- GPU quota is **1× L4**, so the model is a small Qwen3 (Qwen3-8B FP8 target), not a 35B one.
- Multi-replica behavior (routing, autoscaling, rollouts) is tested with emulated replicas calibrated against the real L4 replica. Results are labelled `real-L4` or `emulated`.

## Planned layout

```
router/        VirtualNodeRouter, BoundedLoadRouter
sim/           discrete-event simulator, sim1
epp-plugin/    Go plugin for the KServe endpoint picker
emulator/      vLLM-compatible emulator for multi-replica tests
deploy/        kustomize overlays (l4-real, emulated)
platform/      cert-manager, Gateway API, KServe, KEDA, OTel
bench/         load generator, chaos, analysis
observability/ dashboards and SLO alert rules
docs/          PLAN.md, RESULTS.md, RUNBOOK.md
```

## Docs

- [`docs/PLAN.md`](docs/PLAN.md): the full implementation plan, including the KServe data-path diagrams, experiments and SLOs.
