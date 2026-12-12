# Plan: beat the llm-d default scorers on goodput

Status: plan only, nothing implemented. Written 2026-12-12 from the router comparison runs
(`bench/`, raw data under `results/bench/`; harness and report in the bench-compare PR).
All numbers below come from **emulated workers with uncalibrated placeholder timings**. They describe
gateway/EPP/router behaviour under that cost model, not L4 performance.

## Where we stand (20 req/s, 4 emulator pods, 2 EPP replicas, same seed per run)

| arm | runs | goodput | hit rate | notes |
|---|---|---|---|---|
| llm-d default (queue 2, kv 2, prefix 3) | 5 | 99.3, 99.5 / 82.8, 81.4, 82.3 | 79% / 66% | two clusters, nothing in between |
| ring, unbounded | 3 | 91.1, 91.3, 91.2 | 79% | same with or without the replica split |
| bounded ×1.25 | 3 | 91.6, 91.1, 89.8 | 69% | spill ≈ 24% |
| bounded ×2.0 | 2 | 91.3, 92.4 | 75% | spill ≈ 7% |
| bounded ×1.1 | 2 | 74.9, 82.9 | 64% | over-tight bound |
| random | 2 | 1.5, 4.6 | 57% | |

At 14 req/s, default, unbounded ring and ×1.25 are all at 99.8–99.9%. Random is at 84%.

Goodput = HTTP 200, stream finished, TTFT ≤ 2 s and mean TPOT ≤ 100 ms (fixed in `bench/PREREGISTERED.md`).

## Finding 1: the ring loses on TPOT, driven by where cache misses land

- Ring arms fail on **TPOT** (8% of requests), almost never on TTFT. The default fails on neither in its good runs.
- Mechanism (emulator, `emulator/model.py` step time): a miss re-processes a ~3,200-token prompt in chunks of up to
  2,048 tokens. That makes two slow steps, and **every request decoding on that pod stalls** through them. TPOT failures
  concentrate on pods taking many misses. Under ×1.25, one pod ran at a 51% hit rate while the others were at 71–74%.
- Our load signal is **in-flight request count**: a cache hit and a cache miss both count 1, so the cap can't see that one
  pod is doing far more prompt processing.
- Spills are **cache-blind**: overflow goes to the next pod clockwise, which usually lacks the prompt. ×1.25 spilled about 24%
  and lost 10 points of hit rate (79% → 69%), so the better balance was paid for with more misses. Net effect was about zero.
- The default's prefix scorer scores pods by how much of the prompt they're believed to hold. When a popular prompt lands on a
  second pod, later requests for it hit there too, so popular prompts copy themselves across pods. Combined with live queue/KV
  load, it gets the ring's hit rate (79%) with cost-aware balance.

## Finding 2: the default scorers are bimodal because of the EPP replica split

- Envoy reaches the EPP over long-lived gRPC connections via a ClusterIP Service, which balances *connections*. After each
  EPP restart, Envoy sends all requests to one replica or splits them about 50/50. In ring runs the split happened in 8 of 12
  runs (now measured with `llm_d_epp_fairness_id_resolved_total`).
- The default prefix scorer's map is **per replica and built from its own routing decisions**. Split traffic means each map
  sees half the requests, so prompts get cached on extra pods and hit rate falls 79% → 66%. The result is ~82% goodput, plus a
  slow warm-up because each map learns separately.
- The ring's placement is a pure function of (key, pod set): both replicas agree without sharing state. The unbounded ring was
  91.2% with a split and 91.1% without one.
- Upstream runs one active EPP (leader election) for this reason. **Fair single-EPP comparison: default ≈ 99.4% vs ring ≈ 91%.**
  With several active EPPs or after a failover, the ring's statelessness is an advantage.
- Corrected along the way: `llm_d_epp_datalayer_extract_errors_total` equals the poll count, but queue/running/KV values are
  still stored (`extractor.go` sets `updated` before returning the joined error). The errors come from metrics the emulator
  doesn't expose, such as `vllm:cache_config_info`. The queue and KV scorers did get data.

## Plan

### Step 1: per-request instrumentation (small; confirms or kills Finding 1)
- Emulator: response headers `x-served-by` and `x-cached-tokens`. Loadgen records them.
- Plugin: count whether the spill destination already held the prompt (spill hit / spill miss).
- Emulator: expose `vllm:cache_config_info` so EPP extract errors read 0 and stay meaningful.
- Driver: keep recording requests per EPP replica (done).

### Step 2: ablate the default (config only)
Arms: prefix-only, prefix+queue, prefix+KV, full default. This shows which signal earns the goodput, and therefore what to borrow.

### Step 3: plugin changes, one A/B each, cheapest first
1. **Ring as a scorer, not a filter.** Home pod scores 1, falling with clockwise distance, combined with the stock KV and
   queue scorers through `max-score-picker`. Keeps consistent placement and adds live, cost-aware load.
   Mostly config plus a small adapter. This is the E5 "weighted-scorer" arm in `docs/PLAN.md`.
2. **Cache-aware spill.** Track which pods recently served each key (bounded LRU, from our own decisions; identical across
   replicas only if derived from ring state, so prefer deterministic replica sets, see 4). On overflow, prefer one of those
   pods if it's under the cap, before the clockwise neighbour.
3. **Cost-weighted load.** Weight each in-flight request by its expected uncached prompt tokens (≈ 0 on a pod believed to
   hold the prompt) plus a decode weight. Or blend in scraped KV usage. Apply the cap to that weighted load.
4. **Deterministic hot-key copies.** A key taking more than its share of traffic gets r consecutive ring homes
   (r from its observed rate), and requests pick the least-loaded among them. This is replication with bounded loads. It keeps the
   ring's stateless agreement across EPP replicas, which a learned prefix map loses.

### Step 4: make "beat" measurable
- At 20 req/s the default is at its ceiling (~99%) in its good mode, so goodput at one rate can't show a win. **Headline metric:
  the highest request rate each arm sustains at ≥ 95% goodput.** Measure with a rate sweep at 16, 20, 24, 28 and 32 req/s,
  ≥ 3 repeats each.
- Run both EPP topologies and report each: **single active EPP** (the default's fair setup) and **two active EPPs**.
- Workload variants: hot share 0 / 25 / 50%; 1,000 keys (working set larger than the cache); bursty arrivals.
- Structural scenarios: EPP failover mid-run (standby map cold vs ring), pod scale-up/removal (the `sim1` scenario).
- Fixed before running: "beats" = higher capacity at ≥ 95% goodput, by more than the spread between repeats, in ≥ 2 regimes,
  and no worse in the others.

### Step 5: guard against an emulator artifact
- The gap rests on one constant, the prompt-processing cost per token. Re-run the top arms with it at ×0.5 and ×2.
  If the ranking flips, the conclusion waits for the L4 calibration (E0).
- Strongest default to compare against eventually: llm-d's `precise-prefix-cache-producer`, which tracks real pod cache
  state from vLLM KV events, so its map is the same on every EPP replica. Needs KV events, which the emulator doesn't emit.

## On hold
- Single-EPP rerun of the default and ring arms (requested hold, 2026-12-12).
