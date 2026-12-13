# Plan: beat the llm-d default scorers on goodput

Status: steps 1 and 2 done; step 4.2 screened in the simulator. Written 2026-12-12 from the router comparison runs,
revised the same day after reviewing the final data, and again after step 2 (section "Results after step 2"). Harness and report: `bench/`, page at `docs/index.html` (PR #21). Raw run data is kept locally,
not committed.

All numbers come from **emulated workers with uncalibrated placeholder timings**. They describe gateway/EPP/router behaviour
under that cost model, not GPU performance. The project has no GPU, so there will be no hardware calibration
(`docs/PLAN.md` Revision 6): results have to hold across a range of cost parameters instead.

## Results after step 2 (2026-12-12)

### Step 2: prefill cost ×0.5 / ×1 / ×2 at a fixed 20 req/s, 4 lanes (ring layouts), 36 runs
Goodput per run (one run per lane; TPOT ≤ 100 ms):

| prefill cost | llm-d default | ring, unbounded | bounded ×1.25 |
|---|---|---|---|
| ×0.5 | 100, 100, 100, 100 | 100, 100, 100, 100 | 100, 100, 100, 100 |
| ×1 | **47.7** (split), 99.0, 100, 99.5 | 90.8, 96.0, 98.7, 97.4 | 92.6, 84.5, 90.7, 87.0 |
| ×2 | 0, 0, 0, 0 | 14.6, 4.9, 22.8, 15.3 | 0.5, 0.1, 0.0, 0.0 |

- **A fixed rate only discriminates near the knee.** At ×0.5 everything passes; at ×2, 20 req/s is beyond every arm's
  capacity. The ordering does flip at ×2 (the unbounded ring keeps the highest hit rate, so it does the least prefill work),
  but every arm fails, so that says nothing about goodput at a sustainable load. **Comparisons across cost parameters have
  to be capacity at SLO per setting (step 5), not one fixed rate.**
- At ×1 the default in single-EPP mode (99.0–100%) still beats every ring layout (90.8–98.7%).
- The default collapsed again when traffic split across EPP replicas (47.7%, hit rate 62%). In that run its 10 most popular
  keys were each served by 3.9 of the 4 pods (the hot key spread 147/159/104/149), against 1.2 pods per key in single-EPP
  mode. The simulator's model of the split (each replica with its own prefix index, random request assignment) predicts
  only 1.7 pods per key and ~96% goodput, so **a halved prefix map does not explain the collapse by itself**. Something in
  the real EPP spreads popular keys; next step is to log per-pod scores in a split run (this does not need the on-hold
  single-replica experiment).

### Offline simulator (`sim/emusim.py`), validated
Same workload and policies on `emulator/model.py` engines with a virtual clock (~1.6 s per 120 s run). Against 72 cluster
runs: ring arms within ±1 point on average at all three prefill costs, including the overloaded ×2 runs (unbounded: 14.0 /
4.4 / 22.9 / 14.9% vs 14.6 / 4.9 / 22.8 / 15.3% on the cluster). The default matches in single-EPP mode only; random under
overload is optimistic.

### Ring layout dominates the ring's result (200 random pod layouts, ×1, 20 req/s, simulator)

| policy | min | p10 | median | mean |
|---|---|---|---|---|
| ring, unbounded | 37.0 | 66.4 | 91.4 | 85.7 |
| bounded ×2.0 | 63.3 | 88.1 | 94.2 | 93.3 |
| bounded ×1.25 | 74.8 | 83.8 | 89.6 | 89.0 |
| hot-key copies α=3 + ×2.0 (step 4.2) | 78.8 | 90.2 | 95.0 | 94.3 |
| llm-d default, single EPP | 99.4 on every layout | | | |

- The unbounded ring collapses when the hot key's pod also attracts other popular keys (busiest pod > 55% of traffic:
  median 58%). The cluster's single-layout runs hid this, and with it the value of bounding: across layouts, ×2.0 raises
  the mean by 7.6 points and the 45 layouts below 80% recover from a median of 67% to 92%.
- **Step 4.2 (hot-key copies, `router/hotkey.py`)** mainly protects against bad layouts (worst 63 → 79%, p10 88 → 90%),
  but adds only ~1 point on average over ×2.0 and is not better on every layout.
- **The remaining gap to the default (~5 points) is not about the hot key.** The ring places every other key by hash,
  ignoring load (pod traffic ~1.5× uneven); the default places a new key on the least-loaded pod and then sticks to it.
  That points at steps 4.1 and 4.3 (load-aware placement) as the larger levers.

## Where we stood before step 2 (20 req/s, 4 emulator pods, 2 EPP replicas, same seed and pod names in every run)

| arm | runs | goodput per run (EPP replicas that got traffic) | mean | hit rate |
|---|---|---|---|---|
| llm-d default (queue 2, kv 2, prefix 3) | 5 | 99.3, 99.5 / 82.8, 81.4, 82.3 (not recorded) | 89.1% | 79% / 66% |
| ring, unbounded | 4 | 91.1 (one), 91.3 (split), 91.2 (split), 91.4 (one) | 91.3% | 79% |
| bounded ×2.0 | 2 | 91.3 (one), 92.4 (split) | 91.9% | 75% |
| bounded ×1.25 | 4 | 91.6 (split), 91.1 (split), 89.8 (one), 86.6 (one) | 89.8% | 69% |
| bounded ×1.1 | 2 | 74.9 (one), 82.9 (split) | 78.9% | 64% |
| random | 2 | 1.5, 4.6 (not recorded) | 3.1% | 57% |

At 14 req/s, default, unbounded ring and ×1.25 are all at 99.8–99.9%. Random is at 84%.

Goodput (primary, fixed in `bench/PREREGISTERED.md`): HTTP 200, stream finished, TTFT ≤ 2 s and mean TPOT ≤ 100 ms.

### The gap depends on the TPOT threshold
Re-scoring the same runs (mean / worst run):

| arm | TPOT ≤ 100 ms | ≤ 150 ms | ≤ 200 ms |
|---|---|---|---|
| llm-d default | 89.1 / 81.4% | 98.0 / 96.2% | 99.9 / 99.6% |
| ring, unbounded | 91.3 / 91.1% | 97.1 / 97.0% | 99.5 / 99.4% |
| bounded ×1.25 | 89.8 / 86.6% | 97.0 / 94.2% | 98.7 / 97.3% |
| bounded ×1.1 | 78.9 / 74.9% | 91.1 / 86.6% | 94.6 / 91.4% |

At 150 ms the default leads the unbounded ring by 0.9 points on average, while the ring's worst run beats the default's.
The whole difference is a TPOT tail between 100 and 150 ms, which is where the uncalibrated prefill constant acts.
**Treat the gap as fragile until the emulator check (step 2) shows whether it holds across cost parameters and ring layouts.**

## Findings

### 1. The ring loses on TPOT, driven by where cache misses land (supported; partly single-run evidence)
- Ring arms fail on **TPOT** (≈ 8% of requests in the first runs), almost never on TTFT.
- Mechanism (emulator, `emulator/model.py` step time): a miss re-processes a ~3,200-token prompt in chunks of up to 2,048
  tokens. That makes two slow steps, and every request decoding on that pod stalls through them. In the first ×1.25 run, one
  pod ran at a 51% hit rate while the others were at 71–74%.
- Our load signal is **in-flight request count**, so a hit and a miss both count 1 and the cap can't see the extra work.
- Spills are **cache-blind**: overflow goes to the next pod clockwise, which usually lacks the prompt. ×1.25 spilled ≈ 24% and
  lost 10 points of hit rate (79% → 69%).
- **Hypothesis, not yet tested:** the default gets the ring's hit rate and also balances by cost, through the prefix map
  copying popular prompts across pods and through live KV usage. Step 3's ablation tests this.

### 2. The default scorers are bimodal, probably because of the EPP replica split (strong hypothesis)
- Envoy reaches the EPP over long-lived gRPC connections via a ClusterIP Service, which balances *connections*. After each
  EPP restart, Envoy sent all requests to one replica or split them about 50/50. **Measured in ring runs: split in 8 of 14.**
- The default prefix map is per replica and built from its own routing decisions. With a split, each map sees half the
  traffic, which fits the hit rate dropping 79% → 66% and goodput ~82%.
- **Not measured for the default runs.** None of the 5 recorded requests per replica. The only direct reading (one replica
  handled all requests, just after the 99.5% run) was not saved. The evidence is the clean hit-rate clusters, the split seen in
  ring runs, and the mechanism. The 1-replica rerun would settle it (on hold).
- The ring's placement depends only on (key, pod set), so both replicas agree: the unbounded ring scored the same with or
  without a split.
- Upstream runs a single active EPP for stateful scorers. Likely fair single-EPP comparison: default ≈ 99.4% vs ring ≈ 91%.

### 3. The bound hurts more when one replica takes all traffic (suggestive, 2 runs per side)
×1.25: 89.8 and 86.6% on one replica vs 91.6 and 91.1% split. ×1.1: 74.9% vs 82.9%. A split gives each replica a half view of
load, which loosens the cap. So in the fair single-EPP topology, bounding costs more, and **every load-aware change must be
evaluated per topology.**

### 4. The simulator disagrees with the cluster
`sim1` ranks bounded ×1.25 (97.9%) far above the unbounded ring (63.8%). It has no prefill stall or decode slowdown, so it
cannot model Finding 1. Don't use it to rank policies until it has a cost model.

### 5. Every run used one ring layout
All runs shared the workload seed and the same 4 emulator pod names, and the ring's key-to-pod layout depends on the names.
The ring's 91% and its 1.26× imbalance may reflect a lucky or unlucky layout.

### Corrected along the way
`llm_d_epp_datalayer_extract_errors_total` equals the poll count, but queue/running/KV values are still stored (`extractor.go`
sets `updated` before returning the joined error). The errors come from metrics the emulator doesn't expose, such as
`vllm:cache_config_info`. The queue and KV scorers did get data.

## Plan (revised order: cheap checks before plugin work)

### Step 1: per-request instrumentation (small; confirms or kills Finding 1)
- Emulator: response headers `x-served-by` and `x-cached-tokens`; loadgen records them.
- Emulator: per-pod prefill-token counter, so TPOT stalls can be tied to the misses that caused them.
- Emulator: expose `vllm:cache_config_info` so EPP extract errors read 0 and stay meaningful.
- Plugin: count whether the spill destination already held the prompt (spill hit / spill miss).
- Driver: records requests per EPP replica (done).

### Step 2: emulator sensitivity check — done (results above)
Re-run llm-d default, unbounded ring and ×1.25 with the prefill cost per token at ×0.5 and ×2. Report at TPOT 100/150/200 ms.
**If the ordering flips, the default-vs-ring gap is cost-model dependent: report it that way, and judge every plugin change
across the same ×0.5–×2 range rather than at one setting.** Ring layout also varies: on 4 lanes with the same seed, the
unbounded ring scored 90.6–98.7%, so each experiment runs on all 4 layouts (`bench/run_parallel.py`).

### Step 3: ablate the default (config only) — blocked on the 1-replica hold
Arms: prefix-only, prefix+queue, prefix+KV, full default. This can't be read at 2 replicas while the split is uncontrolled: the
16-point swing would swamp any per-signal effect. Needs the single active EPP (1 replica, or leader election). On hold
since 2026-12-12.

### Step 4: plugin changes — screen in the simulator across layouts first, then A/B the best on the cluster lanes
1. **Ring as a scorer, not a filter.** Home pod scores 1, falling with clockwise distance, combined with the stock KV and queue
   scorers through `max-score-picker`. Its inputs are the ring (identical on every replica) and scraped pod metrics (the same
   for every replica), so it holds up under both topologies. Mostly config plus a small adapter; this is the E5
   "weighted-scorer" arm in `docs/PLAN.md`.
2. **Deterministic hot-key copies — prototyped and screened** (`router/hotkey.py`, policy `hot-a<α>-lf<f>` in the simulator).
   A key's decayed share of requests gives it r = ⌈α·share·N⌉ consecutive ring homes; a request takes the least-loaded.
   Result above: tail protection, ~1 point on average. Go port and cluster A/B deferred until 4.1/4.3 are screened, so the
   cluster time goes to the best combination.
3. **Cost-weighted load, preferring scraped KV usage** over our own in-flight counts, which are a half view when traffic
   splits (Finding 3).
4. **Cache-aware spill** (record which pods recently served each key; prefer them on overflow). Last, because a per-replica
   record of past decisions brings back the weakness that hurts the default (Finding 2).

### Step 5: make "beat" measurable
- At 20 req/s the default is near its ceiling in its good mode. **Headline metric: the highest request rate each arm sustains
  at ≥ 95% goodput.**
- **Primary SLO stays TPOT ≤ 100 ms** (chosen before these results). Report 150 and 200 ms as sensitivity on every chart.
- **Staged budget.** The full matrix (5 arms × 5 rates × 3 repeats × 2 topologies × 4 workloads ≈ 600 runs, ~30 h) is too big.
  Stage 1: rate sweep (16–32 req/s) for 2–3 finalists on the main workload, single active EPP. Stage 2: the same finalists with
  two active EPPs. Stage 3: workload variants (hot share 0/50%, 1,000 keys, bursty) only near each arm's knee.
- **Vary workload seeds and recreate emulator pods across repeats** (Finding 5).
- Structural scenarios: EPP failover mid-run (standby prefix map cold vs ring), pod scale-up/removal.
- Fixed before running: "beats" = higher capacity at ≥ 95% goodput, by more than the spread between repeats, in ≥ 2 regimes,
  and no worse in the others.

### Also next
- Find each arm's capacity at ≥ 95% goodput per prefill cost with the simulator, then confirm only near the knees on the
  lanes (ring arms; the default in single-EPP mode where the simulator matches).
- Log the default's per-pod scores in a split run to find what spreads its popular keys.
- E1/E2 disruption runs (`bench/chaos.py`).

### Later
- Compare against llm-d's `precise-prefix-cache-producer`, which tracks real pod cache state from vLLM KV events, so its map
  is the same on every EPP replica. Needs KV events, which the emulator doesn't emit.
- ~~Give `sim1` a cost model~~: replaced by `sim/emusim.py` (validated above). Don't use `sim1` to rank policies.

## On hold
- Single-EPP rerun of the default and ring arms (requested 2026-12-12). Blocks step 3.
