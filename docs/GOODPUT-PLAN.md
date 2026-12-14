# Plan: beat the llm-d default scorers on goodput

> **Framing change (2026-12-14):** the deck, results page and README now use the **llm-d default** scorers as the
> baseline and show the step-by-step gains of our router (ring → bounded load → KV-sticky v1 → v2). The llm-d precise
> scorer comparison below (2026-12-13) is kept here as the dated record, but is no longer part of the presentation.

Status (2026-12-13): KV-sticky ties llm-d precise in steady state on the cluster and warms up faster; recommendation:
llm-d precise with speculative indexing (section "Long runs"). The ring is retired after the disruption tests. Earlier: steps 1 and 2 done; steps 4.1, 4.2 and 4.3 screened in the simulator (section "Step 4 screen"). KV-event
placement screened and run on the cluster: llm-d's precise prefix scorer beats the default (section "KV-event placement"). Written 2026-12-12 from the router comparison runs,
revised the same day after reviewing the final data, and again after step 2 (section "Results after step 2"). Harness and report: `bench/`, page at `docs/index.html` (PR #21). Raw run data is kept locally,
not committed.

All numbers come from **emulated workers with uncalibrated placeholder timings**. They describe gateway/EPP/router behaviour
under that cost model, not GPU performance. The project has no GPU, so there will be no hardware calibration
(`docs/PLAN.md` Revision 6): results have to hold across a range of cost parameters instead.

## Long runs: the knee win was warm-up (2026-12-13)

The 120 s runs below score from 30 s, so they include the warm-up from empty caches. 240 s runs, scored from 90 s, arms
rotated over 3 lanes (goodput %; 3–5 runs per cell; mixed sizes = `--prompt-mix 400:4,1600:3,3200:2,8000:1`):

| Point | llm-d precise | precise + speculative indexing | KV-sticky v2 | KV-sticky v1 |
|---|---|---|---|---|
| mixed 40 req/s, from 90 s | 97.3–99.2 | 98.6 / 99.2 | 97.4–99.7 | 95.1–99.0 |
| mixed 40 req/s, first 30 s | 26–66 (mean 42) | 50 / 62 | 60–72 (mean 64) | 61–63 |
| equal 24 req/s, from 90 s | 99.1–99.6 | 99.2–99.7 | 98.1–99.2 | — |
| equal 24 req/s, first 30 s | 13–25 | 22–26 | 23–42 | — |
| equal 26 req/s, from 90 s | 53.5 / 89.4 / 67.5 | — | 31.9 / 82.6 / 49.0 | 59.2 / 89.8 / 71.8 |

- **Steady state: a tie** where the routers hold; at 26 req/s equal every router oscillates (30 s windows from 2% to 100%).
- **Warm-up: KV-sticky is faster.** In the first 30 s precise duplicates more prefill (mixed: 650–710k tokens vs 575–625k)
  and co-schedules more prefill with decodes (13–15k tokens per request vs 9–12k), so it misses TTFT about twice as often.
  Causes: (1) without `speculativeIndexing`, repeats of a new prompt look uncached until its KV events arrive (seconds, after
  prefill); (2) at a cold start precise's scores tie and the picker breaks ties randomly, while KV-sticky's rendezvous
  tie-break sends a new prompt to the same pod from both EPP replicas. Turning speculative indexing on for precise narrows the
  gap (mixed first 30 s: 50 / 62).
- **The simulator's steady-state collapse of precise did not reproduce** on the cluster in these runs.
- **Pre-registered test** ("beats" = higher capacity at ≥ 95% goodput by more than the spread, in ≥ 2 regimes): **not met**.
- **Recommendation: llm-d precise prefix cache with speculative indexing** (`bench/arms/llmd-precise-spec.yaml`). KV-sticky
  stays as a documented alternative with faster warm-up.
- **Method:** capacity numbers from 120 s runs scored from 30 s include warm-up; re-measure with long runs scored after warm-up.

## Beating llm-d precise (2026-12-13; cluster claim superseded by "Long runs")

**Precise's weakness: collapse at the knee.** Simulator, steady state (210 s runs scored from 90 s, so cold-start backlog
does not count), 8 seeds, 4 pods. When queues form, precise's queue scorer (min-max normalized, weight 2 against prefix 3)
moves prompts off the pod that caches them. The hit rate drops (about 86% → 75%), prefill demand rises past capacity and the
backlog never drains: goodput 0% on some seeds. Short cold-start runs hid this.

**Where KV-sticky v1 lost below the knee:** bursts of new prompts all read the same 50 ms-old scrape and went to the same
idle-looking pod, and KV usage was ignored.

**KV-sticky v2** (`bench/arms/kv-sticky2.yaml`, simulator `kvs-lf1e6-l-k16`):
- stay on the cache holder unless it is overloaded (as v1)
- local accounting: each EPP replica adds its own picks made since the pod's last metric scrape (`localAccounting`)
- load = running + waiting + `kvWeight` × KV usage (`kvWeight: 16`; 8 and 32 are less robust, 32 collapses one seed)

Mixed prompt sizes: `--prompt-mix 400:4,1600:3,3200:2,8000:1` (tokens:weight, one size per key; loadgen and simulator).

| Scenario (goodput, mean / worst of 8 seeds) | llm-d precise | KV-sticky v2 |
|---|---|---|
| equal sizes, 24 req/s | 98.9 / 97.8 | 99.2 / 98.1 |
| mixed sizes, 40 req/s | 98.8 / 97.6 | 98.8 / 97.5 |
| equal sizes, 28 req/s (knee) | 77.3 / 0 | 94.6 / 88.6 |
| mixed sizes, 44 req/s (knee) | 84.7 / 0 | 96.9 / 92.2 |
| mixed, hot prompt 3,200 tokens, 44 req/s | 71.7 / 0 | 97.2 / 94.1 |

Approaches screened and dropped: an SLO-cost scorer and a cost-spill hybrid (lose locality under overload); precise with an
absolute queue threshold (better below the knee, still collapses some seeds).

**Cluster** (3 lanes, 120 s from empty caches, same seed, arms rotated across lanes, 2 runs per cell; goodput %):

| Point | llm-d precise | KV-sticky v2 | KV-sticky v1 |
|---|---|---|---|
| mixed sizes, 32 req/s (v2 kvWeight 32) | 99.7 / 100.0 | 100.0 / 99.9 | 99.7 / 100.0 |
| mixed sizes, 36 req/s (kvWeight 32) | 100.0 / 100.0 | 100.0 / 99.8 | 99.1 / 99.5 |
| mixed sizes, 40 req/s (kvWeight 32) | 86.6 / 88.5 | 86.0 / 76.7 | 99.2 / 98.9 |
| mixed sizes, 40 req/s (kvWeight 16) | 78.9 / 83.8 | **98.1 / 99.8** | 88.8 / 98.4 |
| equal sizes, 24 req/s (kvWeight 32) | 98.1 / 96.8 | 98.4 / 93.3 | 97.1 / 95.5 |
| equal sizes, 26 req/s (kvWeight 32) | 78.9 / 4.6 | **93.2 / 97.0** | 60.4 / 74.6 |
| equal sizes, 26 req/s (kvWeight 16) | 41.4 / 94.4 | **96.4 / 86.1** | 75.7 / 19.7 |
| KV events 0.5 s late, 22 req/s (kvWeight 32) | 98.9 / 98.8 | 99.3 / 99.7 | 99.7 / 99.5 |
| KV events 2 s late, 22 req/s (kvWeight 32) | 98.1 / 91.3 | 99.3 / 99.2 | 95.5 / 99.6 |
| 50% of KV events lost, 22 req/s (kvWeight 32) | 94.3 / 95.2 | 97.2 / 98.4 | 95.8 / 67.5 |

Ablation at mixed sizes, 40 req/s: v1 84.7 / 95.7, v1 + local accounting 97.1 / 96.6, v1 + kvWeight 16 97.9 / 85.6.
Local accounting is the steadier half; the KV weight has to stay small (32 lost the mixed knee: hit rate 75% vs 79%, a pod
starved of traffic in 38–46 of 90 seconds vs 20–30 for v1).

**Against the pre-registered test, from these 120 s runs** (superseded by "Long runs") ("beats" = higher capacity at ≥ 95% goodput by more than the spread, in ≥ 2 regimes, no
worse elsewhere): met for mixed sizes (v2 holds ≥ 98% at 40 req/s, where precise's best run is 83.8%). For equal sizes v2 is
far ahead on mean (91 vs 68 at 26 req/s) and worst run (86 vs 41; 4.6 in the earlier batch) but dips below 95% in one run, so
capacity there is not yet shown to be higher. Below the knee and with KV-event faults v2 is no worse.

**Recommendation at the time** (superseded by "Long runs": the gap above was warm-up): KV-sticky v2 over llm-d precise.

**Disruptions** (cluster, 2 runs each, `bench.disruption`): the bounded ring recovers slowest (about 135–145 s after kill,
restart-all and scale-down) and drops to 70–86% after scale-down; it wins no scenario. KV-sticky and precise are close:
KV-sticky's worst 5 s in the EPP rolling restart 85–88% vs 66–68%; precise better in one worker-rollout run. Scenarios
(`bench/epp_failover.py`): kill-one = delete one of the two EPP pods, restart-all = rolling EPP restart (both at 20 req/s);
scale-up/scale-down/worker-rollout change the workers (16 req/s). Errors (0–1.4%) occur only in the EPP events: Envoy fails
the requests the dying EPP was processing, including mid-response, since the EPP also handles the response stream.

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

## Step 4 screen: load-aware placement (simulator, ×1, 2026-12-12)
Policies added to `sim/emusim.py` (all read the same scraped running + waiting / KV snapshot, refreshed every 50 ms):
- `score-r<w>` (4.1): ring as one score, w·(1, ½, ¼, 0 by clockwise rank) + 2·queue + 2·(1−KV), max-score picker.
- `scraped-lf<f>` (4.3): bounded clockwise walk using scraped load instead of the EPP's own counts.
- `sticky[-d<d>]-lf<f>` (diagnostic): a key new to this EPP replica goes to the least-loaded pod (or of its first d ring
  pods), then sticks there unless that pod is at the cap. Per-replica key table, like the default's prefix map.

**20 req/s, lane-d layout (goodput %, TPOT ≤ 100 ms):** bounded ×2.0 94.8 · score-r3 88.1 · score-r5 93.4 · scraped ×1.25
84.8 · scraped ×2.0 94.7 · sticky (no cap) 98.8 · default 99.4. **4.1 and 4.3 are no better than the bounded ring**; not
worth porting.

**Across 40 layouts (median, worst):**

| policy | one EPP, 20 req/s | split, 20 req/s | one EPP, 28 req/s | split, 28 req/s |
|---|---|---|---|---|
| llm-d default (seeds 0–4; layout-independent) | 99.4 | 95.8 | 61–77 | 0–41 |
| sticky, no cap | 98.5 (96.1) | 94.8 (90.3) | **86.0 (82.5)** | 3.3 (0.0) |
| sticky-d2 ×2.0 | 97.8 (93.7) | 96.1 (92.9) | 79.6 (65.5) | 42.9 (6.6) |
| hot-key copies α=3 ×2.0 | 95.4 (83.9) | 95.2 (78.6) | 66.0 (23.5) | **65.5 (15.1)** |

(28 req/s rows use 20 layouts; seeds 1–4 on one layout agree: sticky 81–90, hot-key split 57–74.)

- **The default's edge is load-aware first placement plus stickiness.** Sticky reproduces it at 20 req/s (98.5 vs 99.4) with
  no queue or KV scorer at all. Capping stickiness tighter hurts (×1.5: 96.0 on lane d).
- **Past the knee, in single-EPP mode, sticky beats the default by ~15 points** (28 req/s). The default's queue/KV scores
  move requests off their cached pod as load rises, which adds prefill work. But this is above 95% goodput for both, so by
  the step 5 headline (capacity at ≥ 95%) it is not yet a win: at 24 req/s sticky is 93.6 against the default's 94–98.
- **When traffic splits across EPP replicas, every policy that keeps a per-replica table collapses under load** (default and
  sticky both near 0 at 28 req/s). Only the deterministic ring holds (hot-key copies 65.5). Caveat: the simulator's split
  model already underestimates the default's split collapse on the cluster (96 predicted vs 47.7 measured at 20 req/s).
- **Next candidate:** sticky placement whose table is the same on every replica, e.g. a load-aware first choice that is
  deterministic (from the ring candidates plus scraped load), or a key→pod table shared through the pod
  (`x-served-by` / KV events). It should keep the single-EPP gain without the split collapse.

## KV-event placement (simulator, 2026-12-12)

### Deterministic balancing without shared state does not work (`router/balanced.py`, policy `bal-…`)
Each replica estimates key shares and periodically assigns popular keys to pods so assigned share is even. Greedy
balancing reaches 98.4 with one EPP but replicas agree on only 46% of traffic, so split drops to 72.6; ring-first
balancing agrees on 92% (split ≈ one EPP ≈ 95) but balances no better than the hot-key ring. Split goodput tracks
agreement (92% → 95, 79% → 91, 46% → 73). Balancing request *share* is also the wrong target:
**under load the winners keep the hot key on one pod** (sticky and the default send all 812 hot-key requests to one pod:
cheap cache hits stay on a fast pod, expensive misses go elsewhere; request counts end up 1254/1028/508/529). Hot-key copies
(step 4.2) work against this past the knee.

### Shared cache state from KV events
Policies read a `KVView`: each pod's cached prefix blocks as published by KV events (every 50 ms, visible to every EPP
replica after a delay, default 50 ms).
- `precise`: stand-in for llm-d's precise prefix-cache scorer (queue 2 / KV 2 / prefix 3, prefix from KV events).
- `kvs-lf<f>` (KV-sticky): go to the least-loaded pod holding ≥ half the key's prefix blocks (plus pods this replica sent
  the key to in the last 2 s, before its events arrive), unless that pod is at the cap; otherwise, or with no holder, the
  least-loaded pod. Ties by ring order.

**Capacity at ≥ 95% goodput** (req/s, worst of 3 seeds, lane-d layout, ×1):

| policy | one EPP | split |
|---|---|---|
| hot-key ring (our best so far) | 18 | 18 |
| llm-d default | 24 | 18 |
| precise (llm-d scorers + KV events) | 24 | 25 |
| **KV-sticky, no cap** | **26** | **27** |

At 28 req/s (3 seeds): KV-sticky 89.0 / 85.2 (one / split), precise 61.4 / 56.2 (one seed collapses), default 69.5 / 0.8.

Other layouts and prefill costs (single seed, goodput by rate):
- Lanes a and b, ×1: KV-sticky and precise both ≥ 96 at 26 req/s in both modes; the default is 82 (one) / 9 (split).
  At 28, precise is ahead on lane b (89/84 vs 88/76).
- ×2: precise holds 95 to 14 req/s, KV-sticky 98 to 12. ×0.5: both ≥ 96 to 44 req/s; the default split fails at 44.

Conclusions:
- **KV events are the lever.** Both event-driven policies remove the split-EPP collapse and beat the default in both
  topologies; the gain over the default is largest when traffic splits (+7–9 req/s) and ~2 req/s with one EPP.
- **KV-sticky vs llm-d's own precise scorer is roughly a tie**: KV-sticky ahead on lane d at ×1 (and much steadier past
  the knee), precise ahead at ×2 and on lane b at 28. "Beats llm-d" now means beating precise, not the default.
- **Event lag matters**: at 28 req/s split, KV-sticky falls from 85 to 58 at 0.5 s lag and to 0 at 2 s (precise collapses
  sooner). The cluster version needs event lag well under 100 ms; measure it.

### On the cluster (2026-12-13)
Built: emulator v5 publishes vLLM-format KV events (ZMQ PUB :5557, `emulator/kvevents.py`) and serves `/v1/*/render`;
arm `llmd-precise` = stock token-producer + precise-prefix-cache-producer + prefix-cache-scorer with the default
queue/KV scorers (2/2/3); arm `kv-sticky` = our `kv-sticky-scorer` (`epp-plugin/kvsticky`) on the same producer, with
speculative indexing (2 s). All lanes publish events whatever the arm.

Goodput % (TPOT ≤ 100 ms), ×1, 2 runs per cell on different lanes, 120 s each; EPP split = requests per EPP replica:

| req/s | llm-d default | llm-d precise | kv-sticky |
|---|---|---|---|
| 20 | 79.9, 98.2 | 100, 100 | 100, 99.9 |
| 24 | **8.0, 5.1** (both split) | **99.1, 98.1** (both split) | 97.6 (one EPP), 93.0 (split) |
| 28 | 4.3, 0.2 | 0.0, 11.1 | 10.5, 20.9 |

- **KV events are the win, on the cluster too.** At 24 req/s with traffic split across the two EPP replicas, the default
  collapses (5–8%, hit rate 65%) and the precise scorer holds 98–99% (hit 76%). At TPOT ≤ 200 ms: default 38–41, precise 100.
- (Confirmed in steady state by "Long runs" above.) **Our kv-sticky does not beat llm-d's precise scorer** (24 req/s: 97.6 / 93.0 vs 99.1 / 98.1). The simulator had them
  roughly tied with kv-sticky ahead on this layout; the cluster ranks precise first. With 2 runs per cell this is
  suggestive, not settled, but there is no evidence for kv-sticky.
- **Capacity is lower than the simulator predicts**: every arm fails at 28 req/s (simulator: kv-sticky ≥ 95% to 26–27).
  Candidate causes: the per-request render call and event processing load, not modelled in the simulator.
- **Recommendation at the time** (confirmed by "Long runs", now with speculative indexing on): run llm-d's precise prefix-cache scorer rather
  than a custom router. Open: a finer rate sweep (22–26) to place each knee, and why the cluster knee sits below the
  simulator's. (The llm-d default plus its cross-replica syncer is dropped as a baseline: the comparison that matters
  is against llm-d's precise prefix cache.)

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
1. **Ring as a scorer, not a filter — screened, no gain** (`score-r<w>`; section "Step 4 screen"). Home pod scores 1, falling with clockwise distance, combined with the stock KV and queue
   scorers through `max-score-picker`. Its inputs are the ring (identical on every replica) and scraped pod metrics (the same
   for every replica), so it holds up under both topologies. Mostly config plus a small adapter; this is the E5
   "weighted-scorer" arm in `docs/PLAN.md`.
2. **Deterministic hot-key copies — prototyped and screened** (`router/hotkey.py`, policy `hot-a<α>-lf<f>` in the simulator).
   A key's decayed share of requests gives it r = ⌈α·share·N⌉ consecutive ring homes; a request takes the least-loaded.
   Result above: tail protection, ~1 point on average. Go port and cluster A/B deferred until 4.1/4.3 are screened, so the
   cluster time goes to the best combination.
3. **Screened as scraped-load bounded walk, no gain** (`scraped-lf<f>`). Cost-weighted load, preferring scraped KV usage over our own in-flight counts, which are a half view when traffic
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
