# Router comparison: analysis fixed before the full run
Written after two 60 s pilots (random vs ring-lf1.25 at 12 and 20 rps, used only to choose the load level), before the full runs.

- **Setup:** client -> Envoy AI Gateway -> custom EPP -> 4 emulator pods (placeholder timings, **not** calibrated to an L4).
  Open-loop Poisson arrivals; 300 keys, 25% hot key, Zipf(1.1) tail; ~3200-token prompt per key + short unique suffix;
  32 output tokens. Same seed for every arm. Emulator caches are reset before each arm.
- **Arms:** `random`, `llmd-default` (queue 2, kv-cache 2, prefix-cache 3 scorers), `ring-plain` (loadFactor 1e6, never spills),
  `ring-lf1.1`, `ring-lf1.25`, `ring-lf2.0`.
- **Load:** main = 20 rps, 120 s, 6 arms x 2 repeats (order reversed on the second repeat). Secondary = 14 rps, 4 arms x 1 repeat.
- **Window:** requests arriving at t >= 30 s (cache warm-up excluded; raw data keeps everything).
- **Good request (goodput):** HTTP 200, stream completed with `[DONE]`, TTFT <= 2.0 s, and mean TPOT <= 100 ms.
- **Reported per arm:** goodput, TTFT/TPOT/e2e p50/p95/p99, errors, prefix-cache hit rate (pod counters), per-pod request
  balance (max/mean), spills (EPP counters), 10 s-window goodput timeline.
- **Not claimed:** absolute latency/throughput numbers (emulator is uncalibrated); 2 repeats gives only a rough view of noise.

## Amendment after the main runs (2026-12-12)
- The two `llmd-default` runs at 20 rps disagreed by 16 points (99.3% vs 82.8%). Added 3 more `llmd-default` runs and 2 more of
  `ring-plain` and `ring-lf1.25` (same seed and settings). All runs are reported; nothing was dropped.
- From the added runs on, the driver records requests per EPP replica (`llm_d_epp_fairness_id_resolved_total`), which showed
  Envoy sometimes splitting traffic across the 2 EPP replicas. See `docs/GOODPUT-PLAN.md`.
