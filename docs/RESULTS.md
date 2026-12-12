# Results

## sim1: router baseline (simulator, abstract time units)

Reproduce: `uv run python -m sim.sim1` (raw JSON in `results/sim1.json`) and `uv run python -m sim.compare`.

Setup: 20,000 requests, r1–r4 at weight 1 (4 slots, 25-key LRU cache each), r2 removed at request 8,000, r5 added at request 14,000.
Hit takes 2 time units, miss takes 8, good = finished within 12. Workload: one hot key at 25% of traffic, the rest Zipf (s=1.1) over 2,000 keys, Poisson arrivals at 2.5 per time unit, seed 0.
The arrival rate, key count, Zipf exponent and event positions are assumptions; the spec did not give them.

### Baseline: `BoundedLoadRouter`, `load_factor=1.25`, `vnodes=100`

| replica | requests | hit% | spilled | p50 | p99 | util% | max_queue |
|---|---|---|---|---|---|---|---|
| r1 | 7855 | 79.4 | 424 | 2.3 | 12.6 | 79.7 | 13 |
| r2 | 1932 | 61.5 | 756 | 2.0 | 10.2 | 64.9 | 5 |
| r3 | 5363 | 60.3 | 1135 | 3.9 | 14.9 | 73.7 | 13 |
| r4 | 3477 | 38.9 | 1438 | 8.0 | 13.1 | 61.8 | 8 |
| r5 | 1373 | 57.8 | 684 | 2.1 | 10.7 | 64.7 | 3 |
| TOTAL | 20000 | 64.0 | 4437 | 3.1 | 13.3 | - | 13 |

**goodput = 0.9795.** Removing r2 changed the home replica of 23.2% of keys; adding r5 changed 26.1%.

### Router comparison (mean over seeds 0–4)

| router | goodput | hit% | spilled% | p99 | max_queue |
|---|---|---|---|---|---|
| plain ring | 0.639 | 69.7 | 0 | 367 | 502 |
| bounded lf=1.0 | 0.930 | 57.9 | 45.7 | 19.8 | 16 |
| bounded lf=1.1 | 0.971 | 61.6 | 29.9 | 14.6 | 12 |
| bounded lf=1.25 | 0.975 | 63.7 | 22.1 | 14.1 | 14 |
| bounded lf=1.5 | 0.938 | 65.8 | 14.2 | 20.2 | 24 |
| bounded lf=2.0 | 0.872 | 67.8 | 7.3 | 28.8 | 41 |

Key movement on remove/add is 23.2% / 26.1% for every arm: it depends only on the ring.

At rate 3.0 the 3-replica phase is saturated (about 2.7 capacity), so goodput drops to about 0.67 at best (lf 1.1–1.25) for every router; that needs capacity or autoscaling, not routing.
