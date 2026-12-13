# Runbook: rollouts, rollback and failures (emulated pool)

Applies to the cluster `llm-serving` (context `gke_kubeflow-dsun_us-east4_llm-serving`), namespace `default`:
gateway `llm-gateway` → EPP `deploy/epp` (2 replicas) → workers `deploy/vllm-emulator` (4 replicas).
There is no spare GPU capacity in the real setup, so every procedure here assumes **no surge**: capacity drops to N-1
during a change, never below.

Status of the numbers: the procedures are in use; the impact figures come from E1/E2 (`bench/chaos.py`) and are
filled in below once those runs are done. Until then, each "what to expect" line says what is *expected* and why.

**Always first:** `scripts/guard-context.sh` (aborts unless the context is `llm-serving`). Never run any of this
against `ai-gateway-qa-01-ob`.

## How a worker leaves and joins
| Step | What happens | Where it is configured |
|---|---|---|
| Pod deleted (rollout, eviction, `kubectl delete`) | `preStop` runs first, if set; then SIGTERM | `lifecycle.preStop` (off by default; E1 tests 10 s) |
| SIGTERM | Emulator stops accepting connections and finishes in-flight requests, up to 45 s (`EMU_DRAIN_TIMEOUT`). Same model as vLLM's uvicorn shutdown. | `emulator/server.py` |
| Kill | SIGKILL after `terminationGracePeriodSeconds: 60` | `deploy/emulated/emulator.yaml` |
| EPP stops picking the pod | When its pod watch sees the pod unready or deleting (the lag is what E1/E2 measure) | llm-d-router datastore |
| Replacement | New pod, **new name** → the ring moves ~1/N of keys to it, and its cache is cold | Deployment |
| Crash (process exits) | Container restarts under the **same pod name** → keys return to it, with a cold cache | `restartPolicy: Always` |

Gap to watch: between SIGTERM (listener closed) and the EPP noticing, requests routed to the pod are refused, and the
gateway does not retry them (no retry policy is configured). `preStop: sleep` closes this gap by keeping the old pod
serving while removal propagates. E1 measures both settings.

## Worker rollout (new image or config)
```bash
scripts/guard-context.sh
kubectl set image deploy/vllm-emulator emulator=<image>      # or kubectl apply / patch
kubectl rollout status deploy/vllm-emulator --timeout=15m    # one pod at a time (maxSurge 0, maxUnavailable 1)
```
- PDB `maxUnavailable: 1` also limits voluntary evictions (node drain) to one worker at a time.
- **Watch:** `vllm:num_requests_waiting` per pod (queue builds on N-1 pods), gateway 5xx, TTFT/TPOT p95.
- **Expect:** a goodput dip for each pod replaced (N-1 capacity, plus a cold cache on the new pod), and reshuffled ring
  homes because every pod gets a new name. A 4-pod rollout replaces 4 caches in sequence.
- **Canary (manual, until scripted):** `kubectl rollout pause deploy/vllm-emulator` right after the first new pod is Ready,
  compare that pod's TTFT/TPOT and error rate with the others for a few minutes, then `kubectl rollout resume`.

### Rollback
```bash
kubectl rollout undo deploy/vllm-emulator          # previous ReplicaSet, same one-at-a-time pace
kubectl rollout status deploy/vllm-emulator
```
A rollback is itself a full rollout: it costs another round of cold caches. Pausing early is cheaper than undoing late.

## EPP change (config or image)
```bash
kubectl create configmap epp-config --dry-run=client -o yaml --from-file=config.yaml=<file> | kubectl apply -f -
kubectl rollout restart deploy/epp && kubectl rollout status deploy/epp
kubectl logs deploy/epp --tail=200 | grep "parsed config"       # config accepted
```
- The deployment uses 2 replicas, `maxSurge: 0`, one at a time. Envoy keeps serving through the remaining replica (verified in the HA
  test, `docs/COMPATIBILITY.md`).
- After a restart, Envoy's long-lived connections land on one EPP replica or split across both (8 of 14 restarts
  split). For the default llm-d scorers, that changes the hit rate (79% vs 66%) because their prefix map is per
  replica. **Check which mode you got** (`llm_d_epp_fairness_id_resolved_total` per EPP pod) before reading
  benchmark results. The bounded-load ring is unaffected.
- Restarting the EPP clears the default scorers' prefix map. Expect a short hit-rate dip while it relearns. The ring has no state to lose.

## Worker failure
| Symptom | Likely cause | Action |
|---|---|---|
| One pod's restarts climbing | Process crash; liveness (`/health`, 6 × 20 s) | `kubectl logs <pod> --previous`; the container restarts by itself |
| Pod Running but not Ready | Startup delay (`/ready` waits for the calibrated model-load time) | Wait for `startupProbe` (up to 150 s); the EPP skips unready pods |
| 503s from the gateway during a change | Requests routed to a pod that already closed its listener | Expected without `preStop`; see E1 numbers |
| Hit rate drops after a change | New pod names moved ring keys; cold caches | Expected, recovers as caches refill |
| Requests stuck at 15 s | Gateway route timeout | `deploy/gate/pool.yaml` BackendTrafficPolicy sets 600 s; check it is applied |

Node loss behaves like several pods deleted at once without a drain (no SIGTERM, so in-flight streams are cut). Not
measured yet (E3).

## Resetting the emulators between experiments
```bash
kubectl exec <pod> -- python -c "import urllib.request as u;print(u.urlopen(u.Request('http://localhost:8000/admin/reset',data=b'{}')).read().decode())"
```
- The reset clears the cache and counters. It returns 409 if requests are in flight.
- The JSON body can override the cost model, e.g. `{"prefill_scale": 2}` or `{"cache_config_info": true}`.
- `bench/run_arms.py` and `bench/chaos.py` do this for every pod.

## Disruption experiments (E1/E2)
```bash
uv run python -m bench.chaos --scenario none       --arm ring-lf1.25 --rate 14   # control
uv run python -m bench.chaos --scenario rollout    --arm ring-lf1.25 --rate 14 [--prestop-sleep 10]
uv run python -m bench.chaos --scenario delete-pod --arm ring-lf1.25 --rate 14
uv run python -m bench.chaos --scenario crash      --arm ring-lf1.25 --rate 14
uv run python -m bench.disruption results/chaos/*.json
```
- Each run: 240 s of load at 14 req/s (about 70% of what 4 pods sustain). The fault is injected at 60 s, and the victim is the ring home of the hot key.
- Output per run:
  - goodput before and after the fault
  - the worst 5 s window
  - recovery time (until windows are back within 5 points of the baseline)
  - errors, split into no response / HTTP status / cut mid-stream
  - requests that reached a pod while it was unready or terminating (EPP lag)
  - hit rate before the fault vs the first 60 s after it
- Raw runs stay in `results/chaos/` and are not committed.

### Results
Not run yet.
