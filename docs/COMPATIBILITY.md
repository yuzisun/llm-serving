# Compatibility and upstream evidence

Looked up 2026-12-12 against `llm-d/llm-d-router` tag **v1.1.0** (released 2026-12-04). These describe upstream source at that tag. They are **not** proof that our deployment works: every behaviour in "Still to prove" needs a test in the Phase 2a gate. Version candidates are in `platform/versions.yaml`.

## Verified from upstream source (v1.1.0)

| Item | Finding | Source |
|---|---|---|
| Out-of-tree plugins | Own Go module, own `main`: `fwkplugin.Register(type, stability, factory)` then `runner.NewRunner().WithExecutableName(...).Run(...)`. `StabilityAlpha` needs `--allow-experimental-plugins`. Reusing a type name replaces the earlier factory. | `docs/plugins-vs-builtins.md` |
| EPP config | `apiVersion: llm-d.ai/v1`, `kind: EndpointPickerConfig`, `plugins[]` (name, type, parameters), `schedulingProfiles[].plugins[]` (`pluginRef`, `weight`). | same |
| Picker | `Picker.Pick(ctx, scoredPods []*ScoredEndpoint) *ProfileRunResult`: **no request argument**. Filters, scorers and the profile handler do receive `*InferenceRequest`. | `framework/interface/scheduling/plugins.go` |
| Reservation commit | `PreRequest.PreRequest(ctx, request, schedulingResult) error` runs after scheduling, with the request. | `framework/interface/requesthandling/plugins.go` |
| Response lifecycle | `ResponseBodyProcessor.ResponseBody(ctx, request, response, targetEndpoint)`; `Response` has `EndOfStream bool`, `TerminationCause` (`natural`, `client-disconnect`, `evicted`, `error`, `not-observed`) and `CompleteTimestamp`. Also `ResponseHeaderProcessor` and `ResponseStreaming`/`ResponseComplete` extension points. | `.../requesthandling/types.go` |
| Early abandonment | `RequestAbandoned.RequestAbandoned(ctx, request)` for requests that never reach response handling. | `.../requesthandling/plugins.go` |
| Extra built-in stages | `Screener`, `Admitter`, `DataProducer` (request-handling or scheduling phase), plus builtin flow control and eviction. | same |
| Dependencies | `gateway-api-inference-extension v1.6.2`, `gateway-api v1.6.3`, `controller-runtime v0.25.3`, `client-go v0.37.3`, Go 1.27.4. | `go.mod` |

## What this means for our plugin

- **Request key for the picker.** Because `Pick` has no request, compute the key in a request-aware stage (a `Filter`/`Scorer`/`ProfileHandler`, or a `DataProducer`) and hand it to the picker through request-scoped state, never a shared "current request" field. Which mechanism the framework offers for that is still to prove.
- **acquire / release mapping.**
  - Choose the node in the picker. Commit the reservation in `PreRequest`, where both `request` and the final result are available.
  - Release in a `ResponseBodyProcessor` when `EndOfStream` is true, using `TerminationCause` to record why.
  - Also implement `RequestAbandoned` for requests that never reach response handling.
- **Config correction.** The first plan draft showed `inference.networking.x-k8s.io/v1alpha1`; at this tag the config is `llm-d.ai/v1`.

## Still to prove in the Phase 2a gate

1. A custom EPP binary builds, registers the picker, and the resolved profile shows no stock scorer or picker influencing the choice.
2. A request-scoped key reaches the picker under concurrency, with no shared mutable request field.
3. Reservations survive response headers and first token and are released exactly once on: normal end, connect failure, 503, abort before dispatch, mid-stream reset, client cancel, deadline, duplicate notifications, and EPP restart.
4. Endpoint discovery by Pod UID, Ready/terminating filtering, relist/reconnect, and candidate snapshots copied rather than retained.
5. The chosen gateway streams SSE without buffering and passes `traceparent` and the chosen-pod header.
6. Whether KServe `LLMInferenceService` accepts a custom scheduler image/config without restoring a stock profile; otherwise a plain worker Deployment with our own InferencePool.
7. Scale target ownership (KEDA versus KServe) and zero-replica behaviour.
8. vLLM v0.35.0 on L4 with the chosen FP8/AWQ checkpoint: startup, 8192-token context, and the KV budget.

## Verified in this repo (`epp-plugin/`, `go test -race ./...`, PR #7)

Gate items 1 and 2 are covered at the unit level. Nothing here runs against a cluster or the gateway yet.

| Gate item | Result | Evidence |
|---|---|---|
| 1. Custom EPP builds and registers the plugin | **Done** | `go build` produces the runner binary with `probe-filter` registered; the framework's own loader (`LoadRawConfig` + `InstantiateAndConfigure`) accepts the config |
| 1. Resolved profile has no stock scorer or extra profile | **Done, with a finding** | `TestDefaultsAppendSaturationFilterAfterOurPlugin`, `TestExplicitDetectorOrderIsPreservedAndNotDuplicated` |
| 1. The framework scheduler's decision is our plugin's | **Done** | `TestSchedulerDecisionIsTheCustomPluginsChoice` runs the real `Scheduler.Schedule` over the resolved config: one target, same key gives the same endpoint, keys spread over endpoints |
| 2. Request-scoped key under concurrency | **Done at unit level** | A request-aware `Filter` picks the endpoint (so `Picker.Pick`, which has no request, is not needed for the key); 200 concurrent requests under `-race` match their single-threaded choices; per-request state is keyed by `RequestID` |
| 3. Reservation lifecycle (release exactly once) | **Not done** | The probe only records hook calls when invoked directly by its tests. It does not show the framework dispatches `PreRequest`/`ResponseBody`/`RequestAbandoned` on real stream paths |

### Finding: the loader injects a stock saturation filter after our plugin
`ensureSaturationDetector` appends `utilization-detector` (a `Filter`) to every scheduling profile that does not already list it, at the end. Our filter returns a single endpoint, so a stock "saturated" verdict on that endpoint would leave no candidates instead of letting the ring spill clockwise.

Decision for the real plugin: list the saturation detector explicitly **before** our plugin (pinned by the second test), so the ring walks only over unsaturated endpoints, or replace it through `flowControl.saturationDetector`. Either way the bounded-load cap is the only per-endpoint spill rule. Consequence to design for: our plugin then sees a filtered candidate set, so ring membership must come from the framework's endpoint discovery, not from the candidates passed to `Filter`, or a saturated node would be removed from the ring and its keys would churn.

### Other notes
- The loader also injects flow-control policies, request parsers and a metrics data source. They are registered by the runner at startup; the tests copy the needed registrations from v1.1.0 `runner.go` (`epp-plugin/stock_test.go`), which must be re-checked on every version bump.


## `bounded-load-ch` plugin (`epp-plugin/blch`)

The real plugin: `Filter` (membership sync from `Handle.PodList`, route, acquire among the candidates, return exactly one endpoint), `PreRequest` (commit), `ResponseBody` on `EndOfStream` (release), `RequestAbandoned` (release). Recommended profile: `[utilization-detector, bounded-load-ch, max-score-picker]`.

| Behaviour | Evidence |
|---|---|
| Membership is the pool (`PodList`), not the candidates: a saturated endpoint dropped by the stock filter stays in the ring, its key spills and returns home, nothing churns | `TestMembershipComesFromPoolNotCandidates`, `TestEndToEndThroughFrameworkScheduler` (real loader + scheduler + stock `utilization-detector`) |
| Only the removed endpoint's keys move when the pool shrinks | `TestPoolChangeMovesOnlyTheRemovedEndpointsKeys` |
| Release exactly once for natural end, client disconnect, error, eviction; first-token and mid-stream chunks do not release; duplicate EOS and late abandon are no-ops | `TestLifecycleReleasesOnEveryTerminationPath` (hooks called directly) |
| Reservation made in `Filter` is tentative until `PreRequest`; uncommitted ones expire after `tentativeTTL`, committed ones never time out | `TestSweepReleasesOnlyUncommittedReservations` |
| Fail-open: no key, or no routable candidate, returns the candidates unchanged and reserves nothing | `TestFailOpenWithoutKeyOrRoutableCandidate` |
| 16 goroutines of full lifecycle leave zero load, acquired == released | `TestConcurrentLifecycleLeavesZeroLoad` (`-race`) |

**Still not proven (gate item 3):** the tests call the hooks directly. They do not show that the framework dispatches `PreRequest`, `ResponseBody(EndOfStream)` and `RequestAbandoned` on real stream paths (connect failure, 503, abort before dispatch, mid-stream reset, client cancel, deadline, EPP restart), nor that cleanup reaches the EPP process holding the reservation. That needs a running EPP behind a gateway.

### More framework behaviour found while writing the tests
- `scheduling.NewEndpoint` **copies** its metadata, metrics and attributes; the datastore instead hands out immutable snapshots (`NewEndpointFromSnapshot`). Tests must rebuild endpoints per request.
- The stock `utilization-detector` filter also drops endpoints whose metrics are missing or older than 200 ms, and **fails open** (returns every endpoint) if it would drop all of them. Our plugin therefore sees a stale endpoint as "not a candidate" and spills around it, but never sees an empty candidate set from it.
- If every candidate is at its cap while the slack sits on filtered-out endpoints, the plugin falls back to the least-loaded candidate (`Stats.Overflow`) rather than failing the request.
- Reservations are keyed by `RequestID`; a gateway or EPP retry that reuses the id keeps the same node (acquire is idempotent). Whether a retry should instead pick another node is a decision for the retry owner.

## Lifecycle gate against the real EPP (`epp-plugin/lifecycle`)

`go test ./lifecycle/` runs the real EPP in-process (`runner.Run`, file discovery over 4 endpoints, the real ext_proc gRPC server, our `bounded-load-ch` plugin) and drives it with a client that plays Envoy: request headers + body, then response headers and body chunks, then stream end or teardown. It reads the plugin's load directly. This is gate item 3, minus a real gateway.

| Path | What the EPP did | Result |
|---|---|---|
| Normal stream | `PreRequest` ran (every scheduled request was committed); first-token and mid-stream chunks did not release; the final chunk released via `ResponseBody(EndOfStream)`, cause `natural` | load back to baseline |
| Client cancel mid-stream | framework **synthesized** `ResponseBody(EndOfStream)` with cause `client-disconnect` | released |
| Abort after pick, before any response | same: `client-disconnect` end-of-stream | released |
| Upstream 503, then stream close | `ResponseBody(EndOfStream)` with cause `error` | released |
| Headers-only response (end_of_stream on headers), then stream close | released on stream close | released |
| Duplicate final chunk | no double release, a neighbouring request stays counted | ok |
| 24 concurrent streams, mixed normal / cancel / 503 / abort | `acquired == committed == released`, no commit mismatches | net zero load |
| Cancel before the body completes; request rejected by the framework (400) | plugin never saw it | nothing reserved |
| Stream left open past `tentativeTTL` | committed reservations have no timer | still held; released on teardown |

Mechanism, as observed in v1.1.0: every path above released through `ResponseBody` with `EndOfStream`; the cause tells the reason. **`RequestAbandoned` never fired** in any scenario I could construct, so its trigger is unknown and I do not rely on it. The uncommitted-reservation sweeper covers a request that dies between `Filter` and `PreRequest` (unit tested, not reachable through ext_proc here).

### Still not proven
- **Real gateway behaviour.** The 503 and headers-only cases release only because the stream is closed afterwards. That assumes Envoy ends the ext_proc stream on every termination, including deadline expiry and an upstream reset mid-stream, and that the ext_proc processing mode delivers response headers and body to the EPP. Needs a gateway test (Envoy Gateway or GKE Gateway) with timeouts configured; a stream the gateway never closes keeps its reservation.
- **EPP restart.** State is in memory. A restart drops every reservation along with the ext_proc streams that held them; behaviour of requests in flight at that moment depends on the gateway's failure mode. Not tested.
- **Two EPP replicas.** Each holds its own loads; a stream stays on one replica, so cleanup reaches the owner, but that is a property of how the gateway balances ext_proc connections and is not tested.
- **Retries.** If the gateway or EPP retries with the same request id, acquire is idempotent and keeps the same node.

## Gate run on the cluster (Envoy AI Gateway v1.3.0 + Envoy Gateway v1.10.1, 2026-12-12)
Path: client -> `llm-gateway` (Envoy) -> AI Gateway extension -> `InferencePool emu-pool` -> our EPP (`llm-serving-epp:v0`,
llm-d-router v1.1.0 + `bounded-load-ch`) -> 4 emulator pods (`vllm-emulator:v1`). Manifests: `deploy/gate/`. One EPP replica.
Emulated workers, not vLLM: this proves gateway/EPP/plugin behaviour, not model performance.

**Proven through real Envoy**
- Routing works end to end. 8 distinct prompts x 5 requests: every prompt stayed on one pod (8/8), 3 of 4 pods used, per-pod
  prefix-cache hits rose on the serving pods.
- Lifecycle accounting (plugin metrics scraped live from the EPP; first live check of PR #14's metrics):
  - 20 normal requests: `end_of_stream{cause=natural}` +20, released +20, in-flight 0.
  - 6 client cancels mid-stream: `cause=client-disconnect` +6, in-flight 0.
  - Hard-killed pods mid-stream (`--grace-period=0 --force`): 5 of 8 streams truncated, all reservations released, in-flight 0.
  - Envoy reports upstream resets and gateway timeouts to the plugin as `cause=client-disconnect`, so they cannot be told apart
    from a client cancel. `RequestAbandoned` still never fired.
- `tentative_expired_total` and `released_total{hook=abandoned}` stayed 0 in every run.

**Findings**
- **Envoy's default 15 s route timeout truncates long streams** (HTTP 200, cut mid-stream, ~1000 of 1500 chunks). Fixed with a
  `BackendTrafficPolicy` (`requestTimeout: 600s`); afterwards 8/8 long streams completed. Any real deployment must set this
  explicitly and choose it against the longest legitimate generation.
- **Single EPP replica is an availability gap.** Force-killing it during a 45 s probe: 15 of 94 requests returned 500 over ~10 s;
  ~5 more succeeded with no EPP involvement (`failureMode: FailOpen` lets Envoy route without a pick, so no hash affinity and
  no load accounting). A graceful `kubectl delete` showed no errors (old pod kept serving during shutdown); in-flight streams
  survived both restarts.
- The EPP metrics endpoint needs `--metrics-endpoint-auth=false` to be scraped without a token (also what GMP needs).
- Emulator bug found by this run: it rejected chunked request bodies (Envoy sends them after the EPP rewrites the body). Fixed.
- `InferenceObjective`/`InferenceModelRewrite` CRDs (`llm-d.ai`) are not in the GIE manifests; vendored in `platform/llm-d-router-crds/`.

**Still not proven**
- Two EPP replicas (leader election / how Envoy balances ext_proc streams / split load counters), and EPP behaviour under
  load-factor spill (these runs never exceeded the cap; `spill`/`overflow` stayed 0).
- Gateway timeouts shorter than generation time with the policy in place (only the 15 s default was exercised).
- Real vLLM workers (L4 not yet acquired).

## Two EPP replicas and load-factor spill (same setup, EPP `replicas: 2`, no leader election)
**Spill under a hot key: proven.** 80 concurrent streams of one prompt (`loadFactor 1.25`, 4 pods): pods held 25/25/25/5
in flight (cap 26), 55 spilled, 0 overflow, 80/80 streams completed. The emulator pods' own `num_requests_running`
matched the plugin's per-node load exactly (25/25/25/5), so the plugin's accounting agrees with the workers. Without the
bound, all 80 would have gone to the key's home pod.

**Envoy used only one EPP replica.** Across 40 distinct-prompt requests and the 80-stream burst, one replica counted every
acquire and the other counted none (the ext_proc gRPC connection goes to a single pod through the Service). So two
replicas behave as **hot standby, not shared load**; the split-counter concern in the plan does not arise in this topology,
but it is not guaranteed and was not forced either way (a headless Service or several Envoy replicas could change it).

**Failover with a standby: no errors.** Force-killing the active replica during a 45 s probe: 106/106 requests returned 200
(slowest 0.38 s), versus 15/94 failing with a single replica. The former standby then counted 101 acquires, so it took over;
the few requests in the switch-over moment were likely routed fail-open (no affinity, not counted) but did not fail.
The killed replica's reservations vanished with it; in-flight streams were unaffected.

**Still not proven:** shared load across two active EPPs; leader-election mode; gateway timeouts shorter than a generation
with the policy in place; real vLLM workers; behaviour at emulator saturation (queueing, KV pressure) under the router.
