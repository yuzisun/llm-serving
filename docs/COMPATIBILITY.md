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

