# epp-plugin

A custom EPP (endpoint picker) binary: the stock `llm-d/llm-d-router` v1.1.0 runner plus this repo's plugins. At the moment it contains only a throwaway **probe plugin** used to answer Phase 2a gate questions. The bounded-load router itself is not ported yet.

```
make epp-test    # go test -race ./...
make epp-build   # bin/llm-serving-epp
```

`probe-filter` implements `Filter`, `PreRequest`, `ResponseBodyProcessor` and `RequestAbandoned`. It picks one endpoint from a hash of the `x-prefix-key` header and records lifecycle events keyed by `RequestID`.

## What the tests prove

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
- The loader also injects flow-control policies, request parsers and a metrics data source. They are registered by the runner at startup; the tests copy the needed registrations from v1.1.0 `runner.go` (`stock_test.go`), which must be re-checked on every version bump.
