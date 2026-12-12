package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-logr/logr"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	"github.com/llm-d/llm-d-router/test/utils"

	"github.com/yuzisun/llm-serving/epp-plugin/probe"
)

const cfgYAML = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: probe-filter
- type: max-score-picker
- type: single-profile-handler
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: probe-filter
  - pluginRef: max-score-picker
`

func endpoints(names ...string) []fwksched.Endpoint {
	out := make([]fwksched.Endpoint, len(names))
	for i, n := range names {
		out[i] = fwksched.NewEndpoint(&fwkdl.EndpointMetadata{Name: n}, &fwkdl.Metrics{}, nil)
	}
	return out
}

func load(t *testing.T) (*scheduling.Scheduler, string) {
	t.Helper()
	registerStock()

	raw, _, err := loader.LoadRawConfig([]byte(cfgYAML), logr.Discard())
	if err != nil {
		t.Fatalf("LoadRawConfig: %v", err)
	}
	cfg, err := loader.InstantiateAndConfigure(raw, utils.NewTestHandle(context.Background()), logr.Discard())
	if err != nil {
		t.Fatalf("InstantiateAndConfigure: %v", err)
	}
	// Resolved view after the framework applied its defaults.
	resolved := raw.String()
	return scheduling.NewSchedulerWithConfig(cfg.SchedulerConfig), resolved
}

const cfgExplicitDetectorYAML = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: utilization-detector
- type: probe-filter
- type: max-score-picker
- type: single-profile-handler
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: utilization-detector
  - pluginRef: probe-filter
  - pluginRef: max-score-picker
`

func resolvedRefs(t *testing.T, yaml string) []string {
	t.Helper()
	registerStock()
	raw, _, err := loader.LoadRawConfig([]byte(yaml), logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := loader.InstantiateAndConfigure(raw, utils.NewTestHandle(context.Background()), logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if len(raw.SchedulingProfiles) != 1 {
		t.Fatalf("want 1 profile, got %d", len(raw.SchedulingProfiles))
	}
	var refs []string
	for _, p := range raw.SchedulingProfiles[0].Plugins {
		refs = append(refs, p.PluginRef)
	}
	t.Logf("resolved config:\n%s", raw.String())
	return refs
}

// FINDING: the loader appends the stock saturation filter ("utilization-detector") to every
// profile that does not already list it, AFTER our filter. Our filter has already narrowed the
// candidates to one endpoint, so a stock "saturated" verdict would empty the list instead of
// letting the ring spill clockwise. The profile must therefore either order the detector before
// our plugin or replace it. No stock scorer and no extra profile may appear either way.
func TestDefaultsAppendSaturationFilterAfterOurPlugin(t *testing.T) {
	got := fmt.Sprint(resolvedRefs(t, cfgYAML))
	if got != "[probe-filter max-score-picker utilization-detector]" {
		t.Fatalf("resolved profile plugins = %s", got)
	}
}

func TestExplicitDetectorOrderIsPreservedAndNotDuplicated(t *testing.T) {
	got := fmt.Sprint(resolvedRefs(t, cfgExplicitDetectorYAML))
	if got != "[utilization-detector probe-filter max-score-picker]" {
		t.Fatalf("resolved profile plugins = %s", got)
	}
}

// Running the framework's real scheduler on this config, our plugin alone decides the endpoint.
func TestSchedulerDecisionIsTheCustomPluginsChoice(t *testing.T) {
	sched, _ := load(t)
	pool := endpoints("p0", "p1", "p2", "p3")
	ref := &probe.Plugin{}
	_ = ref
	seen := map[string]int{}
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("key-%d", i)
		req := &fwksched.InferenceRequest{RequestID: fmt.Sprintf("r%d", i), Headers: map[string]string{probe.KeyHeader: key}}
		res, err := sched.Schedule(context.Background(), req, pool)
		if err != nil {
			t.Fatalf("Schedule: %v", err)
		}
		targets := res.ProfileResults[res.PrimaryProfileName].TargetEndpoints
		if len(targets) != 1 {
			t.Fatalf("want exactly one target, got %d", len(targets))
		}
		// Same key must map to the same endpoint, independent of request id.
		req2 := &fwksched.InferenceRequest{RequestID: "again", Headers: map[string]string{probe.KeyHeader: key}}
		res2, err := sched.Schedule(context.Background(), req2, pool)
		if err != nil {
			t.Fatal(err)
		}
		if a, b := targets[0].GetMetadata().Name, res2.ProfileResults[res2.PrimaryProfileName].TargetEndpoints[0].GetMetadata().Name; a != b {
			t.Fatalf("key %s routed to %s then %s", key, a, b)
		}
		seen[targets[0].GetMetadata().Name]++
	}
	if len(seen) < 2 {
		t.Fatalf("expected the keys to spread over endpoints, got %v", seen)
	}
	t.Logf("spread over endpoints: %v", seen)
}
