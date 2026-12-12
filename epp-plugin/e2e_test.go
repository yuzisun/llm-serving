package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"

	"github.com/yuzisun/llm-serving/epp-plugin/blch"
)

const blchYAML = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: utilization-detector
- type: bounded-load-ch
  parameters:
    loadFactor: 1.25
- type: max-score-picker
- type: single-profile-handler
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: utilization-detector
  - pluginRef: bounded-load-ch
  - pluginRef: max-score-picker
`

type cluster struct {
	sched   *scheduling.Scheduler
	plugin  *blch.Plugin
	metrics map[string]*fwkdl.Metrics
	names   []string
}

func newCluster(t *testing.T, names ...string) *cluster {
	t.Helper()
	registerStock()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	c := &cluster{metrics: map[string]*fwkdl.Metrics{}, names: names}
	for _, n := range names {
		c.metrics[n] = &fwkdl.Metrics{}
	}
	podList := func() []types.NamespacedName {
		out := make([]types.NamespacedName, len(c.names))
		for i, n := range c.names {
			out[i] = types.NamespacedName{Namespace: "ns", Name: n}
		}
		return out
	}
	handle := fwkplugin.NewEppHandle(ctx, podList)
	raw, _, err := loader.LoadRawConfig([]byte(blchYAML), logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := loader.InstantiateAndConfigure(raw, handle, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	c.sched = scheduling.NewSchedulerWithConfig(cfg.SchedulerConfig)
	pl, ok := handle.Plugin("bounded-load-ch").(*blch.Plugin)
	if !ok {
		t.Fatal("bounded-load-ch not instantiated through the loader")
	}
	c.plugin = pl
	return c
}

// candidates builds a fresh snapshot per request, like the datastore does: NewEndpoint copies
// its inputs, and the stock saturation filter drops metrics older than 200ms.
func (c *cluster) candidates() []fwksched.Endpoint {
	out := make([]fwksched.Endpoint, 0, len(c.names))
	for _, n := range c.names {
		m := *c.metrics[n]
		m.UpdateTime = time.Now()
		out = append(out, fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "ns", Name: n}, Name: n}, &m, nil))
	}
	return out
}

func (c *cluster) schedule(t *testing.T, id, key string) (string, *fwksched.InferenceRequest, *fwksched.SchedulingResult) {
	t.Helper()
	req := &fwksched.InferenceRequest{RequestID: id, Headers: map[string]string{blch.DefaultKeyHeader: key}}
	res, err := c.sched.Schedule(context.Background(), req, c.candidates())
	if err != nil {
		t.Fatalf("Schedule(%s): %v", id, err)
	}
	targets := res.ProfileResults[res.PrimaryProfileName].TargetEndpoints
	if len(targets) != 1 {
		t.Fatalf("want one target, got %d", len(targets))
	}
	return targets[0].GetMetadata().Name, req, res
}

func (c *cluster) finish(req *fwksched.InferenceRequest, node string) {
	meta := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "ns", Name: node}, Name: node}
	c.plugin.ResponseBody(context.Background(), req, &fwkrh.Response{EndOfStream: true}, meta)
}

func TestEndToEndThroughFrameworkScheduler(t *testing.T) {
	c := newCluster(t, "p0", "p1", "p2", "p3")

	// 1. Same key, same endpoint, through the real scheduler and config loader.
	n1, r1, res1 := c.schedule(t, "a", "key-1")
	if err := c.plugin.PreRequest(context.Background(), r1, res1); err != nil {
		t.Fatal(err)
	}
	c.finish(r1, n1)
	n2, r2, _ := c.schedule(t, "b", "key-1")
	c.finish(r2, n2)
	if n1 != n2 {
		t.Fatalf("key-1 went to %s then %s", n1, n2)
	}

	// 2. The stock saturation filter (listed first) drops the key's home: the request must spill
	//    to another endpoint, not fail, and the ring must still contain every pool endpoint.
	home := n1
	c.metrics[home].WaitingQueueSize = 100
	n3, r3, res3 := c.schedule(t, "c", "key-1")
	if n3 == home {
		t.Fatalf("scheduled onto saturated %s", home)
	}
	if err := c.plugin.PreRequest(context.Background(), r3, res3); err != nil {
		t.Fatal(err)
	}
	if got := len(c.plugin.Nodes()); got != 4 {
		t.Fatalf("ring has %d members, want 4: saturation must not change membership", got)
	}
	c.finish(r3, n3)

	// 3. Saturation clears: the key goes home again, nothing churned.
	c.metrics[home].WaitingQueueSize = 0
	n4, r4, _ := c.schedule(t, "d", "key-1")
	c.finish(r4, n4)
	if n4 != home {
		t.Fatalf("key-1 should return to %s, got %s", home, n4)
	}
	if l := totalLoad(c); l != 0 {
		t.Fatalf("leaked load %d", l)
	}
}

func TestEndToEndHotKeySpreadsAcrossPool(t *testing.T) {
	c := newCluster(t, "p0", "p1", "p2", "p3")
	seen := map[string]int{}
	for i := 0; i < 200; i++ {
		n, req, res := c.schedule(t, fmt.Sprintf("r%d", i), "hot")
		_ = c.plugin.PreRequest(context.Background(), req, res)
		seen[n]++
	}
	if len(seen) != 4 {
		t.Fatalf("hot key reached %d endpoints, want all 4: %v", len(seen), seen)
	}
	t.Logf("distribution of 200 in-flight requests for one key: %v", seen)
}

func totalLoad(c *cluster) int {
	n := 0
	for _, node := range c.plugin.Nodes() {
		n += c.plugin.Load(node)
	}
	return n
}
