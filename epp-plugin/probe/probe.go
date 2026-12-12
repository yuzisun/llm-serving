// Package probe is a throwaway EPP plugin used by the Phase 2a gate. It proves that a
// custom plugin can (a) pick the endpoint from a request-aware stage, (b) see the
// reservation commit, and (c) observe end-of-stream and abandonment, all keyed by
// RequestID. It is a stand-in for the bounded-load plugin, not the real policy.
package probe

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"sort"
	"sync"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

const (
	Type      = "probe-filter"
	KeyHeader = "x-prefix-key"
)

// Event is one observed lifecycle step for a request.
type Event struct {
	Kind      string // filter | pre-request | end-of-stream | abandoned
	RequestID string
	Endpoint  string
	Cause     string
}

type Plugin struct {
	name   string
	mu     sync.Mutex
	events []Event
}

var (
	_ fwksched.Filter             = (*Plugin)(nil)
	_ fwkrh.PreRequest            = (*Plugin)(nil)
	_ fwkrh.ResponseBodyProcessor = (*Plugin)(nil)
	_ fwkrh.RequestAbandoned      = (*Plugin)(nil)
)

// Factory is the fwkplugin factory registered under Type.
func Factory(name string, _ *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
	return &Plugin{name: name}, nil
}

func (p *Plugin) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: Type, Name: p.name}
}

func (p *Plugin) record(e Event) {
	p.mu.Lock()
	p.events = append(p.events, e)
	p.mu.Unlock()
}

// Events returns a copy of everything observed so far.
func (p *Plugin) Events() []Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Event(nil), p.events...)
}

func name(ep fwksched.Endpoint) string { return ep.GetMetadata().Name }

// Filter returns exactly one endpoint, chosen deterministically from the request key.
// Candidates are sorted first so the choice does not depend on framework ordering.
func (p *Plugin) Filter(_ context.Context, req *fwksched.InferenceRequest, eps []fwksched.Endpoint) []fwksched.Endpoint {
	if len(eps) == 0 {
		return nil
	}
	sorted := append([]fwksched.Endpoint(nil), eps...)
	sort.Slice(sorted, func(i, j int) bool { return name(sorted[i]) < name(sorted[j]) })
	h := fnv.New64a()
	_, _ = h.Write([]byte(req.Headers[KeyHeader]))
	chosen := sorted[h.Sum64()%uint64(len(sorted))]
	p.record(Event{Kind: "filter", RequestID: req.RequestID, Endpoint: name(chosen)})
	return []fwksched.Endpoint{chosen}
}

func (p *Plugin) PreRequest(_ context.Context, req *fwksched.InferenceRequest, res *fwksched.SchedulingResult) error {
	target := ""
	if res != nil {
		if pr := res.ProfileResults[res.PrimaryProfileName]; pr != nil && len(pr.TargetEndpoints) > 0 {
			target = name(pr.TargetEndpoints[0])
		}
	}
	p.record(Event{Kind: "pre-request", RequestID: req.RequestID, Endpoint: target})
	return nil
}

func (p *Plugin) ResponseBody(_ context.Context, req *fwksched.InferenceRequest, resp *fwkrh.Response, target *fwkdl.EndpointMetadata) {
	if resp == nil || !resp.EndOfStream {
		return
	}
	ep := ""
	if target != nil {
		ep = target.Name
	}
	p.record(Event{Kind: "end-of-stream", RequestID: req.RequestID, Endpoint: ep, Cause: string(resp.TerminationCause)})
}

func (p *Plugin) RequestAbandoned(_ context.Context, req *fwksched.InferenceRequest) {
	p.record(Event{Kind: "abandoned", RequestID: req.RequestID})
}
