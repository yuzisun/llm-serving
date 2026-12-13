// Package blch is the bounded-load consistent-hash EPP plugin: the repo's BoundedLoadRouter
// running inside the llm-d-router EPP framework.
//
// Stage mapping (see docs/COMPATIBILITY.md):
//
//	Filter              membership sync + route + acquire; returns exactly one endpoint
//	PreRequest          commits the reservation (it is tentative until then)
//	ResponseBody (EOS)  release
//	RequestAbandoned    release
//
// Ring membership comes from Handle.PodList (all Ready pool endpoints), NOT from the candidates
// passed to Filter, so an upstream filter that drops a saturated endpoint cannot remove it from
// the ring and move its keys. Candidates only decide which nodes the clockwise walk may pick.
package blch

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"

	"github.com/yuzisun/llm-serving/epp-plugin/ring"
)

const (
	Type = "bounded-load-ch"

	DefaultVnodes         = 100
	DefaultLoadFactor     = 1.25
	DefaultKeyHeader      = "x-prefix-key"
	DefaultKeyPrefixBytes = 512
	DefaultTentativeTTL   = 10 * time.Second
)

// Params are the plugin's JSON parameters; zero values take the defaults above.
type Params struct {
	Vnodes         int     `json:"vnodes"`
	LoadFactor     float64 `json:"loadFactor"`
	KeyHeader      string  `json:"keyHeader"`
	KeyPrefixBytes int     `json:"keyPrefixBytes"`
	// TentativeTTL bounds how long a reservation may stay uncommitted (no PreRequest). It only
	// covers requests that fail between Filter and dispatch; committed reservations are never
	// timed out, only released by end-of-stream or abandonment.
	TentativeTTL string `json:"tentativeTTL"`
}

// Stats are monotonic counters, exposed for tests and later for Prometheus.
type Stats struct {
	Acquired, Spilled, Overflow, NoKey, NoCandidate atomic.Int64
	MembershipFallback, Committed, CommitMismatch   atomic.Int64
	Released, TentativeExpired                      atomic.Int64
	// Released split by the hook that did it.
	ReleasedAtEndOfStream, ReleasedAsAbandoned atomic.Int64
}

type tentative struct {
	node string
	at   time.Time
}

type Plugin struct {
	name      string
	router    *ring.Router
	members   func() []types.NamespacedName
	keyHeader string
	keyBytes  int
	ttl       time.Duration
	now       func() time.Time

	syncMu sync.Mutex // serializes membership reconciliation

	mu     sync.Mutex
	tent   map[string]tentative // reservations not yet committed by PreRequest
	causes map[string]int64     // end-of-stream notifications by termination cause
	Stats  Stats
}

var (
	_ fwksched.Filter             = (*Plugin)(nil)
	_ fwkrh.PreRequest            = (*Plugin)(nil)
	_ fwkrh.ResponseBodyProcessor = (*Plugin)(nil)
	_ fwkrh.RequestAbandoned      = (*Plugin)(nil)
)

// New builds a plugin. members returns the pool's Ready endpoints; nil falls back to the
// candidates passed to Filter (counted in Stats.MembershipFallback).
func New(name string, p Params, members func() []types.NamespacedName) (*Plugin, error) {
	if p.Vnodes == 0 {
		p.Vnodes = DefaultVnodes
	}
	if p.LoadFactor == 0 {
		p.LoadFactor = DefaultLoadFactor
	}
	if p.KeyHeader == "" {
		p.KeyHeader = DefaultKeyHeader
	}
	if p.KeyPrefixBytes == 0 {
		p.KeyPrefixBytes = DefaultKeyPrefixBytes
	}
	ttl := DefaultTentativeTTL
	if p.TentativeTTL != "" {
		d, err := time.ParseDuration(p.TentativeTTL)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("%s: bad tentativeTTL %q", Type, p.TentativeTTL)
		}
		ttl = d
	}
	if p.Vnodes < 1 || p.KeyPrefixBytes < 1 {
		return nil, fmt.Errorf("%s: vnodes and keyPrefixBytes must be >= 1", Type)
	}
	r, err := ring.NewBounded(p.Vnodes, p.LoadFactor)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Type, err)
	}
	return &Plugin{
		name: name, router: r, members: members, keyHeader: strings.ToLower(p.KeyHeader),
		keyBytes: p.KeyPrefixBytes, ttl: ttl, now: time.Now, tent: map[string]tentative{}, causes: map[string]int64{},
	}, nil
}

// Factory is the fwkplugin factory registered under Type.
func Factory(name string, parameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
	var p Params
	if parameters != nil {
		if err := parameters.Decode(&p); err != nil {
			return nil, fmt.Errorf("%s: parse parameters: %w", Type, err)
		}
	}
	var members func() []types.NamespacedName
	if handle != nil {
		members = handle.PodList
	}
	pl, err := New(name, p, members)
	if err != nil {
		return nil, err
	}
	if err := pl.RegisterMetrics(ctrlmetrics.Registry); err != nil {
		return nil, fmt.Errorf("%s: register metrics: %w", Type, err)
	}
	if handle != nil && handle.Context() != nil {
		go pl.sweepLoop(handle.Context())
	}
	return pl, nil
}

func (p *Plugin) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: Type, Name: p.name}
}

// EndOfStreamCauses returns how many end-of-stream notifications arrived per termination cause.
func (p *Plugin) EndOfStreamCauses() map[string]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]int64, len(p.causes))
	for k, v := range p.causes {
		out[k] = v
	}
	return out
}

// Load exposes the router's in-flight count for a node (tests and metrics).
func (p *Plugin) Load(node string) int { return p.router.Load(node) }

// Nodes returns the ring's current members.
func (p *Plugin) Nodes() []string { return p.router.Nodes() }

func id(ep fwksched.Endpoint) string { return ep.GetMetadata().ID.String() }

// syncMembership makes the ring's node set equal to the pool's Ready endpoints.
func (p *Plugin) syncMembership(candidates []fwksched.Endpoint) {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()
	var want []string
	if p.members != nil {
		for _, nn := range p.members() {
			want = append(want, nn.String())
		}
	}
	if len(want) == 0 {
		p.Stats.MembershipFallback.Add(1)
		for _, c := range candidates {
			want = append(want, id(c))
		}
	}
	sort.Strings(want)
	have := p.router.Nodes()
	if equal(want, have) {
		return
	}
	in := make(map[string]bool, len(want))
	for _, n := range want {
		in[n] = true
	}
	for _, n := range have {
		if !in[n] {
			p.router.RemoveNode(n)
		}
	}
	had := make(map[string]bool, len(have))
	for _, n := range have {
		had[n] = true
	}
	for _, n := range want {
		if !had[n] {
			p.router.AddNode(n, 1)
		}
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// keyOf derives the request's cache key: the explicit header, else the leading bytes of the
// prompt (chat messages in order, or the completion prompt), plus any cache salt.
func (p *Plugin) keyOf(req *fwksched.InferenceRequest) string {
	return KeyOf(req, p.keyHeader, p.keyBytes)
}

// KeyOf is keyOf for other plugins: header (lower-case name) if set, else the leading keyBytes of the prompt.
func KeyOf(req *fwksched.InferenceRequest, keyHeader string, keyBytes int) string {
	if v := req.Headers[keyHeader]; v != "" {
		return v
	}
	if req.Body == nil {
		return ""
	}
	var b strings.Builder
	salt := ""
	switch {
	case req.Body.ChatCompletions != nil:
		salt = req.Body.ChatCompletions.CacheSalt
		for _, m := range req.Body.ChatCompletions.Messages {
			b.WriteString(m.Role)
			b.WriteByte(':')
			b.WriteString(m.Content.PlainText())
			b.WriteByte('\n')
			if b.Len() >= keyBytes {
				break
			}
		}
	case req.Body.Completions != nil:
		salt = req.Body.Completions.CacheSalt
		b.WriteString(req.Body.Completions.Prompt.PlainText())
	default:
		return ""
	}
	s := b.String()
	if len(s) > keyBytes {
		s = s[:keyBytes]
	}
	if s == "" {
		return ""
	}
	return salt + "\x00" + s
}

// Filter reserves a node for the request and returns exactly that endpoint. With no usable key
// or no routable candidate it fails open and returns the candidates unchanged.
func (p *Plugin) Filter(_ context.Context, req *fwksched.InferenceRequest, eps []fwksched.Endpoint) []fwksched.Endpoint {
	if len(eps) == 0 {
		return eps
	}
	key := p.keyOf(req)
	if key == "" {
		p.Stats.NoKey.Add(1)
		return eps
	}
	p.syncMembership(eps)
	byID := make(map[string]fwksched.Endpoint, len(eps))
	for _, e := range eps {
		byID[id(e)] = e
	}
	home, err := p.router.Route(key)
	if err != nil {
		p.Stats.NoCandidate.Add(1)
		return eps
	}
	node, overflow, err := p.router.AcquireEligible(req.RequestID, key, func(n string) bool { _, ok := byID[n]; return ok })
	if err != nil {
		p.Stats.NoCandidate.Add(1)
		return eps
	}
	p.Stats.Acquired.Add(1)
	if node != home {
		p.Stats.Spilled.Add(1)
	}
	if overflow {
		p.Stats.Overflow.Add(1)
	}
	p.mu.Lock()
	p.tent[req.RequestID] = tentative{node: node, at: p.now()}
	p.mu.Unlock()
	return []fwksched.Endpoint{byID[node]}
}

// PreRequest commits the reservation: from here only end-of-stream or abandonment releases it.
func (p *Plugin) PreRequest(_ context.Context, req *fwksched.InferenceRequest, res *fwksched.SchedulingResult) error {
	p.mu.Lock()
	t, ok := p.tent[req.RequestID]
	delete(p.tent, req.RequestID)
	p.mu.Unlock()
	if !ok {
		return nil // not one of ours (no key / fail-open)
	}
	p.Stats.Committed.Add(1)
	if res != nil {
		if pr := res.ProfileResults[res.PrimaryProfileName]; pr != nil && len(pr.TargetEndpoints) > 0 && id(pr.TargetEndpoints[0]) != t.node {
			p.Stats.CommitMismatch.Add(1)
		}
	}
	return nil
}

func (p *Plugin) release(requestID string, by *atomic.Int64) {
	p.mu.Lock()
	delete(p.tent, requestID)
	p.mu.Unlock()
	if p.router.Release(requestID) {
		p.Stats.Released.Add(1)
		by.Add(1)
	}
}

// ResponseBody releases on the final chunk, whatever the termination cause.
func (p *Plugin) ResponseBody(_ context.Context, req *fwksched.InferenceRequest, resp *fwkrh.Response, _ *fwkdl.EndpointMetadata) {
	if resp != nil && resp.EndOfStream {
		p.mu.Lock()
		p.causes[string(resp.TerminationCause)]++
		p.mu.Unlock()
		p.release(req.RequestID, &p.Stats.ReleasedAtEndOfStream)
	}
}

// RequestAbandoned releases a request that will never reach response handling.
func (p *Plugin) RequestAbandoned(_ context.Context, req *fwksched.InferenceRequest) {
	p.release(req.RequestID, &p.Stats.ReleasedAsAbandoned)
}

// sweep releases tentative reservations older than the TTL (requests that died between Filter
// and dispatch). It never touches committed reservations.
func (p *Plugin) sweep(now time.Time) int {
	p.mu.Lock()
	var expired []string
	for rid, t := range p.tent {
		if now.Sub(t.at) >= p.ttl {
			expired = append(expired, rid)
			delete(p.tent, rid)
		}
	}
	p.mu.Unlock()
	for _, rid := range expired {
		if p.router.Release(rid) {
			p.Stats.TentativeExpired.Add(1)
		}
	}
	return len(expired)
}

func (p *Plugin) sweepLoop(ctx context.Context) {
	t := time.NewTicker(p.ttl / 2)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			p.sweep(now)
		}
	}
}
