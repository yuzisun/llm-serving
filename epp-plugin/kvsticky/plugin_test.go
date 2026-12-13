package kvsticky

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
)

type pod struct {
	name             string
	running, waiting int
	cached, total    int // cached < 0: no match info
}

func eps(p *Plugin, pods ...pod) []fwksched.Endpoint {
	out := make([]fwksched.Endpoint, len(pods))
	for i, x := range pods {
		md := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: x.name}, Name: x.name}
		e := fwksched.NewEndpoint(md, &fwkdl.Metrics{RunningRequestsSize: x.running, WaitingQueueSize: x.waiting}, nil)
		if x.cached >= 0 {
			e.Put(p.key, attrprefix.NewPrefixCacheMatchInfo(x.cached, x.total, 16))
		}
		out[i] = e
	}
	return out
}

func req(key string) *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{RequestID: "r", Headers: map[string]string{"x-prefix-key": key}}
}

func name(e fwksched.Endpoint) string { return e.GetMetadata().ID.Name }

func mustNew(t *testing.T, p Params) *Plugin {
	t.Helper()
	pl, err := New("kvs", p)
	if err != nil {
		t.Fatal(err)
	}
	return pl
}

func TestLeastLoadedHolderWins(t *testing.T) {
	p := mustNew(t, Params{})
	e := eps(p, pod{"a", 3, 0, 10, 10}, pod{"b", 1, 0, 6, 10}, pod{"c", 0, 0, 0, 10}, pod{"d", 2, 0, 2, 10})
	got, kind := p.Choose(req("k"), e)
	// holders: a (10/10) and b (6/10 >= half); d holds 2/10 < half; idle c holds nothing
	if name(got) != "b" || kind != "holder" {
		t.Fatalf("got %s/%s, want b/holder", name(got), kind)
	}
}

func TestSpillWhenHolderAtCap(t *testing.T) {
	p := mustNew(t, Params{LoadFactor: 1.0})
	// total 9, cap = ceil(1.0 * 10 / 4) = 3; the only holder has 4
	e := eps(p, pod{"a", 4, 0, 10, 10}, pod{"b", 2, 0, 0, 10}, pod{"c", 1, 0, 0, 10}, pod{"d", 2, 0, 0, 10})
	got, kind := p.Choose(req("k"), e)
	if name(got) != "c" || kind != "spill" {
		t.Fatalf("got %s/%s, want c/spill", name(got), kind)
	}
}

func TestNewKeyGoesToLeastLoadedAndTiesAreStablePerKey(t *testing.T) {
	p := mustNew(t, Params{})
	e := eps(p, pod{"a", 0, 0, 0, 10}, pod{"b", 0, 0, 0, 10}, pod{"c", 0, 1, 0, 10}, pod{"d", 0, 0, 0, 10})
	first, kind := p.Choose(req("k1"), e)
	if kind != "new" || name(first) == "c" {
		t.Fatalf("got %s/%s", name(first), kind)
	}
	for i := 0; i < 5; i++ { // a second replica computes the same answer
		again, _ := mustNew(t, Params{}).Choose(req("k1"), e)
		if name(again) != name(first) {
			t.Fatalf("tie-break not deterministic: %s vs %s", name(again), name(first))
		}
	}
	seen := map[string]bool{}
	for _, k := range []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"} {
		got, _ := p.Choose(req(k), e)
		seen[name(got)] = true
	}
	if len(seen) < 2 {
		t.Fatalf("ties always go to one endpoint: %v", seen)
	}
}

func TestNoMatchInfoFallsBackToLeastLoaded(t *testing.T) {
	p := mustNew(t, Params{})
	e := eps(p, pod{"a", 2, 0, -1, 0}, pod{"b", 0, 1, -1, 0}, pod{"c", 0, 0, -1, 0})
	got, kind := p.Choose(req("k"), e)
	if name(got) != "c" || kind != "no_info" {
		t.Fatalf("got %s/%s", name(got), kind)
	}
}

func TestScoreMarksExactlyOneEndpoint(t *testing.T) {
	p := mustNew(t, Params{})
	e := eps(p, pod{"a", 0, 0, 10, 10}, pod{"b", 0, 0, 0, 10})
	s := p.Score(context.Background(), req("k"), e)
	if len(s) != 2 || s[e[0]] != 1 || s[e[1]] != 0 || p.Stats.Holder.Load() != 1 {
		t.Fatalf("scores %v stats %+v", s, &p.Stats)
	}
}

func TestRejectsBadParams(t *testing.T) {
	if _, err := New("x", Params{MinMatch: 1.5}); err == nil {
		t.Fatal("minMatch > 1 accepted")
	}
	if _, err := New("x", Params{LoadFactor: 0.5}); err == nil {
		t.Fatal("loadFactor < 1 accepted")
	}
}

func withMetrics(p *Plugin, name string, m *fwkdl.Metrics, cached, total int) fwksched.Endpoint {
	md := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: name}, Name: name}
	e := fwksched.NewEndpoint(md, m, nil)
	e.Put(p.key, attrprefix.NewPrefixCacheMatchInfo(cached, total, 16))
	return e
}

func TestKVWeightPrefersTheHolderWithLessPinnedKV(t *testing.T) {
	for _, tc := range []struct {
		kvw  float64
		want string
	}{{32, "b"}, {0, ""}} {
		p := mustNew(t, Params{KVWeight: tc.kvw})
		// both hold the prompt with 4 requests each, but a's requests pin 60% of its KV (long prompts) and b's 10%
		e := []fwksched.Endpoint{
			withMetrics(p, "a", &fwkdl.Metrics{RunningRequestsSize: 4, KVCacheUsagePercent: 0.6}, 10, 10),
			withMetrics(p, "b", &fwkdl.Metrics{RunningRequestsSize: 4, KVCacheUsagePercent: 0.1}, 10, 10),
		}
		got, kind := p.Choose(req("k"), e)
		if kind != "holder" || (tc.want != "" && name(got) != tc.want) {
			t.Fatalf("kvWeight %v: got %s/%s, want %s/holder", tc.kvw, name(got), kind, tc.want)
		}
	}
}

func TestLocalAccountingSpreadsNewKeysBetweenScrapes(t *testing.T) {
	t0 := time.Unix(1000, 0)
	mk := func(p *Plugin, scraped time.Time) []fwksched.Endpoint {
		out := []fwksched.Endpoint{}
		for i, n := range []string{"a", "b", "c", "d"} {
			load := 1
			if i == 0 {
				load = 0 // a looked idle at the last scrape
			}
			out = append(out, withMetrics(p, n, &fwkdl.Metrics{RunningRequestsSize: load, UpdateTime: scraped}, 0, 10))
		}
		return out
	}
	picks := func(local bool) map[string]int {
		p := mustNew(t, Params{LocalAccounting: local})
		clock := t0
		p.now = func() time.Time { return clock }
		e := mk(p, t0)
		n := map[string]int{}
		for i, k := range []string{"k1", "k2", "k3"} {
			clock = t0.Add(time.Duration(i+1) * 10 * time.Millisecond) // all before the next scrape
			s := p.Score(context.Background(), req(k), e)
			for ep, v := range s {
				if v == 1 {
					n[name(ep)]++
				}
			}
		}
		return n
	}
	if n := picks(false); n["a"] != 3 {
		t.Fatalf("without local accounting all three new keys should herd onto a: %v", n)
	}
	if n := picks(true); n["a"] >= 3 {
		t.Fatalf("local accounting should spread new keys: %v", n)
	}
	// a fresh scrape (after the picks) supersedes the local counts
	p := mustNew(t, Params{LocalAccounting: true})
	p.now = func() time.Time { return t0 }
	p.Score(context.Background(), req("k1"), mk(p, t0.Add(-time.Second)))
	if got, _ := p.Choose(req("k2"), mk(p, t0.Add(time.Second))); name(got) != "a" {
		t.Fatalf("after a newer scrape a is idle again, got %s", name(got))
	}
}
