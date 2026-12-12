package blch

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

var ctx = context.Background()

func nn(n string) types.NamespacedName { return types.NamespacedName{Namespace: "ns", Name: n} }

func eps(names ...string) []fwksched.Endpoint {
	out := make([]fwksched.Endpoint, len(names))
	for i, n := range names {
		out[i] = fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: nn(n), Name: n}, &fwkdl.Metrics{}, nil)
	}
	return out
}

func pool(names ...string) func() []types.NamespacedName {
	return func() []types.NamespacedName {
		out := make([]types.NamespacedName, len(names))
		for i, n := range names {
			out[i] = nn(n)
		}
		return out
	}
}

func newPlugin(t *testing.T, p Params, members func() []types.NamespacedName) *Plugin {
	t.Helper()
	pl, err := New("t", p, members)
	if err != nil {
		t.Fatal(err)
	}
	return pl
}

func req(id, key string) *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{RequestID: id, Headers: map[string]string{DefaultKeyHeader: key}}
}

func target(res []fwksched.Endpoint) string { return res[0].GetMetadata().Name }

func result(ep fwksched.Endpoint) *fwksched.SchedulingResult {
	return &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults:     map[string]*fwksched.ProfileRunResult{"default": {TargetEndpoints: []fwksched.Endpoint{ep}}},
	}
}

func totalLoad(p *Plugin) int {
	n := 0
	for _, node := range p.Nodes() {
		n += p.Load(node)
	}
	return n
}

func TestFilterReturnsOneEndpointAndSameKeyIsStable(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1", "p2", "p3"))
	all := eps("p0", "p1", "p2", "p3")
	a := p.Filter(ctx, req("r1", "k1"), all)
	p.RequestAbandoned(ctx, req("r1", "k1")) // free it so load does not push the next one away
	b := p.Filter(ctx, req("r2", "k1"), all)
	if len(a) != 1 || len(b) != 1 || target(a) != target(b) {
		t.Fatalf("a=%v b=%v", a, b)
	}
}

// The core design point: membership is the pool, not the filtered candidates.
func TestMembershipComesFromPoolNotCandidates(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1", "p2", "p3"))
	// Find a key homed on p0 using the full pool.
	var key string
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("k%d", i)
		got := p.Filter(ctx, req("probe", k), eps("p0", "p1", "p2", "p3"))
		p.RequestAbandoned(ctx, req("probe", k))
		if target(got) == "p0" {
			key = k
			break
		}
	}
	if key == "" {
		t.Fatal("no key homed on p0")
	}
	// An upstream filter drops p0 (say it is saturated): the key must spill, p0 must stay in the ring.
	got := p.Filter(ctx, req("r1", key), eps("p1", "p2", "p3"))
	if target(got) == "p0" {
		t.Fatal("returned an endpoint that was not a candidate")
	}
	if len(p.Nodes()) != 4 {
		t.Fatalf("ring members = %v, want all 4 pool endpoints", p.Nodes())
	}
	if p.Stats.Spilled.Load() < 1 {
		t.Fatal("expected a spill to be counted")
	}
	// p0 is back: the key returns home. No key moved while p0 was filtered.
	p.RequestAbandoned(ctx, req("r1", key))
	if again := p.Filter(ctx, req("r2", key), eps("p0", "p1", "p2", "p3")); target(again) != "p0" {
		t.Fatalf("key did not return to its home, got %s", target(again))
	}
}

func TestPoolChangeMovesOnlyTheRemovedEndpointsKeys(t *testing.T) {
	members := []string{"p0", "p1", "p2", "p3"}
	p := newPlugin(t, Params{LoadFactor: 100}, func() []types.NamespacedName { return pool(members...)() })
	home := func(k string) string {
		got := p.Filter(ctx, req("x-"+k, k), eps("p0", "p1", "p2", "p3"))
		p.RequestAbandoned(ctx, req("x-"+k, k))
		return target(got)
	}
	before := map[string]string{}
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k%d", i)
		before[k] = home(k)
	}
	members = []string{"p0", "p1", "p2"} // p3 leaves the pool
	moved := 0
	for k, h := range before {
		got := p.Filter(ctx, req("y-"+k, k), eps("p0", "p1", "p2"))
		p.RequestAbandoned(ctx, req("y-"+k, k))
		if target(got) != h {
			moved++
			if h != "p3" {
				t.Fatalf("key %s moved off surviving endpoint %s", k, h)
			}
		}
	}
	if moved == 0 {
		t.Fatal("no keys moved, p3 owned none?")
	}
}

func TestLifecycleReleasesOnEveryTerminationPath(t *testing.T) {
	causes := []fwkrh.TerminationCause{
		fwkrh.TerminationCauseNatural, fwkrh.TerminationCauseClientDisconnect,
		fwkrh.TerminationCauseError, fwkrh.TerminationCauseEvicted,
	}
	for _, c := range causes {
		t.Run(string(c), func(t *testing.T) {
			p := newPlugin(t, Params{}, pool("p0", "p1"))
			r := req("r1", "k1")
			got := p.Filter(ctx, r, eps("p0", "p1"))
			if err := p.PreRequest(ctx, r, result(got[0])); err != nil {
				t.Fatal(err)
			}
			if totalLoad(p) != 1 {
				t.Fatalf("load = %d after commit", totalLoad(p))
			}
			// First-token / mid-stream chunks must NOT release.
			p.ResponseBody(ctx, r, &fwkrh.Response{StartOfStream: true}, got[0].GetMetadata())
			p.ResponseBody(ctx, r, &fwkrh.Response{}, got[0].GetMetadata())
			if totalLoad(p) != 1 {
				t.Fatal("released before end of stream")
			}
			end := &fwkrh.Response{EndOfStream: true, TerminationCause: c}
			p.ResponseBody(ctx, r, end, got[0].GetMetadata())
			p.ResponseBody(ctx, r, end, got[0].GetMetadata()) // duplicate notification
			p.RequestAbandoned(ctx, r)                        // and a late abandon
			if totalLoad(p) != 0 || p.Stats.Released.Load() != 1 {
				t.Fatalf("load=%d released=%d", totalLoad(p), p.Stats.Released.Load())
			}
		})
	}
}

func TestAbandonedBeforeCommitReleases(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1"))
	r := req("r1", "k1")
	p.Filter(ctx, r, eps("p0", "p1"))
	p.RequestAbandoned(ctx, r)
	if totalLoad(p) != 0 {
		t.Fatalf("load = %d", totalLoad(p))
	}
}

func TestSweepReleasesOnlyUncommittedReservations(t *testing.T) {
	p := newPlugin(t, Params{TentativeTTL: "5s"}, pool("p0", "p1"))
	base := time.Unix(1_000, 0)
	p.now = func() time.Time { return base }
	committed, leaked := req("c", "k1"), req("l", "k2")
	ec := p.Filter(ctx, committed, eps("p0", "p1"))
	p.Filter(ctx, leaked, eps("p0", "p1")) // dies before dispatch: no PreRequest
	if err := p.PreRequest(ctx, committed, result(ec[0])); err != nil {
		t.Fatal(err)
	}
	if n := p.sweep(base.Add(4 * time.Second)); n != 0 {
		t.Fatalf("swept %d before TTL", n)
	}
	if n := p.sweep(base.Add(6 * time.Second)); n != 1 {
		t.Fatalf("swept %d, want the one leaked reservation", n)
	}
	if totalLoad(p) != 1 {
		t.Fatalf("load = %d: the committed long-running stream must survive the sweep", totalLoad(p))
	}
	if p.sweep(base.Add(time.Hour)) != 0 || totalLoad(p) != 1 {
		t.Fatal("committed reservations must never time out")
	}
}

func TestFailOpenWithoutKeyOrRoutableCandidate(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1"))
	all := eps("p0", "p1")
	noKey := &fwksched.InferenceRequest{RequestID: "r1", Headers: map[string]string{}}
	if got := p.Filter(ctx, noKey, all); len(got) != 2 || totalLoad(p) != 0 {
		t.Fatalf("no key: got %d endpoints, load %d", len(got), totalLoad(p))
	}
	// Pool says only p9 is Ready, but the candidates are p0/p1: nothing routable.
	p2 := newPlugin(t, Params{}, pool("p9"))
	if got := p2.Filter(ctx, req("r2", "k"), all); len(got) != 2 || totalLoad(p2) != 0 {
		t.Fatalf("no candidate: got %d endpoints, load %d", len(got), totalLoad(p2))
	}
	if p.Stats.NoKey.Load() != 1 || p2.Stats.NoCandidate.Load() != 1 {
		t.Fatal("fail-open paths not counted")
	}
}

func TestMembershipFallsBackToCandidatesWhenPoolUnavailable(t *testing.T) {
	p := newPlugin(t, Params{}, nil)
	got := p.Filter(ctx, req("r1", "k1"), eps("p0", "p1"))
	if len(got) != 1 || p.Stats.MembershipFallback.Load() != 1 {
		t.Fatalf("got %d, fallback=%d", len(got), p.Stats.MembershipFallback.Load())
	}
}

func chatReq(id, salt string, msgs ...string) *fwksched.InferenceRequest {
	var ms []fwkrequest.Message
	for i, m := range msgs {
		role := "user"
		if i == 0 {
			role = "system"
		}
		ms = append(ms, fwkrequest.Message{Role: role, Content: fwkrequest.Content{Raw: m}})
	}
	return &fwksched.InferenceRequest{
		RequestID: id,
		Headers:   map[string]string{},
		Body:      &fwkrequest.InferenceRequestBody{ChatCompletions: &fwkrequest.ChatCompletionsRequest{Messages: ms, CacheSalt: salt}},
	}
}

func TestKeyFromPromptPrefixIgnoresTheTail(t *testing.T) {
	p := newPlugin(t, Params{KeyPrefixBytes: 64}, pool("p0"))
	system := "You are a helpful assistant. Always answer concisely and cite sources where you can."
	a := p.keyOf(chatReq("a", "", system, "first question"))
	b := p.keyOf(chatReq("b", "", system, "a completely different question"))
	if a == "" || a != b {
		t.Fatalf("shared system prompt should share a key:\n%q\n%q", a, b)
	}
	if c := p.keyOf(chatReq("c", "", "another system prompt entirely that differs", "x")); c == a {
		t.Fatal("different prefixes must differ")
	}
	if s := p.keyOf(chatReq("d", "salt-1", system, "q")); s == a {
		t.Fatal("cache salt must be part of the key")
	}
	comp := &fwksched.InferenceRequest{RequestID: "e", Headers: map[string]string{},
		Body: &fwkrequest.InferenceRequestBody{Completions: &fwkrequest.CompletionsRequest{Prompt: fwkrequest.Prompt{Raw: "hello world"}}}}
	if p.keyOf(comp) == "" {
		t.Fatal("completions prompt should produce a key")
	}
}

func TestSingleHotKeySpreadsWithinBound(t *testing.T) {
	p := newPlugin(t, Params{LoadFactor: 1.25}, pool("p0", "p1", "p2", "p3"))
	all := eps("p0", "p1", "p2", "p3")
	for i := 0; i < 400; i++ {
		r := req(fmt.Sprintf("r%d", i), "hot")
		p.PreRequest(ctx, r, result(p.Filter(ctx, r, all)[0]))
	}
	busy := 0
	for _, n := range p.Nodes() {
		l := p.Load(n)
		if l > 125 {
			t.Errorf("%s load %d exceeds the cap of 125", n, l)
		}
		if l > 0 {
			busy++
		}
	}
	if busy != 4 || p.Stats.CommitMismatch.Load() != 0 {
		t.Fatalf("busy=%d mismatch=%d", busy, p.Stats.CommitMismatch.Load())
	}
}

// Run with -race: the full lifecycle from many goroutines must leave zero load.
func TestConcurrentLifecycleLeavesZeroLoad(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1", "p2", "p3"))
	all := eps("p0", "p1", "p2", "p3")
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				r := req(fmt.Sprintf("g%d-%d", g, i), fmt.Sprintf("k%d", i%30))
				got := p.Filter(ctx, r, all)
				if len(got) != 1 {
					t.Errorf("want 1 endpoint, got %d", len(got))
					return
				}
				_ = p.PreRequest(ctx, r, result(got[0]))
				p.ResponseBody(ctx, r, &fwkrh.Response{EndOfStream: true}, got[0].GetMetadata())
			}
		}(g)
	}
	wg.Wait()
	if totalLoad(p) != 0 {
		t.Fatalf("leaked load %d", totalLoad(p))
	}
	if a, r := p.Stats.Acquired.Load(), p.Stats.Released.Load(); a != r || a != 16*200 {
		t.Fatalf("acquired=%d released=%d", a, r)
	}
}

func TestBadParametersRejected(t *testing.T) {
	for _, p := range []Params{{LoadFactor: 0.5}, {Vnodes: -1}, {TentativeTTL: "soon"}, {KeyPrefixBytes: -5}} {
		if _, err := New("t", p, nil); err == nil {
			t.Errorf("params %+v should be rejected", p)
		}
	}
}
