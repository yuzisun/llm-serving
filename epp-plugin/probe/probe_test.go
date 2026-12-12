package probe

import (
	"context"
	"fmt"
	"sync"
	"testing"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func eps(names ...string) []fwksched.Endpoint {
	out := make([]fwksched.Endpoint, len(names))
	for i, n := range names {
		out[i] = fwksched.NewEndpoint(&fwkdl.EndpointMetadata{Name: n}, &fwkdl.Metrics{}, nil)
	}
	return out
}

func req(id, key string) *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{RequestID: id, Headers: map[string]string{KeyHeader: key}}
}

func TestFilterReturnsExactlyOneEndpointDeterministically(t *testing.T) {
	p := &Plugin{name: "t"}
	a := p.Filter(context.Background(), req("r1", "k1"), eps("p0", "p1", "p2"))
	b := p.Filter(context.Background(), req("r2", "k1"), eps("p2", "p0", "p1")) // reordered input
	if len(a) != 1 || len(b) != 1 {
		t.Fatalf("want one endpoint, got %d and %d", len(a), len(b))
	}
	if name(a[0]) != name(b[0]) {
		t.Fatalf("same key chose %s then %s", name(a[0]), name(b[0]))
	}
	if got := p.Filter(context.Background(), req("r3", "k"), nil); got != nil {
		t.Fatalf("empty candidates should give nil, got %v", got)
	}
}

func TestLifecycleEventsAreKeyedByRequestID(t *testing.T) {
	p := &Plugin{name: "t"}
	ctx := context.Background()
	r := req("r1", "k1")
	chosen := p.Filter(ctx, r, eps("p0", "p1"))
	res := &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults:     map[string]*fwksched.ProfileRunResult{"default": {TargetEndpoints: chosen}},
	}
	if err := p.PreRequest(ctx, r, res); err != nil {
		t.Fatal(err)
	}
	// A non-final chunk must not count; the final one must carry the cause.
	p.ResponseBody(ctx, r, &fwkrh.Response{EndOfStream: false}, chosen[0].GetMetadata())
	p.ResponseBody(ctx, r, &fwkrh.Response{EndOfStream: true, TerminationCause: fwkrh.TerminationCauseClientDisconnect}, chosen[0].GetMetadata())
	p.RequestAbandoned(ctx, req("r2", "k2"))

	var kinds []string
	for _, e := range p.Events() {
		kinds = append(kinds, e.Kind+":"+e.RequestID)
	}
	want := []string{"filter:r1", "pre-request:r1", "end-of-stream:r1", "abandoned:r2"}
	if fmt.Sprint(kinds) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", kinds, want)
	}
	if c := p.Events()[2].Cause; c != "client-disconnect" {
		t.Fatalf("cause = %q", c)
	}
}

// Concurrent requests must not see each other's choice: no shared "current request".
func TestConcurrentRequestsStayIndependent(t *testing.T) {
	p := &Plugin{name: "t"}
	pool := eps("p0", "p1", "p2", "p3")
	solo := &Plugin{name: "solo"}
	want := map[string]string{}
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("key-%d", i)
		want[k] = name(solo.Filter(context.Background(), req("x", k), pool)[0])
	}
	var wg sync.WaitGroup
	errs := make(chan string, 200)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			k := fmt.Sprintf("key-%d", i)
			got := name(p.Filter(context.Background(), req(fmt.Sprintf("r%d", i), k), pool)[0])
			if got != want[k] {
				errs <- fmt.Sprintf("%s: got %s want %s", k, got, want[k])
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	if n := len(p.Events()); n != 200 {
		t.Fatalf("events = %d, want 200", n)
	}
}
