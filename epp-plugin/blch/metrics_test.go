package blch

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
)

func scrape(t *testing.T, p *Plugin) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := p.RegisterMetrics(reg); err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestMetricsReflectLifecycleAndLoad(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0", "p1", "p2"))
	reg := scrape(t, p)
	var held []string
	for i, k := range []string{"a", "a", "a", "b"} {
		r := req(string(rune('0'+i)), k)
		got := p.Filter(ctx, r, eps("p0", "p1", "p2"))
		if err := p.PreRequest(ctx, r, result(got[0])); err != nil {
			t.Fatal(err)
		}
		held = append(held, r.RequestID)
	}
	// Finish one request naturally and abandon another.
	r0 := req(held[0], "a")
	p.ResponseBody(ctx, r0, &fwkrh.Response{EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural}, nil)
	p.RequestAbandoned(ctx, req(held[1], "a"))

	exp := `
# HELP router_acquire_total Requests placed by the bounded-load ring.
# TYPE router_acquire_total counter
router_acquire_total{plugin="t"} 4
# HELP router_released_total Reservations released, by the hook that released them.
# TYPE router_released_total counter
router_released_total{hook="abandoned",plugin="t"} 1
router_released_total{hook="end_of_stream",plugin="t"} 1
# HELP router_end_of_stream_total End-of-stream notifications by termination cause.
# TYPE router_end_of_stream_total counter
router_end_of_stream_total{cause="natural",plugin="t"} 1
# HELP router_ring_nodes Nodes currently on the ring.
# TYPE router_ring_nodes gauge
router_ring_nodes{plugin="t"} 3
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(exp),
		"router_acquire_total", "router_released_total", "router_end_of_stream_total", "router_ring_nodes"); err != nil {
		t.Fatal(err)
	}
	// Per-node load gauges sum to the in-flight count (2 left).
	n, err := testutil.GatherAndCount(reg, "router_node_load")
	if err != nil || n != 3 {
		t.Fatalf("node_load series = %d, %v", n, err)
	}
	if got := totalLoad(p); got != 2 {
		t.Fatalf("total load = %d", got)
	}
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	sum := 0.0
	for _, f := range fams {
		if f.GetName() == "router_node_load" {
			for _, m := range f.GetMetric() {
				sum += m.GetGauge().GetValue()
			}
		}
	}
	if sum != 2 {
		t.Fatalf("scraped load sum = %v, want 2", sum)
	}
}

func TestRegisterTwiceIsTolerated(t *testing.T) {
	p := newPlugin(t, Params{}, pool("p0"))
	reg := prometheus.NewRegistry()
	if err := p.RegisterMetrics(reg); err != nil {
		t.Fatal(err)
	}
	if err := p.RegisterMetrics(reg); err != nil {
		t.Fatalf("second register: %v", err)
	}
}

func TestFactoryRegistersOnFrameworkRegistry(t *testing.T) {
	// Two factory calls with the same name must not panic or error (EPP may build profiles twice).
	for i := 0; i < 2; i++ {
		if _, err := Factory("dup-metrics", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
}
