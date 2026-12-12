package blch

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

// collector exposes the plugin's counters at scrape time, so the request path pays nothing.
type collector struct{ p *Plugin }

var (
	descCounter = func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc("router_"+name, help, labels, nil)
	}
	dAcquire   = descCounter("acquire_total", "Requests placed by the bounded-load ring.", "plugin")
	dSpill     = descCounter("spill_total", "Placements that left the key's home pod (over cap or filtered out).", "plugin")
	dOverflow  = descCounter("overflow_total", "Placements where no ring node was eligible and the least-loaded candidate was used.", "plugin")
	dNoKey     = descCounter("no_key_total", "Requests with no routing key; plugin failed open.", "plugin")
	dNoCand    = descCounter("no_candidate_total", "Requests with no usable candidate; plugin failed open.", "plugin")
	dFallback  = descCounter("membership_fallback_total", "Membership syncs that fell back to the candidate list because the pool list was empty.", "plugin")
	dCommitted = descCounter("committed_total", "Reservations committed by PreRequest.", "plugin")
	dMismatch  = descCounter("commit_mismatch_total", "PreRequest targets that differed from the reserved node.", "plugin")
	dReleased  = descCounter("released_total", "Reservations released, by the hook that released them.", "plugin", "hook")
	dExpired   = descCounter("tentative_expired_total", "Uncommitted reservations released by the TTL sweeper.", "plugin")
	dEOS       = descCounter("end_of_stream_total", "End-of-stream notifications by termination cause.", "plugin", "cause")
	dNodes     = prometheus.NewDesc("router_ring_nodes", "Nodes currently on the ring.", []string{"plugin"}, nil)
	dCap       = prometheus.NewDesc("router_cap", "Current per-node load cap.", []string{"plugin"}, nil)
	dLoad      = prometheus.NewDesc("router_node_load", "In-flight requests the ring has placed on a node.", []string{"plugin", "node"}, nil)
)

func (collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{dAcquire, dSpill, dOverflow, dNoKey, dNoCand, dFallback, dCommitted,
		dMismatch, dReleased, dExpired, dEOS, dNodes, dCap, dLoad} {
		ch <- d
	}
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	p, s, n := c.p, &c.p.Stats, c.p.name
	cnt := func(d *prometheus.Desc, v int64, lv ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), append([]string{n}, lv...)...)
	}
	cnt(dAcquire, s.Acquired.Load())
	cnt(dSpill, s.Spilled.Load())
	cnt(dOverflow, s.Overflow.Load())
	cnt(dNoKey, s.NoKey.Load())
	cnt(dNoCand, s.NoCandidate.Load())
	cnt(dFallback, s.MembershipFallback.Load())
	cnt(dCommitted, s.Committed.Load())
	cnt(dMismatch, s.CommitMismatch.Load())
	cnt(dReleased, s.ReleasedAtEndOfStream.Load(), "end_of_stream")
	cnt(dReleased, s.ReleasedAsAbandoned.Load(), "abandoned")
	cnt(dExpired, s.TentativeExpired.Load())
	for cause, v := range p.EndOfStreamCauses() {
		cnt(dEOS, v, cause)
	}
	nodes := p.Nodes()
	ch <- prometheus.MustNewConstMetric(dNodes, prometheus.GaugeValue, float64(len(nodes)), n)
	ch <- prometheus.MustNewConstMetric(dCap, prometheus.GaugeValue, float64(p.router.Capacity()), n)
	for _, node := range nodes {
		ch <- prometheus.MustNewConstMetric(dLoad, prometheus.GaugeValue, float64(p.Load(node)), n, node)
	}
}

// RegisterMetrics registers the plugin's collector. Duplicate registration (same plugin name)
// is tolerated. The EPP serves controller-runtime's registry on its metrics port.
func (p *Plugin) RegisterMetrics(reg prometheus.Registerer) error {
	err := reg.Register(collector{p})
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		return nil
	}
	return err
}
