// Package kvsticky is KV-sticky placement (docs/GOODPUT-PLAN.md, "KV-event placement") as an EPP scorer.
//
// It reads the precise prefix-cache producer's per-endpoint match for the request (built from the workers'
// KV-cache events, so every EPP replica sees the same cache state) and the scraped running + waiting requests:
//
//	holders  = endpoints whose cached prefix covers at least minMatch of the request's blocks
//	           (with the producer's speculativeIndexing on, this includes this replica's recent picks)
//	cap      = ceil(loadFactor * (total load + 1) / N)
//	choice   = the least-loaded holder if it is below cap, else the least-loaded endpoint
//
// Ties go to the endpoint with the highest rendezvous hash of (prompt key, endpoint), so replicas agree and new keys
// spread. The chosen endpoint scores 1, all others 0; use it alone with max-score-picker. Endpoints a filter removed
// (e.g. the saturation detector) are never candidates.
package kvsticky

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"

	"github.com/yuzisun/llm-serving/epp-plugin/blch"
)

const (
	Type = "kv-sticky-scorer"

	DefaultProducer   = "precise-prefix-cache-producer"
	DefaultMinMatch   = 0.5
	DefaultLoadFactor = 1e6 // effectively unbounded: the simulator's best setting
)

type Params struct {
	PrefixMatchInfoProducerName string  `json:"prefixMatchInfoProducerName"`
	MinMatch                    float64 `json:"minMatch"`
	LoadFactor                  float64 `json:"loadFactor"`
	KeyHeader                   string  `json:"keyHeader"`
	KeyPrefixBytes              int     `json:"keyPrefixBytes"`
}

// Stats count decisions: Holder (least-loaded holder), Spill (holder at cap), New (no holder), NoInfo (no match
// info on any endpoint: producer missing or request not tokenized).
type Stats struct {
	Holder, Spill, New, NoInfo atomic.Int64
}

type Plugin struct {
	name      string
	key       fwkplugin.DataKey
	minMatch  float64
	lf        float64
	keyHeader string
	keyBytes  int
	Stats     Stats
}

var decisions = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "kv_sticky_decisions_total", Help: "kv-sticky-scorer decisions by kind (holder, spill, new, no_info).",
}, []string{"kind"})

func New(name string, p Params) (*Plugin, error) {
	if p.PrefixMatchInfoProducerName == "" {
		p.PrefixMatchInfoProducerName = DefaultProducer
	}
	if p.MinMatch == 0 {
		p.MinMatch = DefaultMinMatch
	}
	if p.LoadFactor == 0 {
		p.LoadFactor = DefaultLoadFactor
	}
	if p.KeyHeader == "" {
		p.KeyHeader = blch.DefaultKeyHeader
	}
	if p.KeyPrefixBytes == 0 {
		p.KeyPrefixBytes = blch.DefaultKeyPrefixBytes
	}
	if p.MinMatch < 0 || p.MinMatch > 1 || p.LoadFactor < 1 {
		return nil, fmt.Errorf("%s: need 0 <= minMatch <= 1 and loadFactor >= 1", Type)
	}
	return &Plugin{
		name: name, key: attrprefix.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName(p.PrefixMatchInfoProducerName),
		minMatch: p.MinMatch, lf: p.LoadFactor, keyHeader: lowerASCII(p.KeyHeader), keyBytes: p.KeyPrefixBytes,
	}, nil
}

func Factory(name string, parameters *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
	var p Params
	if parameters != nil {
		if err := parameters.Decode(&p); err != nil {
			return nil, fmt.Errorf("%s: parse parameters: %w", Type, err)
		}
	}
	pl, err := New(name, p)
	if err != nil {
		return nil, err
	}
	if err := ctrlmetrics.Registry.Register(decisions); err != nil {
		var are prometheus.AlreadyRegisteredError
		if !errors.As(err, &are) {
			return nil, err
		}
	}
	return pl, nil
}

func (p *Plugin) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: Type, Name: p.name}
}
func (p *Plugin) Category() fwksched.ScorerCategory   { return fwksched.Affinity }
func (p *Plugin) Produces() map[fwkplugin.DataKey]any { return map[fwkplugin.DataKey]any{} }
func (p *Plugin) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{Required: map[fwkplugin.DataKey]any{p.key: attrprefix.PrefixCacheMatchInfo{}}}
}

func load(ep fwksched.Endpoint) int {
	m := ep.GetMetrics()
	if m == nil {
		return 0
	}
	return m.RunningRequestsSize + m.WaitingQueueSize
}

func rendezvous(key string, ep fwksched.Endpoint) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write([]byte(ep.GetMetadata().ID.String()))
	return h.Sum64()
}

// least returns the endpoint with the smallest load; ties go to the highest rendezvous hash.
func least(eps []fwksched.Endpoint, loads map[fwksched.Endpoint]int, key string) fwksched.Endpoint {
	var best fwksched.Endpoint
	var bestH uint64
	for _, e := range eps {
		h := rendezvous(key, e)
		if best == nil || loads[e] < loads[best] || (loads[e] == loads[best] && h > bestH) {
			best, bestH = e, h
		}
	}
	return best
}

// Choose is the placement decision (exported for tests).
func (p *Plugin) Choose(req *fwksched.InferenceRequest, eps []fwksched.Endpoint) (fwksched.Endpoint, string) {
	key := blch.KeyOf(req, p.keyHeader, p.keyBytes)
	loads := make(map[fwksched.Endpoint]int, len(eps))
	total := 0
	var holders []fwksched.Endpoint
	seen := false
	for _, e := range eps {
		loads[e] = load(e)
		total += loads[e]
		v, ok := e.Get(p.key)
		if !ok {
			continue
		}
		info, ok := v.(*attrprefix.PrefixCacheMatchInfo)
		if !ok || info.TotalBlocks() == 0 {
			continue
		}
		seen = true
		need := int(math.Max(1, math.Floor(p.minMatch*float64(info.TotalBlocks()))))
		if info.CachedBlockCount() >= need {
			holders = append(holders, e)
		}
	}
	if !seen {
		return least(eps, loads, key), "no_info"
	}
	if len(holders) > 0 {
		h := least(holders, loads, key)
		capacity := math.Ceil(p.lf * float64(total+1) / float64(len(eps)))
		if float64(loads[h]) < capacity {
			return h, "holder"
		}
		return least(eps, loads, key), "spill"
	}
	return least(eps, loads, key), "new"
}

func (p *Plugin) Score(_ context.Context, req *fwksched.InferenceRequest, eps []fwksched.Endpoint) map[fwksched.Endpoint]float64 {
	out := make(map[fwksched.Endpoint]float64, len(eps))
	if len(eps) == 0 {
		return out
	}
	pick, kind := p.Choose(req, eps)
	switch kind {
	case "holder":
		p.Stats.Holder.Add(1)
	case "spill":
		p.Stats.Spill.Add(1)
	case "new":
		p.Stats.New.Add(1)
	default:
		p.Stats.NoInfo.Add(1)
	}
	decisions.WithLabelValues(kind).Inc()
	for _, e := range eps {
		out[e] = 0
	}
	out[pick] = 1
	return out
}

func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}
