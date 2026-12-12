// Package ring is the Go port of router/ring.py and router/bounded.py: a consistent-hash ring
// with virtual nodes and optional bounded loads (overflow spills clockwise).
//
// Differences from the Python reference, all for use inside a concurrent EPP:
//   - every method is safe for concurrent use;
//   - Acquire with an already-assigned request id returns the existing node without counting it
//     again, and Release of an unknown or already-released id is a no-op (returns false), so
//     duplicate or retried lifecycle notifications cannot corrupt loads.
package ring

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
)

// ErrNoNodes is returned when routing against an empty ring.
var ErrNoNodes = errors.New("ring: no nodes")

// ErrNoEligible is returned when the eligibility predicate rejects every node.
var ErrNoEligible = errors.New("ring: no eligible node")

type entry struct {
	pos  uint64
	node string
}

type assignment struct {
	node  string
	epoch int
}

// Router routes keys to nodes. With LoadFactor 0 it is the plain ring (VirtualNodeRouter);
// with LoadFactor >= 1 it bounds each node's load (BoundedLoadRouter).
type Router struct {
	mu         sync.Mutex
	vnodes     int
	loadFactor float64
	ring       []entry // sorted by (pos, node)
	weights    map[string]int
	load       map[string]int
	epoch      map[string]int // bumped on every AddNode, so stale releases are ignored
	assigned   map[string]assignment
}

func newRouter(vnodes int, loadFactor float64) *Router {
	return &Router{
		vnodes:     vnodes,
		loadFactor: loadFactor,
		weights:    map[string]int{},
		load:       map[string]int{},
		epoch:      map[string]int{},
		assigned:   map[string]assignment{},
	}
}

// New returns a plain consistent-hash router (no load bound).
func New(vnodes int) *Router { return newRouter(vnodes, 0) }

// NewBounded returns a bounded-load router. loadFactor must be >= 1.
func NewBounded(vnodes int, loadFactor float64) (*Router, error) {
	if loadFactor < 1 {
		return nil, fmt.Errorf("ring: load factor %v < 1", loadFactor)
	}
	return newRouter(vnodes, loadFactor), nil
}

func (r *Router) sortRing() {
	sort.Slice(r.ring, func(i, j int) bool {
		if r.ring[i].pos != r.ring[j].pos {
			return r.ring[i].pos < r.ring[j].pos
		}
		return r.ring[i].node < r.ring[j].node
	})
}

// AddNode adds a node with vnodes*weight positions Hash64("<node>#<i>"). Re-adding an existing
// node replaces it (its load restarts at zero).
func (r *Router) AddNode(node string, weight int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.weights[node]; ok {
		r.removeLocked(node)
	}
	r.weights[node] = weight
	r.load[node] = 0
	r.epoch[node]++
	for i := 0; i < r.vnodes*weight; i++ {
		r.ring = append(r.ring, entry{Hash64(fmt.Sprintf("%s#%d", node, i)), node})
	}
	r.sortRing()
}

// RemoveNode drops a node. Its in-flight requests stop counting toward any load; releasing
// them later is still safe.
func (r *Router) RemoveNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeLocked(node)
}

func (r *Router) removeLocked(node string) {
	if _, ok := r.weights[node]; !ok {
		return
	}
	delete(r.weights, node)
	delete(r.load, node)
	kept := r.ring[:0]
	for _, e := range r.ring {
		if e.node != node {
			kept = append(kept, e)
		}
	}
	r.ring = kept
}

// Nodes returns the current node names, sorted.
func (r *Router) Nodes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.weights))
	for n := range r.weights {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (r *Router) start(key string) int {
	h := Hash64(key)
	i := sort.Search(len(r.ring), func(i int) bool { return r.ring[i].pos >= h })
	return i % len(r.ring)
}

// Route returns the key's home node.
func (r *Router) Route(key string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.ring) == 0 {
		return "", ErrNoNodes
	}
	return r.ring[r.start(key)].node, nil
}

func (r *Router) place(id, node string) string {
	r.load[node]++
	r.assigned[id] = assignment{node, r.epoch[node]}
	return node
}

// capacityLocked is ceil(loadFactor * active / N) where active counts the new request.
func (r *Router) capacityLocked() int {
	active := 1
	for _, l := range r.load {
		active += l
	}
	return int(math.Ceil(r.loadFactor * float64(active) / float64(len(r.weights))))
}

// Capacity returns the per-node cap a request arriving now would face (bounded routers only).
func (r *Router) Capacity() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loadFactor == 0 || len(r.weights) == 0 {
		return 0
	}
	return r.capacityLocked()
}

// Acquire places the request and returns its node. The same id is idempotent.
func (r *Router) Acquire(id, key string) (string, error) {
	node, _, err := r.AcquireEligible(id, key, nil)
	return node, err
}

// AcquireEligible is Acquire restricted to nodes for which eligible returns true (nil means
// every node). Ineligible nodes still count toward membership, N and active, so the cap does
// not change; the clockwise walk just skips them.
//
// If every eligible node is already at its cap (possible only when the slack sits on
// ineligible nodes), the least-loaded eligible node is used and overflow is true. If no node is
// eligible at all, it returns ErrNoEligible and reserves nothing.
func (r *Router) AcquireEligible(id, key string, eligible func(node string) bool) (node string, overflow bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a, ok := r.assigned[id]; ok {
		return a.node, false, nil
	}
	if len(r.ring) == 0 {
		return "", false, ErrNoNodes
	}
	ok := func(n string) bool { return eligible == nil || eligible(n) }
	start := r.start(key)
	if r.loadFactor == 0 {
		for step := 0; step < len(r.ring); step++ {
			if n := r.ring[(start+step)%len(r.ring)].node; ok(n) {
				return r.place(id, n), false, nil
			}
		}
		return "", false, ErrNoEligible
	}
	cap := r.capacityLocked()
	seen := make(map[string]struct{}, len(r.weights))
	best, bestLoad := "", math.MaxInt
	for step := 0; step < len(r.ring); step++ {
		n := r.ring[(start+step)%len(r.ring)].node
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		if !ok(n) {
			continue
		}
		if r.load[n] < cap {
			return r.place(id, n), false, nil
		}
		if r.load[n] < bestLoad {
			best, bestLoad = n, r.load[n]
		}
	}
	if best == "" {
		return "", false, ErrNoEligible
	}
	return r.place(id, best), true, nil
}

// Release ends a request. It reports whether the id was known; a node that was removed (or
// removed and re-added) is not decremented.
func (r *Router) Release(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assigned[id]
	if !ok {
		return false
	}
	delete(r.assigned, id)
	if _, member := r.load[a.node]; member && r.epoch[a.node] == a.epoch {
		r.load[a.node]--
	}
	return true
}

// Load is the number of in-flight requests on the node.
func (r *Router) Load(node string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.load[node]
}
