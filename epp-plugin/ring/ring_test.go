package ring

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
)

func bounded(t *testing.T, lf float64, nodes ...string) *Router {
	t.Helper()
	r, err := NewBounded(100, lf)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		r.AddNode(n, 1)
	}
	return r
}

func TestLoadFactorBelowOneRejected(t *testing.T) {
	if _, err := NewBounded(100, 0.99); err == nil {
		t.Fatal("expected error")
	}
}

func TestEmptyRingErrors(t *testing.T) {
	r := New(10)
	if _, err := r.Route("k"); err != ErrNoNodes {
		t.Fatalf("Route err = %v", err)
	}
	if _, err := r.Acquire("a", "k"); err != ErrNoNodes {
		t.Fatalf("Acquire err = %v", err)
	}
}

func TestPlainRouterAlwaysGoesHome(t *testing.T) {
	r := New(100)
	for _, n := range []string{"r1", "r2", "r3"} {
		r.AddNode(n, 1)
	}
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k%d", i%7)
		home, _ := r.Route(k)
		got, _ := r.Acquire(fmt.Sprintf("q%d", i), k)
		if got != home {
			t.Fatalf("plain router spilled: %s vs home %s", got, home)
		}
	}
}

func TestCapacityBoundHoldsUnderRandomTraffic(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	r := bounded(t, 1.25, "r1", "r2", "r3", "r4")
	var live []string
	for i := 0; i < 5000; i++ {
		if len(live) > 0 && rng.Float64() < 0.45 {
			j := rng.Intn(len(live))
			r.Release(live[j])
			live = append(live[:j], live[j+1:]...)
		}
		cap := r.Capacity()
		id := fmt.Sprintf("q%d", i)
		node, err := r.Acquire(id, fmt.Sprintf("k%d", rng.Intn(50)))
		if err != nil {
			t.Fatal(err)
		}
		if r.Load(node) > cap {
			t.Fatalf("load %d exceeds cap %d on %s", r.Load(node), cap, node)
		}
		live = append(live, id)
	}
}

func TestSingleHotKeySpreadsOverEveryNode(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3", "r4")
	for i := 0; i < 400; i++ {
		if _, err := r.Acquire(fmt.Sprintf("q%d", i), "k0"); err != nil {
			t.Fatal(err)
		}
	}
	total, busy := 0, 0
	limit := int(math.Ceil(1.25 * 400 / 4))
	for _, n := range r.Nodes() {
		l := r.Load(n)
		total += l
		if l > 0 {
			busy++
		}
		if l > limit {
			t.Errorf("%s load %d > %d", n, l, limit)
		}
	}
	if total != 400 || busy != 4 {
		t.Fatalf("total=%d busy=%d", total, busy)
	}
}

func TestAcquireIsIdempotentPerRequestID(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3")
	a, _ := r.Acquire("q1", "k1")
	b, _ := r.Acquire("q1", "k1") // retry / duplicate notification
	if a != b || r.Load(a) != 1 {
		t.Fatalf("duplicate acquire: %s then %s, load %d", a, b, r.Load(a))
	}
}

func TestReleaseIsIdempotentAndIgnoresUnknownIDs(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3")
	n, _ := r.Acquire("q1", "k1")
	if !r.Release("q1") {
		t.Fatal("first release should report known")
	}
	if r.Release("q1") || r.Release("never-seen") {
		t.Fatal("repeat/unknown release must report false")
	}
	if r.Load(n) != 0 {
		t.Fatalf("load went to %d", r.Load(n))
	}
}

func TestReleaseAfterRemoveAndReaddDoesNotTouchNewIncarnation(t *testing.T) {
	r := bounded(t, 2.0, "r1", "r2", "r3")
	var old []string
	for i := 0; i < 60; i++ {
		id := fmt.Sprintf("q%d", i)
		if n, _ := r.Acquire(id, fmt.Sprintf("k%d", i)); n == "r2" {
			old = append(old, id)
		}
	}
	if len(old) == 0 {
		t.Fatal("no request landed on r2")
	}
	r.RemoveNode("r2")
	r.AddNode("r2", 1)
	fresh, _ := r.Acquire("fresh", "k1")
	for _, id := range old {
		r.Release(id)
	}
	want := 0
	if fresh == "r2" {
		want = 1
	}
	if r.Load("r2") != want {
		t.Fatalf("r2 load = %d, want %d", r.Load("r2"), want)
	}
}

func TestRemovedNodeLoadLeavesActive(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3", "r4")
	for i := 0; i < 40; i++ {
		_, _ = r.Acquire(fmt.Sprintf("q%d", i), fmt.Sprintf("k%d", i))
	}
	gone := r.Nodes()[1]
	before := 0
	for _, n := range r.Nodes() {
		before += r.Load(n)
	}
	removed := r.Load(gone)
	r.RemoveNode(gone)
	after := 0
	for _, n := range r.Nodes() {
		after += r.Load(n)
	}
	if after != before-removed || r.Load(gone) != 0 {
		t.Fatalf("before=%d removed=%d after=%d", before, removed, after)
	}
}

func TestKeyMovementOnAddAndRemove(t *testing.T) {
	r := New(100)
	for _, n := range []string{"r1", "r2", "r3", "r4"} {
		r.AddNode(n, 1)
	}
	homes := func() map[string]string {
		m := map[string]string{}
		for i := 0; i < 2000; i++ {
			k := fmt.Sprintf("k%d", i)
			m[k], _ = r.Route(k)
		}
		return m
	}
	before := homes()
	r.RemoveNode("r2")
	after := homes()
	moved := 0
	for k, h := range before {
		if h != after[k] {
			moved++
			if h != "r2" {
				t.Fatalf("key %s moved off surviving node %s", k, h)
			}
		}
	}
	if f := float64(moved) / 2000; f < 0.10 || f > 0.40 {
		t.Fatalf("moved fraction %v", f)
	}
}

// Run with -race: concurrent acquire/release must neither race nor leak load.
func TestConcurrentAcquireReleaseLeavesZeroLoad(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3", "r4")
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				id := fmt.Sprintf("g%d-%d", g, i)
				if _, err := r.Acquire(id, fmt.Sprintf("k%d", i%40)); err != nil {
					t.Error(err)
					return
				}
				r.Release(id)
			}
		}(g)
	}
	wg.Wait()
	for _, n := range r.Nodes() {
		if r.Load(n) != 0 {
			t.Errorf("%s leaked load %d", n, r.Load(n))
		}
	}
}

func TestConcurrentMembershipChangesDoNotRace(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3")
	stop := make(chan struct{})
	var flapper sync.WaitGroup
	flapper.Add(1)
	go func() {
		defer flapper.Done()
		for {
			select {
			case <-stop:
				return
			default:
				r.AddNode("flap", 1)
				r.RemoveNode("flap")
			}
		}
	}()
	var workers sync.WaitGroup
	for g := 0; g < 4; g++ {
		workers.Add(1)
		go func(g int) {
			defer workers.Done()
			for i := 0; i < 300; i++ {
				id := fmt.Sprintf("g%d-%d", g, i)
				if _, err := r.Acquire(id, fmt.Sprintf("k%d", i)); err != nil {
					t.Error(err)
					return
				}
				r.Release(id)
			}
		}(g)
	}
	workers.Wait() // workers overlap the flapper for their whole run
	close(stop)
	flapper.Wait()
}

func TestAcquireEligibleSkipsIneligibleNodesClockwise(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2", "r3", "r4")
	home, _ := r.Route("k1")
	// Walk order with nothing excluded: the home, then whoever comes next.
	first, _, _ := r.AcquireEligible("a", "k1", nil)
	if first != home {
		t.Fatalf("first = %s, home %s", first, home)
	}
	r.Release("a")
	notHome := func(n string) bool { return n != home }
	got, overflow, err := r.AcquireEligible("b", "k1", notHome)
	if err != nil || overflow || got == home {
		t.Fatalf("got %s overflow=%v err=%v (home %s)", got, overflow, err, home)
	}
}

func TestAcquireEligibleOverflowsToLeastLoadedEligible(t *testing.T) {
	r := bounded(t, 1.0, "r1", "r2")
	// Put all the load on r1; r2 has the slack but is ineligible.
	for i := 0; i < 6; i++ {
		_, _, _ = r.AcquireEligible(fmt.Sprintf("x%d", i), "kk", func(n string) bool { return n == "r1" })
	}
	got, overflow, err := r.AcquireEligible("y", "kk", func(n string) bool { return n == "r1" })
	if err != nil || got != "r1" || !overflow {
		t.Fatalf("got %s overflow=%v err=%v", got, overflow, err)
	}
}

func TestAcquireEligibleNothingEligible(t *testing.T) {
	r := bounded(t, 1.25, "r1", "r2")
	_, _, err := r.AcquireEligible("a", "k", func(string) bool { return false })
	if err != ErrNoEligible {
		t.Fatalf("err = %v", err)
	}
	if r.Load("r1")+r.Load("r2") != 0 {
		t.Fatal("a rejected acquire must not reserve anything")
	}
	// The plain router honors the predicate too.
	p := New(50)
	p.AddNode("a", 1)
	p.AddNode("b", 1)
	got, _, err := p.AcquireEligible("z", "k", func(n string) bool { return n == "b" })
	if err != nil || got != "b" {
		t.Fatalf("plain: %s %v", got, err)
	}
}
