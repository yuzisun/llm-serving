package ring

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"
)

type op struct {
	Op     string `json:"op"`
	Node   string `json:"node"`
	Weight int    `json:"weight"`
	ID     string `json:"id"`
	Key    string `json:"key"`
	Home   string `json:"home"`
}

type vectors struct {
	Vnodes     int     `json:"vnodes"`
	LoadFactor float64 `json:"load_factor"`
	Hashes     []struct {
		In  string `json:"in"`
		Out string `json:"out"`
	} `json:"hashes"`
	Ops        []op           `json:"ops"`
	FinalLoads map[string]int `json:"final_loads"`
}

func loadVectors(t *testing.T) vectors {
	t.Helper()
	b, err := os.ReadFile("../../testdata/parity.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// The hash must match the Python implementation bit for bit.
func TestHash64MatchesPython(t *testing.T) {
	for _, h := range loadVectors(t).Hashes {
		want, err := strconv.ParseUint(h.Out, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := Hash64(h.In); got != want {
			t.Errorf("Hash64(%q) = %d, python says %d", h.In, got, want)
		}
	}
}

// Replaying the Python scenario must reproduce every home, every placement and the final loads.
func TestReplayMatchesPythonReference(t *testing.T) {
	v := loadVectors(t)
	r, err := NewBounded(v.Vnodes, v.LoadFactor)
	if err != nil {
		t.Fatal(err)
	}
	spills, acquires := 0, 0
	for i, o := range v.Ops {
		switch o.Op {
		case "add":
			r.AddNode(o.Node, o.Weight)
		case "remove":
			r.RemoveNode(o.Node)
		case "release":
			if !r.Release(o.ID) {
				t.Fatalf("op %d: release of %s reported unknown", i, o.ID)
			}
		case "acquire":
			home, err := r.Route(o.Key)
			if err != nil {
				t.Fatal(err)
			}
			if home != o.Home {
				t.Fatalf("op %d: route(%s) = %s, python %s", i, o.Key, home, o.Home)
			}
			node, err := r.Acquire(o.ID, o.Key)
			if err != nil {
				t.Fatal(err)
			}
			if node != o.Node {
				t.Fatalf("op %d: acquire(%s,%s) = %s, python %s", i, o.ID, o.Key, node, o.Node)
			}
			acquires++
			if node != home {
				spills++
			}
		default:
			t.Fatalf("unknown op %q", o.Op)
		}
	}
	for n, want := range v.FinalLoads {
		if got := r.Load(n); got != want {
			t.Errorf("final load %s = %d, python %d", n, got, want)
		}
	}
	if spills == 0 {
		t.Fatal("scenario never spilled; it would not exercise the bounded walk")
	}
	t.Logf("replayed %d ops: %d acquires, %d spills", len(v.Ops), acquires, spills)
}
