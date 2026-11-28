package graph

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func bruteForcePath(g *Graph, from, to string, forbidden map[string]bool) bool {
	if forbidden[from] || forbidden[to] {
		return false
	}
	var walk func(string, map[string]bool) bool
	walk = func(cur string, seen map[string]bool) bool {
		if cur == to {
			return true
		}
		for next := range g.adj[cur] {
			if forbidden[next] || seen[next] {
				continue
			}
			seen[next] = true
			if walk(next, seen) {
				return true
			}
			delete(seen, next)
		}
		return false
	}
	return walk(from, map[string]bool{from: true})
}

func TestPathAvoidingMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for caseNo := 0; caseNo < 500; caseNo++ {
		nodes := make([]string, 2+rng.Intn(6))
		for i := range nodes {
			nodes[i] = fmt.Sprintf("n%d", i)
		}
		var edges []Edge
		for i := 0; i < rng.Intn(12); i++ {
			edges = append(edges, Edge{
				From: nodes[rng.Intn(len(nodes))],
				To:   nodes[rng.Intn(len(nodes))],
			})
		}
		g := New(nodes, edges)
		forbidden := map[string]bool{}
		for _, n := range nodes {
			if rng.Intn(3) == 0 {
				forbidden[n] = true
			}
		}
		for _, from := range nodes {
			for _, to := range nodes {
				got := g.PathAvoiding(from, to, forbidden)
				want := bruteForcePath(g, from, to, forbidden)
				if got != want {
					t.Fatalf("case %d: PathAvoiding(%s,%s,%v)=%v, brute force=%v (edges=%v)", caseNo, from, to, forbidden, got, want, edges)
				}
			}
		}
	}
}

func TestDominatorsByCut(t *testing.T) {
	g := New([]string{"root", "a", "b", "c", "dead"}, []Edge{
		{From: "root", To: "a"},
		{From: "root", To: "b"},
		{From: "a", To: "c"},
		{From: "b", To: "c"},
	})
	want := map[string][]string{
		"root": {"root"},
		"a":    {"a", "root"},
		"b":    {"b", "root"},
		"c":    {"c", "root"},
		"dead": {},
	}
	got := g.Dominators("root")
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("Dominators = %v, want %v", got, want)
	}
	// A cut oracle: removing a dominator must make the node unreachable.
	for _, n := range []string{"a", "b", "c"} {
		for _, d := range g.Nodes() {
			remaining := make([]Edge, 0)
			for _, e := range []Edge{
				{From: "root", To: "a"}, {From: "root", To: "b"},
				{From: "a", To: "c"}, {From: "b", To: "c"},
			} {
				if e.From != d && e.To != d {
					remaining = append(remaining, e)
				}
			}
			cut := New(nil, remaining)
			wantDominates := !cut.Reachable("root", n)
			if gotDominates := g.Dominates("root", d, n); gotDominates != wantDominates {
				t.Errorf("Dominates(root,%s,%s)=%v, cut oracle=%v", d, n, gotDominates, wantDominates)
			}
		}
	}
	keys := g.Nodes()
	sort.Strings(keys)
	if len(keys) != 5 {
		t.Fatalf("Nodes = %v", keys)
	}
}
