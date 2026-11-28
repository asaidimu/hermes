package gates

import (
	"math/rand"
	"testing"

	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/graph"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// PD-G8: graph query helpers — property test against the fixture oracle
// ---------------------------------------------------------------------------

func graphFromFixture(gr fixtures.Graph) *graph.Graph {
	nodes := make([]string, 0, len(gr.Nodes))
	for _, n := range gr.Nodes {
		nodes = append(nodes, n.ID)
	}
	edges := make([]graph.Edge, 0, len(gr.Edges))
	for _, e := range gr.Edges {
		if e.Role != compiler.EdgeFlow {
			continue
		}
		edges = append(edges, graph.Edge{From: e.Source, To: e.Target})
	}
	return graph.New(nodes, edges)
}

func TestGate_PD_G8_GraphQueryHelpers(t *testing.T) {
	fuzzer := fixtures.NewGraphFuzzer(20261128, fixtures.FxKinds())
	fuzzer.MaxNodes = 10
	fuzzer.MaxEdges = 20
	rng := rand.New(rand.NewSource(20261128))

	for caseNo := 0; caseNo < 10_000; caseNo++ {
		generated := fuzzer.GenerateValid()
		g := graphFromFixture(generated)
		ids := g.Nodes()
		from := ids[rng.Intn(len(ids))]
		to := ids[rng.Intn(len(ids))]

		// Reachability must agree with the unconstrained avoid-set query.
		require.Equal(t, g.PathAvoiding(from, to, nil), g.Reachable(from, to),
			"case %d: reachable/avoid-set disagreement for %s -> %s", caseNo, from, to)

		var banned []string
		bannedSet := map[string]bool{}
		for _, id := range ids {
			if rng.Intn(4) == 0 {
				banned = append(banned, id)
				bannedSet[id] = true
			}
		}
		want, _ := fuzzer.OraclePathAvoids(generated, from, to, banned)
		got := g.PathAvoiding(from, to, bannedSet)
		require.Equal(t, want, got,
			"case %d: PathAvoiding(%s,%s,%v) disagrees with oracle", caseNo, from, to, banned)

		// A dominator always cuts the path when removed; a non-dominator
		// for a reachable node must leave at least one path. Spot-check on
		// the trigger root to keep the 10,000-case soak fast.
		if caseNo%100 == 0 {
			root := generated.Nodes[0].ID
			if to == root || !g.Reachable(root, to) {
				continue
			}
			for _, cut := range ids {
				remaining := make([]graph.Edge, 0)
				for _, e := range generated.Edges {
					if e.Role != "flow" || e.Source == cut || e.Target == cut {
						continue
					}
					remaining = append(remaining, graph.Edge{From: e.Source, To: e.Target})
				}
				cutGraph := graph.New(nil, remaining)
				wantDominates := !cutGraph.Reachable(root, to)
				require.Equal(t, wantDominates, g.Dominates(root, cut, to),
					"case %d: dominator cut oracle for %s -> %s via %s", caseNo, root, to, cut)
			}
		}
	}
}
