package fixtures

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"sync"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
)

// bg is the shared background context for read-only fixture scans.
var bg = context.Background()

// CanaryScanner plants unique canary strings and scans state, log, events
// and outbound request payloads for them (spec PE-G7). A canary found in
// persisted data means a secret (or arbitrary identifier) leaked out of
// the execution-time secret channel.
type CanaryScanner struct {
	mu      sync.Mutex
	canary  string
	present bool
}

// NewCanaryScanner plants a unique canary value.
func NewCanaryScanner() *CanaryScanner {
	return &CanaryScanner{canary: fmt.Sprintf("canary-secret-%d-%s", rand.Int63(), "9f8e7d6c")}
}

// Secret returns the planted canary: this is the value a step resolves
// through the secret channel.
func (c *CanaryScanner) Secret() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.canary
}

// Lookup is a secret-lookup func resolving only the canary key.
func (c *CanaryScanner) Lookup(key string) (any, bool) {
	if key == "canary" {
		return c.Secret(), true
	}
	return nil, false
}

// ScanState reports whether the canary appears anywhere in a state map
// (recursively, including inside nested strings and marshalled values).
func (c *CanaryScanner) ScanState(state map[string]any) bool {
	if state == nil {
		return false
	}
	b, err := json.Marshal(state)
	if err != nil {
		return false
	}
	return c.ScanBytes(b)
}

// ScanBytes reports whether the canary appears in raw bytes.
func (c *CanaryScanner) ScanBytes(b []byte) bool {
	return strings.Contains(string(b), c.Secret())
}

// ScanString reports whether the canary appears in s.
func (c *CanaryScanner) ScanString(s string) bool {
	return strings.Contains(s, c.Secret())
}

// ScanLog reports whether the canary appears in any entry of an in-memory
// action log. Entries are marshalled (payload, output, error fields all
// included).
func (c *CanaryScanner) ScanLog(log *actionlog.MemoryActionLog) bool {
	if log == nil {
		return false
	}
	runs, _ := log.Runs(bg)
	for _, ref := range runs {
		entries, _ := log.All(bg, ref.RunID, ref.RerunIndex)
		for _, e := range entries {
			b, err := json.Marshal(e)
			if err == nil && c.ScanBytes(b) {
				return true
			}
		}
	}
	return false
}

// ScanEntries reports whether the canary appears in the given entries.
func (c *CanaryScanner) ScanEntries(entries []actionlog.Entry) bool {
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err == nil && c.ScanBytes(b) {
			return true
		}
	}
	return false
}

// ScanEvents reports whether the canary appears in any recorded event
// payload (the harness records event maps as JSON).
func (c *CanaryScanner) ScanEvents(events []map[string]any) bool {
	for _, ev := range events {
		if c.ScanState(ev) {
			return true
		}
	}
	return false
}

// GraphFuzzer generates random valid and invalid workflow graphs for
// property-based gates (spec PD-G8 and X-G5). Graphs use only synthetic
// node kinds registered by this package, so no fixture encodes a domain.
type GraphFuzzer struct {
	rng *rand.Rand

	// ValidKinds are executable node kinds usable in generated graphs.
	ValidKinds []string
	// InvalidKindRatio in [0,1]: fraction of nodes given an unknown kind.
	InvalidKindRatio float64
	// MaxNodes / MaxEdges bound graph size.
	MaxNodes int
	MaxEdges int
}

// NewGraphFuzzer seeds a generator with the given node kinds.
func NewGraphFuzzer(seed int64, validKinds []string) *GraphFuzzer {
	if len(validKinds) == 0 {
		validKinds = []string{"fx-step", "fx-if"}
	}
	return &GraphFuzzer{
		rng:        rand.New(rand.NewSource(seed)),
		ValidKinds: validKinds,
		MaxNodes:   24,
		MaxEdges:   64,
	}
}

// Graph is one generated workflow graph.
type Graph struct {
	Nodes []compiler.Node
	Edges []compiler.Edge
	// HasUnknownKind reports whether any node was given an unregistered
	// kind (the "invalid" flavour).
	HasUnknownKind bool
	// HasTrigger reports whether the graph contains a top-level trigger.
	HasTrigger bool
}

// Generate returns a random graph. When invalid is true, some nodes get
// unknown kinds; graphs always contain exactly one trigger node so the
// compile step has an entry point.
func (g *GraphFuzzer) Generate(invalid bool) Graph {
	n := 2 + g.rng.Intn(g.MaxNodes)
	nodes := make([]compiler.Node, 0, n+1)

	nodes = append(nodes, compiler.Node{
		ID:   "fx-trigger",
		Type: compiler.NodeExecutable,
		Kind: "trigger",
		Config: map[string]any{
			"initialState": map[string]any{"seed": g.rng.Int63()},
		},
	})

	for i := 0; i < n; i++ {
		kind := g.ValidKinds[g.rng.Intn(len(g.ValidKinds))]
		unknown := invalid && g.rng.Float64() < g.InvalidKindRatio
		if unknown {
			kind = fmt.Sprintf("fx-unknown-%d", g.rng.Intn(1000))
		}
		nodes = append(nodes, compiler.Node{
			ID:   fmt.Sprintf("fx-node-%d", i),
			Type: compiler.NodeExecutable,
			Kind: kind,
			Config: map[string]any{
				"label": fmt.Sprintf("fx node %d", i),
			},
		})
	}

	// Random flow edges: mostly forward (i -> j, j > i), some backward for
	// loops, occasionally detached islands.
	edges := make([]compiler.Edge, 0, g.MaxEdges)
	maxE := 1 + g.rng.Intn(g.MaxEdges)
	for len(edges) < maxE {
		a := g.rng.Intn(len(nodes))
		b := g.rng.Intn(len(nodes))
		if a == b {
			continue
		}
		edges = append(edges, compiler.Edge{
			ID:     fmt.Sprintf("fx-edge-%d", len(edges)),
			Source: nodes[a].ID,
			Target: nodes[b].ID,
			Role:   compiler.EdgeFlow,
		})
	}

	hasUnknown := false
	for _, nd := range nodes {
		if nd.Kind != "trigger" && strings.HasPrefix(nd.Kind, "fx-unknown") {
			hasUnknown = true
		}
	}
	return Graph{Nodes: nodes, Edges: edges, HasUnknownKind: hasUnknown, HasTrigger: true}
}

// GenerateValid returns a graph where every non-trigger node uses a
// registered kind.
func (g *GraphFuzzer) GenerateValid() Graph {
	return g.Generate(false)
}

// OraclePathAvoids is the brute-force oracle for PD-G8: does there exist a
// path from a to b that avoids every node id in S? Enumerates all simple
// paths (bounded by visited-set DFS) — exponential but exact.
func (g *GraphFuzzer) OraclePathAvoids(gr Graph, a, b string, S []string) (bool, bool) {
	banned := make(map[string]bool, len(S))
	for _, s := range S {
		banned[s] = true
	}
	if banned[a] || banned[b] {
		return false, true
	}
	adj := make(map[string][]string)
	for _, e := range gr.Edges {
		if e.Role != compiler.EdgeFlow {
			continue
		}
		adj[e.Source] = append(adj[e.Source], e.Target)
	}
	visited := map[string]bool{a: true}
	var dfs func(cur string) bool
	dfs = func(cur string) bool {
		if cur == b {
			return true
		}
		for _, next := range adj[cur] {
			if visited[next] || banned[next] {
				continue
			}
			visited[next] = true
			if dfs(next) {
				return true
			}
			visited[next] = false
		}
		return false
	}
	return dfs(a), true
}
