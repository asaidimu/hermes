// Package graph provides generic graph queries used by admission validators
// (spec PD-G8). It is deliberately neutral: nodes are opaque strings and the
// package has no knowledge of workflows, stages or node kinds. Hosts map
// their compiled graph onto these edges before calling the helpers.
package graph

import "sort"

// Edge is a directed connection between two opaque node IDs.
type Edge struct {
	From string
	To   string
}

// Graph is a directed graph with stable insertion order-independent queries.
type Graph struct {
	nodes map[string]struct{}
	adj   map[string]map[string]struct{}
}

// New builds a graph from node IDs and edges. Edges referencing unknown nodes
// add those nodes implicitly so callers cannot form dangling paths.
func New(nodes []string, edges []Edge) *Graph {
	g := &Graph{
		nodes: make(map[string]struct{}, len(nodes)),
		adj:   make(map[string]map[string]struct{}, len(nodes)),
	}
	for _, n := range nodes {
		g.add(n)
	}
	for _, e := range edges {
		g.add(e.From)
		g.add(e.To)
		dst := g.adj[e.From]
		if dst == nil {
			dst = make(map[string]struct{})
			g.adj[e.From] = dst
		}
		dst[e.To] = struct{}{}
	}
	return g
}

func (g *Graph) add(n string) {
	if n == "" {
		return
	}
	g.nodes[n] = struct{}{}
	if g.adj[n] == nil {
		g.adj[n] = make(map[string]struct{})
	}
}

// Nodes returns all node IDs in sorted order.
func (g *Graph) Nodes() []string {
	out := make([]string, 0, len(g.nodes))
	for n := range g.nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Reachable reports whether to can be reached from from (a node reaches
// itself).
func (g *Graph) Reachable(from, to string) bool {
	return g.PathAvoiding(from, to, nil)
}

// PathAvoiding reports whether there is a path from from to to that does not
// visit any node in forbidden. The endpoints are checked too.
func (g *Graph) PathAvoiding(from, to string, forbidden map[string]bool) bool {
	if _, ok := g.nodes[from]; !ok {
		return false
	}
	if _, ok := g.nodes[to]; !ok {
		return false
	}
	if forbidden[from] || forbidden[to] {
		return false
	}
	if from == to {
		return true
	}
	seen := map[string]bool{from: true}
	queue := []string{from}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for next := range g.adj[cur] {
			if forbidden[next] || seen[next] {
				continue
			}
			if next == to {
				return true
			}
			seen[next] = true
			queue = append(queue, next)
		}
	}
	return false
}

// Dominators returns, for each reachable node, the sorted set of nodes that
// dominate it (every path from root to the node passes through them). The
// root dominates itself. Unreachable nodes map to an empty set.
func (g *Graph) Dominators(root string) map[string][]string {
	nodes := g.Nodes()
	all := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		all[n] = true
	}
	reachable := make(map[string]bool, len(nodes))
	queue := []string{root}
	reachable[root] = true
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for next := range g.adj[cur] {
			if !reachable[next] {
				reachable[next] = true
				queue = append(queue, next)
			}
		}
	}

	dom := make(map[string]map[string]bool, len(nodes))
	for _, n := range nodes {
		if n == root {
			dom[n] = map[string]bool{root: true}
		} else if reachable[n] {
			dom[n] = make(map[string]bool, len(nodes))
			for _, other := range nodes {
				dom[n][other] = true
			}
		} else {
			dom[n] = map[string]bool{}
		}
	}

	// Coincidence-point iteration over predecessors. The sets only shrink,
	// so this converges in at most |V| rounds.
	for changed := true; changed; {
		changed = false
		for _, n := range nodes {
			if n == root || !reachable[n] {
				continue
			}
			var next map[string]bool
			for pred := range g.predecessors(n) {
				if !reachable[pred] {
					continue
				}
				if next == nil {
					next = make(map[string]bool, len(dom[pred]))
					for d := range dom[pred] {
						next[d] = true
					}
				} else {
					for d := range next {
						if !dom[pred][d] {
							delete(next, d)
						}
					}
				}
			}
			next[n] = true
			if !equalSets(next, dom[n]) {
				dom[n] = next
				changed = true
			}
		}
	}

	out := make(map[string][]string, len(dom))
	for n, set := range dom {
		keys := make([]string, 0, len(set))
		for d := range set {
			keys = append(keys, d)
		}
		sort.Strings(keys)
		out[n] = keys
	}
	return out
}

// Dominates reports whether d dominates n on every path from root.
func (g *Graph) Dominates(root, d, n string) bool {
	for _, candidate := range g.Dominators(root)[n] {
		if candidate == d {
			return true
		}
	}
	return false
}

func (g *Graph) predecessors(n string) map[string]bool {
	out := make(map[string]bool)
	for from, dsts := range g.adj {
		if _, ok := dsts[n]; ok {
			out[from] = true
		}
	}
	return out
}

func equalSets(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}
