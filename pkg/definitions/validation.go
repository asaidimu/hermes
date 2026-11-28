package definitions

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Violation is one admission finding. Code is a stable machine-readable label;
// NodeID is optional. The engine never reads Message content.
type Violation struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	NodeID  string `json:"nodeId,omitempty"`
}

func (v Violation) String() string {
	if v.NodeID != "" {
		return fmt.Sprintf("%s: %s (node %s)", v.Code, v.Message, v.NodeID)
	}
	return fmt.Sprintf("%s: %s", v.Code, v.Message)
}

// Violations is the complete, ordered set of findings from one admission run.
type Violations []Violation

func (v Violations) Error() string {
	if len(v) == 0 {
		return "no violations"
	}
	parts := make([]string, 0, len(v))
	for _, item := range v {
		parts = append(parts, item.String())
	}
	return fmt.Sprintf("%d admission violation(s): %s", len(v), strings.Join(parts, "; "))
}

// AdmissionError is returned when registration is refused. It carries every
// finding so a caller can present them all at once.
type AdmissionError struct {
	Violations Violations
}

func (e *AdmissionError) Error() string {
	if e == nil {
		return "admission refused"
	}
	return e.Violations.Error()
}

// Validator is a host-supplied admission rule. The engine supplies none.
type Validator interface {
	Validate(ctx context.Context, g Graph) []Violation
}

// ValidatorFunc adapts a function to Validator.
type ValidatorFunc func(ctx context.Context, g Graph) []Violation

func (f ValidatorFunc) Validate(ctx context.Context, g Graph) []Violation {
	if f == nil {
		return nil
	}
	return f(ctx, g)
}

// Limits are generic structural bounds. A zero bound means "unbounded";
// loop cycles always require a declared cap, whatever the numeric bound.
type Limits struct {
	MaxStages         int   `json:"maxStages"`
	MaxForkWidth      int   `json:"maxForkWidth"`
	MaxNestingDepth   int   `json:"maxNestingDepth"`
	MaxLoopIterations int64 `json:"maxLoopIterations"`
}

// DefaultLimits are deliberately generous: a graph that compiles today is
// admitted with no validators installed.
func DefaultLimits() Limits {
	return Limits{
		MaxStages:         1000,
		MaxForkWidth:      128,
		MaxNestingDepth:   64,
		MaxLoopIterations: 1_000_000,
	}
}

// Violation codes emitted by the generic structural checks.
const (
	ViolationStageLimit      = "stage-limit"
	ViolationForkWidthLimit  = "fork-width-limit"
	ViolationNestingLimit    = "nesting-limit"
	ViolationLoopCapRequired = "loop-cap-required"
	ViolationLoopCapLimit    = "loop-cap-limit"
)

// loopCapKeys are the neutral config keys a host can use to declare a cap on
// a cyclic node. The engine reads the number but attaches no meaning to it.
var loopCapKeys = []string{"maxIterations", "loopCap"}

// Admission runs the structural checks and then every installed validator.
// All findings are collected — the first violation never short-circuits the
// rest.
type Admission struct {
	Limits     Limits
	Validators []Validator
}

// Validate returns a deterministic, de-duplicated set of findings. An empty
// result means the graph is admitted.
func (a *Admission) Validate(ctx context.Context, g Graph) Violations {
	var out Violations
	if a != nil {
		out = append(out, structuralViolations(g, a.Limits)...)
		for _, v := range a.Validators {
			if v == nil {
				continue
			}
			out = append(out, v.Validate(ctx, g)...)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Code != out[j].Code {
			return out[i].Code < out[j].Code
		}
		if out[i].NodeID != out[j].NodeID {
			return out[i].NodeID < out[j].NodeID
		}
		return out[i].Message < out[j].Message
	})
	unique := out[:0]
	for _, v := range out {
		if len(unique) > 0 && unique[len(unique)-1] == v {
			continue
		}
		unique = append(unique, v)
	}
	return unique
}

func structuralViolations(g Graph, limits Limits) Violations {
	var out Violations

	if limits.MaxStages > 0 {
		stages := 0
		for _, n := range g.Nodes {
			if n.ParentID == "" && n.Type != "resource" {
				stages++
			}
		}
		if stages > limits.MaxStages {
			out = append(out, Violation{
				Code:    ViolationStageLimit,
				Message: fmt.Sprintf("graph has %d stages, limit is %d", stages, limits.MaxStages),
			})
		}
	}

	if limits.MaxForkWidth > 0 {
		widths := map[string]map[string]int{}
		for _, e := range g.Edges {
			if !isFlowEdge(e) {
				continue
			}
			if widths[e.Source] == nil {
				widths[e.Source] = map[string]int{}
			}
			widths[e.Source][e.SourceHandle]++
		}
		sources := make([]string, 0, len(widths))
		for src := range widths {
			sources = append(sources, src)
		}
		sort.Strings(sources)
		for _, src := range sources {
			for handle, width := range widths[src] {
				if width <= limits.MaxForkWidth {
					continue
				}
				out = append(out, Violation{
					Code:    ViolationForkWidthLimit,
					Message: fmt.Sprintf("node %s fans out to %d targets on handle %q, limit is %d", src, width, handle, limits.MaxForkWidth),
					NodeID:  src,
				})
			}
		}
		// Sort handle-level findings for deterministic aggregation.
		sort.SliceStable(out, func(i, j int) bool {
			return out[i].Message < out[j].Message
		})
	}

	if limits.MaxNestingDepth > 0 {
		depths := nestingDepths(g)
		ids := make([]string, 0, len(depths))
		for id := range depths {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if depths[id] <= limits.MaxNestingDepth {
				continue
			}
			out = append(out, Violation{
				Code:    ViolationNestingLimit,
				Message: fmt.Sprintf("node %s nests %d levels deep, limit is %d", id, depths[id], limits.MaxNestingDepth),
				NodeID:  id,
			})
		}
	}

	cyclic := cyclicNodes(g)
	ids := make([]string, 0, len(cyclic))
	for id := range cyclic {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		node := findNode(g, id)
		cap, declared := declaredLoopCap(node)
		if !declared {
			out = append(out, Violation{
				Code:    ViolationLoopCapRequired,
				Message: "cyclic node has no declared maxIterations/loopCap value",
				NodeID:  id,
			})
			continue
		}
		if limits.MaxLoopIterations > 0 && cap > limits.MaxLoopIterations {
			out = append(out, Violation{
				Code:    ViolationLoopCapLimit,
				Message: fmt.Sprintf("declared loop cap %d exceeds limit %d", cap, limits.MaxLoopIterations),
				NodeID:  id,
			})
		}
	}
	return out
}

func isFlowEdge(e Edge) bool {
	return e.Role == "" || e.Role == string("flow")
}

func findNode(g Graph, id string) Node {
	for _, n := range g.Nodes {
		if n.ID == id {
			return n
		}
	}
	return Node{}
}

func nestingDepths(g Graph) map[string]int {
	parent := map[string]string{}
	for _, n := range g.Nodes {
		parent[n.ID] = n.ParentID
	}
	out := make(map[string]int, len(parent))
	for id := range parent {
		depth := 0
		seen := map[string]bool{}
		cur := id
		for parent[cur] != "" && !seen[cur] {
			seen[cur] = true
			cur = parent[cur]
			depth++
		}
		out[id] = depth
	}
	return out
}

func declaredLoopCap(n Node) (int64, bool) {
	for _, key := range loopCapKeys {
		v, ok := n.Config[key]
		if !ok {
			continue
		}
		if cap, ok := loopNumber(v); ok && cap > 0 {
			return cap, true
		}
		return 0, false
	}
	return 0, false
}

func loopNumber(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case float64:
		if x != math.Trunc(x) {
			return 0, false
		}
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

// cyclicNodes returns the node IDs that participate in a directed cycle.
// It is a Tarjan strongly-connected-components pass over the flow edges.
func cyclicNodes(g Graph) map[string]bool {
	adj := map[string][]string{}
	for _, n := range g.Nodes {
		adj[n.ID] = nil
	}
	for _, e := range g.Edges {
		if !isFlowEdge(e) {
			continue
		}
		if _, ok := adj[e.Source]; !ok {
			continue
		}
		if _, ok := adj[e.Target]; !ok {
			continue
		}
		adj[e.Source] = append(adj[e.Source], e.Target)
	}

	ids := make([]string, 0, len(adj))
	for id := range adj {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	index := 0
	indices := map[string]int{}
	low := map[string]int{}
	onStack := map[string]bool{}
	var stack []string
	out := map[string]bool{}

	var visit func(string)
	visit = func(v string) {
		indices[v], low[v] = index, index
		index++
		stack = append(stack, v)
		onStack[v] = true
		for _, w := range adj[v] {
			if _, seen := indices[w]; !seen {
				visit(w)
				if low[w] < low[v] {
					low[v] = low[w]
				}
			} else if onStack[w] && indices[w] < low[v] {
				low[v] = indices[w]
			}
		}
		if low[v] != indices[v] {
			return
		}
		var component []string
		for {
			w := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			onStack[w] = false
			component = append(component, w)
			if w == v {
				break
			}
		}
		if len(component) > 1 {
			for _, id := range component {
				out[id] = true
			}
			return
		}
		self := component[0]
		for _, w := range adj[self] {
			if w == self {
				out[self] = true
			}
		}
	}
	for _, id := range ids {
		if _, seen := indices[id]; !seen {
			visit(id)
		}
	}
	return out
}
