// Package definitions provides the engine's neutral dynamic-definition layer:
// admission, content-derived identity, persistence, lifecycle, version pinning,
// dry-run simulation and opaque registration provenance.
//
// Nothing in this package interprets domain content. Hosts supply validators,
// runners, stand-ins and provenance bytes; the engine orders, enforces and
// records the outcomes. Node, edge and config values are opaque to all helpers
// here except for the generic structural rules in validation.go.
package definitions

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/asaidimu/hermes/pkg/compiler"
)

// Position is the editor-space placement of a node. It participates in the
// content hash so moving a node is an edit, but it has no runtime meaning here.
type Position struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

// Node is a neutral graph node. Kind, type and config are opaque strings and
// values; ParentID nests a node inside a container node.
type Node struct {
	ID       string         `json:"id"`
	Type     string         `json:"type"`
	Kind     string         `json:"kind"`
	Config   map[string]any `json:"config"`
	ParentID string         `json:"parentId"`
	Position Position       `json:"position"`
}

// Edge is a directed connection between two node IDs. Role and SourceHandle
// are opaque discriminators used by the compiler and by structural limits.
type Edge struct {
	ID           string `json:"id"`
	Source       string `json:"source"`
	Target       string `json:"target"`
	SourceHandle string `json:"sourceHandle"`
	Role         string `json:"role"`
}

// Graph is a definition's authored shape: nodes plus edges. It is the only
// input to identity derivation and admission checks.
type Graph struct {
	Nodes []Node `json:"nodes"`
	Edges []Edge `json:"edges"`
}

// Clone returns a deep copy so callers cannot mutate a registered definition
// through a slice or config map they still hold.
func (g Graph) Clone() Graph {
	out := Graph{
		Nodes: make([]Node, len(g.Nodes)),
		Edges: make([]Edge, len(g.Edges)),
	}
	for i, n := range g.Nodes {
		out.Nodes[i] = n
		out.Nodes[i].Config = cloneConfig(n.Config)
	}
	copy(out.Edges, g.Edges)
	return out
}

// Identity separates a stable workflow identity from one content version.
// BaseID stays the same when a graph is edited; VersionID changes with bytes.
type Identity struct {
	BaseID    string `json:"baseId"`
	VersionID string `json:"versionId"`
}

// ContentID derives both identifiers from canonical graph bytes. Repeated
// calls, compiles and process restarts all produce the same pair for the same
// graph; any content edit changes VersionID while leaving BaseID intact.
func ContentID(g Graph) (Identity, error) {
	canonical, err := CanonicalBytes(g)
	if err != nil {
		return Identity{}, fmt.Errorf("definition identity: %w", err)
	}
	shape, err := shapeBytes(g)
	if err != nil {
		return Identity{}, fmt.Errorf("definition identity: %w", err)
	}
	return Identity{
		BaseID:    "wf-" + digest(shape),
		VersionID: "v-" + digest(canonical),
	}, nil
}

// CanonicalBytes serialises a graph deterministically: nodes sorted by ID,
// edges sorted by endpoint/handle/role, config keys sorted by encoding/json,
// and no dependence on input slice order.
func CanonicalBytes(g Graph) ([]byte, error) {
	c := g.Clone()
	sort.Slice(c.Nodes, func(i, j int) bool { return c.Nodes[i].ID < c.Nodes[j].ID })
	sort.Slice(c.Edges, func(i, j int) bool {
		a, b := c.Edges[i], c.Edges[j]
		switch {
		case a.Source != b.Source:
			return a.Source < b.Source
		case a.Target != b.Target:
			return a.Target < b.Target
		case a.SourceHandle != b.SourceHandle:
			return a.SourceHandle < b.SourceHandle
		case a.Role != b.Role:
			return a.Role < b.Role
		default:
			return a.ID < b.ID
		}
	})
	for i := range c.Nodes {
		c.Nodes[i].Config = normaliseConfig(c.Nodes[i].Config)
		if c.Nodes[i].Position.X == 0 {
			c.Nodes[i].Position.X = 0 // collapse -0 to +0
		}
		if c.Nodes[i].Position.Y == 0 {
			c.Nodes[i].Position.Y = 0
		}
	}
	return json.Marshal(struct {
		Nodes []Node `json:"nodes"`
		Edges []Edge `json:"edges"`
	}{Nodes: c.Nodes, Edges: c.Edges})
}

// shapeBytes hashes only the root node identity fields, so adding, removing or
// editing content within a workflow keeps its BaseID stable.
func shapeBytes(g Graph) ([]byte, error) {
	roots := make([]string, 0, len(g.Nodes))
	for _, n := range g.Nodes {
		if n.ParentID != "" {
			continue
		}
		roots = append(roots, n.ID+"\x00"+n.Type+"\x00"+n.Kind)
	}
	sort.Strings(roots)
	return json.Marshal(roots)
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// NamespaceFor builds a short, deterministic namespace from a content ID. It
// lets two graphs that reuse node IDs stay disjoint across compiles and restarts.
func NamespaceFor(id Identity) string {
	v := strings.TrimPrefix(id.VersionID, "v-")
	if len(v) > 12 {
		v = v[:12]
	}
	if v == "" {
		v = "unnamespaced"
	}
	return v
}

// NamespaceGraph rewrites every node ID, parent reference and edge endpoint
// into namespace + ":" + id. The original graph is not modified.
func NamespaceGraph(g Graph, namespace string) (Graph, error) {
	namespace = strings.TrimSpace(namespace)
	if namespace == "" || strings.Contains(namespace, ":") {
		return Graph{}, fmt.Errorf("definition namespace %q must be non-empty and contain no colon", namespace)
	}
	out := g.Clone()
	prefix := namespace + ":"
	for i := range out.Nodes {
		out.Nodes[i].ID = prefix + out.Nodes[i].ID
		if out.Nodes[i].ParentID != "" {
			out.Nodes[i].ParentID = prefix + out.Nodes[i].ParentID
		}
	}
	for i := range out.Edges {
		out.Edges[i].ID = prefix + out.Edges[i].ID
		out.Edges[i].Source = prefix + out.Edges[i].Source
		out.Edges[i].Target = prefix + out.Edges[i].Target
	}
	return out, nil
}

// FromCompiler converts the compiler's graph view into a definition graph.
func FromCompiler(nodes []compiler.Node, edges []compiler.Edge) Graph {
	out := Graph{
		Nodes: make([]Node, 0, len(nodes)),
		Edges: make([]Edge, 0, len(edges)),
	}
	for _, n := range nodes {
		out.Nodes = append(out.Nodes, Node{
			ID:       n.ID,
			Type:     string(n.Type),
			Kind:     n.Kind,
			Config:   cloneConfig(n.Config),
			ParentID: n.ParentID,
			Position: Position{X: n.Position.X, Y: n.Position.Y},
		})
	}
	for _, e := range edges {
		out.Edges = append(out.Edges, Edge{
			ID:           e.ID,
			Source:       e.Source,
			Target:       e.Target,
			SourceHandle: e.SourceHandle,
			Role:         string(e.Role),
		})
	}
	return out
}

// ToCompiler converts a definition graph back into the compiler's input types.
func ToCompiler(g Graph) ([]compiler.Node, []compiler.Edge) {
	nodes := make([]compiler.Node, 0, len(g.Nodes))
	edges := make([]compiler.Edge, 0, len(g.Edges))
	for _, n := range g.Nodes {
		cn := compiler.Node{
			ID:       n.ID,
			Type:     compiler.NodeType(n.Type),
			Kind:     n.Kind,
			Config:   cloneConfig(n.Config),
			ParentID: n.ParentID,
		}
		cn.Position.X, cn.Position.Y = n.Position.X, n.Position.Y
		nodes = append(nodes, cn)
	}
	for _, e := range g.Edges {
		edges = append(edges, compiler.Edge{
			ID:           e.ID,
			Source:       e.Source,
			Target:       e.Target,
			SourceHandle: e.SourceHandle,
			Role:         compiler.EdgeRole(e.Role),
		})
	}
	return nodes, edges
}

func cloneConfig(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneConfig(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = cloneValue(x[i])
		}
		return out
	case []string:
		return append([]string(nil), x...)
	case []byte:
		return append([]byte(nil), x...)
	default:
		return v
	}
}

// normaliseConfig converts generic string-keyed maps into JSON-marshallable
// values. Unsupported values are left in place and reported by json.Marshal.
func normaliseConfig(in map[string]any) map[string]any {
	if in == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = normaliseValue(v)
	}
	return out
}

func normaliseValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return normaliseConfig(x)
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[fmt.Sprint(k)] = normaliseValue(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = normaliseValue(x[i])
		}
		return out
	case []string:
		return append([]string(nil), x...)
	default:
		return v
	}
}
