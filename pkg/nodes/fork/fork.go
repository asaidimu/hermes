package fork

import (
	"context"

	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/store"
)

type ForkConfig struct {
	// FailurePolicy (spec P0-G1): failFast (default), collect or
	// bestEffort — how the fork reacts to a failed branch.
	FailurePolicy string `config:"failurePolicy"`
}

var Node = nodekit.Define(nodekit.TypedDefinition[ForkConfig]{
	Kind:        "fork",
	Effect:      nodekit.EffectPure,
	Label:       "Fork",
	Description: "Split execution into parallel branches. Multiple edges from the \"do\" handle each become a concurrent sub-pipeline. All branches must converge at the same Join node.",
	Type:        "executable",
	Handles: func(cfg *ForkConfig) []nodekit.HandleSpec {
		return []nodekit.HandleSpec{
			{Type: nodekit.HandleTarget, ID: "", Label: "in"},
			{Type: nodekit.HandleSource, ID: "do", Label: "do"},
		}
	},
	HandlesJS: `() => [
		{ type: "target", id: "", label: "in", kind: "executable" },
		{ type: "source", id: "do", label: "do", kind: "executable" },
	]`,
	Run: run,
})

func run(ctx context.Context, nCtx *nodekit.TypedRunContext[ForkConfig]) (store.Mutator, error) {
	return nil, nil
}
