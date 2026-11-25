// Package gates holds the spec's gate tests: every test is named
// TestGate_<ID>_<Slug> (spec §2) and pins one gate's pass criteria. Fixtures
// come from tests/fixtures; the fx-effect node below is the synthetic
// provider-backed step the effect-safety gates drive.
package gates

import (
	"context"
	"sync"

	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
)

// gateProvider is the FakeProvider the fx-effect node talks to. Tests set it
// before running (package tests run sequentially).
var gateProvider *fixtures.FakeProvider

// gateState lets tests observe the effect step's re-execution count.
var gateState struct {
	mu        sync.Mutex
	actionRun int
}

func actionRuns() int {
	gateState.mu.Lock()
	defer gateState.mu.Unlock()
	return gateState.actionRun
}

func resetActionRuns() {
	gateState.mu.Lock()
	defer gateState.mu.Unlock()
	gateState.actionRun = 0
}

// effectClassFor maps the node config's class string to a pipeline Effect.
func effectClassFor(raw map[string]any) nodekit.Effect {
	class, _ := raw["class"].(string)
	switch class {
	case "pure":
		return nodekit.EffectPure
	case "retrySafe":
		return nodekit.EffectRetrySafe
	case "irreversible":
		return nodekit.EffectIrreversible
	default:
		return nodekit.EffectReconcilable
	}
}

// registerFxNodes installs the synthetic gate nodes once: fx-effect (a
// provider-backed effect step) and fx-spy (a pure step counting runs).
var registerFxNodes = sync.Once{}

// fxEffectNode is the provider-backed effect step: its action sends the
// step's idempotency key to the FakeProvider, its reconciler queries the
// provider's status endpoint. Domain-neutral: plain strings and integers.
func fxEffectNode() nodekit.NodeDefinition {
	return nodekit.NodeDefinition{
		Kind:        "fx-effect",
		Label:       "Fx Effect",
		Description: "synthetic effect step backed by the FakeProvider",
		Type:        "executable",
		Effect:      nodekit.EffectReconcilable, // per-config overridden below via a custom registration
		Run: func(ctx context.Context, nCtx nodekit.NodeRunContext) (store.Mutator, error) {
			gateState.mu.Lock()
			gateState.actionRun++
			gateState.mu.Unlock()
			if gateProvider == nil {
				return nil, nil
			}
			payload := map[string]any{"node": nCtx.NodeID}
			res, err := gateProvider.Call(ctx, nCtx.IdempotencyKey, payload)
			if err != nil {
				return nil, err
			}
			// The key rides into state (FLAT keys — a pause's statusKey
			// lookup reads them directly) so pause-style nodes can
			// reference the awaited operation for a timeout status query
			// (P2-G2).
			node := nCtx.NodeID
			key := nCtx.IdempotencyKey
			return func(state map[string]any) error {
				state["fx."+node] = res
				state["fx.lastKey"] = key
				return nil
			}, nil
		},
		Reconcile: func(ctx context.Context, nCtx nodekit.NodeRunContext, intent nodekit.ReconcileIntent) nodekit.ReconcileResult {
			if gateProvider == nil {
				return nodekit.ReconcileResult{Decision: nodekit.ReconcileUnknown}
			}
			status, err := gateProvider.Status(ctx, intent.IdempotencyKey)
			if err != nil {
				return nodekit.ReconcileResult{Decision: nodekit.ReconcileUnknown, Err: err}
			}
			switch status.State {
			case "succeeded":
				return nodekit.ReconcileResult{
					Decision: nodekit.ReconcileSucceeded,
					Outcome:  map[string]any{"fx." + intent.StepID: status.Outcome},
				}
			case "failed":
				return nodekit.ReconcileResult{Decision: nodekit.ReconcileFailed}
			default:
				return nodekit.ReconcileResult{Decision: nodekit.ReconcileUnknown}
			}
		},
	}
}

// RegisterFxEffect registers the fx-effect node with the given effect class
// (gates re-register per class: registration replaces the prior def).
func RegisterFxEffect(class nodekit.Effect) {
	nodekit.Register(nodekit.NodeDefinition{
		Kind:        "fx-effect",
		Label:       "Fx Effect",
		Description: "synthetic effect step backed by the FakeProvider",
		Type:        "executable",
		Effect:      class,
		Run:         fxEffectNode().Run,
		Reconcile:   fxEffectNode().Reconcile,
	})
}

// fxSpyNode is a pure step that records its execution count in state.
func fxSpyNode() nodekit.NodeDefinition {
	return nodekit.NodeDefinition{
		Kind:        "fx-spy",
		Label:       "Fx Spy",
		Description: "synthetic pure step counting executions",
		Type:        "executable",
		Effect:      nodekit.EffectPure,
		Run: func(ctx context.Context, nCtx nodekit.NodeRunContext) (store.Mutator, error) {
			gateState.mu.Lock()
			gateState.actionRun++
			n := gateState.actionRun
			gateState.mu.Unlock()
			return store.SetValue("fx."+nCtx.NodeID, n), nil
		},
	}
}

func init() {
	registerFxNodes.Do(func() {
		nodekit.Register(fxEffectNode())
		nodekit.Register(fxSpyNode())
	})
}

// setProvider installs the provider the fx-effect node uses.
func setProvider(p *fixtures.FakeProvider) {
	gateProvider = p
}
