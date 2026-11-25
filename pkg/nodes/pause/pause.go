package pause

import (
	"context"
	"time"

	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/pkg/watch"
)

// PauseConfig is the typed configuration for the pause node.
type PauseConfig struct {
	WaitForEvent  string   `config:"waitForEvent"`
	WaitForEvents []string `config:"waitForEvents"`
	Mode          string   `config:"mode" anansi:"default=any"`
	Timeout       float64  `config:"timeout" anansi:"default=0"`
	// CronOutcome (spec P0-G3): which branch a cron auto-resume follows —
	// "onResume" (default) or "onTimeout".
	CronOutcome string `config:"cronOutcome"`
	// Cron (spec P0-G3): a cron expression ("@every 1s") that auto-resumes
	// the pause even without an event, following CronOutcome.
	Cron string `config:"cron"`
	// ReconcileOnTimeout (spec P2-G2): at timeout, query the awaited
	// operation's status instead of branching blindly — a success result
	// resumes the run with that outcome, a still-unknown result keeps the
	// run parked (re-queried at the next timeout).
	ReconcileOnTimeout bool `config:"reconcileOnTimeout"`
	// ReconcileNode (spec P2-G2): the node KIND whose reconciler answers
	// the status query (the kind that performed the awaited effect).
	ReconcileNode string `config:"reconcileNode"`
	// StatusKey (spec P2-G2): the state key holding the awaited effect's
	// idempotency key.
	StatusKey string `config:"statusKey"`
}

// @note #review-20260827-003 todo P2 resolved status=resolved priority=P2 tags=#review,#refactoring,#typesafety : Migrate pause node from untyped NodeDefinition to TypedDefinition[PauseConfig]
// @author antigravity
//
// Resolved: migrated to nodekit.Define(nodekit.TypedDefinition[PauseConfig]{...})
// with a tagged PauseConfig struct (waitForEvent, waitForEvents, mode,
// timeout). The hand-written ConfigSchema JSON is gone — schema is now
// derived from PauseConfig's struct tags, same as every other migrated
// node. Run and PipelinesRouterFunc now receive *nodekit.TypedRunContext
// [PauseConfig] and read nCtx.Config.WaitForEvents / .WaitForEvent / .Mode
// / .Timeout directly instead of unchecked map type assertions.
var Node = nodekit.Define(nodekit.TypedDefinition[PauseConfig]{
	Kind:        "pause",
	Effect:      nodekit.EffectRetrySafe, // watch registration is re-performable
	Label:       "Pause",
	Description: "Pause pipeline execution until specific event(s) arrive.",
	Type:        "executable",
	BodyHandle:  "do",
	Handles: func(cfg *PauseConfig) []nodekit.HandleSpec {
		return []nodekit.HandleSpec{
			{Type: nodekit.HandleTarget, ID: ""},
			{Type: nodekit.HandleSource, ID: "do", Label: "do"},
			{Type: nodekit.HandleSource, ID: "onResume", Label: "onResume"},
			{Type: nodekit.HandleSource, ID: "onTimeout", Label: "onTimeout"},
		}
	},
	HandlesJS: `() => [{"type":"target","id":"","kind":"executable"},{"type":"source","id":"do","label":"do","kind":"executable"},{"type":"source","id":"onResume","label":"onResume","kind":"executable"},{"type":"source","id":"onTimeout","label":"onTimeout","kind":"executable"}]`,
	Run: func(ctx context.Context, nCtx *nodekit.TypedRunContext[PauseConfig]) (store.Mutator, error) {
		// Get the WatchService from resources
		wsRaw, ok := nCtx.Resources["resource:watch-service"]
		if !ok {
			// @note #review-20260822-003 observation P2 resolved status=resolved priority=P2 tags=#review,#robustness : Silent nil return when WatchService unavailable
			//
			// Resolved: log a warning instead of returning silently. Still
			// returns (nil, nil) rather than a hard error — a pause node
			// with no WatchService configured is a host-configuration gap,
			// not a per-run failure, so we don't want to fail every run
			// that happens to include a pause node when the host simply
			// didn't wire watch support. The warning makes the gap visible
			// in logs instead of vanishing silently.
			if nCtx.Logger != nil {
				nCtx.Logger.Warn("pause node: watch-service resource not available; pause will be a no-op", "nodeId", nCtx.NodeID)
			}
			return nil, nil
		}
		watchService, ok := wsRaw.(watch.WatchService)
		if !ok {
			if nCtx.Logger != nil {
				nCtx.Logger.Warn("pause node: resource:watch-service is not a watch.WatchService; pause will be a no-op", "nodeId", nCtx.NodeID)
			}
			return nil, nil
		}

		// Build watch descriptor from typed config
		eventTypes := nCtx.Config.WaitForEvents
		if len(eventTypes) == 0 && nCtx.Config.WaitForEvent != "" {
			eventTypes = []string{nCtx.Config.WaitForEvent}
		}
		if len(eventTypes) == 0 {
			eventTypes = []string{"__pause__"}
		}

		// @note #review-20260910-007 issue P1 resolved status=resolved priority=P1 tags=#review,#concurrency,#watch : Watch registered under the node id instead of the run id
		// @author hermes-review
		// @see #review-20260910-005
		//
		// Resolved: the registration (and the matching PeekBufferedEvent in the
		// PipelinesRouterFunc below) is now keyed by nCtx.RunID, plumbed through
		// the new NodeRunContext.RunID (from PipelineContext.RunID on the step
		// path, pipeline.RunIDFromContext on the router path — children share
		// the parent run id, so body and router see the same id). This removes
		// both failure modes the note described: concurrent runs of the same
		// workflow no longer overwrite each other's registrations (node ids are
		// shared, run ids are not), and every registration is now reachable by
		// the OnRunEnded(runID) cleanup, so pauses no longer leak registrations
		// and root bus subscriptions. Fixing this also surfaced two latent gaps
		// that made the whole path dead code, both fixed alongside: the
		// watch-service handle was never injected into node Resources (nothing
		// resolved "resource:watch-service" for nodes without a compiler-wired
		// resource edge, so Run and the router always took the no-op warning
		// path — see the builtinResourceKeys injection in nodekit), and the
		// WatchService resumed parked mode=all registrations on the first
		// matching event instead of the last (see the per-run delivered-type
		// tracking in watchservice.go's onEvent).
		//
		// Register with WatchService (pre-pause buffering)
		// This happens BEFORE the body executes, so callbacks are caught
		if nCtx.RunID == "" {
			// No run identity (e.g. hostless/replay execution): buffering could
			// never be matched or cleaned up, so keep the pause a logged no-op.
			if nCtx.Logger != nil {
				nCtx.Logger.Warn("pause node: no run id in node context; skipping watch registration", "nodeId", nCtx.NodeID)
			}
			return nil, nil
		}
		if err := watchService.Register(nCtx.RunID, watch.WatchDescriptor{
			EventTypes: eventTypes,
			Mode:       nCtx.Config.Mode,
			Timeout:    int64(nCtx.Config.Timeout),
		}); err != nil {
			return nil, err
		}

		return nil, nil
	},
	// PipelinesRouterFunc is called after the body completes.
	// It checks for buffered events and either resumes immediately or pauses.
	PipelinesRouterFunc: func(ctx context.Context, nCtx *nodekit.TypedRunContext[PauseConfig], results []pipeline.PipelineRunResult) (pipeline.RoutingInstruction, error) {
		// Get the WatchService from resources
		wsRaw, ok := nCtx.Resources["resource:watch-service"]
		if !ok {
			// @note #review-20260822-002 observation P2 resolved status=resolved priority=P2 tags=#review,#robustness : Silent nil return when WatchService unavailable
			//
			// Resolved: log a warning (see the matching note in Run above
			// for why this stays a no-op rather than a hard error).
			if nCtx.Logger != nil {
				nCtx.Logger.Warn("pause node: watch-service resource not available; skipping pause routing", "nodeId", nCtx.NodeID)
			}
			return pipeline.RoutingInstruction{}, nil
		}
		watchService, ok := wsRaw.(watch.WatchService)
		if !ok {
			if nCtx.Logger != nil {
				nCtx.Logger.Warn("pause node: resource:watch-service is not a watch.WatchService; skipping pause routing", "nodeId", nCtx.NodeID)
			}
			return pipeline.RoutingInstruction{}, nil
		}

		// Check if there's a buffered event (keyed by run id to match the
		// registration above — see #review-20260910-007).
		if bufferedEvent, found := watchService.PeekBufferedEvent(nCtx.RunID); found {
			// Buffered event found - merge payload into state and route to onResume
			for k, v := range bufferedEvent.Patch {
				// @note #review-20260822-046 issue P1 resolved status=resolved priority=P1 tags=#review,#error-handling : Store update errors silently discarded
				//
				// Resolved: log the error instead of silently discarding
				// it. Still continues to onResume on failure rather than
				// failing the stage outright — a store-update failure here
				// means one patched field may be stale, which the pipeline
				// author can now at least see in logs, versus previously
				// having no signal at all. Failing the whole stage on a
				// single patch-key error felt like too large a behavior
				// change to make blind, without tests to confirm no
				// pipeline relies on best-effort patching.
				if err := nCtx.Store.Update(ctx, store.SetValue(k, v)); err != nil && nCtx.Logger != nil {
					nCtx.Logger.Error("pause node: failed to apply resume patch key to store", "nodeId", nCtx.NodeID, "key", k, "error", err)
				}
			}
			return pipeline.Jump("onResume"), nil
		}

		// No buffered event - check for timeout
		if reason, _ := nCtx.State["__resume_reason__"].(string); reason == "timeout" {
			// P2-G2: a timeout on a pause that declares a status query
			// reconciles the awaited operation instead of failing blindly.
			// Succeeded resumes with the recorded outcome; a still-unknown
			// result keeps the run parked (re-armed: the next timeout
			// re-queries).
			if nCtx.Config.ReconcileOnTimeout && nCtx.Config.ReconcileNode != "" && nCtx.Config.StatusKey != "" {
				if statusDef, ok := nodekit.Get(nCtx.Config.ReconcileNode); ok && statusDef.Reconcile != nil {
					key, _ := nCtx.State[nCtx.Config.StatusKey].(string)
					queryCtx := nodekit.NodeRunContext{
						NodeID:         nCtx.NodeID,
						RunID:          nCtx.RunID,
						Config:         nCtx.RawConfig,
						State:          nCtx.State,
						Resources:      nCtx.Resources,
						Store:          nCtx.Store,
						Logger:         nCtx.Logger,
						Env:            nCtx.Env,
						Secret:         nCtx.Secret,
						IdempotencyKey: key,
					}
					result := statusDef.Reconcile(ctx, queryCtx, nodekit.ReconcileIntent{
						RunID:          nCtx.RunID,
						StageID:        nCtx.NodeID,
						StepID:         nCtx.NodeID,
						NodeKind:       nCtx.Config.ReconcileNode,
						IdempotencyKey: key,
					})
					switch result.Decision {
					case nodekit.ReconcileSucceeded:
						if len(result.Outcome) > 0 && nCtx.Store != nil {
							_ = nCtx.Store.Update(ctx, nodekit.PatchMutator(result.Outcome))
						}
						return pipeline.Jump("onResume"), nil
					case nodekit.ReconcileFailed:
						return pipeline.Jump("onTimeout"), nil
					default:
						// Unknown: keep the run parked and re-arm the wait —
						// the next timeout re-queries (spec P2-G2).
						return pipeline.PauseForEvent("__pause__", time.Duration(nCtx.Config.Timeout)*time.Millisecond), nil
					}
				}
			}
			return pipeline.Jump("onTimeout"), nil
		}

		// No buffered event, no timeout - pause the pipeline
		inst := pipeline.PauseForEvent("__pause__", time.Duration(nCtx.Config.Timeout)*time.Millisecond)
		if nCtx.Config.Cron != "" {
			inst.Cron = nCtx.Config.Cron
		}
		return inst, nil
	},
})

// @note #review-20260822-045 issue P1 resolved status=resolved priority=P1 tags=#review,#bug : Double registration of pause node
//
// Resolved: removed the init() that duplicated the registration nodes.go
// already performs. Node ownership is now single: nodes.go's registry-wiring
// init is the only place pause.Node gets registered.
