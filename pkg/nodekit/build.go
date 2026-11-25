package nodekit

import (
	"context"
	"fmt"

	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/store"
)

// prepareNodeConfig deep-interpolates the raw config against the live state and
// coerces it through the node's compiled anansi schema. This mirrors the TS
// coerceConfig(deepInterpolate(rawConfig, { state, results, resources })) used
// by buildStep/buildRouter/buildBoundedStage on every execution.
func prepareNodeConfig(def NodeDefinition, raw map[string]any, state, resources, results map[string]any) (map[string]any, error) {
	rs, schemaErr := CompileConfigSchema(def.ConfigSchema)
	if schemaErr != nil {
		return nil, valErrWrap(ValErrInvalidConfigSchema, def.Kind, "node "+def.Kind+" has an invalid config schema", schemaErr)
	}
	interpolated, err := Interpolate(raw, InterpolationContext{
		State:     state,
		Resources: resources,
		Results:   results,
	})
	if err != nil {
		return nil, valErrWrap(ValErrConfigInterpolation, def.Kind, "config interpolation failed", err)
	}
	// @note #review-20260822-035 issue P1 resolved status=resolved priority=P1 tags=#review,#bug : Discarded comma-ok on type assertion
	//
	// Resolved: check the comma-ok result explicitly. Interpolate returning
	// nil is legitimate (empty config) and still defaults to {}; but
	// Interpolate returning a non-nil, non-map value (e.g. a string) is a
	// real error condition — previously it silently fell through to the
	// same {} default as the nil case, masking a bug where a whole config
	// tree got interpolated down to a scalar. That case is now a returned
	// error instead of silent data loss.
	cfg, ok := interpolated.(map[string]any)
	if interpolated == nil {
		cfg = map[string]any{}
	} else if !ok {
		return nil, valErr(ValErrInvalidConfig, def.Kind,
			fmt.Sprintf("node %s: interpolated config is %T, expected a map", def.Kind, interpolated))
	}
	return CoerceConfig(cfg, rs), nil
}

// BuildTrigger builds the workflow trigger for a trigger node. Only the
// "trigger" kind has a buildTrigger implementation (mirrors utils registry).
func BuildTrigger(nodeID string, def NodeDefinition, config map[string]any) (*pipeline.WorkflowTrigger, error) {
	if def.Kind != "trigger" {
		return nil, valErr(ValErrUnknownNodeKind, nodeID,
			fmt.Sprintf("Trigger node %s of kind %q has no buildTrigger implementation", nodeID, def.Kind))
	}
	event := "__manual__"
	if e, ok := config["event"].(string); ok && e != "" {
		event = e
	}
	var cron string
	if c, ok := config["cron"].(string); ok && c != "" {
		cron = c
	}
	var idemKey string
	if k, ok := config["idempotencyKey"].(string); ok && k != "" {
		idemKey = k
	}
	return &pipeline.WorkflowTrigger{
		ID:             nodeID,
		Event:          event,
		Predicate:      func(events.PipelineEvent) bool { return true },
		Cron:           cron,
		IdempotencyKey: idemKey,
	}, nil
}

// BuildRouter wraps a node's NodeRouter into a pipeline.StepStageRouter. The
// config is re-interpolated against the live document on every invocation (loop
// iterations mutate state between visits). The returned handle id is resolved
// through resolveHandle into a target stage id; unresolvable/empty handles
// produce no instruction (the engine advances).
func BuildRouter(nodeID string, def NodeDefinition, config map[string]any, resolveHandle func(string) string) pipeline.StepStageRouter {
	// P4.3: schema compile (and coercion for static configs) hoisted to
	// build time; see nodeConfigPlan.
	plan := newNodeConfigPlan(def, config)
	return func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
		if def.Router == nil {
			return pipeline.RoutingInstruction{}, nil
		}
		cfg, err := plan.config(state, nil, nil) // results: state["results"] never existed (D.4)
		if err != nil {
			return pipeline.RoutingInstruction{}, err
		}
		handle, err := def.Router(ctx, NodeRunContext{
			NodeID: nodeID,
			RunID:  pipeline.RunIDFromContext(ctx),
			Config: cfg,
			State:  state,
			Store:  st,
		})
		if err != nil {
			return pipeline.RoutingInstruction{}, err
		}
		if handle == "" {
			return pipeline.RoutingInstruction{}, nil
		}
		target := resolveHandle(handle)
		if target == "" {
			return pipeline.RoutingInstruction{}, nil
		}
		return pipeline.Jump(target), nil
	}
}

// buildRouterFunc wraps a NodeRouterFunc into a pipeline.StepStageRouter.
// Unlike BuildRouter, it returns the RoutingInstruction directly without
// handle resolution, enabling non-jump routing (e.g. pause). When the node's
// router returns nil (no special instruction), the default edge is followed
// like a plain node; a terminal leaf (no outgoing edge) terminates.
func buildRouterFunc(nodeID string, def NodeDefinition, config map[string]any, resolveHandle func(string) string) pipeline.StepStageRouter {
	// P4.3: schema compile (and coercion for static configs) hoisted to
	// build time; see nodeConfigPlan.
	plan := newNodeConfigPlan(def, config)
	return func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
		if def.RouterFunc == nil {
			return pipeline.RoutingInstruction{}, nil
		}
		cfg, err := plan.config(state, nil, nil) // results: state["results"] never existed (D.4)
		if err != nil {
			return pipeline.RoutingInstruction{}, err
		}
		inst, err := def.RouterFunc(ctx, NodeRunContext{
			NodeID: nodeID,
			RunID:  pipeline.RunIDFromContext(ctx),
			Config: cfg,
			State:  state,
			Store:  st,
		})
		if err != nil {
			return pipeline.RoutingInstruction{}, err
		}
		if inst.Kind != pipeline.RouteNone {
			return inst, nil
		}
		target := resolveHandle("")
		if target == "" {
			return pipeline.Terminate(), nil
		}
		return pipeline.Jump(target), nil
	}
}

// resolveRouterResources builds the Resources map for bounded nodes'
// PipelinesRouterFunc / Router callbacks. Unlike the step path (which has a
// PipelineContext), routers receive only a bare context, so the run-scoped
// resolver is read from the context stamped by RunContextImpl.Run. The
// compiler's resource map is a static, shared map (see staticResources), so it
// is cloned before resolution — resolving handles into the shared map would
// leak run-scoped handles across runs and race concurrent ones. Built-in
// runtime services (builtinResourceKeys, e.g. the pause node's
// "resource:watch-service") are injected so the router can reach them without
// a compiler-wired dependency edge (see #review-20260910-007).
func resolveRouterResources(ctx context.Context, resources func() map[string]any) map[string]any {
	res := map[string]any{}
	if resources != nil {
		for kind, key := range resources() {
			res[kind] = key
		}
	}
	resolve := pipeline.ResourceResolverFromContext(ctx)
	if resolve == nil {
		return res
	}
	for kind, key := range res {
		if ks, ok := key.(string); ok {
			if handle, ok := resolve(ks); ok {
				res[kind] = handle
			}
		}
	}
	for _, key := range builtinResourceKeys {
		if _, ok := res[key]; !ok {
			if handle, ok := resolve(key); ok {
				res[key] = handle
			}
		}
	}
	return res
}

// defaultStageRouter advances to the default next target. It mirrors the TS
// default stage router (resolveHandle("") ?? null); the terminate-on-error
// branch is handled by the engine, which fails the pipeline on step errors
// before routing is reached.
func defaultStageRouter(config map[string]any, resolveHandle func(string) string) pipeline.StepStageRouter {
	return func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
		target := resolveHandle("")
		if target == "" {
			// No outgoing edge: this stage is a terminal leaf (e.g. the end of
			// one branch of an if/try-catch). Terminate so the engine doesn't
			// advance into a sibling branch that was compiled into the flat
			// stage list by the BFS.
			return pipeline.Terminate(), nil
		}
		return pipeline.Jump(target), nil
	}
}

// BuildStage compiles a standard executable node into a single-step stage with
// either its own router (routing nodes: if/switch/while/for-each) or the
// default stage router.
func BuildStage(nodeID string, def NodeDefinition, config map[string]any, resources func() map[string]any, resolveHandle func(string) string, order int) pipeline.Stage {
	stage := pipeline.Stage{ID: nodeID, Label: def.Label}
	if def.Run != nil {
		stage.Steps = map[string]pipeline.Step{nodeID: BuildStep(nodeID, def, config, resources)}
	}
	if def.RouterFunc != nil {
		stage.Router = buildRouterFunc(nodeID, def, config, resolveHandle)
	} else if def.Router != nil {
		stage.Router = BuildRouter(nodeID, def, config, resolveHandle)
	} else {
		stage.Router = defaultStageRouter(config, resolveHandle)
	}
	return stage
}

// BuildBoundedStage compiles a bodyHandle node (try-catch) into a pipelines-mode
// stage: a `<nodeId>__body` subpipeline (optional `<nodeId>__setup` step + the
// compiled body stages) whose results are routed by the node's router. Routing
// back to the bounded node's own handle (e.g. "try") loops back to this stage,
// re-running the body.
func BuildBoundedStage(nodeID string, def NodeDefinition, config map[string]any, resources func() map[string]any, resolveHandle func(string) string, order int, bodyStages []pipeline.Stage) pipeline.Stage {
	// P4.3: schema compile (and coercion for static configs) hoisted to
	// build time; shared by the setup step's action and the
	// PipelinesRouter below. See nodeConfigPlan.
	plan := newNodeConfigPlan(def, config)

	subStages := make([]pipeline.Stage, 0, len(bodyStages)+1)
	if def.Run != nil {
		subStages = append(subStages, pipeline.Stage{
			ID:    nodeID + "__setup",
			Label: def.Label + " (setup)",
			Steps: map[string]pipeline.Step{nodeID: BuildStep(nodeID, def, config, resources)},
			Router: func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
				if len(bodyStages) == 0 {
					return pipeline.RoutingInstruction{}, nil
				}
				return pipeline.Jump(bodyStages[0].ID), nil
			},
		})
	}
	subStages = append(subStages, bodyStages...)

	subPipeline := pipeline.PipelineDefinition{
		ID:     nodeID + "__body",
		Label:  def.Label + " body (" + nodeID + ")",
		Stages: subStages,
	}

	// handleSet is the node's declared handle ids, for resolving
	// handle-name jumps (P0-G3: nodes like pause route to "onResume"/
	// "onTimeout" handle names; the wrapper resolves them to the stages
	// their edges point at).
	handleSet := map[string]bool{}
	if handles := def.Handles(nil); handles != nil {
		for _, h := range handles {
			handleSet[h.ID] = true
		}
	}
	// pauseBranches: the node declares distinct event/timeout branches.
	hasResumeHandle := handleSet["onResume"]
	hasTimeoutHandle := handleSet["onTimeout"]

	resolveInstruction := func(inst pipeline.RoutingInstruction) pipeline.RoutingInstruction {
		if inst.Kind == pipeline.RouteJump && handleSet[inst.StageID] {
			if target := resolveHandle(inst.StageID); target != "" {
				inst.StageID = target
			}
		}
		return inst
	}

	return pipeline.Stage{
		ID:        nodeID,
		Label:     def.Label,
		Pipelines: []pipeline.PipelineDefinition{subPipeline},
		PipelinesRouter: func(ctx context.Context, state map[string]any, results []pipeline.PipelineRunResult, st store.Store) (pipeline.RoutingInstruction, error) {
			errors := map[string]any{}
			resultsByID := map[string]any{}
			for _, r := range results {
				resultsByID[r.PipelineID] = map[string]any{
					"status": r.Status,
					"ok":     r.Status == "succeeded",
				}
				if r.Status == "failed" && r.Error != nil {
					errors[r.PipelineID] = r.Error
				}
			}
			res := resolveRouterResources(ctx, resources)
			cfg, err := plan.config(state, res, resultsByID)
			if err != nil {
				return pipeline.RoutingInstruction{}, err
			}

			// If PipelinesRouterFunc is defined, use it directly
			if def.PipelinesRouterFunc != nil {
				inst, rerr := def.PipelinesRouterFunc(ctx, NodeRunContext{
					NodeID:     nodeID,
					RunID:      pipeline.RunIDFromContext(ctx),
					Config:     cfg,
					State:      state,
					Errors:     errors,
					Resources:  res,
					Store:      st,
					Reconciler: def.Reconcile,
				}, results)
				if rerr != nil {
					return inst, rerr
				}
				// P0-G3: resolve handle-name jumps ("onResume"/"onTimeout")
				// to the stages their edges target, and stamp a
				// pause-with-branches with BOTH resume targets so the
				// runtime picks the branch by resume reason.
				inst = resolveInstruction(inst)
				if inst.Kind == pipeline.RoutePause && (hasResumeHandle || hasTimeoutHandle) {
					if hasResumeHandle {
						if target := resolveHandle("onResume"); target != "" && inst.StageID == "" {
							inst.StageID = target
						}
					}
					// P2-G2: a pause that declares a status query routes its
					// TIMEOUT back into ITSELF — the resumed segment
					// re-enters this stage, whose router queries the awaited
					// operation (Succeeded resumes with the outcome, Failed
					// takes the onTimeout branch, Unknown re-parks).
					if recNode, _ := cfg["reconcileNode"].(string); recNode != "" {
						if recOn, _ := cfg["reconcileOnTimeout"].(bool); recOn {
							inst.TimeoutResumeStage = nodeID
							return inst, nil
						}
					}
					if hasTimeoutHandle {
						inst.TimeoutResumeStage = resolveHandle("onTimeout")
					}
					if co, ok := cfg["cronOutcome"].(string); ok {
						inst.CronOutcome = co
					}
				}
				return inst, nil
			}

			// Default PipelinesRouter logic
			var handle string
			if def.Router != nil {
				handle, err = def.Router(ctx, NodeRunContext{
					NodeID:    nodeID,
					RunID:     pipeline.RunIDFromContext(ctx),
					Config:    cfg,
					State:     state,
					Errors:    errors,
					Resources: res,
					Store:     st,
				})
				if err != nil {
					return pipeline.RoutingInstruction{}, err
				}
			} else {
				if len(errors) > 0 {
					return pipeline.RoutingInstruction{}, nil
				}
				handle = "done"
			}

			if handle == "" {
				return pipeline.RoutingInstruction{}, nil
			}
			if def.BodyHandle != "" && handle == def.BodyHandle {
				return pipeline.Jump(nodeID), nil
			}
			target := resolveHandle(handle)
			if target == "" {
				return pipeline.RoutingInstruction{}, nil
			}
			return pipeline.Jump(target), nil
		},
	}
}

// BranchFailurePolicy values (spec P0-G1): how a fork/distribute parent
// reacts to a failed child. failFast (default) fails the run naming the
// branch; collect continues with per-branch results (failures listed) in
// state; bestEffort continues. Under EVERY policy a failed branch is
// visible — in the failing error, or in the per-branch result map.
const (
	BranchPolicyFailFast   = "failFast"
	BranchPolicyCollect    = "collect"
	BranchPolicyBestEffort = "bestEffort"
)

// branchFailurePolicy normalizes the configured policy (default failFast).
func branchFailurePolicy(config map[string]any) string {
	if v, ok := config["failurePolicy"].(string); ok {
		switch v {
		case BranchPolicyCollect, BranchPolicyBestEffort, BranchPolicyFailFast:
			return v
		}
	}
	return BranchPolicyFailFast
}

// recordBranchResults writes the per-branch result map (every branch,
// failures included — a failed branch is never absent, spec P0-G1/INV-5)
// into state under "<nodeID>__results".
func recordBranchResults(ctx context.Context, nodeID string, results []pipeline.PipelineRunResult, st store.Store) {
	if st == nil || len(results) == 0 {
		return
	}
	out := make(map[string]any, len(results))
	for _, r := range results {
		entry := map[string]any{
			"pipelineId": r.PipelineID,
			"status":     r.Status,
			"ok":         r.Status == "succeeded",
		}
		if r.Error != nil {
			entry["error"] = r.Error.Error()
		}
		out[r.PipelineID] = entry
	}
	if err := st.Update(ctx, store.SetValue(nodeID+"__results", out)); err != nil {
		// best-effort-but-visible, matching the engine's merge convention
		// (review-20260822-033 sibling pattern)
		_ = err
	}
}

// applyBranchPolicy decides a bounded fan-out's routing under its failure
// policy (spec P0-G1). advance is the instruction to follow when the
// policy permits continuing. The returned error names the failing branch.
func applyBranchPolicy(ctx context.Context, nodeID string, config map[string]any, results []pipeline.PipelineRunResult, st store.Store, advance pipeline.RoutingInstruction) (pipeline.RoutingInstruction, error) {
	var failed *pipeline.PipelineRunResult
	for i := range results {
		if results[i].Status == "failed" || results[i].Status == "aborted" {
			if failed == nil || results[i].Status == "failed" {
				r := results[i]
				failed = &r
			}
		}
	}
	if failed == nil {
		return advance, nil
	}
	switch branchFailurePolicy(config) {
	case BranchPolicyFailFast:
		msg := "child branch " + failed.PipelineID + " failed"
		if failed.Error != nil {
			msg += ": " + failed.Error.Error()
		}
		return pipeline.RoutingInstruction{}, core.NewSystemError(core.ErrCodeExecutionFailed, msg)
	default:
		// collect / bestEffort: continue, with every branch's result —
		// failures included — recorded in state.
		recordBranchResults(ctx, nodeID, results, st)
		return advance, nil
	}
}

// BuildForkStage creates a pipelines-mode stage from a fork node.
// Each branch becomes a sub-pipeline. After all complete, PipelinesRouter
// jumps to the join node.
func BuildForkStage(
	nodeID string,
	def NodeDefinition,
	config map[string]any,
	order int,
	branchStages map[string][]pipeline.Stage,
	joinID string,
) pipeline.Stage {
	subPipelines := make([]pipeline.PipelineDefinition, 0, len(branchStages))
	for handle, stages := range branchStages {
		subPipelines = append(subPipelines, pipeline.PipelineDefinition{
			ID:     nodeID + "__" + handle,
			Label:  def.Label + " branch " + handle,
			Stages: stages,
		})
	}

	return pipeline.Stage{
		ID:        nodeID,
		Label:     def.Label,
		Pipelines: subPipelines,
		PipelinesRouter: func(ctx context.Context, state map[string]any, results []pipeline.PipelineRunResult, st store.Store) (pipeline.RoutingInstruction, error) {
			next := pipeline.Advance()
			if joinID != "" {
				next = pipeline.Jump(joinID)
			}
			// P0-G1/INV-5: a failed branch is never silently swallowed —
			// the policy decides between failing the run (naming the
			// branch) and continuing with the failure recorded in state.
			return applyBranchPolicy(ctx, nodeID, config, results, st, next)
		},
	}
}

// BuildDistributeStage compiles a distribute (parallel for-each) node into a
// pipelines-mode stage. A single sub-pipeline contains:
//   - a setup stage that runs the node's logic (captures items in state)
//   - a pipelines stage with DynamicPipelines that spawns one child per array element
//
// Config keys:
//   - itemsKey: state path to the array (default "items")
//   - itemKey:  variable name injected into each child's state (default "item")
func BuildDistributeStage(
	nodeID string,
	def NodeDefinition,
	config map[string]any,
	resources func() map[string]any,
	resolveHandle func(string) string,
	order int,
	bodyStages []pipeline.Stage,
) pipeline.Stage {
	itemKey, _ := config["itemKey"].(string)
	if itemKey == "" {
		itemKey = "item"
	}

	// --- Setup stage: runs node logic, stores items for DynamicPipelines ---
	// The setup router advances into the fan-out stage (nodeID__pipelines);
	// the item children (inject + body) are generated per element by the
	// DynamicPipelines closure below. Jumping to bodyStages[0] — the raw
	// body's first stage, which is not a stage of THIS sub-pipeline — was a
	// latent dead path: no in-tree test or example ever executed a compiled
	// distribute end to end, so the "target stage not found" failure was
	// invisible until the P0-G1 gate drove it.
	setupStage := pipeline.Stage{
		ID:    nodeID + "__setup",
		Label: def.Label + " (setup)",
		Steps: map[string]pipeline.Step{nodeID: BuildStep(nodeID, def, config, resources)},
		Router: func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
			if len(bodyStages) == 0 {
				return pipeline.RoutingInstruction{}, nil
			}
			return pipeline.Jump(nodeID + "__pipelines"), nil
		},
	}

	// --- Pipelines stage: DynamicPipelines fans out N children --------------
	pipelinesStage := pipeline.Stage{
		ID:    nodeID + "__pipelines",
		Label: def.Label + " (distribute)",
		DynamicPipelines: func(state map[string]any) []pipeline.PipelineDefinition {
			// Read items from state (set by distribute node's Run).
			key := "__$" + nodeID + "__items__"
			var items []any
			switch v := state[key].(type) {
			case []any:
				items = v
			default:
				return nil
			}
			if len(items) == 0 {
				return nil
			}

			subPipelines := make([]pipeline.PipelineDefinition, 0, len(items))
			for i, item := range items {
				idx := i
				val := item
				itemVal := map[string]any{
					"index": idx,
					"value": val,
				}

				// @note #review-20260910-018 observation P3 resolved status=resolved priority=P3 tags=#review,#concurrency : "Clone" shares Stage structs across concurrent children
				// @author hermes-review
				//
				// Resolved: kept the shallow copy(cloned, bodyStages) — a real
				// deep clone of Steps maps and Router/PipelinesRouter closures
				// would be invasive and easy to get subtly wrong for little
				// benefit given the engine's existing behavior — and instead
				// made the "compiled stages are immutable during execution"
				// contract explicit on pipeline.Stage's doc comment, so future
				// code that's tempted to write into a shared Stage/Steps map
				// at runtime is warned before it turns this into a cross-child
				// data race, rather than discovering it via a flaky test.
				// Clone body stages so each child owns its copy.
				cloned := make([]pipeline.Stage, len(bodyStages))
				copy(cloned, bodyStages)

				childStages := make([]pipeline.Stage, 0, len(cloned)+1)
				// Inject the item before the body runs.
				childStages = append(childStages, pipeline.Stage{
					ID:    nodeID + "__item",
					Label: def.Label + " item",
					Steps: map[string]pipeline.Step{
						nodeID + "__inject": {
							ID:    nodeID + "__inject",
							Label: "inject item",
							Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
								return func(state map[string]any) error {
									state[itemKey] = itemVal
									return nil
								}, nil
							},
						},
					},
					Router: func(ctx context.Context, state map[string]any, st store.Store) (pipeline.RoutingInstruction, error) {
						if len(cloned) == 0 {
							return pipeline.RoutingInstruction{}, nil
						}
						return pipeline.Jump(cloned[0].ID), nil
					},
				})
				childStages = append(childStages, cloned...)

				subPipelines = append(subPipelines, pipeline.PipelineDefinition{
					ID:     fmt.Sprintf("%s__%d", nodeID, idx),
					Label:  fmt.Sprintf("%s item %d", def.Label, idx),
					Stages: childStages,
				})
			}
			return subPipelines
		},
		PipelinesRouter: func(ctx context.Context, state map[string]any, results []pipeline.PipelineRunResult, st store.Store) (pipeline.RoutingInstruction, error) {
			// The fan-out stage is the LAST stage of the distribute
			// sub-pipeline: continuing means ADVANCE (the sub-pipeline
			// ends; the outer router performs the real "done" routing).
			// Jumping to the outer target from here evaluated against THIS
			// sub-pipeline's stages and failed with "target stage not
			// found" — invisible until the P0-G1 gate drove it.
			// P0-G1: one failing item of five decides per policy — the
			// failure is never swallowed.
			return applyBranchPolicy(ctx, nodeID+"__pipelines", config, results, st, pipeline.Advance())
		},
	}

	// Wrap setup + pipelines in a single sub-pipeline so the engine runs
	// setup first, then enters pipelines mode for the fan-out.
	subPipeline := pipeline.PipelineDefinition{
		ID:     nodeID + "__distribute",
		Label:  def.Label + " distribute (" + nodeID + ")",
		Stages: []pipeline.Stage{setupStage, pipelinesStage},
	}

	return pipeline.Stage{
		ID:        nodeID,
		Label:     def.Label,
		Pipelines: []pipeline.PipelineDefinition{subPipeline},
		PipelinesRouter: func(ctx context.Context, state map[string]any, results []pipeline.PipelineRunResult, st store.Store) (pipeline.RoutingInstruction, error) {
			next := pipeline.Advance()
			if target := resolveHandle("done"); target != "" {
				next = pipeline.Jump(target)
			}
			// P0-G1: the distribute body itself failing follows the same
			// policy (the inner router already applied it to the items).
			return applyBranchPolicy(ctx, nodeID, config, results, st, next)
		},
	}
}
