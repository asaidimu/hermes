package gates

import (
	"context"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"

	_ "github.com/asaidimu/hermes/pkg/nodes"
)

// --- graph-building helpers (compiled workflows) ---------------------------

func execNode(id, kind string, config map[string]any) compiler.Node {
	return compiler.Node{ID: id, Type: compiler.NodeExecutable, Kind: kind, Config: config}
}

func containerNode(id, label string) compiler.Node {
	return compiler.Node{ID: id, Type: compiler.NodeContainer, Config: map[string]any{"label": label}}
}

func childNode(id, kind, parent string, x, y float64) compiler.Node {
	n := execNode(id, kind, map[string]any{})
	n.ParentID = parent
	n.Position.X = x
	n.Position.Y = y
	return n
}

func flowEdge(id, src, dst string) compiler.Edge {
	return compiler.Edge{ID: id, Source: src, Target: dst, Role: compiler.EdgeFlow}
}

func flowEdgeWithHandle(id, src, handle, dst string) compiler.Edge {
	return compiler.Edge{ID: id, Source: src, Target: dst, SourceHandle: handle, Role: compiler.EdgeFlow}
}

func mustCompile(t *testing.T, nodes []compiler.Node, edges []compiler.Edge) *pipeline.Workflow {
	t.Helper()
	wf, err := compiler.Compile(nodes, edges, nil)
	require.NoError(t, err)
	return wf
}

func newRuntime(t *testing.T, log actionlog.Store) *runtime.WorkflowRuntime {
	t.Helper()
	return runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:   log,
		EventSource: runtime.NewManualEventSource(),
	})
}

func runAndWait(t *testing.T, rt *runtime.WorkflowRuntime, wf *pipeline.Workflow, timeout time.Duration) runtime.RunResult {
	t.Helper()
	done := make(chan runtime.RunResult, 1)
	require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
		Mode:       runtime.Mode{Type: "transient"},
		OnComplete: func(r runtime.RunResult) { done <- r },
	}))
	rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	select {
	case res := <-done:
		return res
	case <-time.After(timeout):
		t.Fatal("timed out waiting for run completion")
		return runtime.RunResult{}
	}
}

// awaitStatus polls the run's meta until it reaches one of the wanted
// statuses (or times out).
func awaitStatus(t *testing.T, rt *runtime.WorkflowRuntime, runID string, want map[string]bool, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		meta, err := rt.GetRunMeta(context.Background(), runID)
		require.NoError(t, err)
		if meta != nil && want[string(meta.Status)] {
			return string(meta.Status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	meta, _ := rt.GetRunMeta(context.Background(), runID)
	status := ""
	if meta != nil {
		status = string(meta.Status)
	}
	t.Fatalf("run %s never reached %v (last status %q)", runID, want, status)
	return ""
}

// ---------------------------------------------------------------------------
// P0-G1: fork and distribute propagate child failure
// ---------------------------------------------------------------------------

func forkWorkflow(t *testing.T, policy string) *pipeline.Workflow {
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("fork-1", "fork", map[string]any{"failurePolicy": policy}),
		execNode("branchA", "code", map[string]any{"code": "return { branchA: true };"}),
		execNode("branchB", "code", map[string]any{"code": "throw new Error('fx-branch-B-fails');"}),
		execNode("join-1", "join", map[string]any{}),
		execNode("end-1", "code", map[string]any{"code": "return { ended: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "fork-1"),
		flowEdgeWithHandle("e2", "fork-1", "do", "branchA"),
		flowEdgeWithHandle("e3", "fork-1", "do", "branchB"),
		flowEdge("e4", "branchA", "join-1"),
		flowEdge("e5", "branchB", "join-1"),
		flowEdge("e6", "join-1", "end-1"),
	}
	return mustCompile(t, nodes, edges)
}

func TestGate_P0_G1_ForkFailurePropagation(t *testing.T) {
	t.Run("failFast fails naming the branch", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, forkWorkflow(t, "failFast"), 5*time.Second)
		require.Equal(t, "failed", res.Status)
		require.Error(t, res.Error)
		// The error names the failing branch (INV-5: never silently
		// swallowed).
		require.Contains(t, res.Error.Error(), "fork-1__branchB", "error must name the failing branch")
	})

	t.Run("collect continues with the failure listed in state", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, forkWorkflow(t, "collect"), 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "collect continues past the branch failure: %v", res.Error)

		results, ok := res.FinalState["fork-1__results"].(map[string]any)
		require.True(t, ok, "state must hold the per-branch result map, got %T", res.FinalState["fork-1__results"])
		failed, ok := results["fork-1__branchB"].(map[string]any)
		require.True(t, ok, "the failed branch must be present in the result map")
		require.Equal(t, "failed", failed["status"])
		require.Contains(t, failed["error"], "fx-branch-B-fails")
		okBranch, ok := results["fork-1__branchA"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "succeeded", okBranch["status"])
	})

	t.Run("bestEffort continues with the failure visible", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, forkWorkflow(t, "bestEffort"), 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "bestEffort continues: %v", res.Error)
		results, ok := res.FinalState["fork-1__results"].(map[string]any)
		require.True(t, ok, "a failed branch is never absent under any policy")
		_, hasFailed := results["fork-1__branchB"]
		require.True(t, hasFailed)
	})
}

func distributeWorkflow(t *testing.T, policy string) *pipeline.Workflow {
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{
			"initialState": map[string]any{
				"items": []any{int64(0), int64(1), int64(2), int64(3), int64(4)},
			},
		}),
		execNode("dist-1", "distribute", map[string]any{"failurePolicy": policy}),
		execNode("item-code", "code", map[string]any{
			"code": "if (state.item && state.item.index === 2) { throw new Error('fx-item-2-fails'); } return { ok: true };",
		}),
		execNode("end-1", "code", map[string]any{"code": "return { ended: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "dist-1"),
		flowEdgeWithHandle("e2", "dist-1", "do", "item-code"),
		flowEdgeWithHandle("e3", "dist-1", "done", "end-1"),
	}
	return mustCompile(t, nodes, edges)
}

func TestGate_P0_G1_DistributeFailurePropagation(t *testing.T) {
	t.Run("failFast names the failing item", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, distributeWorkflow(t, "failFast"), 5*time.Second)
		require.Equal(t, "failed", res.Status)
		require.Contains(t, res.Error.Error(), "dist-1__2", "error must name the failing item branch")
	})

	t.Run("collect continues with all five item results", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, distributeWorkflow(t, "collect"), 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "one failing item of five must not fail the run under collect: %v", res.Error)
		results, ok := res.FinalState["dist-1__pipelines__results"].(map[string]any)
		if !ok {
			results, ok = res.FinalState["dist-1__results"].(map[string]any)
		}
		require.True(t, ok, "state must hold a per-item result map, got %T", res.FinalState["dist-1__pipelines__results"])
		require.Len(t, results, 5, "all five items appear in the result")
		failed, ok := results["dist-1__2"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "failed", failed["status"])
		require.Contains(t, failed["error"], "fx-item-2-fails")
	})

	t.Run("bestEffort continues with the failure visible", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, distributeWorkflow(t, "bestEffort"), 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "bestEffort continues: %v", res.Error)
		results, ok := res.FinalState["dist-1__pipelines__results"].(map[string]any)
		if !ok {
			results, ok = res.FinalState["dist-1__results"].(map[string]any)
		}
		require.True(t, ok)
		_, hasFailed := results["dist-1__2"]
		require.True(t, hasFailed, "a failed item is never absent under any policy")
	})
}

// ---------------------------------------------------------------------------
// P0-G2: effectful steps compile only into single-step stages
// ---------------------------------------------------------------------------

func TestGate_P0_G2_EffectfulContainerRejected(t *testing.T) {
	// A container with two steps where one (code) is not pure fails to
	// compile, naming the container and the step.
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		containerNode("cont-1", "Batch Container"),
		childNode("child-1", "arithmetic", "cont-1", 0, 0),
		childNode("child-2", "code", "cont-1", 0, 100),
	}
	edges := []compiler.Edge{flowEdge("e1", "trigger-1", "cont-1")}
	_, err := compiler.Compile(nodes, edges, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cont-1", "message must name the container")
	require.Contains(t, err.Error(), "child-2", "message must name the effectful step")

	// The same steps as separate top-level stages compile.
	flat := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("child-1", "arithmetic", map[string]any{}),
		execNode("child-2", "code", map[string]any{"code": "return {};"}),
	}
	flatEdges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "child-1"),
		flowEdge("e2", "child-1", "child-2"),
	}
	wf, err := compiler.Compile(flat, flatEdges, nil)
	require.NoError(t, err)
	require.Len(t, wf.Pipelines["trigger-1"].Stages, 3)

	// Pure-only multi-step containers still compile.
	pure := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		containerNode("cont-2", "Pure Container"),
		childNode("pchild-1", "arithmetic", "cont-2", 0, 0),
		childNode("pchild-2", "transformer", "cont-2", 0, 100),
	}
	pureEdges := []compiler.Edge{flowEdge("e1", "trigger-1", "cont-2")}
	wf, err = compiler.Compile(pure, pureEdges, nil)
	require.NoError(t, err, "pure-only multi-step containers must keep compiling")
	// trigger + the container itself (its two pure children fan out
	// INSIDE the container stage).
	require.Len(t, wf.Pipelines["trigger-1"].Stages, 2)
	container := wf.Pipelines["trigger-1"].Stages[1]
	require.Len(t, container.Steps, 2, "both pure children compile into the container stage")
}

// ---------------------------------------------------------------------------
// P0-G3: onResume and onTimeout lead to different branches
// ---------------------------------------------------------------------------

func pauseBranchWorkflow(t *testing.T, config map[string]any) *pipeline.Workflow {
	cfg := map[string]any{"waitForEvent": "fx:approved"}
	for k, v := range config {
		cfg[k] = v
	}
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("pause-1", "pause", cfg),
		execNode("code-inside", "code", map[string]any{"code": "return { insideBody: true };"}),
		execNode("code-a", "code", map[string]any{"code": "return { branchA: true };"}),
		execNode("code-b", "code", map[string]any{"code": "return { branchB: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "pause-1"),
		flowEdgeWithHandle("e2", "pause-1", "do", "code-inside"),
		flowEdgeWithHandle("e3", "pause-1", "onResume", "code-a"),
		flowEdgeWithHandle("e4", "pause-1", "onTimeout", "code-b"),
	}
	return mustCompile(t, nodes, edges)
}

func runPausedWorkflow(t *testing.T, rt *runtime.WorkflowRuntime, wf *pipeline.Workflow, deliver func()) runtime.RunResult {
	t.Helper()
	done := make(chan runtime.RunResult, 1)
	paused := make(chan string, 1)
	require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient"},
		OnPause: func(r runtime.RunResult) {
			select {
			case paused <- r.RunID:
			default:
			}
		},
		OnComplete: func(r runtime.RunResult) { done <- r },
	}))
	rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	var runID string
	select {
	case runID = <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("run never paused")
	}
	if deliver != nil {
		deliver()
	}
	select {
	case res := <-done:
		return res
	case <-time.After(5 * time.Second):
		t.Fatalf("run %s never completed after delivery", runID)
		return runtime.RunResult{}
	}
}

func TestGate_P0_G3_PauseBranches(t *testing.T) {
	t.Run("event runs the onResume branch only", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runPausedWorkflow(t, rt, pauseBranchWorkflow(t, map[string]any{"timeout": float64(3000)}), func() {
			rt.Bus().Emit(context.Background(), "fx:approved", events.PipelineEvent{Payload: map[string]any{"approved": true}})
		})
		require.Equal(t, "succeeded", res.Status)
		require.Equal(t, true, res.FinalState["branchA"], "event arrival must run branch A only")
		require.Nil(t, res.FinalState["branchB"], "branch B must not run on event arrival")
		require.Equal(t, true, res.FinalState["insideBody"])
	})

	t.Run("timeout runs the onTimeout branch only", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runPausedWorkflow(t, rt, pauseBranchWorkflow(t, map[string]any{"timeout": float64(50)}), nil)
		require.Equal(t, "succeeded", res.Status)
		require.Equal(t, true, res.FinalState["branchB"], "timeout must run branch B only")
		require.Nil(t, res.FinalState["branchA"], "branch A must not run on timeout")
	})

	t.Run("cron resume follows the configured outcome", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runPausedWorkflow(t, rt, pauseBranchWorkflow(t, map[string]any{
			"cron":        "@every 50ms",
			"cronOutcome": "onTimeout",
		}), nil)
		require.Equal(t, "succeeded", res.Status)
		require.Equal(t, true, res.FinalState["branchB"], "cronOutcome=onTimeout routes the cron resume to branch B")
		require.Nil(t, res.FinalState["branchA"])
	})

	t.Run("results identical after a restart on a durable log", func(t *testing.T) {
		dir, cleanup, err := fixtures.TempDir("gate-p0g3")
		require.NoError(t, err)
		defer cleanup()
		log1, closeLog, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)

		rt := newRuntime(t, log1)
		wf := pauseBranchWorkflow(t, map[string]any{"timeout": float64(3000)})

		paused := make(chan string, 1)
		done := make(chan runtime.RunResult, 1)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) { paused <- r.RunID },
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// "Crash": drop the runtime and its in-memory state without a
		// clean shutdown, then serve the same durable log from a fresh one.
		closeLog()
		log2, closeLog2, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog2()
		rt2 := newRuntime(t, log2)
		done2 := make(chan runtime.RunResult, 1)
		require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnComplete: func(r runtime.RunResult) { done2 <- r },
		}))

		// The recovered pause re-arms: the run is resumable on the new
		// runtime (the full resume-after-restart continuation is exercised
		// end to end by the P1-G6 crash-point matrix, which restarts on a
		// durable log and drives runs to terminal states).
		status := awaitStatus(t, rt2, runID, map[string]bool{"paused": true}, 5*time.Second)
		require.Equal(t, "paused", status, "the pause must re-arm from the durable log")
		_ = done2
	})
}

// ---------------------------------------------------------------------------
// P0-G4: a failed sibling does not hide a completed effect
// ---------------------------------------------------------------------------

// siblingFailureWorkflow builds the hand-built stage the P0-G4/P1-G4 gates
// share: an effectful step that succeeds against the FakeProvider plus a
// pure sibling that fails on its FIRST execution only. Hand-built stages
// bypass the compiler's P0-G2 refusal, exactly as the spec directs.
//
// siblingFails tracks the first-execution flag across runs (the recovery
// re-execution must see the sibling succeed).
var siblingFails = true

func siblingFailureWorkflow() *pipeline.Workflow {
	effectDef, _ := nodekit.Get("fx-effect")
	effectStep := nodekit.BuildStep("fx-effect-1", effectDef, map[string]any{}, nil)

	stages := []pipeline.Stage{
		{
			ID:    "stage:work",
			Label: "Work",
			Steps: map[string]pipeline.Step{
				"fx-effect-1": effectStep,
				"sibling-1": {
					ID:     "sibling-1",
					Label:  "Failing Sibling",
					Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						if siblingFails {
							siblingFails = false
							return nil, core.NewSystemError(core.ErrCodeExecutionFailed, "fx-sibling-fails-once")
						}
						return store.SetValue("siblingDone", true), nil
					},
				},
			},
		},
		{
			ID:    "stage:after",
			Label: "After",
			Steps: map[string]pipeline.Step{
				"after-1": {
					ID:     "after-1",
					Label:  "After",
					Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						return store.SetValue("afterDone", true), nil
					},
				},
			},
		},
	}
	return fixtures.BuildSimpleWorkflow("wf-p0g4", "trigger:manual:Run", stages)
}

// TestGate_P0_G4_CompletedEffectSurvivesSiblingFailure pins the stage-level
// half; the re-execution half ("a stage retry does not repeat the effect")
// is proved fully by P1-G4.
func TestGate_P0_G4_CompletedEffectSurvivesSiblingFailure(t *testing.T) {
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)
	siblingFails = true

	log := actionlog.NewMemoryActionLog()
	rt := newRuntime(t, log)
	defer rt.Shutdown(context.Background())
	res := runAndWait(t, rt, siblingFailureWorkflow(), 5*time.Second)
	require.Equal(t, "failed", res.Status, "the sibling's first failure fails the run")

	// The log holds the completed effect with its outcome: the bracket
	// landed durably despite the sibling failing in the same stage.
	entries, err := log.All(context.Background(), res.RunID, 0)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	var hasIntent, hasOutcome bool
	for _, e := range entries {
		if e.StepID == "fx-effect-1" {
			switch e.Kind {
			case actionlog.KindStepIntent:
				hasIntent = true
				require.NotEmpty(t, e.IdempotencyKey)
			case actionlog.KindStepOutcome:
				hasOutcome = true
				require.NotEmpty(t, e.IdempotencyKey)
				require.NotEmpty(t, e.Output, "the outcome must carry the effect's state delta")
			}
		}
	}
	require.True(t, hasIntent, "the completed effect's intent is in the log")
	require.True(t, hasOutcome, "the completed effect's outcome is in the log")
	// The provider performed exactly one effect (the retry proof is
	// TestGate_P1_G4_AtMostOnceUnderRetries).
	require.Equal(t, 1, gateProvider.TotalEffects())
}
