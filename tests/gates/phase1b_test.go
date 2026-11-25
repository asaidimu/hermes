package gates

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// P1-G4: at-most-once under retries
// ---------------------------------------------------------------------------

func TestGate_P1_G4_AtMostOnceUnderRetries(t *testing.T) {
	t.Run("transient failures retry under one key", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider(
			fixtures.ScriptedResponse{Mode: fixtures.FaultTransient, Err: errString("fx-transient-1")},
			fixtures.ScriptedResponse{Mode: fixtures.FaultTransient, Err: errString("fx-transient-2")},
		))
		defer setProvider(nil)

		effectDef, _ := nodekit.Get("fx-effect")
		step := nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)
		step.Retries = 3
		stages := []pipeline.Stage{{ID: "stage:fx", Label: "Fx", Steps: map[string]pipeline.Step{"fx-1": step}}}

		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, fixtures.BuildSimpleWorkflow("wf-p1g4a", "trigger:manual:Run", stages), 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "two transient failures then success: %v", res.Error)

		keys := gateProvider.Keys()
		require.Len(t, keys, 1, "one key for the whole visit")
		key := keys[0]
		require.Equal(t, 1, gateProvider.EffectCount(key), "the provider effect count for the key is 1")
		require.Equal(t, 3, gateProvider.CallsFor(key), "all attempts sent the same key (3 attempts, 1 effect)")
	})

	t.Run("stage retry after a sibling failure re-uses the recorded outcome", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		defer setProvider(nil)
		siblingFails = true

		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, siblingFailureWorkflow(), 5*time.Second)
		require.Equal(t, "failed", res.Status, "first execution fails at the sibling")
		require.Equal(t, 1, gateProvider.TotalEffects(), "the effect completed once")

		// The stage retry: the same run re-executed under a new attempt
		// (P0-G4's sibling now succeeds). The recorded outcome is injected —
		// the provider count stays 1.
		retried := rt.RetryRun(context.Background(), res.RunID, "fx-operator", "fx-stage-retry")
		require.Equal(t, "succeeded", retried.Status, "the retry completes: %v", retried.Error)
		require.Equal(t, true, retried.FinalState["afterDone"])
		require.Equal(t, true, retried.FinalState["siblingDone"])

		keys := gateProvider.Keys()
		require.Len(t, keys, 1, "the same logical key: %v", keys)
		require.Equal(t, 1, gateProvider.EffectCount(keys[0]), "the provider count stays 1 after the stage retry")
		require.Equal(t, 1, gateProvider.CallsFor(keys[0]), "no re-send: the recorded outcome was re-used")
	})
}

type errString string

func (e errString) Error() string { return string(e) }

// ---------------------------------------------------------------------------
// P1-G6: crash-point matrix (F-level: kill and restart on the durable log)
// ---------------------------------------------------------------------------

// crashEffectWorkflow: one effectful step, then a pure stage — the minimal
// shape that walks through every crash point.
func crashEffectWorkflow() *pipeline.Workflow {
	effectDef, _ := nodekit.Get("fx-effect")
	stages := []pipeline.Stage{
		{
			ID: "stage:fx", Label: "Fx",
			Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)},
		},
		{
			ID: "stage:after", Label: "After",
			Steps: map[string]pipeline.Step{
				"after-1": {
					ID: "after-1", Label: "After", Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						return func(state map[string]any) error { state["afterDone"] = true; return nil }, nil
					},
				},
			},
		},
	}
	// P3-G1 needs forward effect work left after the crash point: a third
	// stage performs a second effect (the crash matrix stages stay as the
	// first two — the CP gates' counts assume one effect).
	return fixtures.BuildSimpleWorkflow("wf-p1g6", "trigger:manual:Run", stages)
}

// crashEffectForwardWorkflow adds a SECOND effect stage: crashing before
// it leaves forward work for the recovery (a new rerun index).
func crashEffectForwardWorkflow() *pipeline.Workflow {
	effectDef, _ := nodekit.Get("fx-effect")
	wf := crashEffectWorkflow()
	stages := append(wf.Pipelines["trigger:manual:Run"].Stages, pipeline.Stage{
		ID: "stage:fx2", Label: "Fx2",
		Steps: map[string]pipeline.Step{"fx-2": nodekit.BuildStep("fx-2", effectDef, map[string]any{}, nil)},
	})
	return fixtures.BuildSimpleWorkflow("wf-p3g1", "trigger:manual:Run", stages)
}

func TestGate_P1_G6_CrashPointMatrix(t *testing.T) {
	// Per crash point: the durable state when the process died, what the
	// provider must have seen, and how the restarted run must classify.
	cases := []struct {
		cp            string
		wantEffects   int
		wantCalls     int
		wantStatus    map[string]bool
		wantReconcile bool
	}{
		// CP1 (before the intent): nothing was recorded; recovery
		// auto-resumes and the step executes — one effect, terminal, no
		// reconciliation.
		{cp: fixtures.CPBeforeIntent, wantEffects: 1, wantCalls: 1, wantStatus: map[string]bool{"complete": true, "failed": true}, wantReconcile: false},
		{cp: fixtures.CPAfterIntent, wantEffects: 0, wantCalls: 0, wantStatus: map[string]bool{"needs-reconciliation": true}, wantReconcile: true},
		{cp: fixtures.CPAfterCall, wantEffects: 1, wantCalls: 1, wantStatus: map[string]bool{"needs-reconciliation": true}, wantReconcile: true},
		{cp: fixtures.CPAfterOutcome, wantEffects: 1, wantCalls: 1, wantStatus: map[string]bool{"complete": true, "failed": true}, wantReconcile: false},
		{cp: fixtures.CPAfterCommit, wantEffects: 1, wantCalls: 1, wantStatus: map[string]bool{"complete": true, "failed": true}, wantReconcile: false},
		{cp: fixtures.CPAfterStageDone, wantEffects: 1, wantCalls: 1, wantStatus: map[string]bool{"complete": true, "failed": true}, wantReconcile: false},
	}

	for _, tc := range cases {
		t.Run(tc.cp, func(t *testing.T) {
			setProvider(fixtures.NewFakeProvider())
			defer setProvider(nil)

			dir, cleanup, err := fixtures.TempDir("gate-p1g6")
			require.NoError(t, err)
			defer cleanup()
			log1, closeLog1, err := fixtures.OpenDurableLog(dir)
			require.NoError(t, err)

			injector := fixtures.NewCrashInjector()
			wf := crashEffectWorkflow()

			// The crashing runtime: only the designated point freezes (the
			// first hook call to fire wins; later points are never reached).
			rt1 := runtime.NewWorkflowRuntime(runtime.Options{
				ActionLog:   log1,
				EventSource: runtime.NewManualEventSource(),
				CrashHook: func(point string) {
					if point == tc.cp {
						injector.Hook(point)
					}
				},
			})
			require.NoError(t, rt1.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
			rt1.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})

			// The process dies at the crash point (the goroutine freezes
			// forever; the runtime is abandoned with it).
			require.True(t, injector.Wait(tc.cp, 5*time.Second), "crash point %s must fire", tc.cp)
			closeLog1()

			// A brand-new runtime over the SAME durable log: recovery and
			// reconciliation run at registration.
			log2, closeLog2, err := fixtures.OpenDurableLog(dir)
			require.NoError(t, err)
			defer closeLog2()
			rt2 := newRuntime(t, log2)
			require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

			// The run ends terminal, paused or needs-reconciliation — never
			// lost.
			status := awaitAnyRunStatus(t, rt2, tc.wantStatus, 5*time.Second)

			// INV-2: at most one effect per key; the open intent was never
			// re-sent.
			for _, key := range gateProvider.Keys() {
				require.LessOrEqual(t, gateProvider.EffectCount(key), 1, "at most one effect per key")
			}
			require.Equal(t, tc.wantEffects, gateProvider.TotalEffects(), "effects the provider performed")
			for _, key := range gateProvider.Keys() {
				require.Equal(t, tc.wantCalls, gateProvider.CallsFor(key), "delivery attempts for the key")
			}
			require.Equal(t, tc.wantReconcile, status == "needs-reconciliation",
				"CP1/CP6-class crashes recover without reconciliation; open intents park")
			if tc.wantReconcile {
				return
			}
			require.Contains(t, tc.wantStatus, status, "the run reached a settled state: %q", status)
		})
	}
}

// awaitAnyRunStatus polls every recorded run until one reaches a wanted
// status. Returns the status.
func awaitAnyRunStatus(t *testing.T, rt *runtime.WorkflowRuntime, want map[string]bool, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		metas, err := rt.ListRuns(context.Background())
		if err == nil {
			for _, meta := range metas {
				if want[string(meta.Status)] {
					return string(meta.Status)
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no run reached %v within %v", want, timeout)
	return ""
}

// ---------------------------------------------------------------------------
// P1-G8: reconciler contract
// ---------------------------------------------------------------------------

func TestGate_P1_G8_ReconcilerContract(t *testing.T) {
	parkWorkflow := func() *pipeline.Workflow {
		effectDef, _ := nodekit.Get("fx-effect")
		return fixtures.BuildSimpleWorkflow("wf-p1g8", "trigger:manual:Run", []pipeline.Stage{
			{
				ID: "stage:fx", Label: "Fx",
				Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)},
			},
			{
				ID: "stage:after", Label: "After",
				Steps: map[string]pipeline.Step{
					"after-1": {
						ID: "after-1", Label: "After", Effect: int(pipeline.EffectPure),
						Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
							return func(state map[string]any) error { state["afterDone"] = true; return nil }, nil
						},
					},
				},
			},
		})
	}

	// Park a run: the provider accepts the effect and drops the response —
	// the outcome is unknown, the run parks with the intent open.
	parkRun := func(t *testing.T) (*runtime.WorkflowRuntime, string) {
		setProvider(fixtures.NewFakeProvider(
			fixtures.ScriptedResponse{Mode: fixtures.FaultDropResponse, Result: "fx-recorded-outcome"},
		))
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		require.NoError(t, rt.Register(parkWorkflow(), runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		status := awaitParkStatus(t, rt, 5*time.Second)
		require.Equal(t, pipeline.StatusNeedsReconciliation, status, "the drop-response run parks")
		return rt, findRunIDByStatus(t, rt, pipeline.StatusNeedsReconciliation)
	}

	t.Run("Succeeded continues with zero further provider calls", func(t *testing.T) {
		rt, runID := parkRun(t)
		defer rt.Shutdown(context.Background())
		defer setProvider(nil)
		queriesBefore := gateProvider.QueryCountSnapshot()

		res := rt.ReconcileRun(context.Background(), runID)
		require.Equal(t, "succeeded", res.Status, "the reconciled run continues to completion: %v", res.Error)
		require.Equal(t, true, res.FinalState["afterDone"])
		require.Greater(t, gateProvider.QueryCountSnapshot(), queriesBefore, "the status endpoint was queried")
		for _, key := range gateProvider.Keys() {
			require.Equal(t, 1, gateProvider.CallsFor(key), "zero further provider effect calls (P1-G8)")
			require.Equal(t, 1, gateProvider.EffectCount(key))
		}
	})

	t.Run("Failed permits one new attempt generation under the same key", func(t *testing.T) {
		rt, runID := parkRun(t)
		defer rt.Shutdown(context.Background())
		defer setProvider(nil)
		// The provider now reports the accepted request as definitively failed.
		gateProvider.StatusScript = func(key string) (fixtures.StatusResult, bool) {
			return fixtures.StatusResult{State: "failed"}, true
		}

		res := rt.ReconcileRun(context.Background(), runID)
		require.Equal(t, "succeeded", res.Status, "the re-attempt generation completes: %v", res.Error)
		keys := gateProvider.Keys()
		require.Len(t, keys, 1, "the same logical key")
		require.Equal(t, 1, gateProvider.EffectCount(keys[0]), "still at most one effect")
		require.Equal(t, 2, gateProvider.CallsFor(keys[0]),
			"one new attempt generation re-sent the SAME logical key (the provider deduped it)")
	})

	t.Run("Unknown leaves the run parked and re-queries", func(t *testing.T) {
		rt, runID := parkRun(t)
		defer rt.Shutdown(context.Background())
		defer setProvider(nil)
		gateProvider.StatusScript = func(key string) (fixtures.StatusResult, bool) {
			return fixtures.StatusResult{State: "unknown"}, true
		}
		queriesBefore := gateProvider.QueryCountSnapshot()

		res := rt.ReconcileRun(context.Background(), runID)
		require.Equal(t, pipeline.StatusNeedsReconciliation, res.Status, "Unknown parks (P3-G3 owns the backoff)")
		require.Greater(t, gateProvider.QueryCountSnapshot(), queriesBefore, "the reconciler re-queried the provider")
		// Still parked, still one accepted effect, never re-sent.
		intents, parked := rt.NeedsReconciliationRun(runID)
		require.True(t, parked, "the run stays parked")
		require.NotEmpty(t, intents, "the intent stays open")
		for _, key := range gateProvider.Keys() {
			require.Equal(t, 1, gateProvider.CallsFor(key))
		}
	})
}

// findRunIDByStatus returns the (single) run currently in the given status.
func findRunIDByStatus(t *testing.T, rt *runtime.WorkflowRuntime, status string) string {
	t.Helper()
	metas, err := rt.ListRuns(context.Background())
	require.NoError(t, err)
	for _, meta := range metas {
		if string(meta.Status) == status {
			return meta.RunID
		}
	}
	t.Fatalf("no run found with status %q", status)
	return ""
}

// ---------------------------------------------------------------------------
// P1-G9: trigger idempotency on a business key
// ---------------------------------------------------------------------------

func TestGate_P1_G9_TriggerIdempotency(t *testing.T) {
	workflowWithKey := func() *pipeline.Workflow {
		wf := crashEffectWorkflow()
		trig := wf.Triggers["trigger:manual:Run"]
		trig.IdempotencyKey = "fxKey"
		wf.Triggers["trigger:manual:Run"] = trig
		return wf
	}

	t.Run("50 concurrent triggers with the same key start exactly one run", func(t *testing.T) {
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:           log,
			EventSource:         runtime.NewManualEventSource(),
			TriggerDedupe:       runtime.NewLogDedupe(log),
			TriggerDedupeWindow: 1 * time.Hour,
		})
		defer rt.Shutdown(context.Background())
		require.NoError(t, rt.Register(workflowWithKey(), runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

		var wg sync.WaitGroup
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{
					Payload: map[string]any{"fxKey": "fx-same-key"},
				})
			}()
		}
		wg.Wait()

		awaitRunCount(t, rt, 1, 5*time.Second)
		require.Equal(t, 1, runCount(t, rt), "exactly one run starts for the key")
	})

	t.Run("different keys start different runs", func(t *testing.T) {
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:           log,
			EventSource:         runtime.NewManualEventSource(),
			TriggerDedupe:       runtime.NewLogDedupe(log),
			TriggerDedupeWindow: 1 * time.Hour,
		})
		defer rt.Shutdown(context.Background())
		require.NoError(t, rt.Register(workflowWithKey(), runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{"fxKey": "key-a"}})
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{"fxKey": "key-b"}})
		awaitRunCount(t, rt, 2, 5*time.Second)
		require.Equal(t, 2, runCount(t, rt), "different keys start different runs")
	})

	t.Run("the dedupe record survives a restart", func(t *testing.T) {
		dir, cleanup, err := fixtures.TempDir("gate-p1g9")
		require.NoError(t, err)
		defer cleanup()
		log1, closeLog, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)

		dedupe1 := runtime.NewLogDedupe(log1)
		first, err := dedupe1.Claim(context.Background(), "wf-x", "trigger:manual:Run", "fx-key", time.Hour)
		require.NoError(t, err)
		require.True(t, first, "the first claim wins")
		closeLog()

		// A fresh dedupe store (new process) over the SAME durable log: the
		// claim is found, the duplicate is refused.
		log2, closeLog2, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog2()
		dedupe2 := runtime.NewLogDedupe(log2)
		second, err := dedupe2.Claim(context.Background(), "wf-x", "trigger:manual:Run", "fx-key", time.Hour)
		require.NoError(t, err)
		require.False(t, second, "the dedupe record survives a restart")
	})

	t.Run("keys outside the retention window may start a new run", func(t *testing.T) {
		log := actionlog.NewMemoryActionLog()
		dedupe := runtime.NewLogDedupe(log)
		ctx := context.Background()

		first, err := dedupe.Claim(ctx, "wf-x", "trigger:manual:Run", "fx-window", 40*time.Millisecond)
		require.NoError(t, err)
		require.True(t, first)

		dup, err := dedupe.Claim(ctx, "wf-x", "trigger:manual:Run", "fx-window", 40*time.Millisecond)
		require.NoError(t, err)
		require.False(t, dup, "inside the window: refused")

		time.Sleep(60 * time.Millisecond)
		again, err := dedupe.Claim(ctx, "wf-x", "trigger:manual:Run", "fx-window", 40*time.Millisecond)
		require.NoError(t, err)
		require.True(t, again, "outside the retention window: a new run may start")
	})
}

func runCount(t *testing.T, rt *runtime.WorkflowRuntime) int {
	t.Helper()
	metas, err := rt.ListRuns(context.Background())
	require.NoError(t, err)
	return len(metas)
}

func awaitRunCount(t *testing.T, rt *runtime.WorkflowRuntime, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if runCount(t, rt) >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
