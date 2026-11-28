package gates

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/backoff"
	"github.com/asaidimu/hermes/pkg/circuit"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// P3-G1: in-flight runs with no open intent resume from the last stage boundary
// ---------------------------------------------------------------------------

func TestGate_P3_G1_InFlightResumeFromBoundary(t *testing.T) {
	// Kill at CP6 (stage complete, routing not recorded): recovery
	// continues the run once, under a new rerun index, and the final
	// state equals an uninterrupted run's.
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	dir, cleanup, err := fixtures.TempDir("gate-p3g1")
	require.NoError(t, err)
	defer cleanup()
	log1, closeLog1, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)

	// The uninterrupted reference: same workflow, no crash.
	refRt := newRuntime(t, actionlog.NewMemoryActionLog())
	defer refRt.Shutdown(context.Background())
	ref := runAndWait(t, refRt, crashEffectForwardWorkflow(), 5*time.Second)
	require.Equal(t, "succeeded", ref.Status)
	refEffects := gateProvider.TotalEffects()

	injector := fixtures.NewCrashInjector()
	wf := crashEffectForwardWorkflow()
	rt1 := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:   log1,
		EventSource: runtime.NewManualEventSource(),
		CrashHook: func(point string) {
			if point == fixtures.CPAfterStageDone {
				injector.Hook(point)
			}
		},
	})
	require.NoError(t, rt1.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
	rt1.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	require.True(t, injector.Wait(fixtures.CPAfterStageDone, 5*time.Second))
	closeLog1()

	log2, closeLog2, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)
	defer closeLog2()
	rt2 := newRuntime(t, log2)
	defer rt2.Shutdown(context.Background())
	require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

	status := awaitAnyRunStatus(t, rt2, map[string]bool{"complete": true, "failed": true}, 5*time.Second)
	require.Equal(t, "complete", status, "the interrupted run finishes: %q", status)

	// The state equals the uninterrupted run's domain keys.
	metas, _ := rt2.ListRuns(context.Background())
	require.NotEmpty(t, metas)
	runID := metas[0].RunID
	res := rt2.GetRunResult(runID)
	require.Equal(t, ref.FinalState["afterDone"], res.FinalState["afterDone"])
	require.Equal(t, ref.FinalState["fx.fx-1"] != nil, res.FinalState["fx.fx-1"] != nil)
	require.Equal(t, refEffects+2, gateProvider.TotalEffects(),
		"the interrupted run performed each of its two effects exactly once across the recovery")

	// The recovery segment is a new attempt (rerun index 1).
	entries1, err := log2.All(context.Background(), runID, 1)
	require.NoError(t, err)
	require.NotEmpty(t, entries1, "the run continues under a new rerun index")
}

// ---------------------------------------------------------------------------
// P3-G2: a run with an open intent is never auto-resumed before reconciliation
// ---------------------------------------------------------------------------

func TestGate_P3_G2_OpenIntentNeverAutoResumed(t *testing.T) {
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	dir, cleanup, err := fixtures.TempDir("gate-p3g2")
	require.NoError(t, err)
	defer cleanup()
	log1, closeLog1, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)

	injector := fixtures.NewCrashInjector()
	wf := crashEffectWorkflow()
	rt1 := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:   log1,
		EventSource: runtime.NewManualEventSource(),
		CrashHook: func(point string) {
			if point == fixtures.CPAfterCall {
				injector.Hook(point)
			}
		},
	})
	require.NoError(t, rt1.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
	rt1.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	require.True(t, injector.Wait(fixtures.CPAfterCall, 5*time.Second))
	closeLog1()

	log2, closeLog2, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)
	defer closeLog2()
	rt2 := newRuntime(t, log2)
	defer rt2.Shutdown(context.Background())
	require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

	// The manager reports needs-reconciliation and makes no provider
	// call until the reconciler returns a definitive result.
	status := awaitAnyRunStatus(t, rt2, map[string]bool{"needs-reconciliation": true}, 5*time.Second)
	require.Equal(t, "needs-reconciliation", status)
	time.Sleep(200 * time.Millisecond)
	keys := gateProvider.Keys()
	require.Len(t, keys, 1)
	require.Equal(t, 1, gateProvider.CallsFor(keys[0]), "no provider call after recovery before reconciliation")
}

// ---------------------------------------------------------------------------
// P3-G3: backoff with jitter, persisted next-attempt times, attempt caps
// ---------------------------------------------------------------------------

func TestGate_P3_G3_BackoffWithJitter(t *testing.T) {
	t.Run("full jitter policy: attempt n waits in [0, min(cap, base*2^n)]", func(t *testing.T) {
		policy := backoff.Policy{Base: 10 * time.Millisecond, Cap: 160 * time.Millisecond, MaxAttempts: 3}
		rng := fixtures.SeededRNG(20261126)

		// Deterministic under a seed.
		rng2 := fixtures.SeededRNG(20261126)
		for attempt := 0; attempt < 8; attempt++ {
			got := policy.FullJitter(attempt, rng)
			want := policy.FullJitter(attempt, rng2)
			require.Equal(t, want, got, "seeded RNG is deterministic")
			ceiling := policy.Ceiling(attempt)
			require.GreaterOrEqual(t, got, time.Duration(0), "jitter is never negative")
			require.LessOrEqual(t, got, ceiling, "attempt %d waits within [0, ceiling]", attempt)
		}

		// The ceiling is min(cap, base*2^n).
		require.Equal(t, 10*time.Millisecond, policy.Ceiling(0))
		require.Equal(t, 40*time.Millisecond, policy.Ceiling(2))
		require.Equal(t, 160*time.Millisecond, policy.Ceiling(4))
		require.Equal(t, 160*time.Millisecond, policy.Ceiling(30), "the cap saturates")

		// The attempt cap: after it, no further attempts.
		require.False(t, policy.Exhausted(2))
		require.True(t, policy.Exhausted(3))
	})

	t.Run("re-queries fire on the schedule; the next-attempt time persists; the cap parks as needs-attention", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider(
			fixtures.ScriptedResponse{Mode: fixtures.FaultDropResponse, Result: "fx-parked"},
		))
		defer setProvider(nil)
		gateProvider.StatusScript = func(key string) (fixtures.StatusResult, bool) {
			return fixtures.StatusResult{State: "unknown"}, true
		}

		// After fires the scheduled callback synchronously: the retries
		// run in-line, deterministically.
		var fired int
		after := func(d time.Duration, f func()) {
			fired++
			go f() // the re-query must not re-enter the caller
		}

		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			ReconcileBackoff: backoff.Policy{
				Base:        time.Millisecond,
				Cap:         4 * time.Millisecond,
				MaxAttempts: 2,
			},
			After: after,
		})
		defer rt.Shutdown(context.Background())
		wf := fixtures.BuildSimpleWorkflow("wf-p3g3", "trigger:manual:Run", crashEffectWorkflow().Pipelines["trigger:manual:Run"].Stages)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		status := awaitParkStatus(t, rt, 5*time.Second)
		require.Equal(t, pipeline.StatusNeedsReconciliation, status)
		runID := findRunIDByStatus(t, rt, status)

		// The first re-query schedules the persisted next-attempt time.
		res := rt.ReconcileRun(context.Background(), runID)
		require.Equal(t, pipeline.StatusNeedsReconciliation, res.Status, "unknown stays parked")
		entries, err := log.All(context.Background(), runID, 0)
		require.NoError(t, err)
		retries := 0
		for _, e := range entries {
			if e.Kind == actionlog.KindReconcileRetry {
				retries++
				require.NotEmpty(t, e.Payload, "the next-attempt time is persisted")
			}
		}
		require.GreaterOrEqual(t, retries, 1, "a reconcile_retry entry records the schedule")

		// After the attempt cap the run parks as needs-attention and no
		// further attempts occur.
		require.Eventually(t, func() bool {
			meta, err := rt.GetRunMeta(context.Background(), runID)
			return err == nil && meta != nil && string(meta.Status) == "needs-attention"
		}, 5*time.Second, 20*time.Millisecond, "the attempt cap parks the run as needs-attention")
		attemptsBefore := fired
		time.Sleep(150 * time.Millisecond)
		require.Equal(t, attemptsBefore, fired, "no further attempts after the cap")
	})
}

// ---------------------------------------------------------------------------
// P3-G4: per-provider circuit breaker
// ---------------------------------------------------------------------------

func TestGate_P3_G4_CircuitBreaker(t *testing.T) {
	now := time.Unix(1000, 0)
	bs := circuit.New(circuit.Config{
		FailureThreshold: 3,
		OpenInterval:     50 * time.Millisecond,
		Now:              func() time.Time { return now },
	})

	// Closed under the threshold: calls flow.
	require.NoError(t, bs.Allow("fx-provider-a"))
	bs.RecordFailure("fx-provider-a")
	bs.RecordFailure("fx-provider-a")
	require.Equal(t, circuit.StateClosed, bs.State("fx-provider-a"))

	// The third consecutive failure trips it open: no calls for the
	// interval.
	bs.RecordFailure("fx-provider-a")
	require.Equal(t, circuit.StateOpen, bs.State("fx-provider-a"))
	require.ErrorIs(t, bs.Allow("fx-provider-a"), circuit.ErrOpen, "an open breaker refuses calls")

	// Other providers are unaffected.
	require.NoError(t, bs.Allow("fx-provider-b"), "other providers are unaffected")

	// The interval passes: half-open, ONE probe allowed.
	now = now.Add(60 * time.Millisecond)
	require.NoError(t, bs.Allow("fx-provider-a"), "one probe is allowed in half-open")
	require.Equal(t, circuit.StateHalfOpen, bs.State("fx-provider-a"))
	require.ErrorIs(t, bs.Allow("fx-provider-a"), circuit.ErrOpen, "only one probe at a time")

	// The probe succeeds: closing requires a success — and closes.
	bs.RecordSuccess("fx-provider-a")
	require.Equal(t, circuit.StateClosed, bs.State("fx-provider-a"))
	require.NoError(t, bs.Allow("fx-provider-a"))

	// A FAILED probe re-opens immediately (the provider just proved it is
	// still failing): trip open again, half-open, fail the probe.
	bs.RecordFailure("fx-provider-a")
	bs.RecordFailure("fx-provider-a")
	bs.RecordFailure("fx-provider-a")
	require.Equal(t, circuit.StateOpen, bs.State("fx-provider-a"))
	now = now.Add(60 * time.Millisecond)
	require.NoError(t, bs.Allow("fx-provider-a"), "the probe slot opens again")
	require.Equal(t, circuit.StateHalfOpen, bs.State("fx-provider-a"))
	bs.RecordFailure("fx-provider-a")
	require.Equal(t, circuit.StateOpen, bs.State("fx-provider-a"), "a failed probe re-opens")
	require.ErrorIs(t, bs.Allow("fx-provider-a"), circuit.ErrOpen)
}

// ---------------------------------------------------------------------------
// P3-G5: recovery honours the global cap
// ---------------------------------------------------------------------------

func TestGate_P3_G5_RecoveryGlobalCap(t *testing.T) {
	const (
		runCount  = 100
		maxActive = 5
	)
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	dir, cleanup, err := fixtures.TempDir("gate-p3g5")
	require.NoError(t, err)
	defer cleanup()
	log1, closeLog1, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)

	// The recovered runs' forward work is this pure hold stage. It records
	// true segment concurrency: a run cannot be inside the stage without
	// holding its global gate slot.
	var active, peak atomic.Int64
	effectDef, _ := nodekit.Get("fx-effect")
	wf := fixtures.BuildSimpleWorkflow("wf-p3g5", "trigger:manual:Run", []pipeline.Stage{
		{
			ID: "stage:fx", Label: "Fx",
			Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)},
		},
		{
			ID: "stage:hold", Label: "Hold",
			Steps: map[string]pipeline.Step{
				"hold-1": {
					ID: "hold-1", Label: "Hold", Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						cur := active.Add(1)
						defer active.Add(-1)
						for {
							old := peak.Load()
							if cur <= old || peak.CompareAndSwap(old, cur) {
								break
							}
						}
						time.Sleep(8 * time.Millisecond)
						return func(state map[string]any) error {
							state["afterDone"] = true
							return nil
						}, nil
					},
				},
			},
		},
	})

	// Start 100 runs and kill each one after its first stage completed but
	// before routing: every run is recoverable, in-flight, and has forward
	// work for the restarted runtime.
	injector := fixtures.NewCrashInjector()
	rt1 := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:   log1,
		EventSource: runtime.NewManualEventSource(),
		CrashHook: func(point string) {
			if point == fixtures.CPAfterStageDone {
				injector.Hook(point)
			}
		},
	})
	require.NoError(t, rt1.Register(wf, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient", Concurrency: runCount},
	}))
	for i := 0; i < runCount; i++ {
		rt1.Bus().Emit(context.Background(), runtime.ManualEvent,
			events.PipelineEvent{Payload: map[string]any{"fx-index": i}})
	}
	require.Eventually(t, func() bool {
		return len(injector.Hits()) >= runCount
	}, 30*time.Second, 10*time.Millisecond, "all %d runs must reach the crash point", runCount)
	closeLog1()

	// Restart over the same durable log with a global cap of five. Recovery
	// stages all 100 resumes at registration; the cap must admit at most
	// five segments at once, and no run may be left recording forever.
	log2, closeLog2, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)
	defer closeLog2()
	rt2 := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:     log2,
		EventSource:   runtime.NewManualEventSource(),
		MaxActiveRuns: maxActive,
	})
	defer rt2.Shutdown(context.Background())
	require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient", Concurrency: runCount},
	}))

	settled := map[string]bool{
		"complete":                         true,
		"failed":                           true,
		pipeline.StatusNeedsAttention:      true,
		pipeline.StatusNeedsReconciliation: true,
		pipeline.StatusExpired:             true,
		"paused":                           true,
	}
	require.Eventually(t, func() bool {
		metas, err := rt2.ListRuns(context.Background())
		if err != nil || len(metas) != runCount {
			return false
		}
		for _, meta := range metas {
			if !settled[string(meta.Status)] {
				return false
			}
		}
		return true
	}, 60*time.Second, 20*time.Millisecond,
		"all %d recovered runs must settle as terminal or needs-*", runCount)

	require.Greater(t, peak.Load(), int64(1), "the hold stage must actually observe concurrent recovery segments")
	require.LessOrEqual(t, peak.Load(), int64(maxActive),
		"peak concurrent segments must respect Options.MaxActiveRuns")

	// INV-2 still holds for the recovery path: one provider effect per key.
	for _, key := range gateProvider.Keys() {
		require.LessOrEqual(t, gateProvider.EffectCount(key), 1, "at most one effect per key")
	}
	require.Equal(t, runCount, gateProvider.TotalEffects(),
		"each run performed its first effect exactly once before the crash")
}

// ---------------------------------------------------------------------------
// P3-G6: operator overrides — retry, abandon, force-fail
// ---------------------------------------------------------------------------

func TestGate_P3_G6_OperatorOverrides(t *testing.T) {
	t.Run("abandon records actor and reason and ends the run", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		paused := make(chan string, 1)
		// A run that pauses: reuse the pause machinery through a compiled
		// pause graph is heavyweight; drive the abandon path via a parked
		// (needs-reconciliation) run instead — the same operator surface.
		setProvider(fixtures.NewFakeProvider(
			fixtures.ScriptedResponse{Mode: fixtures.FaultDropResponse, Result: "fx-parked"},
		))
		defer setProvider(nil)
		effectDef, _ := nodekit.Get("fx-effect")
		parkWf := fixtures.BuildSimpleWorkflow("wf-p3g6-park", "trigger:manual:Run", []pipeline.Stage{
			{ID: "stage:fx", Label: "Fx",
				Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)}},
		})
		require.NoError(t, rt.Register(parkWf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		awaitParkStatus(t, rt, 5*time.Second)
		runID := findRunIDByStatus(t, rt, pipeline.StatusNeedsReconciliation)

		res := rt.AbandonRun(context.Background(), runID, "fx-operator", "fx-abandon-reason")
		require.Equal(t, "aborted", res.Status)
		require.Equal(t, "failed", string(runStatusOf(t, rt, runID)), "an abandoned run records the terminal failure")

		// The operator action is in the log with actor and reason.
		entries, _ := rt.LogEntriesPublic(context.Background(), runID)
		found := false
		for _, e := range entries {
			if e.Kind == actionlog.KindOperatorAction {
				found = true
				require.Contains(t, string(e.Payload), "fx-operator")
				require.Contains(t, string(e.Payload), "fx-abandon-reason")
			}
		}
		require.True(t, found, "the abandon action is recorded")
		_ = paused
	})

	t.Run("force-fail on an open intent requires the explicit acknowledgement", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider(
			fixtures.ScriptedResponse{Mode: fixtures.FaultDropResponse, Result: "fx-parked"},
		))
		defer setProvider(nil)
		effectDef, _ := nodekit.Get("fx-effect")
		log := actionlog.NewMemoryActionLog()
		rt := newRuntime(t, log)
		defer rt.Shutdown(context.Background())
		parkWf := fixtures.BuildSimpleWorkflow("wf-p3g6-ff", "trigger:manual:Run", []pipeline.Stage{
			{ID: "stage:fx", Label: "Fx",
				Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)}},
		})
		require.NoError(t, rt.Register(parkWf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		awaitParkStatus(t, rt, 5*time.Second)
		runID := findRunIDByStatus(t, rt, pipeline.StatusNeedsReconciliation)

		// Without the flag: refused (INV-3 extends to operators).
		refused := rt.ForceFailRun(context.Background(), runID, false, "fx-operator", "fx-force")
		require.Equal(t, "failed", refused.Status)
		require.True(t, containsCode(refused.Error, core.ErrCodeConflict),
			"the refusal is typed, got: %v", refused.Error)
		require.NotEqual(t, "failed", string(runStatusOf(t, rt, runID)), "the run stays parked after the refusal")

		// With the flag: the run fails.
		done := rt.ForceFailRun(context.Background(), runID, true, "fx-operator", "fx-force-acked")
		require.Equal(t, "failed", done.Status)
		require.Equal(t, "failed", string(runStatusOf(t, rt, runID)))
	})
}

func runStatusOf(t *testing.T, rt *runtime.WorkflowRuntime, runID string) string {
	t.Helper()
	meta, err := rt.GetRunMeta(context.Background(), runID)
	require.NoError(t, err)
	if meta == nil {
		return ""
	}
	return string(meta.Status)
}

// ---------------------------------------------------------------------------
// P3-G7: run deadlines
// ---------------------------------------------------------------------------

func TestGate_P3_G7_RunDeadlines(t *testing.T) {
	t.Run("a run past its deadline becomes expired and performs no effect after it", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		defer setProvider(nil)
		effectDef, _ := nodekit.Get("fx-effect")

		// Stage 1 performs an effect; a long pure wait; stage 2 performs
		// another effect. The deadline expires inside the wait: stage 2's
		// effect never happens.
		stages := []pipeline.Stage{
			{ID: "stage:fx1", Label: "Fx1",
				Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)}},
			{ID: "stage:wait", Label: "Wait",
				Steps: map[string]pipeline.Step{
					"wait-1": {ID: "wait-1", Label: "Wait", Effect: int(pipeline.EffectRetrySafe),
						Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
							time.Sleep(120 * time.Millisecond)
							return nil, nil
						}},
				}},
			{ID: "stage:fx2", Label: "Fx2",
				Steps: map[string]pipeline.Step{"fx-2": nodekit.BuildStep("fx-2", effectDef, map[string]any{}, nil)}},
		}
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			RunDeadline: 60 * time.Millisecond,
		})
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, fixtures.BuildSimpleWorkflow("wf-p3g7", "trigger:manual:Run", stages), 5*time.Second)
		require.Equal(t, pipeline.StatusExpired, res.Status, "a run past its deadline becomes expired: %v", res.Error)

		// The first effect happened (before the deadline); the second
		// never did.
		keys := gateProvider.Keys()
		require.Len(t, keys, 1, "no effect after the deadline: %v", keys)
	})

	t.Run("a paused run past its deadline is not resumed", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())

		paused := make(chan string, 1)
		require.NoError(t, rt.Register(driftPauseWorkflow(t, ""), runtime.RegisterOptions{
			Mode:    runtime.Mode{Type: "transient"},
			OnPause: func(r runtime.RunResult) { paused <- r.RunID },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// Push the checkpoint's deadline into the past (the pause was
		// recorded with no deadline; simulate an expired one through the
		// run's own status path by resuming after expiry).
		rt.SetPausedDeadline(runID, time.Now().Add(-time.Second))

		res := rt.Resume(runID, map[string]any{"approved": true})
		require.Equal(t, pipeline.StatusExpired, res.Status, "a past-deadline pause is not resumed: %v", res.Error)
		require.False(t, res.OK)
	})
}
