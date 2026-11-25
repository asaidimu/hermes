package gates

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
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
// P1-G1: log writes are checked (failClosed / warn)
// ---------------------------------------------------------------------------

func TestGate_P1_G1_LogFailurePolicy(t *testing.T) {
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	effectDef, _ := nodekit.Get("fx-effect")
	stages := []pipeline.Stage{{
		ID: "stage:fx", Label: "Fx",
		Steps: map[string]pipeline.Step{"fx-1": nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)},
	}}
	wf := fixtures.BuildSimpleWorkflow("wf-p1g1", "trigger:manual:Run", stages)

	t.Run("failClosed: failed intent append aborts before the effect", func(t *testing.T) {
		resetActionRuns()
		inner := actionlog.NewMemoryActionLog()
		fl := fixtures.NewFailingLog(inner, func(e actionlog.Entry) error {
			if e.Kind == actionlog.KindStepIntent {
				return errors.New("injected intent append failure")
			}
			return nil
		})
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:        fl,
			EventSource:      runtime.NewManualEventSource(),
			LogFailurePolicy: "fail-closed",
		})
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, wf, 5*time.Second)
		require.Equal(t, "failed", res.Status)
		require.NotNil(t, res.Error)
		require.True(t, containsCode(res.Error, core.ErrCodeLogWriteFailed),
			"the failure must carry the typed log-write-failed code, got: %v", res.Error)
		require.Equal(t, 0, actionRuns(), "the step action must never be invoked (INV-6)")
		require.Equal(t, 0, gateProvider.TotalEffects(), "no effect was performed")
	})

	t.Run("failClosed: failed outcome append parks as needs-reconciliation", func(t *testing.T) {
		resetActionRuns()
		inner := actionlog.NewMemoryActionLog()
		fl := fixtures.NewFailingLog(inner, func(e actionlog.Entry) error {
			if e.Kind == actionlog.KindStepOutcome {
				return errors.New("injected outcome append failure")
			}
			return nil
		})
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:        fl,
			EventSource:      runtime.NewManualEventSource(),
			LogFailurePolicy: "fail-closed",
		})
		defer rt.Shutdown(context.Background())
		// Parked runs do not fire OnComplete (they are waiting for a
		// reconciler, not terminal): poll the recorded status.
		parked := make(chan string, 1)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnComplete: func(r runtime.RunResult) { parked <- "completed" },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		status := awaitParkStatus(t, rt, 5*time.Second)
		require.NotEqual(t, "completed", status, "a failed outcome append must not report success")
		require.Equal(t, pipeline.StatusNeedsReconciliation, status,
			"the run is flagged needs-reconciliation, not succeeded (P1-G1)")
	})

	t.Run("warn preserves the legacy behaviour", func(t *testing.T) {
		resetActionRuns()
		inner := actionlog.NewMemoryActionLog()
		fl := fixtures.NewFailingLog(inner, func(e actionlog.Entry) error {
			if e.Kind == actionlog.KindStepIntent {
				return errors.New("injected intent append failure")
			}
			return nil
		})
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:        fl,
			EventSource:      runtime.NewManualEventSource(),
			LogFailurePolicy: "warn",
		})
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, wf, 5*time.Second)
		require.Equal(t, "succeeded", res.Status, "warn keeps the legacy path: %v", res.Error)
	})
}

// awaitParkStatus polls every recorded run until one is parked as
// needs-reconciliation (or the timeout hits, returning the last status).
func awaitParkStatus(t *testing.T, rt *runtime.WorkflowRuntime, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for time.Now().Before(deadline) {
		metas, err := rt.ListRuns(context.Background())
		if err == nil {
			for _, meta := range metas {
				last = string(meta.Status)
				if last == pipeline.StatusNeedsReconciliation || last == "complete" || last == "failed" {
					return last
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return last
}

func containsCode(err error, code string) bool {
	for err != nil {
		if se, ok := err.(*core.SystemError); ok {
			if se.Code == code {
				return true
			}
			if se.Cause != nil {
				err = se.Cause
				continue
			}
			return false
		}
		type unwrapper interface{ Unwrap() error }
		u, ok := err.(unwrapper)
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// ---------------------------------------------------------------------------
// P1-G2: intent and outcome entries bracket every effect
// ---------------------------------------------------------------------------

func TestGate_P1_G2_IntentOutcomeBracket(t *testing.T) {
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	// Drive through a hand-built run with a log-reading action.
	log := actionlog.NewMemoryActionLog()
	var intentSeq, outcomeSeq uint64
	pureRan := false
	stages := []pipeline.Stage{{
		ID: "stage:fx", Label: "Fx",
		Steps: map[string]pipeline.Step{
			"fx-1": {
				ID: "fx-1", Label: "Fx", NodeKind: "fx-effect", Effect: int(pipeline.EffectReconcilable),
				Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
					entries, _ := log.ByStepID(ctx, pcxt.RunID(), 0, "fx-1")
					for _, e := range entries {
						if e.Kind == actionlog.KindStepIntent && e.Seq > intentSeq {
							intentSeq = e.Seq
						}
					}
					_, _ = gateProvider.Call(ctx, pcxt.IdempotencyKey(), map[string]any{})
					return store.SetValue("fx.done", true), nil
				},
			},
			"pure-1": {
				ID: "pure-1", Label: "Pure", Effect: int(pipeline.EffectPure),
				Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
					pureRan = true
					return store.SetValue("pure.done", true), nil
				},
			},
		},
	}}
	_ = pureRan

	rt := runtime.NewWorkflowRuntime(runtime.Options{ActionLog: log, EventSource: runtime.NewManualEventSource()})
	defer rt.Shutdown(context.Background())
	res := runAndWait(t, rt, fixtures.BuildSimpleWorkflow("wf-p1g2", "trigger:manual:Run", stages), 5*time.Second)
	require.Equal(t, "succeeded", res.Status)

	entries, _ := log.All(context.Background(), res.RunID, 0)
	var intents, outcomes, pureStarts, pureCompletes int
	for _, e := range entries {
		switch e.Kind {
		case actionlog.KindStepIntent:
			intents++
			require.Equal(t, "fx-1", e.StepID, "only the effectful step writes intents")
		case actionlog.KindStepOutcome:
			outcomes++
			require.Equal(t, "fx-1", e.StepID)
			outcomeSeq = e.Seq
		case actionlog.KindStepStarted:
			pureStarts++
			require.Equal(t, "pure-1", e.StepID, "only the pure step writes step_started")
		case actionlog.KindStepCompleted:
			pureCompletes++
			require.Equal(t, "pure-1", e.StepID, "only the pure step writes step_completed")
		}
	}
	require.Equal(t, 1, intents, "exactly one intent")
	require.Equal(t, 1, outcomes, "after success exactly one outcome exists")
	require.Greater(t, outcomeSeq, intentSeq, "the intent exists with a lower sequence than any outcome")
	require.Equal(t, 1, pureStarts)
	require.Equal(t, 1, pureCompletes)
	require.Greater(t, intentSeq, uint64(0), "the spy saw the intent from inside the action")
}

// ---------------------------------------------------------------------------
// P1-G3: idempotency keys are deterministic and visit-aware
// ---------------------------------------------------------------------------

func TestGate_P1_G3_IdempotencyKeys(t *testing.T) {
	// Deterministic across "restarts": a pure function of its inputs.
	k1 := pipeline.IdempotencyKey("run-1", "pipe-1", "stage-1", "step-1", 0)
	k2 := pipeline.IdempotencyKey("run-1", "pipe-1", "stage-1", "step-1", 0)
	require.Equal(t, k1, k2, "same inputs give the same key across compiles and restarts")

	// Different visits in a loop give different keys.
	kVisit1 := pipeline.IdempotencyKey("run-1", "pipe-1", "stage-1", "step-1", 1)
	kVisit2 := pipeline.IdempotencyKey("run-1", "pipe-1", "stage-1", "step-1", 2)
	require.NotEqual(t, k1, kVisit1)
	require.NotEqual(t, kVisit1, kVisit2)

	// Different tuples: 10,000 random inputs produce no collision.
	seen := make(map[string]struct{}, 10000)
	rng := fixtures.SeededRNG(20261124)
	for i := 0; i < 10000; i++ {
		k := pipeline.IdempotencyKey(
			string(rune('a'+rng.Intn(26)))+string(rune('a'+rng.Intn(26)))+string(rune('0'+rng.Intn(10))),
			"pipe-"+string(rune('a'+rng.Intn(26))),
			"stage-"+string(rune('a'+rng.Intn(26))),
			"step-"+string(rune('a'+rng.Intn(26))),
			rng.Intn(8),
		)
		_, dup := seen[k]
		require.False(t, dup, "collision at iteration %d", i)
		seen[k] = struct{}{}
	}

	// All retry attempts of one visit share one key: a step with Retries:2
	// failing transiently twice then succeeding sends one key throughout.
	setProvider(fixtures.NewFakeProvider(
		fixtures.ScriptedResponse{Mode: fixtures.FaultTransient, Err: errors.New("fx-transient-1")},
		fixtures.ScriptedResponse{Mode: fixtures.FaultTransient, Err: errors.New("fx-transient-2")},
	))
	defer setProvider(nil)

	effectDef, _ := nodekit.Get("fx-effect")
	step := nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)
	step.Retries = 2
	stages := []pipeline.Stage{{ID: "stage:fx", Label: "Fx", Steps: map[string]pipeline.Step{"fx-1": step}}}
	rt := runtime.NewWorkflowRuntime(runtime.Options{ActionLog: actionlog.NewMemoryActionLog(), EventSource: runtime.NewManualEventSource()})
	defer rt.Shutdown(context.Background())
	res := runAndWait(t, rt, fixtures.BuildSimpleWorkflow("wf-p1g3", "trigger:manual:Run", stages), 5*time.Second)
	require.Equal(t, "succeeded", res.Status, "transient errors are retried: %v", res.Error)

	keys := gateProvider.Keys()
	require.Len(t, keys, 1, "all attempts of one visit shared ONE key: %v", keys)
	key := keys[0]
	require.Equal(t, 1, gateProvider.EffectCount(key), "the provider observes at most one effect for the key (INV-2)")
}

// ---------------------------------------------------------------------------
// P1-G5: errors are classified transient / permanent / ambiguous
// ---------------------------------------------------------------------------

func TestGate_P1_G5_ErrorClassification(t *testing.T) {
	connRefused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	dnsFailure := &net.DNSError{Err: "no such host", Name: "fx.invalid"}
	timeoutAfterSend := core.Ambiguous(errors.New("timeout after request sent"))
	droppedMidResponse := core.Ambiguous(errors.New("connection dropped mid-response"))
	providerValidation := core.Permanent(errors.New("provider validation failed"))
	unknown := errors.New("mystery failure")

	rec := pipeline.EffectReconcilable
	irr := pipeline.EffectIrreversible
	rs := pipeline.EffectRetrySafe

	cases := []struct {
		name   string
		err    error
		effect pipeline.Effect
		want   core.ErrorClass
	}{
		{"connection refused is transient", connRefused, rec, core.ClassTransient},
		{"dns failure is transient", dnsFailure, rec, core.ClassTransient},
		{"timeout after send is ambiguous", timeoutAfterSend, rec, core.ClassAmbiguous},
		{"dropped mid-response is ambiguous", droppedMidResponse, rec, core.ClassAmbiguous},
		{"provider validation is permanent", providerValidation, rec, core.ClassPermanent},
		{"unknown is ambiguous for reconcilable", unknown, rec, core.ClassAmbiguous},
		{"unknown is ambiguous for irreversible", unknown, irr, core.ClassAmbiguous},
		{"unknown stays transient for retry-safe", unknown, rs, core.ClassTransient},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, pipeline.ClassifyError(tc.err, tc.effect))
		})
	}

	// Integration: an ambiguous error parks a reconcilable run with the
	// intent still open; it is never retried blindly.
	setProvider(fixtures.NewFakeProvider(
		fixtures.ScriptedResponse{Mode: fixtures.FaultDropResponse},
	))
	defer setProvider(nil)
	effectDef, _ := nodekit.Get("fx-effect")
	step := nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)
	step.Retries = 5 // would retry blindly if misclassified
	stages := []pipeline.Stage{{ID: "stage:fx", Label: "Fx", Steps: map[string]pipeline.Step{"fx-1": step}}}
	log := actionlog.NewMemoryActionLog()
	rt := runtime.NewWorkflowRuntime(runtime.Options{ActionLog: log, EventSource: runtime.NewManualEventSource()})
	defer rt.Shutdown(context.Background())
	require.NoError(t, rt.Register(fixtures.BuildSimpleWorkflow("wf-p1g5", "trigger:manual:Run", stages), runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient"},
	}))
	rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	status := awaitParkStatus(t, rt, 5*time.Second)
	require.Equal(t, pipeline.StatusNeedsReconciliation, status, "ambiguous errors park, never retry blindly (INV-3)")
	require.Equal(t, 1, gateProvider.CallsFor(gateProvider.Keys()[0]),
		"the ambiguous attempt is not retried blindly (INV-3)")
}

// ---------------------------------------------------------------------------
// P1-G7: four-class effect taxonomy
// ---------------------------------------------------------------------------

func TestGate_P1_G7_EffectTaxonomy(t *testing.T) {
	// The subtests re-register fx-effect per class; restore the
	// reconcilable default so later gates observe the canonical fixture.
	defer RegisterFxEffect(nodekit.EffectReconcilable)

	// Registration without an explicit class still panics.
	require.Panics(t, func() {
		nodekit.Register(nodekit.NodeDefinition{Kind: "fx-unclassified", Label: "x", Type: "executable"})
	}, "Register must panic without an explicit class")

	// The class list for every built-in node.
	want := map[string]nodekit.Effect{
		"arithmetic": nodekit.EffectPure, "code": nodekit.EffectRetrySafe,
		"database": nodekit.EffectReconcilable, "delay": nodekit.EffectRetrySafe,
		"distribute": nodekit.EffectPure, "for-each": nodekit.EffectPure,
		"fork": nodekit.EffectPure, "http": nodekit.EffectReconcilable,
		"if": nodekit.EffectPure, "join": nodekit.EffectPure,
		"pause": nodekit.EffectRetrySafe, "pipeline-ref": nodekit.EffectPure,
		"query": nodekit.EffectReconcilable, "switch": nodekit.EffectPure,
		"transformer": nodekit.EffectPure, "trigger": nodekit.EffectPure,
		"try-catch": nodekit.EffectPure, "while": nodekit.EffectPure,
	}
	for kind, class := range want {
		def, ok := nodekit.Get(kind)
		require.True(t, ok, "built-in %s registered", kind)
		require.Equal(t, class, def.Effect, "class of %s", kind)
		require.True(t, def.Effect.Valid())
	}

	// Replay re-executes pure steps (counter) and never re-executes
	// reconcilable steps with a recorded intent: an open intent parks
	// instead of re-executing.
	resetActionRuns()
	setProvider(fixtures.NewFakeProvider())
	defer setProvider(nil)

	// A second execution of the same run (same runID) with an OPEN intent:
	// reconcilable parks; retry-safe re-executes under the same key.
	openIntentLog := actionlog.NewMemoryActionLog()
	_, _ = openIntentLog.Append(context.Background(), actionlog.Entry{
		RunID: "run-open", RerunIndex: 0, PipelineID: "p-open",
		Kind: actionlog.KindStepIntent, StageID: "stage:fx", StepID: "fx-1",
		IdempotencyKey: pipeline.IdempotencyKey("run-open", "p-open", "stage:fx", "fx-1", 0),
	})

	for _, tc := range []struct {
		class nodekit.Effect
		want  string
	}{
		{nodekit.EffectReconcilable, pipeline.StatusNeedsReconciliation},
		{nodekit.EffectRetrySafe, "succeeded"},
	} {
		t.Run("open intent "+tc.class.String(), func(t *testing.T) {
			resetActionRuns()
			RegisterFxEffect(tc.class)
			effectDef, _ := nodekit.Get("fx-effect")
			step := nodekit.BuildStep("fx-1", effectDef, map[string]any{}, nil)
			def := pipeline.PipelineDefinition{
				ID: "p-open", Stages: []pipeline.Stage{{
					ID: "stage:fx", Steps: map[string]pipeline.Step{"fx-1": step},
				}},
			}
			factory := pipeline.NewFactory(def, pipeline.FactoryOptions{ActionLog: openIntentLog})
			runCtx := factory.Prepare("run-open", store.NewMemoryStore(nil))
			result, err := runCtx.Run(context.Background())
			require.Equal(t, tc.want, result.Status,
				"%s with an open intent: %v", tc.class, err)
			if tc.want == pipeline.StatusNeedsReconciliation {
				require.Equal(t, 0, actionRuns(), "a recorded intent is never re-executed (reconcilable)")
			} else {
				require.Equal(t, 1, actionRuns(), "retry-safe re-executes with no outcome recorded")
			}
		})
	}
}
