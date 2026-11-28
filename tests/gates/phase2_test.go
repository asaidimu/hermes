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
)

// numKey names the i-th random numeric state key.
func numKey(i int) string {
	return "n" + string(rune('a'+i%26)) + string(rune('0'+i%10)) + "-" + itoa(i)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}

// ---------------------------------------------------------------------------
// P2-G1: durable inbox — persisted before acknowledged, drained on start
// ---------------------------------------------------------------------------

func TestGate_P2_G1_DurableInbox(t *testing.T) {
	externalWorkflow := func() *pipeline.Workflow {
		return fixtures.BuildSimpleWorkflow("wf-p2g1", "trigger:external:Hook", []pipeline.Stage{
			{
				ID: "stage:note", Label: "Note",
				Steps: map[string]pipeline.Step{
					"note-1": {
						ID: "note-1", Label: "Note", Effect: int(pipeline.EffectPure),
						Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
							return store.SetValue("hooked", true), nil
						},
					},
				},
			},
		})
	}
	wf := externalWorkflow()
	// Re-key the trigger to the external event.
	trig := wf.Triggers["trigger:external:Hook"]
	trig.Event = "fx:external"
	wf.Triggers["trigger:external:Hook"] = trig

	t.Run("delivered events run and duplicates are ignored", func(t *testing.T) {
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Inbox:       runtime.NewLogInbox(log),
		})
		defer rt.Shutdown(context.Background())
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))

		dup, err := rt.DeliverEvent(context.Background(), "fx:external", map[string]any{"n": 1}, "fx-evt-1")
		require.NoError(t, err)
		require.False(t, dup)
		awaitRunCount(t, rt, 1, 5*time.Second)

		// A duplicate delivery with the same provider ID is ignored.
		dup, err = rt.DeliverEvent(context.Background(), "fx:external", map[string]any{"n": 1}, "fx-evt-1")
		require.NoError(t, err)
		require.True(t, dup, "duplicate provider IDs are ignored")
		time.Sleep(150 * time.Millisecond)
		require.Equal(t, 1, runCount(t, rt), "no second run for a duplicate delivery")
	})

	t.Run("kill after ack before processing: drained exactly once on restart", func(t *testing.T) {
		dir, cleanup, err := fixtures.TempDir("gate-p2g1")
		require.NoError(t, err)
		defer cleanup()
		log1, closeLog1, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)

		// The transport's acknowledgement is the durable persist. The
		// process dies between the acknowledgement and the dispatch.
		inbox := runtime.NewLogInbox(log1)
		dup, err := inbox.Deliver(context.Background(), runtime.InboundEvent{
			ID: "fx-evt-crash", Type: "fx:external", Payload: map[string]any{"n": 2},
		})
		require.NoError(t, err)
		require.False(t, dup)
		pending, err := inbox.Pending(context.Background())
		require.NoError(t, err)
		require.Len(t, pending, 1, "the acknowledged event is durably pending")
		closeLog1()

		// Restart on the same durable log: the drain delivers it.
		log2, closeLog2, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog2()
		rt2 := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log2,
			EventSource: runtime.NewManualEventSource(),
			Inbox:       runtime.NewLogInbox(log2),
		})
		defer rt2.Shutdown(context.Background())
		require.NoError(t, rt2.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		awaitRunCount(t, rt2, 1, 5*time.Second)
		require.Equal(t, 1, runCount(t, rt2), "the event is processed exactly once")

		// A second restart drains nothing new.
		log3, closeLog3, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog3()
		rt3 := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log3,
			EventSource: runtime.NewManualEventSource(),
			Inbox:       runtime.NewLogInbox(log3),
		})
		defer rt3.Shutdown(context.Background())
		require.NoError(t, rt3.Register(wf, runtime.RegisterOptions{Mode: runtime.Mode{Type: "transient"}}))
		time.Sleep(150 * time.Millisecond)
		require.Equal(t, 1, runCount(t, rt3), "no re-delivery of a processed event")
	})
}

// ---------------------------------------------------------------------------
// P2-G2: a pause timeout triggers reconciliation for nodes with a status query
// ---------------------------------------------------------------------------

func pauseQueryWorkflow(t *testing.T, timeoutMs float64) *pipeline.Workflow {
	t.Helper()
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("fx-1", "fx-effect", map[string]any{}),
		execNode("pause-1", "pause", map[string]any{
			"waitForEvent":       "fx:callback",
			"timeout":            timeoutMs,
			"reconcileOnTimeout": true,
			"reconcileNode":      "fx-effect",
			"statusKey":          "fx.lastKey",
		}),
		execNode("code-inside", "code", map[string]any{"code": "return { insideBody: true };"}),
		execNode("code-a", "code", map[string]any{"code": "return { branchA: true };"}),
		execNode("code-b", "code", map[string]any{"code": "return { branchB: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "fx-1"),
		flowEdge("e2", "fx-1", "pause-1"),
		flowEdgeWithHandle("e3", "pause-1", "do", "code-inside"),
		flowEdgeWithHandle("e4", "pause-1", "onResume", "code-a"),
		flowEdgeWithHandle("e5", "pause-1", "onTimeout", "code-b"),
	}
	return mustCompile(t, nodes, edges)
}

func TestGate_P2_G2_PauseTimeoutReconciles(t *testing.T) {
	t.Run("a success result resumes the run with that outcome", func(t *testing.T) {
		// The effect completed (recorded); the callback never arrives; at
		// timeout the status query runs and reports success.
		setProvider(fixtures.NewFakeProvider())
		defer setProvider(nil)

		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())

		paused := make(chan string, 1)
		done := make(chan runtime.RunResult, 1)
		require.NoError(t, rt.Register(pauseQueryWorkflow(t, 80), runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) { paused <- r.RunID },
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// The timeout resume (the same payload the watch timer delivers):
		// the status query runs and a success result resumes the run with
		// that outcome.
		res := rt.Resume(runID, map[string]any{"__resume_reason__": "timeout"})
		require.Equal(t, "succeeded", res.Status, "the status query resumed the run: %v", res.Error)
		require.Equal(t, true, res.FinalState["branchA"], "a success result takes the onResume branch")
		require.Nil(t, res.FinalState["branchB"])
		require.GreaterOrEqual(t, gateProvider.QueryCountSnapshot(), 1, "the timeout ran the status query")
	})

	t.Run("a still-unknown result keeps the run parked", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		defer setProvider(nil)
		gateProvider.StatusScript = func(key string) (fixtures.StatusResult, bool) {
			return fixtures.StatusResult{State: "unknown"}, true
		}

		log := actionlog.NewMemoryActionLog()
		rt := newRuntime(t, log)
		defer rt.Shutdown(context.Background())
		wf := pauseQueryWorkflow(t, 60)

		paused := make(chan string, 1)
		done := make(chan runtime.RunResult, 1)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) { paused <- r.RunID },
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// The timeout fires, the query answers unknown, the run re-parks.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			meta, err := rt.GetRunMeta(context.Background(), runID)
			require.NoError(t, err)
			if meta != nil && string(meta.Status) != "paused" {
				t.Fatalf("the run must stay parked on an unknown result, got %q", meta.Status)
			}
			if gateProvider.QueryCountSnapshot() >= 1 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		require.GreaterOrEqual(t, gateProvider.QueryCountSnapshot(), 1, "the timeout ran the status query")
		select {
		case res := <-done:
			t.Fatalf("the run must not complete on an unknown result, got %s", res.Status)
		default:
		}
	})
}

// ---------------------------------------------------------------------------
// P2-G3: numeric fidelity — int64 and decimal strings survive exactly
// ---------------------------------------------------------------------------

// numericWorkflow: an effectful step records big integers and decimal
// strings in state (its delta rides the log), then the run pauses; the
// resume rebuilds state from the log.
func numericWorkflow(values map[string]any) *pipeline.Workflow {
	return fixtures.BuildSimpleWorkflow("wf-p2g3", "trigger:manual:Run", []pipeline.Stage{
		{
			ID: "stage:seed", Label: "Seed",
			Steps: map[string]pipeline.Step{
				"seed-1": {
					ID: "seed-1", Label: "Seed", Effect: int(pipeline.EffectReconcilable),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						return store.SetValue("numbers", values), nil
					},
				},
			},
		},
	})
}

func TestGate_P2_G3_NumericFidelity(t *testing.T) {
	t.Run("int64 and decimal strings survive the log round trip", func(t *testing.T) {
		// 9007199254740993 (2^53+1) plus 1,000 random int64s and decimal
		// strings, recorded by an effectful step and rebuilt from the log.
		rng := fixtures.SeededRNG(20261125)
		values := map[string]any{
			"boundary":  int64(9007199254740993),
			"boundary2": int64(-9007199254740993),
			"decimal":   "12345.678901234567890123456789",
			"plain":     "not-a-number",
		}
		for i := 0; i < 1000; i++ {
			values[numKey(i)] = rng.Int63() - (1 << 62)
		}

		log := actionlog.NewMemoryActionLog()
		rt := newRuntime(t, log)
		defer rt.Shutdown(context.Background())
		res := runAndWait(t, rt, numericWorkflow(values), 5*time.Second)
		require.Equal(t, "succeeded", res.Status)

		// The recorded delta round-trips exactly: read it back through the
		// replay decode (the same path a restart's rebuild takes).
		entries, err := log.All(context.Background(), res.RunID, 0)
		require.NoError(t, err)
		var delta map[string]any
		for _, e := range entries {
			if e.Kind == actionlog.KindStepOutcome && e.StepID == "seed-1" {
				delta, err = pipeline.DecodeDeltaJSON(e.Output)
				require.NoError(t, err)
			}
		}
		require.NotNil(t, delta, "the outcome delta exists")
		numbers, ok := delta["numbers"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, int64(9007199254740993), numbers["boundary"], "2^53+1 survives exactly")
		require.Equal(t, int64(-9007199254740993), numbers["boundary2"])
		require.Equal(t, "12345.678901234567890123456789", numbers["decimal"], "decimal strings survive")
		require.Equal(t, "not-a-number", numbers["plain"])
		for i := 0; i < 1000; i++ {
			want, _ := values[numKey(i)].(int64)
			require.Equal(t, want, numbers[numKey(i)], "random int64 %d survives", i)
		}
	})

	t.Run("arithmetic computes integer operations exactly", func(t *testing.T) {
		arithDef, _ := nodekit.Get("arithmetic")
		// Operands ride STATE (int64 survives); the config references them
		// by key — the config plan itself coerces number literals to
		// float64, so exact ints must never travel through config.
		run := func(left, right any, op string, exact bool) (any, error) {
			step := nodekit.BuildStep("arith", arithDef, map[string]any{
				"operation": op, "left": "a", "right": "b", "key": "result", "exact": exact,
			}, nil)
			state := map[string]any{"a": left, "b": right}
			mutator, err := step.Action(context.Background(), pipeline.NewReplayContext(), state)
			if err != nil {
				return nil, err
			}
			if mutator != nil {
				if err := mutator(state); err != nil {
					return nil, err
				}
			}
			return state["result"], nil
		}

		// Exact addition beyond 2^53 — float64 would corrupt this.
		got, err := run(int64(9007199254740992), int64(1), "add", false)
		require.NoError(t, err)
		require.Equal(t, int64(9007199254740993), got, "exact int64 addition, never rounded")

		got, err = run(int64(9007199254740993), int64(-9007199254740993), "subtract", false)
		require.NoError(t, err)
		require.Equal(t, int64(18014398509481986), got)

		got, err = run(int64(9007199254740991), int64(2), "multiply", false)
		require.NoError(t, err)
		require.Equal(t, int64(18014398509481982), got, "exact int64 multiplication")

		// Exact integral division; non-integral division refuses to round.
		got, err = run(int64(1000), int64(8), "divide", false)
		require.NoError(t, err)
		require.Equal(t, int64(125), got)
		_, err = run(int64(1000), int64(3), "divide", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not an integer", "non-integral division never rounds")

		// Overflow fails with a typed OVERFLOW error.
		_, err = run(int64(1<<62), int64(1<<62), "multiply", false)
		require.Error(t, err)
		var sysErr *core.SystemError
		require.True(t, containsCode(err, core.ErrCodeOverflow), "typed overflow error, got: %v", err)

		// A float in an exact-declared position is rejected with a typed
		// error, never silently coerced.
		_, err = run(3.5, int64(2), "add", true)
		require.Error(t, err)
		require.True(t, containsCode(err, core.ErrCodeValidation), "typed rejection of a float operand, got: %v", err)
		_ = sysErr
	})
}

// ---------------------------------------------------------------------------
// P2-G4: definition drift defaults to require-same under the strict profile
// ---------------------------------------------------------------------------

func driftPauseWorkflow(t *testing.T, marker string) *pipeline.Workflow {
	t.Helper()
	// The marker changes the workflow: a "cfg:" prefix edits the node's
	// CONFIG only (the fingerprint covers Config — drift is detected —
	// but every recorded address still resolves); anything else changes
	// the graph STRUCTURE (a distinct node id), a genuinely different
	// fingerprint.
	afterID := "after-1"
	codeSuffix := ""
	if len(marker) > 4 && marker[:4] == "cfg:" {
		codeSuffix = marker[4:]
	} else if marker != "" {
		afterID = "after-" + marker
	}
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("pause-1", "pause", map[string]any{"waitForEvent": "fx:approved", "timeout": float64(30000)}),
		execNode("code-inside", "code", map[string]any{"code": "return { insideBody: true };"}),
		execNode(afterID, "code", map[string]any{"code": "return { after: true, edit: '" + codeSuffix + "' };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "pause-1"),
		flowEdgeWithHandle("e2", "pause-1", "do", "code-inside"),
		flowEdgeWithHandle("e3", "pause-1", "onResume", afterID),
	}
	wf := mustCompile(t, nodes, edges)
	// One fixed identity for every variant: an EDIT re-registers under
	// the same id, and the drift policy decides what happens.
	wf.ID = "wf-p2g4-drift"
	return wf
}

func TestGate_P2_G4_StrictDriftDefault(t *testing.T) {
	t.Run("strict profile refuses drifted resumes; matching re-registration resumes", func(t *testing.T) {
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:     actionlog.NewMemoryActionLog(),
			EventSource:   runtime.NewManualEventSource(),
			StrictProfile: true,
		})
		// P4-G5: strict runtimes start with the safe-boot gate closed.
		// This gate is about drift policy, so acknowledge boot before
		// triggering the run that should pause.
		rt.BootComplete(false)
		defer rt.Shutdown(context.Background())
		// The strict-profile drift path: run to a pause, edit the
		// definition, re-register, resume.
		paused := make(chan string, 1)
		done := make(chan runtime.RunResult, 1)
		wf := driftPauseWorkflow(t, "v2")
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) { paused <- r.RunID },
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// Re-register an EDITED definition (deregister + register).
		rt.Deregister(wf.ID)
		edited := driftPauseWorkflow(t, "EDITED")
		require.NoError(t, rt.Register(edited, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) {},
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))

		drifted := rt.Resume(runID, map[string]any{"approved": true})
		require.False(t, drifted.OK, "the drifted resume is refused")
		require.NotNil(t, drifted.Error)
		require.True(t, containsCode(drifted.Error, core.ErrCodeDefinitionDrift),
			"the refusal carries the typed drift code, got: %v", drifted.Error)

		// The pause stays resumable: register the MATCHING definition and
		// the same runID resumes.
		rt.Deregister(edited.ID)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) {},
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		resumed := rt.Resume(runID, map[string]any{"approved": true})
		require.True(t, resumed.OK, "the matching definition resumes the paused run: %v", resumed.Error)
		require.Equal(t, "succeeded", resumed.Status)
	})

	t.Run("outside the strict profile the default is warn", func(t *testing.T) {
		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		paused := make(chan string, 1)
		done := make(chan runtime.RunResult, 1)
		base := driftPauseWorkflow(t, "")
		require.NoError(t, rt.Register(base, runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) { paused <- r.RunID },
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
		runID := <-paused

		// An edited definition under the default (warn) policy: the resume
		// proceeds — the drift is recorded, not enforced.
		rt.Deregister(base.ID)
		require.NoError(t, rt.Register(driftPauseWorkflow(t, "cfg:tolerated"), runtime.RegisterOptions{
			Mode:       runtime.Mode{Type: "transient"},
			OnPause:    func(r runtime.RunResult) {},
			OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		res := rt.Resume(runID, map[string]any{"approved": true})
		require.True(t, res.OK, "warn tolerates drift: %v", res.Error)
		require.Equal(t, "succeeded", res.Status)
	})
}
