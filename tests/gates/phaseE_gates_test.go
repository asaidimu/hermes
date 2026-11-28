package gates

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/extension"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/replay"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Shared gate helpers for the extension-point gates.
// ---------------------------------------------------------------------------

func gateEffectGraph(t *testing.T) ([]compiler.Node, []compiler.Edge, *pipeline.Workflow) {
	t.Helper()
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("effect-1", "fx-effect", map[string]any{}),
	}
	edges := []compiler.Edge{flowEdge("e1", "trigger-1", "effect-1")}
	return nodes, edges, mustCompile(t, nodes, edges)
}

func runGateGraph(t *testing.T, rt *runtime.WorkflowRuntime, nodes []compiler.Node, edges []compiler.Edge, opts runtime.RunOptions) runtime.RunResult {
	t.Helper()
	opts.Timeout = 3 * time.Second
	res, err := rt.Run(context.Background(), nodes, edges, opts)
	require.NoError(t, err)
	return res
}

func gateLogEntries(t *testing.T, log actionlog.Store, runID string) []actionlog.Entry {
	t.Helper()
	entries, err := log.All(context.Background(), runID, 0)
	require.NoError(t, err)
	return entries
}

func gateLogAttributes(log actionlog.Store, runID string) map[string]string {
	out := map[string]string{}
	if log == nil {
		return out
	}
	entries, err := log.All(context.Background(), runID, 0)
	if err != nil {
		return out
	}
	for _, e := range entries {
		for k, v := range e.Attributes {
			out[k] = v
		}
	}
	return out
}

func gateHasLogType(log actionlog.Store, runID, typ string) bool {
	entries, err := log.All(context.Background(), runID, 0)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.Type == typ {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// PE-G1: interceptor chain — order, annotations, veto, panic isolation.
// ---------------------------------------------------------------------------

type gateInterceptor struct {
	name  string
	mu    *sync.Mutex
	order *[]string
	attrs extension.Annotations
	err   error
}

func (h gateInterceptor) Before(_ context.Context, _ extension.StepView) (extension.Annotations, error) {
	h.mu.Lock()
	*h.order = append(*h.order, h.name+".before")
	h.mu.Unlock()
	return h.attrs, h.err
}

func (h gateInterceptor) After(_ context.Context, _ extension.StepView, _ error) (extension.Annotations, error) {
	h.mu.Lock()
	*h.order = append(*h.order, h.name+".after")
	h.mu.Unlock()
	// An After hook must never change the step's outcome.
	return h.attrs, errors.New("after hooks cannot fail the step")
}

func TestGate_PE_G1_InterceptorChain(t *testing.T) {
	t.Run("ordered hooks annotate without changing the outcome", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		var mu sync.Mutex
		var order []string
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Interceptors: []extension.Interceptor{
				gateInterceptor{name: "one", mu: &mu, order: &order, attrs: extension.Annotations{"hook.one": "seen"}},
				gateInterceptor{name: "two", mu: &mu, order: &order, attrs: extension.Annotations{"hook.two": "seen"}},
			},
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)
		require.Equal(t, 1, actionRuns(), "the effect must run exactly once")

		mu.Lock()
		got := append([]string(nil), order...)
		mu.Unlock()
		// The trigger node is also a step, so the chain is observed on two
		// visits; each visit keeps the same before/after ordering.
		require.Equal(t, []string{
			"one.before", "two.before", "one.after", "two.after",
			"one.before", "two.before", "one.after", "two.after",
		}, got)

		attrs := gateLogAttributes(log, res.RunID)
		require.Equal(t, "seen", attrs["hook.one"])
		require.Equal(t, "seen", attrs["hook.two"])
	})

	t.Run("a before veto stops later hooks and the action", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		var mu sync.Mutex
		var order []string
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			EventSource: runtime.NewManualEventSource(),
			Interceptors: []extension.Interceptor{
				gateInterceptor{name: "veto", mu: &mu, order: &order, err: errors.New("veto")},
				gateInterceptor{name: "never", mu: &mu, order: &order},
			},
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "failed", res.Status)
		require.Equal(t, 0, actionRuns(), "a vetoed effect must not reach the provider")

		mu.Lock()
		got := append([]string(nil), order...)
		mu.Unlock()
		require.Contains(t, got, "veto.before")
		require.NotContains(t, got, "never.before", "hooks after a veto do not run")
	})

	t.Run("a panicking hook does not escape the step", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			EventSource: runtime.NewManualEventSource(),
			Interceptors: []extension.Interceptor{
				extension.InterceptorFuncs{BeforeFunc: func(context.Context, extension.StepView) (extension.Annotations, error) {
					panic("hook boom")
				}},
			},
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "failed", res.Status)
		require.Error(t, res.Error)
		require.Contains(t, res.Error.Error(), "panicked")
		require.Equal(t, 0, actionRuns())
	})
}

// ---------------------------------------------------------------------------
// PE-G2: pre-effect authorisation — deny, needs-approval pause/resume.
// ---------------------------------------------------------------------------

func TestGate_PE_G2_PreEffectAuthorization(t *testing.T) {
	t.Run("deny happens before the action and records the rule", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:         log,
			EventSource:       runtime.NewManualEventSource(),
			RequireAuthorizer: true,
			Authorizer: extension.AuthorizerFunc(func(context.Context, extension.StepView) extension.AuthorizeResult {
				return extension.AuthorizeResult{Decision: extension.Deny, Rule: "rule:no-effects", Message: "blocked"}
			}),
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "failed", res.Status)
		require.Equal(t, 0, actionRuns(), "a denied effect must never be sent")
		attrs := gateLogAttributes(log, res.RunID)
		require.Equal(t, "deny", attrs["auth.decision"])
		require.Equal(t, "rule:no-effects", attrs["auth.rule"])
		require.True(t, gateHasLogType(log, res.RunID, "auth:decision"))
	})

	t.Run("needs-approval parks before the effect and resumes after approval", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		log := actionlog.NewMemoryActionLog()
		var calls int
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Authorizer: extension.AuthorizerFunc(func(context.Context, extension.StepView) extension.AuthorizeResult {
				calls++
				if calls == 1 {
					return extension.AuthorizeResult{Decision: extension.NeedsApproval, Rule: "rule:two-person"}
				}
				return extension.AuthorizeResult{Decision: extension.Allow, Rule: "rule:approved"}
			}),
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		paused := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "paused", paused.Status, "run error: %v", paused.Error)
		require.Equal(t, 0, actionRuns(), "approval must be asked before the effect")
		require.Equal(t, 0, countLogKind(log, paused.RunID, actionlog.KindStepOutcome),
			"a parked step writes no outcome (resume must re-run the authorizer)")

		resumed := rt.Resume(paused.RunID, map[string]any{})
		require.Equal(t, "succeeded", resumed.Status, "run error: %v", resumed.Error)
		require.Equal(t, 1, actionRuns(), "approval must release exactly one effect")
		attrs := gateLogAttributes(log, paused.RunID)
		require.Equal(t, "rule:two-person", attrs["auth.rule"])
	})
}

func countLogKind(log actionlog.Store, runID string, kind actionlog.EntryKind) int {
	entries, err := log.All(context.Background(), runID, 0)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range entries {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// PE-G3: meters — reserve/commit/release, scope, refusal before the effect.
// ---------------------------------------------------------------------------

type gateMeter struct {
	mu        sync.Mutex
	name      string
	limit     int // -1: unlimited
	reserved  int
	committed int
	released  int
	refused   int
	scopes    []extension.Scope
}

func newGateMeter(name string, limit int) *gateMeter {
	return &gateMeter{name: name, limit: limit}
}

func (m *gateMeter) Name() string { return m.name }

func (m *gateMeter) Reserve(_ context.Context, scope extension.Scope, units int64) (extension.Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.limit >= 0 && m.reserved+int(units) > m.limit {
		m.refused++
		return nil, &extension.LimitError{Meter: m.name, Units: units}
	}
	m.reserved += int(units)
	m.scopes = append(m.scopes, scope)
	return &gateReservation{meter: m, units: units}, nil
}

func (m *gateMeter) snapshot() (committed, released, refused int, scopes []extension.Scope) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.committed, m.released, m.refused, append([]extension.Scope(nil), m.scopes...)
}

type gateReservation struct {
	meter *gateMeter
	units int64
	once  sync.Once
}

func (r *gateReservation) Commit() error {
	r.once.Do(func() {
		r.meter.mu.Lock()
		r.meter.committed++
		r.meter.mu.Unlock()
	})
	return nil
}

func (r *gateReservation) Release() error {
	r.once.Do(func() {
		r.meter.mu.Lock()
		r.meter.released++
		r.meter.reserved -= int(r.units)
		r.meter.mu.Unlock()
	})
	return nil
}

func (r *gateReservation) Units() int64 { return r.units }

func TestGate_PE_G3_Meters(t *testing.T) {
	t.Run("a successful step commits its reservation", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		log := actionlog.NewMemoryActionLog()
		meter := newGateMeter("gate.units", 1)
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Meters:      extension.NewRegistry(meter),
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)
		committed, released, refused, scopes := meter.snapshot()
		require.Equal(t, 1, committed)
		require.Zero(t, released)
		require.Zero(t, refused)
		require.Len(t, scopes, 1)
		require.Equal(t, res.RunID, scopes[0].RunID)
		require.Equal(t, "effect-1", scopes[0].StepID)

		found := false
		for _, entry := range gateLogEntries(t, log, res.RunID) {
			if entry.MeterReadings["gate.units"] == 1 {
				found = true
			}
		}
		require.True(t, found, "meter readings must be recorded on the log entry")
	})

	t.Run("a refused reservation stops the effect", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		log := actionlog.NewMemoryActionLog()
		meter := newGateMeter("gate.limited", 0)
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Meters:      extension.NewRegistry(meter),
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "failed", res.Status)
		require.Equal(t, 0, actionRuns(), "a refused reservation must precede the action")
		_, _, refused, _ := meter.snapshot()
		require.Equal(t, 1, refused)
		attrs := gateLogAttributes(log, res.RunID)
		require.Equal(t, "meter-limit", attrs["auth.rule"])
	})

	t.Run("a failed effect releases its reservation", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider(fixtures.ScriptedResponse{Mode: fixtures.FaultDefinitiveFailure}))
		resetActionRuns()
		meter := newGateMeter("gate.release", 1)
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			EventSource: runtime.NewManualEventSource(),
			Meters:      extension.NewRegistry(meter),
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "failed", res.Status)
		committed, released, _, _ := meter.snapshot()
		require.Zero(t, committed)
		require.Equal(t, 1, released, "a failed step must not leak capacity")
	})
}

// ---------------------------------------------------------------------------
// PE-G4: payload offloading — bounded state, replay resolution, cleanup.
// ---------------------------------------------------------------------------

type gateBlobStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newGateBlobStore() *gateBlobStore { return &gateBlobStore{data: map[string][]byte{}} }

func (s *gateBlobStore) Put(_ context.Context, id string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[id] = append([]byte(nil), data...)
	return nil
}

func (s *gateBlobStore) Get(_ context.Context, id string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.data[id]
	return append([]byte(nil), data...), ok
}

func (s *gateBlobStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, id)
	return nil
}

func (s *gateBlobStore) ids() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.data))
	for id := range s.data {
		ids = append(ids, id)
	}
	return ids
}

func TestGate_PE_G4_PayloadOffloading(t *testing.T) {
	setProvider(fixtures.NewFakeProvider(fixtures.ScriptedResponse{Result: strings.Repeat("x", 4096)}))
	resetActionRuns()
	log := actionlog.NewMemoryActionLog()
	blobs := newGateBlobStore()
	rt := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:          log,
		EventSource:        runtime.NewManualEventSource(),
		BlobStore:          blobs,
		BlobThresholdBytes: 64,
	})
	defer rt.Shutdown(context.Background())

	nodes, edges, wf := gateEffectGraph(t)
	res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
	require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)

	st := rt.Store(res.RunID)
	require.NotNil(t, st)
	var payload any
	require.NoError(t, st.Read(func(state map[string]any) error {
		payload = state["fx.effect-1"]
		return nil
	}))
	ref, ok := extension.IsBlobRef(payload)
	require.True(t, ok, "large state values must be replaced by a reference, got %T", payload)
	require.Greater(t, ref.Size, 64)
	raw, ok := blobs.Get(context.Background(), ref.Ref)
	require.True(t, ok, "the referenced payload must be stored")
	require.Len(t, raw, ref.Size)

	// The recorded delta is also by reference, and replay resolves it back
	// to the original value without re-running the effect.
	entries := gateLogEntries(t, log, res.RunID)
	require.NotEmpty(t, pipeline.BlobRefsInEntries(entries), "the log delta must carry a blob reference")
	rp := replay.NewReplayer(log, func(id string) (*pipeline.PipelineDefinition, bool) {
		if d, found := wf.FindPipeline(id); found {
			return d, true
		}
		if id == res.PipelineID {
			d := wf.Pipelines[res.TriggerID]
			return &d, true
		}
		return nil, false
	})
	rp.SetBlobStore(blobs)
	rebuilt, err := rp.StateAt(context.Background(), res.RunID, res.PipelineID, replay.StepAddress{})
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("x", 4096), rebuilt["fx.effect-1"])

	// Retention cleanup releases payloads referenced by the run's entries.
	require.NoError(t, pipeline.DeleteBlobsForEntries(context.Background(), blobs, entries))
	require.Empty(t, blobs.ids(), "retention must delete offloaded payloads")
}

// ---------------------------------------------------------------------------
// PE-G5: typed attributes — log/events, query, typed oversize error.
// ---------------------------------------------------------------------------

func TestGate_PE_G5_TypedAttributes(t *testing.T) {
	t.Run("hook annotations travel to the log and are queryable", func(t *testing.T) {
		setProvider(fixtures.NewFakeProvider())
		resetActionRuns()
		log := actionlog.NewMemoryActionLog()
		rt := runtime.NewWorkflowRuntime(runtime.Options{
			ActionLog:   log,
			EventSource: runtime.NewManualEventSource(),
			Interceptors: []extension.Interceptor{
				extension.InterceptorFuncs{
					BeforeFunc: func(context.Context, extension.StepView) (extension.Annotations, error) {
						return extension.Annotations{"gate.attr": "typed"}, nil
					},
				},
			},
		})
		defer rt.Shutdown(context.Background())

		nodes, edges, _ := gateEffectGraph(t)
		res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
		require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)
		require.Equal(t, "typed", gateLogAttributes(log, res.RunID)["gate.attr"])

		found, err := log.ByAttribute(context.Background(), res.RunID, 0, "gate.attr", "typed")
		require.NoError(t, err)
		require.NotEmpty(t, found, "attributes must be queryable by key and value")
	})

	t.Run("oversized attributes fail with a typed error", func(t *testing.T) {
		log := actionlog.NewMemoryActionLog()
		_, err := log.Append(context.Background(), actionlog.Entry{
			RunID:      "oversized",
			Attributes: map[string]string{"big": strings.Repeat("v", actionlog.MaxAttributeBytes+1)},
		})
		require.Error(t, err)
		require.Equal(t, core.ErrCodeAttributeLimit, core.SystemErrorFrom(err).Code)
		entries, queryErr := log.All(context.Background(), "oversized", 0)
		require.NoError(t, queryErr)
		require.Empty(t, entries, "a rejected entry must not be appended")
	})
}

// ---------------------------------------------------------------------------
// PE-G6: dynamic child runs — metered limits, lineage, abort propagation.
// ---------------------------------------------------------------------------

var registerGateChildOnce sync.Once

func registerGateChildNode() {
	registerGateChildOnce.Do(func() {
		nodekit.Register(nodekit.NodeDefinition{
			Kind:   "fx-child",
			Label:  "Fx Child Launcher",
			Type:   "executable",
			Effect: nodekit.EffectPure,
			Run: func(ctx context.Context, nCtx nodekit.NodeRunContext) (store.Mutator, error) {
				if nCtx.LaunchChild == nil {
					return nil, errors.New("fx-child: no child launcher configured")
				}
				def := pipeline.PipelineDefinition{ID: "dynamic-child", Stages: []pipeline.Stage{}}
				launched := 0
				for i := 0; i < 2; i++ {
					res, err := nCtx.LaunchChild(ctx, def)
					if err != nil || res.Status != "succeeded" {
						continue
					}
					launched++
				}
				return store.SetValue("child.launched", launched), nil
			},
		})
	})
}

func gateChildGraph(t *testing.T) ([]compiler.Node, []compiler.Edge) {
	t.Helper()
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("child-1", "fx-child", map[string]any{}),
	}
	return nodes, []compiler.Edge{flowEdge("e1", "trigger-1", "child-1")}
}

func TestGate_PE_G6_ChildRuns(t *testing.T) {
	registerGateChildNode()
	log := actionlog.NewMemoryActionLog()
	meter := newGateMeter("gate.children", 1)
	var launched int
	launcher := pipeline.ChildRunLauncherFunc(func(ctx context.Context, parent *pipeline.PipelineContext, def pipeline.PipelineDefinition) (pipeline.PipelineRunResult, error) {
		if err := ctx.Err(); err != nil {
			return pipeline.PipelineRunResult{Status: "failed", Error: err}, err
		}
		allow := "allow"
		payload, _ := json.Marshal(map[string]any{
			"parentRunId": parent.RunID(),
			"childId":     def.ID,
		})
		attrs := map[string]string{"child.id": def.ID, "auth.decision": allow}
		reservation, err := meter.Reserve(ctx, extension.Scope{RunID: parent.RunID(), StepID: parent.StepID()}, 1)
		if err != nil {
			allow, attrs["auth.decision"] = "deny", "deny"
		} else {
			_ = reservation.Commit()
		}
		if parent.ActionLog() != nil {
			_, _ = parent.ActionLog().Append(ctx, actionlog.Entry{
				RunID:      parent.RunID(),
				Kind:       actionlog.KindOperatorAction,
				Type:       "child:launch",
				StepID:     parent.StepID(),
				Payload:    payload,
				Attributes: attrs,
			})
		}
		if err != nil {
			return pipeline.PipelineRunResult{Status: "failed", Error: err}, err
		}
		launched++
		return pipeline.PipelineRunResult{Status: "succeeded", PipelineID: def.ID}, nil
	})

	rt := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:     log,
		EventSource:   runtime.NewManualEventSource(),
		Meters:        extension.NewRegistry(meter),
		ChildLauncher: launcher,
	})
	defer rt.Shutdown(context.Background())

	nodes, edges := gateChildGraph(t)
	res := runGateGraph(t, rt, nodes, edges, runtime.RunOptions{})
	require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)
	require.Equal(t, 1, res.FinalState["child.launched"], "the child limit must be enforced")
	require.Equal(t, 1, launched)
	committed, _, refused, _ := meter.snapshot()
	require.Equal(t, 1, committed)
	require.Equal(t, 1, refused)

	lineage := 0
	denied := false
	for _, entry := range gateLogEntries(t, log, res.RunID) {
		if entry.Type != "child:launch" {
			continue
		}
		lineage++
		if entry.Attributes["auth.decision"] == "deny" {
			denied = true
		}
	}
	require.Equal(t, 2, lineage, "both attempts must be recorded for lineage")
	require.True(t, denied, "a metered refusal must be recorded")

	t.Run("a cancelled parent context stops child launches", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := rt.Run(ctx, nodes, edges, runtime.RunOptions{Timeout: time.Second})
		require.Error(t, err)
		require.Equal(t, 1, launched, "a cancelled run must not launch children")
	})
}

// ---------------------------------------------------------------------------
// P4-G6: authenticated resume — actor/reason audit and initiator refusal.
// ---------------------------------------------------------------------------

func gatePauseGraph(t *testing.T) ([]compiler.Node, []compiler.Edge) {
	t.Helper()
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("pause-1", "pause", map[string]any{"waitForEvent": "gate:approve"}),
		execNode("body-1", "code", map[string]any{"code": "return { resumed: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "pause-1"),
		flowEdgeWithHandle("e2", "pause-1", "do", "body-1"),
		flowEdgeWithHandle("e3", "pause-1", "onResume", "body-1"),
	}
	return nodes, edges
}

func TestGate_P4_G6_AuthenticatedResume(t *testing.T) {
	log := actionlog.NewMemoryActionLog()
	rt := runtime.NewWorkflowRuntime(runtime.Options{
		ActionLog:             log,
		EventSource:           runtime.NewManualEventSource(),
		RefuseInitiatorResume: true,
		ResumeAuthorizer: func(_ context.Context, _, actor string) (bool, string, string) {
			return actor == "approver", "rule:resume-role", "actor approved"
		},
	})
	defer rt.Shutdown(context.Background())

	nodes, edges := gatePauseGraph(t)
	res, err := rt.Run(context.Background(), nodes, edges, runtime.RunOptions{
		Initiator: "initiator",
		Timeout:   3 * time.Second,
	})
	require.NoError(t, err)
	require.Equal(t, "paused", res.Status, "run error: %v", res.Error)

	refused := rt.ResumeWithActor(context.Background(), res.RunID, "initiator", "self-service")
	require.Equal(t, "failed", refused.Status)
	require.Error(t, refused.Error)
	require.Contains(t, refused.Error.Error(), "initiator-self")
	meta, err := rt.GetRunMeta(context.Background(), res.RunID)
	require.NoError(t, err)
	require.Equal(t, "paused", string(meta.Status), "a refused resume must leave the pause intact")

	resumed := rt.ResumeWithActor(context.Background(), res.RunID, "approver", "ticket-42")
	require.Equal(t, "succeeded", resumed.Status, "run error: %v", resumed.Error)

	var denied, allowed, started bool
	for _, entry := range gateLogEntries(t, log, res.RunID) {
		var payload struct {
			Actor    string `json:"actor"`
			Decision string `json:"decision"`
			Rule     string `json:"rule"`
			Reason   string `json:"reason"`
		}
		if entry.Type == "operator:start" && json.Unmarshal(entry.Payload, &payload) == nil && payload.Actor == "initiator" {
			started = true
		}
		if entry.Type != "operator:resume" || json.Unmarshal(entry.Payload, &payload) != nil {
			continue
		}
		if payload.Decision == "deny" && payload.Actor == "initiator" && payload.Rule == "initiator-self" {
			denied = true
		}
		if payload.Decision == "allow" && payload.Actor == "approver" && payload.Rule == "rule:resume-role" && payload.Reason == "actor approved" {
			allowed = true
		}
	}
	require.True(t, started, "the initiator must be recorded at start")
	require.True(t, denied, "the self-resume refusal must be audited")
	require.True(t, allowed, "the allowed resume must be audited with actor, reason and rule")
}
