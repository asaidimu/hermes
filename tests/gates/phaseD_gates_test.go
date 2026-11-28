package gates

import (
	"context"
	"errors"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/definitions"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Shared helpers for the Phase D gates. All names and values are synthetic.
// ---------------------------------------------------------------------------

func fxPDDefinition(t *testing.T, nodes []compiler.Node, edges []compiler.Edge, prov definitions.Provenance) *definitions.Definition {
	t.Helper()
	g := definitions.FromCompiler(nodes, edges)
	id, err := definitions.ContentID(g)
	require.NoError(t, err)
	return &definitions.Definition{Identity: id, Graph: g, Provenance: prov}
}

func fxPDGraph(marker string) ([]compiler.Node, []compiler.Edge) {
	nodes := []compiler.Node{
		execNode("start", "trigger", map[string]any{}),
		execNode("work", "code", map[string]any{"code": "return { " + marker + ": true };"}),
	}
	edges := []compiler.Edge{flowEdge("e1", "start", "work")}
	return nodes, edges
}

func fxPDSetEvent(wf *pipeline.Workflow, event string) {
	t := wf.Triggers
	for id, trig := range t {
		trig.Event = event
		t[id] = trig
	}
}

func fxPDPauseGraph() ([]compiler.Node, []compiler.Edge) {
	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("pause-1", "pause", map[string]any{
			"waitForEvent": "fx:resume",
			"timeout":      float64(5000),
		}),
		execNode("inside", "code", map[string]any{"code": "return { inside: true };"}),
		execNode("after", "code", map[string]any{"code": "return { resumed: true };"}),
		execNode("later", "code", map[string]any{"code": "return { later: true };"}),
	}
	edges := []compiler.Edge{
		flowEdge("e1", "trigger-1", "pause-1"),
		flowEdgeWithHandle("e2", "pause-1", "do", "inside"),
		flowEdgeWithHandle("e3", "pause-1", "onResume", "after"),
		flowEdgeWithHandle("e4", "pause-1", "onTimeout", "later"),
	}
	return nodes, edges
}

// fxPDStartPaused starts a run on a durable log and waits for it to pause. The
// caller owns the returned runtime and log closer (close the log to simulate
// a process loss before starting a new runtime on the same directory).
func fxPDStartPaused(t *testing.T, dir string, wf *pipeline.Workflow) (*runtime.WorkflowRuntime, func(), string) {
	t.Helper()
	log, closeLog, err := fixtures.OpenDurableLog(dir)
	require.NoError(t, err)
	rt := newRuntime(t, log)
	paused := make(chan string, 1)
	require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient"},
		OnPause: func(r runtime.RunResult) {
			select {
			case paused <- r.RunID:
			default:
			}
		},
	}))
	rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})
	select {
	case runID := <-paused:
		return rt, closeLog, runID
	case <-time.After(5 * time.Second):
		t.Fatal("dynamic-definition run never paused")
		return nil, nil, ""
	}
}

// ---------------------------------------------------------------------------
// PD-G1: admission validators — all violations, generic limits, no host rules
// ---------------------------------------------------------------------------

func TestGate_PD_G1_AdmissionValidatorChain(t *testing.T) {
	t.Run("every structural and host violation is listed", func(t *testing.T) {
		g := definitions.Graph{
			Nodes: []definitions.Node{
				{ID: "root", Type: "executable", Kind: "trigger"},
				{ID: "fork", Type: "executable", Kind: "fork"},
				{ID: "outer", Type: "container", Kind: "group"},
				{ID: "mid", Type: "executable", Kind: "transform", ParentID: "outer"},
				{ID: "deep", Type: "executable", Kind: "transform", ParentID: "mid"},
				{ID: "a", Type: "executable", Kind: "transform", Config: map[string]any{"maxIterations": int64(10)}},
				{ID: "b", Type: "executable", Kind: "transform", Config: map[string]any{"maxIterations": int64(10)}},
			},
			Edges: []definitions.Edge{
				{ID: "e1", Source: "root", Target: "fork", Role: "flow"},
				{ID: "e2", Source: "fork", Target: "a", SourceHandle: "do", Role: "flow"},
				{ID: "e3", Source: "fork", Target: "b", SourceHandle: "do", Role: "flow"},
				{ID: "e4", Source: "a", Target: "b", Role: "flow"},
				{ID: "e5", Source: "b", Target: "a", Role: "flow"},
			},
		}
		admission := &definitions.Admission{
			Limits: definitions.Limits{
				MaxStages: 1, MaxForkWidth: 1, MaxNestingDepth: 1, MaxLoopIterations: 3,
			},
			Validators: []definitions.Validator{
				definitions.ValidatorFunc(func(context.Context, definitions.Graph) []definitions.Violation {
					return []definitions.Violation{{Code: "host-rule-a", Message: "first host finding"}}
				}),
				definitions.ValidatorFunc(func(context.Context, definitions.Graph) []definitions.Violation {
					return []definitions.Violation{{Code: "host-rule-b", Message: "second host finding"}}
				}),
			},
		}
		mgr := definitions.NewManager(definitions.ManagerOptions{
			Store:     definitions.NewMemoryStore(false),
			Admission: admission,
		})
		err := mgr.Register(context.Background(), &definitions.Definition{Graph: g})
		require.Error(t, err, "a graph violating any rule must be refused")

		var refused *definitions.AdmissionError
		require.True(t, errors.As(err, &refused), "refusal must be typed, got %T", err)
		msg := err.Error()
		for _, code := range []string{
			definitions.ViolationStageLimit,
			definitions.ViolationForkWidthLimit,
			definitions.ViolationNestingLimit,
			definitions.ViolationLoopCapLimit,
			"host-rule-a", "host-rule-b",
		} {
			require.Contains(t, msg, code, "all violations must be reported, missing %s in: %s", code, msg)
		}
		require.GreaterOrEqual(t, len(refused.Violations), 6)
		_, registered := mgr.Workflow("")
		require.False(t, registered, "a refused graph must not be registered")
	})

	t.Run("default admission admits ordinary graphs unchanged", func(t *testing.T) {
		nodes, edges := fxPDGraph("fxGateG1")
		d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
		mgr := definitions.NewManager(definitions.ManagerOptions{Store: definitions.NewMemoryStore(false)})
		require.NoError(t, mgr.Register(context.Background(), d))
		wf, ok := mgr.Workflow(d.Identity.VersionID)
		require.True(t, ok)
		require.Len(t, wf.Pipelines, 1)
	})

	t.Run("engine ships no host rules", func(t *testing.T) {
		admission := &definitions.Admission{Limits: definitions.DefaultLimits()}
		require.Empty(t, admission.Validators)
		// Neutral synthetic content needs no domain-specific rule to pass.
		g := definitions.Graph{Nodes: []definitions.Node{{ID: "n", Type: "executable", Kind: "fx-step"}}}
		require.Empty(t, admission.Validate(context.Background(), g))
	})
}

// ---------------------------------------------------------------------------
// PD-G2: content-derived IDs and node-ID namespacing
// ---------------------------------------------------------------------------

func TestGate_PD_G2_ContentDerivedVersionIDs(t *testing.T) {
	t.Run("same graph is stable across compiles and a restart", func(t *testing.T) {
		nodes, edges := fxPDGraph("fxGateG2")
		first, err := definitions.ContentID(definitions.FromCompiler(nodes, edges))
		require.NoError(t, err)
		second, err := definitions.ContentID(definitions.FromCompiler(nodes, edges))
		require.NoError(t, err)
		require.Equal(t, first, second)

		// A persisted definition reload yields the same identity.
		d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
		raw, err := definitions.EncodeDefinition(d)
		require.NoError(t, err)
		reloaded, err := definitions.DecodeDefinition(raw)
		require.NoError(t, err)
		third, err := definitions.ContentID(reloaded.Graph)
		require.NoError(t, err)
		require.Equal(t, first, third)
		require.True(t, strings.HasPrefix(first.VersionID, "v-"))
	})

	t.Run("an edit changes the version but not the base", func(t *testing.T) {
		nodesA, edgesA := fxPDGraph("fxGateG2")
		nodesB, edgesB := fxPDGraph("fxGateG2Edited")
		idA, err := definitions.ContentID(definitions.FromCompiler(nodesA, edgesA))
		require.NoError(t, err)
		idB, err := definitions.ContentID(definitions.FromCompiler(nodesB, edgesB))
		require.NoError(t, err)
		require.Equal(t, idA.BaseID, idB.BaseID)
		require.NotEqual(t, idA.VersionID, idB.VersionID)
	})

	t.Run("two graphs reusing node IDs stay disjoint at runtime", func(t *testing.T) {
		nodesA, edgesA := fxPDGraph("fxGraphA")
		nodesB, edgesB := fxPDGraph("fxGraphB")
		graphA := definitions.FromCompiler(nodesA, edgesA)
		graphB := definitions.FromCompiler(nodesB, edgesB)
		idA, err := definitions.ContentID(graphA)
		require.NoError(t, err)
		idB, err := definitions.ContentID(graphB)
		require.NoError(t, err)

		nsA, err := definitions.NamespaceGraph(graphA, definitions.NamespaceFor(idA))
		require.NoError(t, err)
		nsB, err := definitions.NamespaceGraph(graphB, definitions.NamespaceFor(idB))
		require.NoError(t, err)
		idsA, idsB := map[string]bool{}, map[string]bool{}
		for _, n := range nsA.Nodes {
			idsA[n.ID] = true
			require.False(t, strings.HasPrefix(n.ID, "start"), "node id must be namespaced")
		}
		for _, n := range nsB.Nodes {
			idsB[n.ID] = true
			require.False(t, strings.HasPrefix(n.ID, "start"), "node id must be namespaced")
		}
		for id := range idsA {
			require.False(t, idsB[id], "graphs reusing node IDs must not share namespaced IDs: %s", id)
		}

		nodesA2, edgesCA := definitions.ToCompiler(nsA)
		nodesB2, edgesCB := definitions.ToCompiler(nsB)
		wfA, err := compiler.Compile(nodesA2, edgesCA, nil)
		require.NoError(t, err)
		wfB, err := compiler.Compile(nodesB2, edgesCB, nil)
		require.NoError(t, err)
		fxPDSetEvent(wfA, "fx:graph-a")
		fxPDSetEvent(wfB, "fx:graph-b")

		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		doneA := make(chan runtime.RunResult, 1)
		doneB := make(chan runtime.RunResult, 1)
		require.NoError(t, rt.Register(wfA, runtime.RegisterOptions{
			Mode: runtime.Mode{Type: "transient"}, OnComplete: func(r runtime.RunResult) { doneA <- r },
		}))
		require.NoError(t, rt.Register(wfB, runtime.RegisterOptions{
			Mode: runtime.Mode{Type: "transient"}, OnComplete: func(r runtime.RunResult) { doneB <- r },
		}))
		rt.Bus().Emit(context.Background(), "fx:graph-a", events.PipelineEvent{Payload: map[string]any{}})
		rt.Bus().Emit(context.Background(), "fx:graph-b", events.PipelineEvent{Payload: map[string]any{}})

		var resA, resB runtime.RunResult
		select {
		case resA = <-doneA:
		case <-time.After(5 * time.Second):
			t.Fatal("first namespaced graph never completed")
		}
		select {
		case resB = <-doneB:
		case <-time.After(5 * time.Second):
			t.Fatal("second namespaced graph never completed")
		}
		require.Equal(t, "succeeded", resA.Status)
		require.Equal(t, "succeeded", resB.Status)
		require.Equal(t, true, resA.FinalState["fxGraphA"])
		require.Nil(t, resA.FinalState["fxGraphB"], "first run must not bind to the second graph")
		require.Equal(t, true, resB.FinalState["fxGraphB"])
		require.Nil(t, resB.FinalState["fxGraphA"], "second run must not bind to the first graph")
	})
}

// ---------------------------------------------------------------------------
// PD-G3: definition store with boot re-registration before recovery
// ---------------------------------------------------------------------------

func TestGate_PD_G3_StoreBootReRegistration(t *testing.T) {
	nodes, edges := fxPDPauseGraph()
	d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
	version := d.Identity.VersionID
	seedStore := definitions.NewMemoryStore(true)
	seedMgr := definitions.NewManager(definitions.ManagerOptions{Store: seedStore})
	require.NoError(t, seedMgr.Register(context.Background(), d))
	wf, ok := seedMgr.Workflow(version)
	require.True(t, ok)

	t.Run("stored definition is registered before recovery and the run resumes", func(t *testing.T) {
		dir, cleanup, err := fixtures.TempDir("gate-pdg3-live")
		require.NoError(t, err)
		defer cleanup()

		// rt1 is deliberately abandoned: only the durable log survives.
		_, closeLog1, runID := fxPDStartPaused(t, dir, wf)
		closeLog1() // simulated process loss: only the durable log survives
		log2, closeLog2, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog2()
		rt2 := newRuntime(t, log2)
		defer rt2.Shutdown(context.Background())

		bootMgr := definitions.NewManager(definitions.ManagerOptions{Store: seedStore})
		availableDuringRecovery := false
		report, err := bootMgr.Boot(context.Background(), definitions.BootOptions{
			StoreEnabled: true,
			Recover: func(_ context.Context, resolver definitions.Resolver) ([]string, error) {
				_, availableDuringRecovery = resolver.Workflow(version)
				if !availableDuringRecovery {
					return []string{runID}, nil
				}
				return nil, nil
			},
		})
		require.NoError(t, err)
		require.True(t, availableDuringRecovery, "definition must be registered before recovery runs")
		require.Equal(t, []string{version}, report.Registered)
		require.Equal(t, []string{"register:" + version, "recover"}, report.Events)
		require.Empty(t, report.Orphans)

		recoveredWF, ok := bootMgr.Workflow(version)
		require.True(t, ok)
		require.NoError(t, rt2.Register(recoveredWF, runtime.RegisterOptions{
			Mode: runtime.Mode{Type: "transient"},
		}))
		status := awaitStatus(t, rt2, runID, map[string]bool{"paused": true}, 5*time.Second)
		require.Equal(t, "paused", status)

		// The definition is registered before recovery binds the pause, so
		// the run can be resumed by id after the simulated restart.
		resumed := rt2.Resume(runID, map[string]any{})
		require.True(t, resumed.OK, "boot re-registration must make the paused run resumable: %v", resumed.Error)
		require.Equal(t, "succeeded", resumed.Status)
		require.Equal(t, true, resumed.FinalState["resumed"])
	})

	t.Run("store disabled leaves the paused run orphaned", func(t *testing.T) {
		dir, cleanup, err := fixtures.TempDir("gate-pdg3-orphan")
		require.NoError(t, err)
		defer cleanup()

		// rt1 is deliberately abandoned to simulate a process loss.
		_, closeLog1, runID := fxPDStartPaused(t, dir, wf)
		closeLog1()
		log2, closeLog2, err := fixtures.OpenDurableLog(dir)
		require.NoError(t, err)
		defer closeLog2()
		rt2 := newRuntime(t, log2)
		defer rt2.Shutdown(context.Background())

		bootMgr := definitions.NewManager(definitions.ManagerOptions{
			Store: definitions.NewMemoryStore(false),
		})
		report, err := bootMgr.Boot(context.Background(), definitions.BootOptions{
			StoreEnabled: false,
			Recover: func(_ context.Context, resolver definitions.Resolver) ([]string, error) {
				if _, ok := resolver.Workflow(version); ok {
					return nil, nil
				}
				return []string{runID}, nil
			},
		})
		require.NoError(t, err)
		require.Empty(t, report.Registered)
		require.Equal(t, []string{runID}, report.Orphans, "without a store the run's definition is unavailable")
		_, ok := bootMgr.Workflow(version)
		require.False(t, ok)

		// With nothing re-registered there is no definition to bind the
		// pause to, so Resume cannot find a resumable run.
		status := awaitStatus(t, rt2, runID, map[string]bool{"paused": true}, 5*time.Second)
		require.Equal(t, "paused", status)
		orphan := rt2.Resume(runID, map[string]any{})
		require.False(t, orphan.OK, "an orphaned run must not resume")
		require.Error(t, orphan.Error)
		meta, err := rt2.GetRunMeta(context.Background(), runID)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, "paused", string(meta.Status), "an orphaned run stays paused")
	})
}

// ---------------------------------------------------------------------------
// PD-G4: lifecycle — long runs, terminal release, cap, resource stability
// ---------------------------------------------------------------------------

func TestGate_PD_G4_LifecycleManager(t *testing.T) {
	t.Run("convenience timeout does not deregister a long run", func(t *testing.T) {
		nodes, edges := fxPDGraph("fxGateG4")
		wf := mustCompile(t, nodes, edges)
		life := definitions.NewLifecycle(4)
		mgr := definitions.NewManager(definitions.ManagerOptions{
			Store:     definitions.NewMemoryStore(false),
			Lifecycle: life,
			Compile: func(context.Context, *definitions.Definition) (*pipeline.Workflow, error) {
				return wf, nil
			},
		})
		d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
		require.NoError(t, mgr.Register(context.Background(), d))
		version := d.Identity.VersionID
		require.NoError(t, mgr.Pin("run-long", version))

		rt := newRuntime(t, actionlog.NewMemoryActionLog())
		defer rt.Shutdown(context.Background())
		done := make(chan runtime.RunResult, 1)
		require.NoError(t, rt.Register(wf, runtime.RegisterOptions{
			Mode: runtime.Mode{Type: "transient"}, OnComplete: func(r runtime.RunResult) { done <- r },
		}))
		rt.Bus().Emit(context.Background(), runtime.ManualEvent, events.PipelineEvent{Payload: map[string]any{}})

		// A short host timer elapses while the run is still doing work.
		life.MarkConvenienceTimeout("run-long", time.Now().Add(-time.Hour))
		time.Sleep(20 * time.Millisecond)
		require.True(t, life.IsRegistered(version), "a convenience timeout must not release a live definition")
		require.Equal(t, 1, life.ActiveRuns(version))

		select {
		case res := <-done:
			require.Equal(t, "succeeded", res.Status)
		case <-time.After(5 * time.Second):
			t.Fatal("long run never completed")
		}
		require.True(t, mgr.Complete("run-long"))
		require.False(t, life.IsRegistered(version), "last terminal run releases the definition")
	})

	t.Run("cap is enforced and terminal runs free capacity", func(t *testing.T) {
		life := definitions.NewLifecycle(2)
		mgr := definitions.NewManager(definitions.ManagerOptions{
			Store:     definitions.NewMemoryStore(false),
			Lifecycle: life,
			Compile: func(context.Context, *definitions.Definition) (*pipeline.Workflow, error) {
				return &pipeline.Workflow{ID: "fx-compiled"}, nil
			},
		})
		for i, runID := range []string{"run-1", "run-2", "run-3"} {
			nodes, edges := fxPDGraph("fxCap")
			nodes[1].Config["value"] = int64(i)
			d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
			require.NoError(t, mgr.Register(context.Background(), d))
			err := mgr.Pin(runID, d.Identity.VersionID)
			if i == 2 {
				require.True(t, errors.Is(err, definitions.ErrDefinitionCap), "cap must refuse a third dynamic definition: %v", err)
				continue
			}
			require.NoError(t, err)
		}
		require.Len(t, life.Definitions(), 2)
		require.True(t, mgr.Complete("run-1"))
		require.Len(t, life.Definitions(), 1)
		nodes, edges := fxPDGraph("fxCap")
		nodes[1].Config["value"] = int64(2)
		d3 := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
		require.NoError(t, mgr.Register(context.Background(), d3))
		require.NoError(t, mgr.Pin("run-3", d3.Identity.VersionID))
		require.Len(t, life.Definitions(), 2)
	})

	t.Run("1000 completed definitions return to baseline without leaking", func(t *testing.T) {
		life := definitions.NewLifecycle(0)
		mgr := definitions.NewManager(definitions.ManagerOptions{
			Store:     definitions.NewMemoryStore(false),
			Lifecycle: life,
			Compile: func(context.Context, *definitions.Definition) (*pipeline.Workflow, error) {
				return &pipeline.Workflow{ID: "fx-compiled"}, nil
			},
		})
		require.Empty(t, life.Definitions())
		goruntime.GC()
		var before, after goruntime.MemStats
		goruntime.ReadMemStats(&before)
		goroutinesBefore := goruntime.NumGoroutine()
		for i := 0; i < 1000; i++ {
			nodes, edges := fxPDGraph("fxSoak")
			nodes[1].Config["value"] = int64(i)
			d := fxPDDefinition(t, nodes, edges, definitions.Provenance{})
			require.NoError(t, mgr.Register(context.Background(), d))
			runID := "run-" + d.Identity.VersionID
			require.NoError(t, mgr.Pin(runID, d.Identity.VersionID))
			require.True(t, mgr.Complete(runID))
		}
		goruntime.GC()
		goruntime.ReadMemStats(&after)
		require.Empty(t, life.Definitions(), "registered count returns to baseline")
		require.LessOrEqual(t, goruntime.NumGoroutine()-goroutinesBefore, 20)
		require.Less(t, int64(after.HeapAlloc)-int64(before.HeapAlloc), int64(64<<20))
	})
}

// ---------------------------------------------------------------------------
// PD-G5: version pinning
// ---------------------------------------------------------------------------

func TestGate_PD_G5_VersionPinning(t *testing.T) {
	nodes1, edges1 := fxPDGraph("fxV1")
	nodes2, edges2 := fxPDGraph("fxV2")
	d1 := fxPDDefinition(t, nodes1, edges1, definitions.Provenance{})
	d2 := fxPDDefinition(t, nodes2, edges2, definitions.Provenance{})
	require.Equal(t, d1.Identity.BaseID, d2.Identity.BaseID)
	require.NotEqual(t, d1.Identity.VersionID, d2.Identity.VersionID)

	life := definitions.NewLifecycle(0)
	mgr := definitions.NewManager(definitions.ManagerOptions{
		Store:     definitions.NewMemoryStore(false),
		Lifecycle: life,
	})
	require.NoError(t, mgr.Register(context.Background(), d1))
	wf1, ok := mgr.Workflow(d1.Identity.VersionID)
	require.True(t, ok)
	fxPDSetEvent(wf1, "fx:v1")

	// A run starts on v1 and is pinned before v2 is registered.
	require.NoError(t, mgr.Pin("run-v1", d1.Identity.VersionID))
	require.NoError(t, mgr.Register(context.Background(), d2))
	wf2, ok := mgr.Workflow(d2.Identity.VersionID)
	require.True(t, ok)
	fxPDSetEvent(wf2, "fx:v2")
	require.Equal(t, []string{d1.Identity.VersionID, d2.Identity.VersionID}, mgr.Versions(d1.Identity.BaseID))

	pinned, ok := mgr.Resolve("run-v1", d1.Identity.BaseID)
	require.True(t, ok)
	require.Equal(t, wf1.ID, pinned.ID, "a live run stays bound to its version")
	latest, ok := mgr.Resolve("run-new", d1.Identity.BaseID)
	require.True(t, ok)
	require.Equal(t, wf2.ID, latest.ID, "new runs select the latest version")
	require.NoError(t, mgr.Pin("run-new", d2.Identity.VersionID))
	require.True(t, life.IsRegistered(d1.Identity.VersionID), "v1 stays live while its run is live")

	rt := newRuntime(t, actionlog.NewMemoryActionLog())
	defer rt.Shutdown(context.Background())
	done1 := make(chan runtime.RunResult, 1)
	done2 := make(chan runtime.RunResult, 1)
	require.NoError(t, rt.Register(pinned, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient"}, OnComplete: func(r runtime.RunResult) { done1 <- r },
	}))
	require.NoError(t, rt.Register(latest, runtime.RegisterOptions{
		Mode: runtime.Mode{Type: "transient"}, OnComplete: func(r runtime.RunResult) { done2 <- r },
	}))
	rt.Bus().Emit(context.Background(), "fx:v1", events.PipelineEvent{Payload: map[string]any{}})
	rt.Bus().Emit(context.Background(), "fx:v2", events.PipelineEvent{Payload: map[string]any{}})
	select {
	case res := <-done1:
		require.Equal(t, true, res.FinalState["fxV1"], "pinned run executed v1")
		require.Nil(t, res.FinalState["fxV2"])
	case <-time.After(5 * time.Second):
		t.Fatal("pinned run never completed")
	}
	select {
	case res := <-done2:
		require.Equal(t, true, res.FinalState["fxV2"], "new run executed v2")
		require.Nil(t, res.FinalState["fxV1"])
	case <-time.After(5 * time.Second):
		t.Fatal("new run never completed")
	}

	require.True(t, mgr.Complete("run-v1"))
	require.False(t, life.IsRegistered(d1.Identity.VersionID), "v1 is released after its last run")
	require.True(t, life.IsRegistered(d2.Identity.VersionID))
}

// ---------------------------------------------------------------------------
// PD-G6: dry run — pure runner, declared stand-ins, separate log namespace
// ---------------------------------------------------------------------------

func TestGate_PD_G6_DryRunSimulation(t *testing.T) {
	effectCalls := 0
	pureRealCalls := 0
	stages := []pipeline.Stage{{
		ID: "stage:work",
		Steps: map[string]pipeline.Step{
			"pure-step": {
				ID:     "pure-step",
				Effect: int(pipeline.EffectPure),
				Action: func(context.Context, *pipeline.PipelineContext, map[string]any) (store.Mutator, error) {
					pureRealCalls++
					return nil, nil
				},
			},
			"external-step": {
				ID:     "external-step",
				Effect: int(pipeline.EffectReconcilable),
				Action: func(context.Context, *pipeline.PipelineContext, map[string]any) (store.Mutator, error) {
					effectCalls++
					return nil, nil
				},
			},
		},
	}}
	wf := fixtures.BuildSimpleWorkflow("wf-dry-run", "trigger:manual", stages)
	normalLog := actionlog.NewMemoryActionLog()

	// A normal run writes to the ordinary log; its listing is the baseline.
	rt := newRuntime(t, normalLog)
	defer rt.Shutdown(context.Background())
	normal := runAndWait(t, rt, wf, 5*time.Second)
	require.Equal(t, "succeeded", normal.Status)
	before, err := normalLog.All(context.Background(), normal.RunID, 0)
	require.NoError(t, err)
	require.NotEmpty(t, before)
	// From here on, any call to a real action would be a dry-run violation.
	effectCalls, pureRealCalls = 0, 0

	standInCalls := 0
	plan, err := definitions.PlanFromWorkflow(wf, "run-dry", map[string]definitions.StandIn{
		"external-step": func(context.Context, definitions.StepRef, map[string]any) (map[string]any, error) {
			standInCalls++
			return map[string]any{"externalStandIn": "declared"}, nil
		},
	})
	require.NoError(t, err)
	require.True(t, definitions.IsDryRunNamespace(plan.Namespace))
	require.NotEqual(t, normal.RunID, plan.Namespace)

	dryLog := definitions.NewDryRunLog(plan.Namespace)
	pureCalls := 0
	result, err := plan.Simulate(context.Background(), definitions.SimulateOptions{
		Recorder: dryLog,
		Pure: func(context.Context, definitions.StepRef, map[string]any) (map[string]any, error) {
			pureCalls++
			return map[string]any{"pureResult": int64(7)}, nil
		},
	})
	require.NoError(t, err)

	require.Equal(t, 1, pureCalls, "pure steps execute through the supplied runner")
	require.Equal(t, 1, standInCalls, "effectful steps use their declared stand-in")
	require.Zero(t, effectCalls, "the real effect must never be invoked in a dry run")
	require.Zero(t, pureRealCalls, "the real pure action is replaced by the supplied runner")
	require.Equal(t, int64(7), result.State["pureResult"])
	require.Equal(t, "declared", result.State["externalStandIn"])
	require.Equal(t, plan.Namespace, result.Namespace)
	require.Equal(t, plan.Namespace, dryLog.Namespace())

	entries := dryLog.Entries()
	require.Len(t, entries, 2)
	kinds := map[string]definitions.RecordKind{}
	for _, entry := range entries {
		require.Equal(t, plan.Namespace, entry.Namespace)
		kinds[entry.StepID] = entry.Kind
	}
	require.Equal(t, definitions.RecordPure, kinds["pure-step"])
	require.Equal(t, definitions.RecordStandIn, kinds["external-step"])

	// Simulated records never reach the normal action log or its listings.
	simulated, err := normalLog.All(context.Background(), "run-dry", 0)
	require.NoError(t, err)
	require.Empty(t, simulated)
	after, err := normalLog.All(context.Background(), normal.RunID, 0)
	require.NoError(t, err)
	require.Equal(t, before, after, "dry run leaves normal run listings unchanged")

	t.Run("unclassified steps fail closed without a stand-in", func(t *testing.T) {
		bad, err := definitions.PlanFromWorkflow(wf, "run-bad", nil)
		require.NoError(t, err)
		_, err = bad.Simulate(context.Background(), definitions.SimulateOptions{
			Pure: func(context.Context, definitions.StepRef, map[string]any) (map[string]any, error) {
				return nil, nil
			},
		})
		require.True(t, errors.Is(err, definitions.ErrStandInRequired), "expected fail-closed error, got %v", err)
	})
}

// ---------------------------------------------------------------------------
// PD-G7: opaque registration provenance
// ---------------------------------------------------------------------------

func TestGate_PD_G7_RegistrationProvenance(t *testing.T) {
	ctx := context.Background()
	nodes, edges := fxPDGraph("fxProvenance")
	raw := []byte{0x00, 0xff, 0x7b, 0x0a, 0x80, 0x01, 0x00}
	prov := definitions.Provenance{
		Author:     "fx-author",
		SourceHash: "fx-source-hash",
		CreatedAt:  time.Unix(1700000000, 123).UTC(),
		UpdatedAt:  time.Unix(1700000001, 456).UTC(),
		Raw:        raw,
	}
	d := fxPDDefinition(t, nodes, edges, prov)
	store := definitions.NewMemoryStore(true)
	mgr := definitions.NewManager(definitions.ManagerOptions{Store: store})
	require.NoError(t, mgr.Register(ctx, d))

	fromManager, ok := mgr.Definition(d.Identity.VersionID)
	require.True(t, ok)
	require.Equal(t, raw, fromManager.Provenance.Raw)
	require.Equal(t, prov.Author, fromManager.Provenance.Author)
	require.True(t, prov.CreatedAt.Equal(fromManager.Provenance.CreatedAt))
	require.True(t, prov.UpdatedAt.Equal(fromManager.Provenance.UpdatedAt))

	fromStore, ok, err := store.Get(ctx, d.Identity.VersionID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, raw, fromStore.Provenance.Raw)

	// Durable bytes round-trip untouched, even though Raw is not valid text.
	encoded, err := definitions.EncodeDefinition(fromStore)
	require.NoError(t, err)
	decoded, err := definitions.DecodeDefinition(encoded)
	require.NoError(t, err)
	require.Equal(t, raw, decoded.Provenance.Raw)
	require.True(t, prov.CreatedAt.Equal(decoded.Provenance.CreatedAt))
	require.True(t, prov.UpdatedAt.Equal(decoded.Provenance.UpdatedAt))

	// Provenance is opaque: changing it cannot change content identity, and
	// the store refuses to overwrite a version with different bytes.
	changed := d.Clone()
	changed.Provenance = definitions.Provenance{Raw: []byte("fx-different-record")}
	sameID, err := definitions.ContentID(changed.Graph)
	require.NoError(t, err)
	require.Equal(t, d.Identity, sameID)
	require.True(t, errors.Is(store.Put(ctx, changed), definitions.ErrVersionImmutable))
}
