package definitions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/stretchr/testify/require"
)

func fxGraph() Graph {
	return Graph{
		Nodes: []Node{
			{ID: "root", Type: "executable", Kind: "trigger", Config: map[string]any{"event": "fx:start"}},
			{ID: "work", Type: "executable", Kind: "transform", Config: map[string]any{"value": int64(7)}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "root", Target: "work", Role: "flow"},
		},
	}
}

func TestContentIDIsCanonicalAndEditSensitive(t *testing.T) {
	g := fxGraph()
	id1, err := ContentID(g)
	require.NoError(t, err)
	id2, err := ContentID(g)
	require.NoError(t, err)
	require.Equal(t, id1, id2)

	reordered := g.Clone()
	reordered.Nodes[0], reordered.Nodes[1] = reordered.Nodes[1], reordered.Nodes[0]
	id3, err := ContentID(reordered)
	require.NoError(t, err)
	require.Equal(t, id1, id3, "input slice order must not change identity")

	edited := g.Clone()
	edited.Nodes[1].Config["value"] = int64(8)
	id4, err := ContentID(edited)
	require.NoError(t, err)
	require.Equal(t, id1.BaseID, id4.BaseID, "an edit keeps the workflow identity")
	require.NotEqual(t, id1.VersionID, id4.VersionID, "an edit changes the content version")
}

func TestAdmissionCollectsEveryFinding(t *testing.T) {
	g := Graph{
		Nodes: []Node{
			{ID: "a", Type: "executable", Kind: "fork"},
			{ID: "b", Type: "executable", Kind: "transform", ParentID: "outer"},
			{ID: "outer", Type: "container", Kind: "group"},
			{ID: "c", Type: "executable", Kind: "transform"},
			{ID: "d", Type: "executable", Kind: "transform"},
		},
		Edges: []Edge{
			{ID: "e1", Source: "a", Target: "c", SourceHandle: "do", Role: "flow"},
			{ID: "e2", Source: "a", Target: "d", SourceHandle: "do", Role: "flow"},
			{ID: "e3", Source: "c", Target: "a", Role: "flow"},
		},
	}
	limits := Limits{MaxStages: 1, MaxForkWidth: 1, MaxNestingDepth: 0, MaxLoopIterations: 10}
	chain := &Admission{
		Limits: limits,
		Validators: []Validator{
			ValidatorFunc(func(context.Context, Graph) []Violation {
				return []Violation{{Code: "host-one", Message: "first host rule"}}
			}),
			ValidatorFunc(func(context.Context, Graph) []Violation {
				return []Violation{{Code: "host-two", Message: "second host rule"}}
			}),
		},
	}
	got := chain.Validate(context.Background(), g)
	codes := map[string]bool{}
	for _, v := range got {
		codes[v.Code] = true
	}
	for _, want := range []string{
		ViolationStageLimit, ViolationForkWidthLimit, ViolationLoopCapRequired,
		"host-one", "host-two",
	} {
		require.True(t, codes[want], "missing violation %s in %v", want, got)
	}
	require.Len(t, got, 6, "both nodes in the cycle need a cap")

	// With no validators and default limits, an ordinary compiled graph is
	// admitted (existing behaviour is unchanged).
	plain := NewManager(ManagerOptions{Store: NewMemoryStore(false), Compile: fxCompile})
	require.NoError(t, plain.Register(context.Background(), &Definition{Graph: fxGraph()}))
}

func fxCompile(context.Context, *Definition) (*pipeline.Workflow, error) {
	return &pipeline.Workflow{ID: "fx-workflow"}, nil
}

func TestMemoryStoreKeepsProvenanceBytesAndImmutability(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(true)
	id, err := ContentID(fxGraph())
	require.NoError(t, err)
	raw := []byte{0x00, 0xff, 0x7b, 0x0a, 0x01}
	d := &Definition{
		Identity: id,
		Graph:    fxGraph(),
		Provenance: Provenance{
			Author:     "fx-author",
			SourceHash: "fx-hash",
			CreatedAt:  time.Unix(1700000000, 123).UTC(),
			UpdatedAt:  time.Unix(1700000001, 456).UTC(),
			Raw:        raw,
		},
	}
	require.NoError(t, store.Put(ctx, d))
	got, ok, err := store.Get(ctx, id.VersionID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, raw, got.Provenance.Raw)

	// A read is a copy: mutating it does not mutate the stored bytes.
	got.Provenance.Raw[0] = 0x42
	got2, _, err := store.Get(ctx, id.VersionID)
	require.NoError(t, err)
	require.Equal(t, raw, got2.Provenance.Raw)

	changed := d.Clone()
	changed.Graph.Nodes[1].Config["value"] = int64(99)
	require.True(t, errors.Is(store.Put(ctx, changed), ErrVersionImmutable))

	encoded, err := EncodeDefinition(d)
	require.NoError(t, err)
	decoded, err := DecodeDefinition(encoded)
	require.NoError(t, err)
	require.Equal(t, raw, decoded.Provenance.Raw)
}

func TestLifecycleTimeoutDoesNotRelease(t *testing.T) {
	l := NewLifecycle(1)
	require.NoError(t, l.Acquire("v1", "run-1"))
	l.MarkConvenienceTimeout("run-1", time.Now().Add(-time.Hour))
	mark, ok := l.TimeoutMark("run-1")
	require.True(t, ok)
	require.True(t, mark.Before(time.Now()))
	require.True(t, l.IsRegistered("v1"), "a convenience timeout must not deregister a live definition")
	require.Equal(t, 1, l.ActiveRuns("v1"))
	require.True(t, l.Terminal("run-1"), "the last terminal run releases the definition")
	require.False(t, l.IsRegistered("v1"))
}

func TestDryRunUsesRunnersAndSeparateNamespace(t *testing.T) {
	wf := &pipeline.Workflow{
		ID: "fx-workflow",
		Pipelines: map[string]pipeline.PipelineDefinition{
			"fx": {Stages: []pipeline.Stage{{
				ID: "stage",
				Steps: map[string]pipeline.Step{
					"pure": {ID: "pure", Effect: int(pipeline.EffectPure), Action: func(context.Context, *pipeline.PipelineContext, map[string]any) (store.Mutator, error) {
						panic("real pure action must not run")
					}},
					"effect": {ID: "effect", Effect: int(pipeline.EffectReconcilable), Action: func(context.Context, *pipeline.PipelineContext, map[string]any) (store.Mutator, error) {
						panic("real effect must not run")
					}},
				},
			}}},
		},
	}
	standIns := map[string]StandIn{
		"effect": func(context.Context, StepRef, map[string]any) (map[string]any, error) {
			return map[string]any{"effectResult": "stand-in"}, nil
		},
	}
	plan, err := PlanFromWorkflow(wf, "run-1", standIns)
	require.NoError(t, err)
	require.Equal(t, "dryrun:run-1", plan.Namespace)

	pureCalls := 0
	log := NewDryRunLog(plan.Namespace)
	res, err := plan.Simulate(context.Background(), SimulateOptions{
		Recorder: log,
		Pure: func(context.Context, StepRef, map[string]any) (map[string]any, error) {
			pureCalls++
			return map[string]any{"pureResult": int64(1)}, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, pureCalls)
	require.Equal(t, int64(1), res.State["pureResult"])
	require.Equal(t, "stand-in", res.State["effectResult"])
	require.Len(t, log.Entries(), 2)
	kinds := map[string]RecordKind{}
	for _, entry := range log.Entries() {
		kinds[entry.StepID] = entry.Kind
	}
	require.Equal(t, RecordPure, kinds["pure"])
	require.Equal(t, RecordStandIn, kinds["effect"])
}
