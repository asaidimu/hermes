package gates

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/replay"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// X-G1: race and layering — no recursive go test, no unraced shared globals
// ---------------------------------------------------------------------------

// layeringTestSHA256 pins tests/layering_test.go byte-for-byte. The spec's
// X-G1 pass criterion requires that file to pass UNCHANGED; hashing it here
// makes an edit (including an accidental whitelist widening) fail this gate
// immediately. The actual `go test -race ./...` and the layering test itself
// are run by the release verifier — this gate deliberately does not shell out
// to the go test binary.
const layeringTestSHA256 = "d9a5a806ccf25f51bf2ff6e40156576c0d9f8c8aed63073c2448e1fedcb6127c"

func xgateSHA256(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}

// xgateGlobalScanPkgs are the extension/graph foundation packages touched by
// the refactor. They are small, long-lived seams where an unsynchronised
// package-level map/slice would be both easy to add and easy to miss in review.
// The concurrently edited runtime/step-path files are covered by the caller's
// `go test -race ./...`, not by this static smoke check.
var xgateGlobalScanPkgs = []string{"pkg/extension", "pkg/graph"}

// xgateUnsynchronisedGlobals is a deliberately pragmatic AST check, not a race
// detector. It flags a package-level `var` whose type or initializer is a
// mutable composite (map, slice, channel, pointer or composite literal) in a
// file that imports neither sync nor sync/atomic. That is the classic shape of
// a shared-global race (`var cache = map[string]T{}` touched by hook/graph
// callers from several step goroutines). Immutable sentinel errors, function
// values and consts are ignored; state held inside a type with its own mutex
// (e.g. extension.Registry's `mu`) is ignored because it is not a global.
func xgateUnsynchronisedGlobals(t *testing.T, pkgDir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(pkgDir, "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "package %s must exist", pkgDir)

	var findings []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, parser.SkipObjectResolution)
		require.NoError(t, err, "parse %s", file)

		protected := false
		for _, imp := range f.Imports {
			switch strings.Trim(imp.Path.Value, `"`) {
			case "sync", "sync/atomic":
				protected = true
			}
		}

		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.VAR {
				continue
			}
			for _, rawSpec := range gd.Specs {
				spec := rawSpec.(*ast.ValueSpec)
				mutable := len(spec.Values) == 0 // bare `var m map[...]` is mutable by declaration
				for _, v := range spec.Values {
					switch v.(type) {
					case *ast.CompositeLit, *ast.CallExpr, *ast.UnaryExpr:
						mutable = mutable || xgateMutableType(spec.Type)
					}
				}
				for _, name := range spec.Names {
					if mutable && !protected {
						findings = append(findings, fmt.Sprintf("%s: package-level var %s is mutable and has no sync guard",
							filepath.ToSlash(strings.TrimPrefix(file, repoRoot(t)+"/")), name.Name))
					}
				}
			}
		}
	}
	return findings
}

func xgateMutableType(expr ast.Expr) bool {
	switch expr.(type) {
	case *ast.MapType, *ast.ArrayType, *ast.ChanType, *ast.StarExpr, *ast.StructType:
		return true
	}
	return false // an identifier's mutability cannot be judged locally; keep the check conservative
}

func TestGate_X_G1_RaceAndLayering(t *testing.T) {
	root := repoRoot(t)

	// (1) The layering test must be present, parseable, and byte-identical to
	// the pinned baseline. Hashing is in-process; no `go test` recursion.
	layering := filepath.Join(root, "tests", "layering_test.go")
	require.Equal(t, layeringTestSHA256, xgateSHA256(t, layering),
		"tests/layering_test.go changed: X-G1 requires it to pass unchanged")

	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, layering, nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	hasLayeringTest := false
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "TestPackageLayering" {
			hasLayeringTest = true
		}
	}
	require.True(t, hasLayeringTest, "the pinned layering file must still declare TestPackageLayering")

	// (2) Static smoke check on the extension/graph seams. See the comment on
	// xgateUnsynchronisedGlobals for what this does and does not prove.
	var findings []string
	for _, pkg := range xgateGlobalScanPkgs {
		findings = append(findings, xgateUnsynchronisedGlobals(t, filepath.Join(root, pkg))...)
	}
	require.Empty(t, findings, "unsynchronised package-level globals in extension/graph packages: %v", findings)
}

// ---------------------------------------------------------------------------
// X-G2: compatibility — golden vectors, old-behaviour pins, in-process probe
// ---------------------------------------------------------------------------

// goldenVectorSHA256 pins the byte contents of every checked-in replay vector.
// Migrating a vector requires a version bump plus a loader for old logs (spec
// §6 X-G2), so a silent rewrite is a gate failure.
var goldenVectorSHA256 = map[string]string{
	"01_happy_path_completed.json":     "061f56702f16006271fc6392267373d477437517e95a63c712281ecaa125b3f2",
	"02_seq_fold_duplicates.json":      "5e8a2e28514376d19513dc030d17018c5dd9482fb51d3ecf6d4eb96ff32a0829",
	"03_route_folding_loop.json":       "9a04fcb8d800219c14e88ed6491d1dd560198f457e6fc069b313e2d151717b9c",
	"04_multi_attempt_rebaseline.json": "a15a06dd525198ce7f252839ff48c1bb4f6b2a5bc9b03b82408078cfaf9d24e2",
	"05_checkpoint_mid_stream.json":    "ba5a5bfbba499e8c618aec775d6836be77d51a32bc123023c763f1c6d00ec583",
}

func TestGate_X_G2_Compatibility(t *testing.T) {
	root := repoRoot(t)
	ctx := context.Background()

	// (1) Golden replay vectors: exact set, exact bytes.
	goldenDir := filepath.Join(root, "pkg", "replay", "testdata", "golden")
	goldenFiles, err := os.ReadDir(goldenDir)
	require.NoError(t, err)
	present := map[string]bool{}
	for _, e := range goldenFiles {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		present[e.Name()] = true
	}
	for name, hash := range goldenVectorSHA256 {
		require.True(t, present[name], "golden replay vector %s is missing", name)
		require.Equal(t, hash, xgateSHA256(t, filepath.Join(goldenDir, name)),
			"golden replay vector %s changed (needs a version bump + old-log loader)", name)
	}
	for name := range present {
		require.Contains(t, goldenVectorSHA256, name,
			"new golden vector %s needs a pinned hash in this gate", name)
	}

	// (2) The tests that used to assert the old swallow-failure behaviour are
	// listed here by source snippet: they must still exist so a future change
	// cannot quietly drop their coverage while claiming compatibility.
	for _, pin := range []struct {
		file, snippet, why string
	}{
		{
			file:    "tests/eventwire_test.go",
			snippet: "// The child failed, but the parent router swallowed it: no parent stage:failure.",
			why:     "TestEventWireSubPipelineSoftFailure still pins soft child-failure routing",
		},
		{
			file:    "tests/gates/phase0_test.go",
			snippet: `require.Contains(t, res.Error.Error(), "fork-1__branchB", "error must name the failing branch")`,
			why:     "TestGate_P0_G1_ForkFailurePropagation still pins that a failed branch is named, never swallowed",
		},
	} {
		raw, err := os.ReadFile(filepath.Join(root, pin.file))
		require.NoError(t, err)
		require.Contains(t, string(raw), pin.snippet, pin.why)
	}

	// (3) In-process compatibility probe: drive the existing fixtures/harness
	// (synthetic fx-step node, FakeProvider, memory log, real factory and
	// replay fold) without invoking the go test binary recursively.
	fixtures.RegisterSyntheticNodes()
	provider := fixtures.NewFakeProvider()
	log := actionlog.NewMemoryActionLog()
	pureDef, ok := nodekit.Get("fx-step")
	require.True(t, ok, "the harness's fx-step fixture node must be registered")
	effectStep := pipeline.Step{
		ID:     "fx-compat-effect",
		Effect: int(pipeline.EffectReconcilable),
		Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
			res, err := provider.Call(ctx, pcxt.IdempotencyKey(), map[string]any{"probe": "x-g2"})
			if err != nil {
				return nil, err
			}
			return store.SetValue("fx.compat", res), nil
		},
	}
	def := pipeline.PipelineDefinition{
		ID: "xgate-g2",
		Stages: []pipeline.Stage{{
			ID: "stage:compat",
			Steps: map[string]pipeline.Step{
				"fx-compat-effect": effectStep,
				"fx-compat-pure":   nodekit.BuildStep("fx-compat-pure", pureDef, map[string]any{}, nil),
			},
		}},
	}
	const runID = "xgate-g2-run"
	rc := pipeline.NewFactory(def, pipeline.FactoryOptions{ActionLog: log}).Prepare(runID, store.NewMemoryStore(nil))
	res, err := rc.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, pipeline.StatusSucceeded, res.Status)
	require.Equal(t, "fx-compat-pure", res.FinalState["fx.fx-compat-pure"], "the harness pure fixture ran")
	require.Equal(t, 1, provider.TotalEffects(), "the effect happened exactly once")

	entries, err := log.All(ctx, runID, 0)
	require.NoError(t, err)
	var intents, outcomes, pureStarts, pureCompletes int
	var intentSeq, outcomeSeq uint64
	for _, e := range entries {
		switch e.Kind {
		case actionlog.KindStepIntent:
			intents++
			intentSeq = e.Seq
			require.NotEmpty(t, e.IdempotencyKey)
		case actionlog.KindStepOutcome:
			outcomes++
			outcomeSeq = e.Seq
		case actionlog.KindStepStarted:
			pureStarts++
		case actionlog.KindStepCompleted:
			pureCompletes++
		}
	}
	require.Equal(t, 1, intents)
	require.Equal(t, 1, outcomes)
	require.Greater(t, outcomeSeq, intentSeq)
	require.Equal(t, 1, pureStarts)
	require.Equal(t, 1, pureCompletes)

	callsBeforeRebuild := provider.CallsFor(provider.Keys()[0])
	rp := replay.NewReplayer(log, func(id string) (*pipeline.PipelineDefinition, bool) {
		if id == def.ID {
			return &def, true
		}
		return nil, false
	})
	rebuilt, addr, err := rp.Rebuild(ctx, runID, def.ID)
	require.NoError(t, err)
	require.Empty(t, addr.Stage, "a completed run must rebuild to a completed address")
	var rebuiltState map[string]any
	require.NoError(t, rebuilt.Read(func(s map[string]any) error {
		rebuiltState = store.DeepCopyMap(s)
		return nil
	}))
	require.Equal(t, "fx-compat-pure", rebuiltState["fx.fx-compat-pure"])
	require.Equal(t, callsBeforeRebuild, provider.CallsFor(provider.Keys()[0]),
		"replay must not re-execute a recorded effect (INV-4)")
}

// ---------------------------------------------------------------------------
// X-G3: performance — append budgets + in-process benchmark envelope
// ---------------------------------------------------------------------------

// The existing benchmark helpers live in external/test packages and are
// unexported (`benchmarkStageExec` in pipeline_test, `benchAnansiAppend` in
// actionlog, `benchRebuild` in replay), so they cannot be called from this
// package. `testing.Benchmark` runs an equivalent deterministic in-process
// workload instead — no go test recursion and no CI-only shell dependency.

func xgatePureBenchDef() pipeline.PipelineDefinition {
	stages := make([]pipeline.Stage, 0, 10)
	for s := 0; s < 10; s++ {
		id := fmt.Sprintf("pure-%d", s)
		stages = append(stages, pipeline.Stage{
			ID: fmt.Sprintf("stage-%d", s),
			Steps: map[string]pipeline.Step{id: {
				ID:     id,
				Effect: int(pipeline.EffectPure),
				Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
					return store.SetValue(pcxt.StepID(), true), nil
				},
			}},
		})
	}
	return pipeline.PipelineDefinition{ID: "xgate-g3-pure", Stages: stages}
}

func xgateEffectBenchDef() pipeline.PipelineDefinition {
	stages := make([]pipeline.Stage, 0, 5)
	for s := 0; s < 5; s++ {
		id := fmt.Sprintf("fx-%d", s)
		stages = append(stages, pipeline.Stage{
			ID: fmt.Sprintf("stage-%d", s),
			Steps: map[string]pipeline.Step{id: {
				ID:     id,
				Effect: int(pipeline.EffectReconcilable),
				Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
					// The benchmark provider is local to the closure below;
					// this action only models the delta write, avoiding an
					// extra lock in the measured path.
					return store.SetValue(pcxt.StepID(), true), nil
				},
			}},
		})
	}
	return pipeline.PipelineDefinition{ID: "xgate-g3-fx", Stages: stages}
}

func TestGate_X_G3_Performance(t *testing.T) {
	ctx := context.Background()

	// (a)/(b) Append budget, measured on a real logged run: pure steps keep
	// the legacy step_started + step_completed pair (<=2 appends/step); the
	// intent/outcome bracket REPLACES the start record for an effectful step,
	// so it writes exactly 2 entries — at most one more than a pure step.
	provider := fixtures.NewFakeProvider()
	log := actionlog.NewMemoryActionLog()
	budgetDef := pipeline.PipelineDefinition{
		ID: "xgate-g3-budget",
		Stages: []pipeline.Stage{{
			ID: "stage:budget",
			Steps: map[string]pipeline.Step{
				"fx-1": {
					ID: "fx-1", Effect: int(pipeline.EffectReconcilable),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						_, err := provider.Call(ctx, pcxt.IdempotencyKey(), map[string]any{})
						if err != nil {
							return nil, err
						}
						return store.SetValue("fx.done", true), nil
					},
				},
				"pure-1": {ID: "pure-1", Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						return store.SetValue("pure1", true), nil
					}},
				"pure-2": {ID: "pure-2", Effect: int(pipeline.EffectPure),
					Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
						return store.SetValue("pure2", true), nil
					}},
			},
		}},
	}
	rc := pipeline.NewFactory(budgetDef, pipeline.FactoryOptions{ActionLog: log}).Prepare("xgate-g3-budget-run", store.NewMemoryStore(nil))
	budgetRes, err := rc.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, pipeline.StatusSucceeded, budgetRes.Status)

	const pureStepBudget = 2
	for _, stepID := range []string{"pure-1", "pure-2"} {
		stepEntries, err := log.ByStepID(ctx, "xgate-g3-budget-run", 0, stepID)
		require.NoError(t, err)
		require.LessOrEqual(t, len(stepEntries), pureStepBudget,
			"pure step %s exceeded the %d-entry append budget", stepID, pureStepBudget)
	}
	fxEntries, err := log.ByStepID(ctx, "xgate-g3-budget-run", 0, "fx-1")
	require.NoError(t, err)
	require.LessOrEqual(t, len(fxEntries), pureStepBudget+1,
		"an effectful step may add at most one append over the pure baseline")
	require.Len(t, fxEntries, 2, "effectful steps write intent + outcome only")
	require.Equal(t, actionlog.KindStepIntent, fxEntries[0].Kind)
	require.Equal(t, actionlog.KindStepOutcome, fxEntries[1].Kind)
	require.Greater(t, fxEntries[1].Seq, fxEntries[0].Seq)

	// (c) ns/op is measured in-process and logged for CI trend records. The
	// envelope is intentionally generous (20x the observed local baseline)
	// so -race on a loaded runner stays green while a 10x algorithmic
	// regression (e.g. restoring per-attempt full-state snapshots) fails.
	const pureEnvelopeNs int64 = 30_000_000   // 30 ms/op
	const effectEnvelopeNs int64 = 60_000_000 // 60 ms/op

	pureBench := testing.Benchmark(func(b *testing.B) {
		def := xgatePureBenchDef()
		for i := 0; i < b.N; i++ {
			log := actionlog.NewMemoryActionLog()
			rc := pipeline.NewFactory(def, pipeline.FactoryOptions{ActionLog: log}).
				Prepare(fmt.Sprintf("xgate-g3-pure-%d", i), store.NewMemoryStore(nil))
			res, err := rc.Run(ctx)
			if err != nil || res.Status != pipeline.StatusSucceeded {
				b.Fatalf("pure benchmark run: status=%s err=%v", res.Status, err)
			}
		}
	})
	effectBench := testing.Benchmark(func(b *testing.B) {
		def := xgateEffectBenchDef()
		for i := 0; i < b.N; i++ {
			log := actionlog.NewMemoryActionLog()
			rc := pipeline.NewFactory(def, pipeline.FactoryOptions{ActionLog: log}).
				Prepare(fmt.Sprintf("xgate-g3-fx-%d", i), store.NewMemoryStore(nil))
			res, err := rc.Run(ctx)
			if err != nil || res.Status != pipeline.StatusSucceeded {
				b.Fatalf("effect benchmark run: status=%s err=%v", res.Status, err)
			}
		}
	})
	t.Logf("X-G3 in-process benchmarks: pure %d ns/op (%d runs), effectful %d ns/op (%d runs)",
		pureBench.NsPerOp(), pureBench.N, effectBench.NsPerOp(), effectBench.N)
	require.Greater(t, pureBench.N, 0)
	require.Greater(t, effectBench.N, 0)
	require.Less(t, pureBench.NsPerOp(), pureEnvelopeNs,
		"pure-step run regressed beyond the generous ns/op envelope")
	require.Less(t, effectBench.NsPerOp(), effectEnvelopeNs,
		"effectful-step run regressed beyond the generous ns/op envelope")
}

// ---------------------------------------------------------------------------
// X-G5: chaos soak — 10k seeded scenarios, INV-1..INV-4 via real packages
// ---------------------------------------------------------------------------

var xgateSoakFaults = []fixtures.FaultMode{
	fixtures.FaultNone,
	fixtures.FaultDropResponse,
	fixtures.FaultDelay,
	fixtures.FaultDuplicateCallback,
	fixtures.FaultTimeoutAfterSend,
	fixtures.FaultDefinitiveFailure,
	fixtures.FaultTransient,
}

var xgateSoakCrashPoints = []string{
	fixtures.CPBeforeIntent,
	fixtures.CPAfterIntent,
	fixtures.CPAfterCall,
	fixtures.CPAfterOutcome,
	fixtures.CPAfterCommit,
	fixtures.CPAfterStageDone,
}

var xgateSoakClasses = []pipeline.Effect{
	pipeline.EffectReconcilable,
	pipeline.EffectIrreversible,
	pipeline.EffectRetrySafe,
}

// xgateSoakScenario models one crashed-and-recovered effectful visit using
// REAL packages: FakeProvider for effects/faults/status queries, the
// hash-chained MemoryActionLog for durable facts, pipeline.IdempotencyKey and
// ClassifyError for the key/classification rules, and replay.Replayer for the
// fold. A full WorkflowRuntime with a sqlite log per scenario would exceed the
// gate's ~10s budget, so the spec explicitly permits a fold-plus-fixtures
// model (spec §6 X-G5). No full runtime is needed to assert the four
// invariants at the bracket boundary.
type xgateSoakScenario struct {
	i        int
	fault    fixtures.FaultMode
	cp       string
	class    pipeline.Effect
	key      string
	log      *actionlog.MemoryActionLog
	provider *fixtures.FakeProvider
	def      pipeline.PipelineDefinition
	// durable markers
	intentSeq     uint64
	outcomeSeq    uint64
	deltaRecorded bool   // an outcome with a state delta was appended
	callSeq       uint64 // log-entry count observed at the first provider call
	status        string
	callsAtFold   int
}

func (s *xgateSoakScenario) append(ctx context.Context, kind actionlog.EntryKind, stepID string, output []byte) uint64 {
	s.log.Append(ctx, actionlog.Entry{
		RunID: s.runID(), RerunIndex: 0, PipelineID: s.def.ID,
		Kind: kind, StageID: "stage:soak", StepID: stepID,
		IdempotencyKey: s.key, Output: output,
	})
	n, err := s.log.Count(ctx, s.runID(), 0)
	if err != nil {
		panic(err)
	}
	return n
}

func (s *xgateSoakScenario) runID() string { return fmt.Sprintf("xgate-soak-%05d", s.i) }

func (s *xgateSoakScenario) call(ctx context.Context) error {
	_, err := s.provider.Call(ctx, s.key, map[string]any{"scenario": s.i})
	return err
}

// callWithRetry performs one delivery attempt and, only for a transient
// classification, one retry under the SAME key. A nil error is success on the
// first try; it must not be re-classified as transient and retried again.
func (s *xgateSoakScenario) callWithRetry(ctx context.Context) (error, core.ErrorClass) {
	err := s.call(ctx)
	if err == nil {
		return nil, core.ClassTransient
	}
	class := pipeline.ClassifyError(err, s.class)
	if class == core.ClassTransient {
		err = s.call(ctx)
		if err == nil {
			return nil, core.ClassTransient
		}
		class = pipeline.ClassifyError(err, s.class)
	}
	return err, class
}

// markCall records a durable-time marker for the provider call: the seq the
// NEXT log append would receive. Comparing it with intentSeq proves INV-1
// (intent durable before the effect) without relying on wall-clock time.
func (s *xgateSoakScenario) markCall(ctx context.Context) {
	n, err := s.log.Count(ctx, s.runID(), 0)
	if err != nil {
		panic(err)
	}
	s.callSeq = n + 1
}

func (s *xgateSoakScenario) statusQuery(ctx context.Context) fixtures.StatusResult {
	res, _ := s.provider.Status(ctx, s.key)
	return res
}

// resolveOpenIntent is the reconciliation path for an ambiguous outcome: the
// provider's status endpoint is the only authority that may settle it. A
// definitive failure permits one further attempt under the SAME key; an
// unknown answer parks the run instead of guessing.
func (s *xgateSoakScenario) resolveOpenIntent(ctx context.Context, stepID string, delta []byte) {
	const settled = "soakDone"
	switch st := s.statusQuery(ctx); st.State {
	case "succeeded":
		resolved, _ := json.Marshal(map[string]any{settled: true, "resolved": st.Outcome})
		s.outcomeSeq = s.append(ctx, actionlog.KindStepOutcome, stepID, resolved)
		s.deltaRecorded = true
		s.status = pipeline.StatusSucceeded
	case "failed":
		s.markCall(ctx)
		if err := s.call(ctx); err == nil {
			s.outcomeSeq = s.append(ctx, actionlog.KindStepOutcome, stepID, delta)
			s.deltaRecorded = true
			s.status = pipeline.StatusSucceeded
		} else {
			s.outcomeSeq = s.append(ctx, actionlog.KindStepFailed, stepID, nil)
			s.status = pipeline.StatusFailed
		}
	default:
		s.status = pipeline.StatusNeedsReconciliation
	}
}

// play drives the crash/recovery state machine for this scenario and returns
// the final status and the observations the invariants are checked against.
func (s *xgateSoakScenario) play(t *testing.T, ctx context.Context) {
	t.Helper()
	const stepID = "fx-soak"
	delta, err := json.Marshal(map[string]any{"soakDone": true})
	require.NoError(t, err)

	s.append(ctx, actionlog.KindPipelineStarted, "", nil)

	// Phase 1: the first life, cut at the randomly chosen crash point.
	if s.cp != fixtures.CPBeforeIntent {
		s.intentSeq = s.append(ctx, actionlog.KindStepIntent, stepID, nil)
	}
	if s.cp != fixtures.CPBeforeIntent && s.cp != fixtures.CPAfterIntent {
		s.markCall(ctx)
		_, class := s.callWithRetry(ctx)
		switch class {
		case core.ClassPermanent:
			s.status = pipeline.StatusFailed
			if s.cp != fixtures.CPAfterCall {
				s.outcomeSeq = s.append(ctx, actionlog.KindStepFailed, stepID, nil)
			}
		case core.ClassAmbiguous:
			// INV-3: unknown outcome is never a failure and never blindly
			// retried — the intent stays open for reconciliation.
			s.status = pipeline.StatusNeedsReconciliation
		default:
			if s.cp != fixtures.CPAfterCall {
				s.outcomeSeq = s.append(ctx, actionlog.KindStepOutcome, stepID, delta)
				s.deltaRecorded = true
			}
			s.status = pipeline.StatusSucceeded
		}
	} else {
		// CP1/CP2: process died before the provider saw anything.
		s.status = pipeline.StatusPaused
	}

	// Phase 2: recovery. The replayer is the real fold; it must never call
	// the provider (INV-4), and it either completes, offers the first
	// unrecorded effect, or parks with NeedsReconciliationError.
	rp := replay.NewReplayer(s.log, func(id string) (*pipeline.PipelineDefinition, bool) {
		if id == s.def.ID {
			return &s.def, true
		}
		return nil, false
	})
	s.callsAtFold = s.provider.CallsFor(s.key)
	_, addr, foldErr := rp.Rebuild(ctx, s.runID(), s.def.ID)
	if foldErr != nil {
		_, parked := pipeline.AsNeedsReconciliation(foldErr)
		require.True(t, parked, "unexpected rebuild error in soak case %d: %v", s.i, foldErr)
		s.status = pipeline.StatusNeedsReconciliation
	}
	require.Equal(t, s.callsAtFold, s.provider.CallsFor(s.key),
		"the replay fold re-executed an effect (INV-4) in case %d", s.i)

	openIntent := s.intentSeq > 0 && s.outcomeSeq == 0
	if openIntent && s.class.ReconcilesOnUnknown() {
		// The status endpoint is the only way to resolve an unknown
		// outcome for reconcilable/irreversible effects (INV-3/INV-4).
		s.resolveOpenIntent(ctx, stepID, delta)
	} else if addr.Stage != "" && (s.intentSeq == 0 || s.class == pipeline.EffectRetrySafe) {
		// Two safe re-execution cases: CP1 left NO durable intent, so the
		// effect never happened and any class may run it (with a fresh
		// intent first); retry-safe effects may re-run with an open
		// intent. Reconcilable/irreversible with an open intent never do.
		if s.intentSeq == 0 {
			s.intentSeq = s.append(ctx, actionlog.KindStepIntent, stepID, nil)
		}
		s.markCall(ctx)
		_, class := s.callWithRetry(ctx)
		switch class {
		case core.ClassAmbiguous:
			// Even on a recovery attempt, an ambiguous outcome must be
			// reconciled rather than written off as a failure.
			s.status = pipeline.StatusNeedsReconciliation
			s.resolveOpenIntent(ctx, stepID, delta)
		case core.ClassPermanent:
			s.outcomeSeq = s.append(ctx, actionlog.KindStepFailed, stepID, nil)
			s.status = pipeline.StatusFailed
		default:
			s.outcomeSeq = s.append(ctx, actionlog.KindStepOutcome, stepID, delta)
			s.deltaRecorded = true
			s.status = pipeline.StatusSucceeded
		}
	}

	// Phase 3: final fold — the run is settled or explicitly parked, and
	// recorded outcomes are injected rather than re-executed.
	finalCalls := s.provider.CallsFor(s.key)
	rebuilt, finalAddr, foldErr := rp.Rebuild(ctx, s.runID(), s.def.ID)
	if foldErr != nil {
		_, parked := pipeline.AsNeedsReconciliation(foldErr)
		require.True(t, parked, "unexpected final rebuild error in case %d: %v", s.i, foldErr)
		s.status = pipeline.StatusNeedsReconciliation
	} else {
		require.Empty(t, finalAddr.Step, "a settled soak run must not offer a step for re-execution (INV-4)")
		var state map[string]any
		require.NoError(t, rebuilt.Read(func(m map[string]any) error {
			state = m
			return nil
		}))
		if s.deltaRecorded {
			require.Equal(t, true, state["soakDone"], "recorded outcome must be injected by the fold in case %d", s.i)
		}
	}
	require.Equal(t, finalCalls, s.provider.CallsFor(s.key),
		"the final fold re-executed an effect (INV-4) in case %d", s.i)
}

func TestGate_X_G5_ChaosSoak(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	rng := fixtures.SeededRNG(0x58474135) // "XGA5" — deterministic across CI runs
	const scenarios = 10_000

	faultSeen := map[fixtures.FaultMode]bool{}
	cpSeen := map[string]bool{}
	classSeen := map[pipeline.Effect]bool{}

	for i := 0; i < scenarios; i++ {
		fault := xgateSoakFaults[rng.Intn(len(xgateSoakFaults))]
		cp := xgateSoakCrashPoints[rng.Intn(len(xgateSoakCrashPoints))]
		class := xgateSoakClasses[rng.Intn(len(xgateSoakClasses))]
		visit := rng.Intn(3)
		faultSeen[fault] = true
		cpSeen[cp] = true
		classSeen[class] = true

		runID := fmt.Sprintf("xgate-soak-%05d", i)
		s := &xgateSoakScenario{
			i:     i,
			fault: fault,
			cp:    cp,
			class: class,
			key:   pipeline.IdempotencyKey(runID, "xgate-soak", "stage:soak", "fx-soak", visit),
			log:   actionlog.NewMemoryActionLog(),
			provider: fixtures.NewFakeProvider(fixtures.ScriptedResponse{
				Mode:   fault,
				Result: map[string]any{"effect": i},
			}),
			def: pipeline.PipelineDefinition{
				ID: "xgate-soak",
				Stages: []pipeline.Stage{{
					ID: "stage:soak",
					Steps: map[string]pipeline.Step{"fx-soak": {
						ID: "fx-soak", Effect: int(class),
						Action: func(ctx context.Context, pcxt *pipeline.PipelineContext, state map[string]any) (store.Mutator, error) {
							return store.SetValue("soakDone", true), nil
						},
					}},
				}},
			},
		}
		s.play(t, ctx)

		// INV-1: an effect never precedes a durable intent for its key.
		if s.provider.EffectCount(s.key) == 1 {
			require.NotZero(t, s.intentSeq, "effect without a durable intent in case %d", i)
			require.Greater(t, s.callSeq, s.intentSeq,
				"the provider call happened before the intent was durable in case %d", i)
		}

		// INV-2: at most one accepted effect per idempotency key, whatever
		// the fault/crash mix did to delivery attempts.
		for _, key := range s.provider.Keys() {
			require.LessOrEqual(t, s.provider.EffectCount(key), 1,
				"two effects for one key in case %d", i)
		}

		// INV-3: ambiguous faults never become a plain failure and never
		// trigger a blind retry storm.
		if fault == fixtures.FaultDropResponse || fault == fixtures.FaultTimeoutAfterSend {
			require.NotEqual(t, pipeline.StatusFailed, s.status,
				"ambiguous outcome treated as failure in case %d", i)
			require.LessOrEqual(t, s.provider.CallsFor(s.key), 3,
				"ambiguous outcome retried blindly in case %d (fault=%s cp=%s class=%d status=%s calls=%d)",
				i, fault, cp, class, s.status, s.provider.CallsFor(s.key))
		}

		// INV-4: a recorded outcome is never re-executed (checked again
		// after every fold inside play) and the run is never lost/stuck.
		require.Contains(t, map[string]bool{
			pipeline.StatusSucceeded:           true,
			pipeline.StatusFailed:              true,
			pipeline.StatusPaused:              true,
			pipeline.StatusNeedsReconciliation: true,
			pipeline.StatusNeedsAttention:      true,
		}, s.status, "run lost or stuck without a terminal/paused/needs-* state in case %d", i)
		entries, err := s.log.All(ctx, runID, 0)
		require.NoError(t, err)
		require.NotEmpty(t, entries, "run has no durable record in case %d", i)
	}

	for _, fault := range xgateSoakFaults {
		require.True(t, faultSeen[fault], "fault mode %q was not exercised", fault)
	}
	for _, cp := range xgateSoakCrashPoints {
		require.True(t, cpSeen[cp], "crash point %s was not exercised", cp)
	}
	for _, class := range xgateSoakClasses {
		require.True(t, classSeen[class], "effect class %s was not exercised", class)
	}

	elapsed := time.Since(start)
	t.Logf("X-G5 soak: %d scenarios, %s (%.1f µs/scenario); faults=%d crash points=%d classes=%d",
		scenarios, elapsed, float64(elapsed.Nanoseconds())/float64(scenarios)/1000,
		len(faultSeen), len(cpSeen), len(classSeen))
	require.Less(t, elapsed, 10*time.Second, "the soak must stay under ~10s")
}
