package fixtures

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sync"

	"github.com/asaidimu/go-anansi/v8/core/persistence/base"
	pevents "github.com/asaidimu/go-anansi/v8/core/persistence/events"
	"github.com/asaidimu/go-anansi/v8/core/persistence/persistence"
	"github.com/asaidimu/go-anansi/v8/core/query/native"
	"github.com/asaidimu/go-anansi/v8/sqlite/executor"
	sqlitequery "github.com/asaidimu/go-anansi/v8/sqlite/query"
	rootutils "github.com/asaidimu/go-anansi/v8/utils"
	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/store"
	_ "github.com/mattn/go-sqlite3"
	"go.uber.org/zap"
)

// durableLog opens a file-backed sqlite action log at path, the same shape
// examples/process-recovery uses. Crash gates build a NEW runtime over the
// SAME path after a simulated kill, so only data that reached the durable
// log survives — exactly the guarantee the effect-safety phases assert.
func durableLog(dbPath string) (*actionlog.AnansiStore, func(), error) {
	dsn := "file:" + dbPath + "?_busy_timeout=5000"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, nil, err
	}
	logger := zap.NewNop()
	exec, err := executor.NewSQLiteExecutor(db, logger)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	interactor, err := native.NewNativeInteractor(exec, sqlitequery.NewSQLiteFactory(nil), logger)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	bus, err := rootutils.NewInMemoryGoEventsBus("hermes-gates")
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	p, err := persistence.NewPersistence(interactor, pevents.NewGoEventsBusAdapter[base.PersistenceEvent](bus), logger, nil)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	log, err := actionlog.NewAnansiStore(context.Background(), p, "actionlog")
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	cleanup := func() { _ = db.Close() }
	return log, cleanup, nil
}

// OpenDurableLog opens (creating when absent) a durable sqlite-backed
// action log under a fresh temp directory. The returned closer drops the
// DB handle; the file itself survives until TempDir cleanup, so a second
// call with the same dir re-opens the same log.
func OpenDurableLog(dir string) (*actionlog.AnansiStore, func(), error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	return durableLog(filepath.Join(dir, "actionlog.db"))
}

// TempDir creates a fresh temp directory for one gate's durable state.
func TempDir(prefix string) (string, func(), error) {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	return dir, cleanup, nil
}

// ---------------------------------------------------------------------------
// Synthetic nodes
// ---------------------------------------------------------------------------

// fxRegistryOnce registers the synthetic node kinds the fuzzer and gates
// use. Kind names are prefixed "fx-" and config is a plain string map, so
// nothing here encodes a domain (spec §2: fixtures use synthetic names and
// plain integers).
var fxRegistryOnce sync.Once

// fxKinds lists every synthetic node kind registered by this package.
var fxKinds = []string{"fx-step", "fx-if"}

// RegisterSyntheticNodes installs the synthetic node kinds once. Safe to
// call from every gate.
func RegisterSyntheticNodes() {
	fxRegistryOnce.Do(func() {
		for _, kind := range fxKinds {
			nodekit.Register(nodekit.NodeDefinition{
				Kind:        kind,
				Label:       kind,
				Description: "synthetic fixture node",
				Type:        "executable",
				Effect:      nodekit.EffectPure,
				Run: func(ctx context.Context, nCtx nodekit.NodeRunContext) (store.Mutator, error) {
					return store.SetValue("fx."+nCtx.NodeID, nCtx.NodeID), nil
				},
			})
		}
	})
}

// FxKinds returns the synthetic node kinds available to generated graphs.
func FxKinds() []string { return append([]string(nil), fxKinds...) }

// BuildSimpleWorkflow assembles a hand-built single-pipeline workflow with
// one trigger and the given stages (the gate-facing convenience for
// pipelines that do not need the compiler).
func BuildSimpleWorkflow(workflowID, triggerID string, stages []pipeline.Stage) *pipeline.Workflow {
	def := pipeline.PipelineDefinition{
		ID:     triggerID,
		Label:  "fx pipeline " + triggerID,
		Stages: stages,
	}
	return &pipeline.Workflow{
		ID:    workflowID,
		Label: workflowID,
		Pipelines: map[string]pipeline.PipelineDefinition{
			triggerID: def,
		},
		Triggers: map[string]pipeline.WorkflowTrigger{
			triggerID: {ID: triggerID, Event: "__manual__"},
		},
	}
}
