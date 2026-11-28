package definitions

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/pipeline"
)

// CompileFunc turns a stored definition into a runnable workflow. Hosts may
// replace the default compiler entry point with their own build pipeline.
type CompileFunc func(ctx context.Context, d *Definition) (*pipeline.Workflow, error)

// DefaultCompile uses the engine compiler on the stored graph.
func DefaultCompile(_ context.Context, d *Definition) (*pipeline.Workflow, error) {
	if d == nil {
		return nil, ErrUnknownVersion
	}
	nodes, edges := ToCompiler(d.Graph)
	wf, err := compiler.Compile(nodes, edges, nil)
	if err != nil {
		return nil, err
	}
	// compiler.Compile assigns a fresh random id. A stored definition must
	// compile to the SAME workflow id across boots or a paused run cannot
	// re-bind after recovery; the content version is that stable identity.
	wf.ID = d.Identity.VersionID
	return wf, nil
}

// Resolver is the read-only seam handed to boot recovery. Recovery can ask
// whether the definition a paused run needs is present without owning a
// Manager reference.
type Resolver interface {
	Workflow(versionID string) (*pipeline.Workflow, bool)
	Definition(versionID string) (*Definition, bool)
}

// Manager owns registered definitions, their compiled workflows and the
// run-to-version pins that keep older versions live.
type Manager struct {
	mu         sync.RWMutex
	store      Store
	admission  *Admission
	lifecycle  *Lifecycle
	compile    CompileFunc
	defs       map[string]*Definition
	workflows  map[string]*pipeline.Workflow
	pins       map[string]string
	versionSeq map[string][]string
}

// ManagerOptions configures a Manager. Nil fields get neutral defaults: a
// zero-validator admission with default limits, unbounded lifecycle and the
// engine compiler.
type ManagerOptions struct {
	Store     Store
	Admission *Admission
	Lifecycle *Lifecycle
	Compile   CompileFunc
}

func NewManager(opts ManagerOptions) *Manager {
	if opts.Admission == nil {
		limits := DefaultLimits()
		opts.Admission = &Admission{Limits: limits}
	}
	if opts.Lifecycle == nil {
		opts.Lifecycle = NewLifecycle(0)
	}
	if opts.Compile == nil {
		opts.Compile = DefaultCompile
	}
	return &Manager{
		store:      opts.Store,
		admission:  opts.Admission,
		lifecycle:  opts.Lifecycle,
		compile:    opts.Compile,
		defs:       map[string]*Definition{},
		workflows:  map[string]*pipeline.Workflow{},
		pins:       map[string]string{},
		versionSeq: map[string][]string{},
	}
}

// Register validates, persists and compiles a definition version. It is
// idempotent for an identical version and refuses a changed version via Store.
func (m *Manager) Register(ctx context.Context, d *Definition) error {
	return m.register(ctx, d, true)
}

func (m *Manager) register(ctx context.Context, d *Definition, persist bool) error {
	if d == nil {
		return ErrUnknownVersion
	}
	stored := d.Clone()
	id, err := ContentID(stored.Graph)
	if err != nil {
		return err
	}
	if stored.Identity.BaseID != "" && stored.Identity.BaseID != id.BaseID {
		return fmt.Errorf("%w: base id", ErrIdentityMismatch)
	}
	if stored.Identity.VersionID != "" && stored.Identity.VersionID != id.VersionID {
		return fmt.Errorf("%w: version id", ErrIdentityMismatch)
	}
	stored.Identity = id
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = time.Now().UTC()
	}

	if violations := m.admission.Validate(ctx, stored.Graph); len(violations) > 0 {
		return &AdmissionError{Violations: violations}
	}

	if persist && m.store != nil && m.store.Enabled() {
		if err := m.store.Put(ctx, stored); err != nil {
			return err
		}
	}

	wf, err := m.compile(ctx, stored)
	if err != nil {
		return fmt.Errorf("compile definition %s: %w", id.VersionID, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.defs[id.VersionID]; exists {
		return nil
	}
	m.defs[id.VersionID] = stored
	m.workflows[id.VersionID] = wf
	seq := m.versionSeq[id.BaseID]
	if !contains(seq, id.VersionID) {
		m.versionSeq[id.BaseID] = append(seq, id.VersionID)
	}
	return nil
}

func contains(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

// Definition returns a deep copy of a stored definition.
func (m *Manager) Definition(versionID string) (*Definition, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.defs[versionID]
	if !ok {
		return nil, false
	}
	return d.Clone(), true
}

// Workflow returns the compiled workflow for a version.
func (m *Manager) Workflow(versionID string) (*pipeline.Workflow, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	wf, ok := m.workflows[versionID]
	return wf, ok
}

// Versions returns the registered versions of a base ID in registration
// order (oldest first).
func (m *Manager) Versions(baseID string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]string(nil), m.versionSeq[baseID]...)
}

// Pin binds a run to a version, keeping that version registered until the run
// reaches a terminal state via Complete.
func (m *Manager) Pin(runID, versionID string) error {
	m.mu.RLock()
	_, ok := m.defs[versionID]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownVersion, versionID)
	}
	if err := m.lifecycle.Acquire(versionID, runID); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if bound, exists := m.pins[runID]; exists && bound != versionID {
		return ErrRunAlreadyBound
	}
	m.pins[runID] = versionID
	return nil
}

// Complete marks a pinned run terminal and releases its version if it was the
// last live run on that version.
func (m *Manager) Complete(runID string) bool {
	m.mu.Lock()
	_, ok := m.pins[runID]
	if ok {
		delete(m.pins, runID)
	}
	m.mu.Unlock()
	if !ok {
		return false
	}
	m.lifecycle.Terminal(runID)
	return true
}

// Resolve selects the workflow for a run: its pinned version when one exists,
// otherwise the newest registered version of baseID.
func (m *Manager) Resolve(runID, baseID string) (*pipeline.Workflow, bool) {
	m.mu.RLock()
	versionID := m.pins[runID]
	if versionID == "" {
		seq := m.versionSeq[baseID]
		if len(seq) > 0 {
			versionID = seq[len(seq)-1]
		}
	} else if d, ok := m.defs[versionID]; ok && d.Identity.BaseID != baseID {
		versionID = ""
		seq := m.versionSeq[baseID]
		if len(seq) > 0 {
			versionID = seq[len(seq)-1]
		}
	}
	wf, ok := m.workflows[versionID]
	m.mu.RUnlock()
	return wf, ok
}

// BootOptions controls the simulated boot sequence. Recover is invoked only
// after stored definitions have been enumerated, validated and registered; it
// receives a resolver and reports runs whose definition is unavailable.
type BootOptions struct {
	StoreEnabled bool
	Recover      func(ctx context.Context, resolver Resolver) ([]string, error)
}

// BootReport is the ordered record of a boot sequence.
type BootReport struct {
	Registered []string `json:"registered"`
	Orphans    []string `json:"orphans"`
	Events     []string `json:"events"`
}

// Boot re-registers every stored definition before invoking recovery. With the
// store disabled it registers nothing, so recovery sees no definitions and any
// paused run is reported orphaned.
func (m *Manager) Boot(ctx context.Context, opts BootOptions) (BootReport, error) {
	report := BootReport{Registered: []string{}, Orphans: []string{}, Events: []string{}}
	m.mu.Lock()
	m.defs = map[string]*Definition{}
	m.workflows = map[string]*pipeline.Workflow{}
	m.pins = map[string]string{}
	m.versionSeq = map[string][]string{}
	m.mu.Unlock()

	storeOn := opts.StoreEnabled && m.store != nil && m.store.Enabled()
	if storeOn {
		stored, err := m.store.List(ctx)
		if err != nil {
			return report, err
		}
		sort.Slice(stored, func(i, j int) bool {
			return stored[i].Identity.VersionID < stored[j].Identity.VersionID
		})
		for _, d := range stored {
			if err := m.register(ctx, d, false); err != nil {
				return report, err
			}
			report.Registered = append(report.Registered, d.Identity.VersionID)
			report.Events = append(report.Events, "register:"+d.Identity.VersionID)
		}
	}
	report.Events = append(report.Events, "recover")

	if opts.Recover != nil {
		orphans, err := opts.Recover(ctx, m)
		if err != nil {
			return report, err
		}
		report.Orphans = append(report.Orphans, orphans...)
	}
	return report, nil
}
