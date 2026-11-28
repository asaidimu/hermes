package definitions

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/asaidimu/hermes/pkg/pipeline"
)

// StepRef is the read-only description of a compiled step handed to a dry-run
// runner or stand-in. The step's real Action is deliberately not reachable.
type StepRef struct {
	ID     string         `json:"id"`
	Kind   string         `json:"kind"`
	Effect int            `json:"effect"`
	Config map[string]any `json:"config"`
}

func (s StepRef) Clone() StepRef {
	s.Config = cloneConfig(s.Config)
	return s
}

// PureRunner executes a pure step for a dry run. Hosts supply it: the engine
// has no way to evaluate an arbitrary action safely.
type PureRunner func(ctx context.Context, step StepRef, state map[string]any) (map[string]any, error)

// StandIn substitutes an effectful step during a dry run. It receives only
// the step description and a state view; it cannot reach the real action.
type StandIn func(ctx context.Context, step StepRef, state map[string]any) (map[string]any, error)

// RecordKind distinguishes executed pure steps from declared stand-ins.
type RecordKind string

const (
	RecordPure    RecordKind = "pure"
	RecordStandIn RecordKind = "stand-in"
)

// EffectRecord is one line in the dry-run namespace. It holds the returned
// state delta; no external effect is performed to produce it.
type EffectRecord struct {
	Namespace  string         `json:"namespace"`
	StepID     string         `json:"stepId"`
	Kind       RecordKind     `json:"kind"`
	StateDelta map[string]any `json:"stateDelta"`
}

func (r EffectRecord) Clone() EffectRecord {
	r.StateDelta = cloneConfig(r.StateDelta)
	return r
}

// Recorder receives dry-run records. It is separate from the normal action
// log by construction: callers pass a DryRunLog, not the run's log.
type Recorder interface {
	Record(ctx context.Context, namespace string, record EffectRecord) error
}

// DryRunLog is a self-contained recorder for simulated runs. Its namespace is
// distinct from the normal run namespace, so simulated entries cannot appear
// in normal run listings.
type DryRunLog struct {
	mu        sync.RWMutex
	namespace string
	records   []EffectRecord
}

func NewDryRunLog(namespace string) *DryRunLog {
	return &DryRunLog{namespace: namespace}
}

func (l *DryRunLog) Namespace() string {
	if l == nil {
		return ""
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.namespace
}

func (l *DryRunLog) Record(_ context.Context, namespace string, record EffectRecord) error {
	if l == nil {
		return fmt.Errorf("dry run: nil recorder")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if namespace != l.namespace {
		return fmt.Errorf("dry run: record namespace %q does not match %q", namespace, l.namespace)
	}
	record.Namespace = namespace
	l.records = append(l.records, record.Clone())
	return nil
}

// Entries returns the recorded entries in execution order.
func (l *DryRunLog) Entries() []EffectRecord {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]EffectRecord, len(l.records))
	for i, r := range l.records {
		out[i] = r.Clone()
	}
	return out
}

// Plan is a compiled workflow flattened into the steps a dry run will walk,
// with a declared stand-in for every effectful step.
type Plan struct {
	Namespace string             `json:"namespace"`
	Steps     []StepRef          `json:"steps"`
	StandIns  map[string]StandIn `json:"-"`
}

// PlanFromWorkflow builds a dry-run plan from a compiled workflow. Pure steps
// are executed by the supplied PureRunner; effectful and unclassified steps
// must have a declared stand-in or simulation fails closed.
func PlanFromWorkflow(wf *pipeline.Workflow, runID string, standIns map[string]StandIn) (Plan, error) {
	if wf == nil {
		return Plan{}, fmt.Errorf("dry run: nil workflow")
	}
	plan := Plan{
		Namespace: "dryrun:" + runID,
		StandIns:  map[string]StandIn{},
	}
	for name, fn := range standIns {
		if fn != nil {
			plan.StandIns[name] = fn
		}
	}
	pipelines := make([]string, 0, len(wf.Pipelines))
	for id := range wf.Pipelines {
		pipelines = append(pipelines, id)
	}
	sort.Strings(pipelines)
	for _, id := range pipelines {
		collectSteps(wf.Pipelines[id].Stages, &plan.Steps)
	}
	return plan, nil
}

func collectSteps(stages []pipeline.Stage, out *[]StepRef) {
	for _, stage := range stages {
		ids := make([]string, 0, len(stage.Steps))
		for id := range stage.Steps {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			step := stage.Steps[id]
			*out = append(*out, StepRef{
				ID:     id,
				Kind:   step.NodeKind,
				Effect: step.Effect,
				Config: cloneConfig(stage.Config),
			})
		}
		for _, child := range stage.Pipelines {
			collectSteps(child.Stages, out)
		}
		// DynamicPipelines is intentionally not invoked: a dry run must not
		// read live state to invent steps outside this plan.
	}
}

// SimulateOptions supplies the pure runner, an optional recorder and the
// initial state view.
type SimulateOptions struct {
	Pure         PureRunner
	Recorder     Recorder
	InitialState map[string]any
}

// Result is the outcome of a dry run: the projected state, the records in the
// separate namespace and that namespace's name.
type Result struct {
	Namespace string         `json:"namespace"`
	State     map[string]any `json:"state"`
	Records   []EffectRecord `json:"records"`
}

// Simulate walks the plan without invoking any real step Action. Pure steps go
// through opts.Pure; every other step goes through its declared stand-in.
func (p Plan) Simulate(ctx context.Context, opts SimulateOptions) (*Result, error) {
	state := cloneConfig(opts.InitialState)
	if state == nil {
		state = map[string]any{}
	}
	result := &Result{
		Namespace: p.Namespace,
		State:     state,
		Records:   []EffectRecord{},
	}
	for _, step := range p.Steps {
		var (
			delta map[string]any
			err   error
			kind  RecordKind
		)
		if step.Effect == int(pipeline.EffectPure) {
			kind = RecordPure
			if opts.Pure == nil {
				return nil, fmt.Errorf("%w: step %s", ErrPureRunnerRequired, step.ID)
			}
			delta, err = opts.Pure(ctx, step.Clone(), state)
		} else {
			kind = RecordStandIn
			fn := p.StandIns[step.ID]
			if fn == nil {
				return nil, fmt.Errorf("%w: step %s", ErrStandInRequired, step.ID)
			}
			delta, err = fn(ctx, step.Clone(), state)
		}
		if err != nil {
			return nil, fmt.Errorf("dry run step %s: %w", step.ID, err)
		}
		for key, value := range delta {
			result.State[key] = cloneValue(value)
		}
		record := EffectRecord{
			Namespace:  p.Namespace,
			StepID:     step.ID,
			Kind:       kind,
			StateDelta: cloneConfig(delta),
		}
		result.Records = append(result.Records, record.Clone())
		if opts.Recorder != nil {
			if err := opts.Recorder.Record(ctx, p.Namespace, record); err != nil {
				return nil, fmt.Errorf("dry run record for step %s: %w", step.ID, err)
			}
		}
	}
	return result, nil
}

// IsDryRunNamespace reports whether name belongs to the simulated namespace.
func IsDryRunNamespace(name string) bool { return strings.HasPrefix(name, "dryrun:") }
