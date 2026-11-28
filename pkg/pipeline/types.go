package pipeline

import (
	"context"
	"encoding/json"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/store"

	"go.uber.org/zap"
)

// PipelineContext provides execution metadata to running steps.
//
// 20261003 refactor (plan R.3): was an interface with exactly one
// implementation; the concrete struct is now the type nodekit and the
// replayer construct and hand to step actions.
type PipelineContext struct {
	runID            string
	pipelineID       string
	stageID          string
	stepID           string
	path             events.EventPath
	logger           *zap.SugaredLogger
	resourceResolver func(key string) (any, bool)
	runEnv           map[string]any
	secretLookup     func(key string) (any, bool)
	// idempotencyKey (spec P1-G3) is set for effectful steps before the
	// action runs: the deterministic, visit-aware key under which the
	// effect is bracketed in the log and deduplicated at providers.
	idempotencyKey string
	// actionLog exposes the run's log read-only (by contract) to step
	// actions that need to observe their own bracket (spy nodes, gates).
	actionLog actionlog.Store
	// childLauncher is the host-supplied dynamic child-run seam (PE-G6).
	childLauncher ChildRunLauncher
}

func (c *PipelineContext) RunID() string              { return c.runID }
func (c *PipelineContext) PipelineID() string         { return c.pipelineID }
func (c *PipelineContext) StageID() string            { return c.stageID }
func (c *PipelineContext) StepID() string             { return c.stepID }
func (c *PipelineContext) Path() events.EventPath     { return c.path }
func (c *PipelineContext) Logger() *zap.SugaredLogger { return c.logger }

// IdempotencyKey returns the deterministic key assigned to this effectful
// step visit (spec P1-G3): f(run, pipeline, stage, step, visit). Empty for
// pure steps and replay contexts.
func (c *PipelineContext) IdempotencyKey() string { return c.idempotencyKey }

// ActionLog returns the run's action log — a read-only view by contract:
// step actions may inspect entries (their own bracket, prior outcomes) but
// must not append. Nil when logging is disabled.
func (c *PipelineContext) ActionLog() actionlog.Store { return c.actionLog }

// ChildRuns returns the configured dynamic child-run launcher, or nil when
// the host has not supplied one (spec PE-G6).
func (c *PipelineContext) ChildRuns() ChildRunLauncher { return c.childLauncher }

func (c *PipelineContext) ResolveResource(key string) (any, bool) {
	if c.resourceResolver != nil {
		return c.resourceResolver(key)
	}
	return nil, false
}

func (c *PipelineContext) Env() map[string]any { return c.runEnv }

func (c *PipelineContext) ResolveSecret(key string) (any, bool) {
	if c.secretLookup == nil {
		return nil, false
	}
	return c.secretLookup(key)
}

// WithRunEnv attaches the run's environment layers to a context built by
// NewPipelineContext.
func WithRunEnv(env map[string]any) func(*PipelineContext) {
	return func(c *PipelineContext) { c.runEnv = env }
}

// WithSecretLookup attaches the run's credential lookup to a context built by
// NewPipelineContext.
func WithSecretLookup(lookup func(key string) (any, bool)) func(*PipelineContext) {
	return func(c *PipelineContext) { c.secretLookup = lookup }
}

// WithResourceResolver attaches a run-scoped resource resolver to a context
// built by NewPipelineContext. The runtime (pkg/runtime) uses this to inject
// initialized resource handles into steps that declare resource dependencies.
func WithResourceResolver(resolver func(key string) (any, bool)) func(*PipelineContext) {
	return func(c *PipelineContext) {
		c.resourceResolver = resolver
	}
}

// WithIdempotencyKey attaches the effectful step's deterministic key
// (spec P1-G3) so node code reads it through PipelineContext.IdempotencyKey.
func WithIdempotencyKey(key string) func(*PipelineContext) {
	return func(c *PipelineContext) { c.idempotencyKey = key }
}

// WithActionLog exposes the run's log to the step action (read-only by
// contract; see PipelineContext.ActionLog).
func WithActionLog(log actionlog.Store) func(*PipelineContext) {
	return func(c *PipelineContext) { c.actionLog = log }
}

// WithChildLauncher attaches the host-supplied dynamic child-run seam to a
// step context (spec PE-G6).
func WithChildLauncher(l ChildRunLauncher) func(*PipelineContext) {
	return func(c *PipelineContext) { c.childLauncher = l }
}

func NewPipelineContext(runID, pipelineID, stageID, stepID string, path events.EventPath, logger *zap.SugaredLogger, opts ...func(*PipelineContext)) *PipelineContext {
	c := &PipelineContext{
		runID:      runID,
		pipelineID: pipelineID,
		stageID:    stageID,
		stepID:     stepID,
		path:       path,
		logger:     logger,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// NewReplayContext creates a minimal PipelineContext suitable for replay.
// During replay, steps only need to compute their mutator — they don't
// need event bus, logger, or resource resolution. All optional methods
// return safe defaults.
func NewReplayContext() *PipelineContext {
	return &PipelineContext{
		logger: zap.NewNop().Sugar(),
	}
}

// EffectStandIn replaces an effectful step's action during a dry run
// (spec PD-G6). It receives the same read-only state view and returns a
// mutator, but must not touch external systems.
type EffectStandIn func(ctx context.Context, pcxt *PipelineContext, state map[string]any) (store.Mutator, error)

// ChildRunLauncher starts a dynamic child run from a step (spec PE-G6).
// Implementations live above the engine: they decide which definition to
// run, enforce depth/count limits through meters, and record lineage.
type ChildRunLauncher interface {
	Launch(ctx context.Context, parent *PipelineContext, def PipelineDefinition) (PipelineRunResult, error)
}

// ChildRunLauncherFunc adapts a function to ChildRunLauncher.
type ChildRunLauncherFunc func(ctx context.Context, parent *PipelineContext, def PipelineDefinition) (PipelineRunResult, error)

func (f ChildRunLauncherFunc) Launch(ctx context.Context, parent *PipelineContext, def PipelineDefinition) (PipelineRunResult, error) {
	return f(ctx, parent, def)
}

// StepAction executes user logic against a read-only view of the run state
// and returns a mutator to commit. Mutate the passed map only via the
// returned mutator.
type StepAction func(ctx context.Context, pcxt *PipelineContext, state map[string]any) (store.Mutator, error)

// Step represents a single concurrent unit of execution within a Stage.
type Step struct {
	ID      string
	Label   string
	Timeout time.Duration
	Retries int
	Action  StepAction
	// NodeKind names the registered node kind this step was built from
	// (empty for hand-built steps). The recovery manager uses it to find
	// the node's reconciler for an open intent (spec P1-G8).
	NodeKind string
	// Effect classifies this step for event-sourced replay purposes.
	// EffectSideEffecting steps have their outcomes recorded in the action
	// log; EffectPure steps are re-executed on replay. Set by
	// nodekit.BuildStep from the node definition's classification.
	// A zero value (EffectUnspecified) means "unknown" — the step is
	// treated conservatively as effectful for safety.
	Effect int
}

// RoutingKind discriminates a RoutingInstruction (R.2: ONE canonical form —
// the former interface + five marker structs collapsed into a tagged struct;
// the kind switch in evaluateInstruction was already the interpreter).
type RoutingKind int

const (
	// RouteNone is the zero value: "no instruction". A stage router
	// returning the zero struct means "advance"; a node RouterFunc
	// returning it means "follow the default edge" — exactly what a nil
	// interface meant before the tagged struct.
	RouteNone RoutingKind = iota
	RouteAdvance
	RouteTerminate
	RouteJump
	RouteJumpTo
	RoutePause
)

// RoutingInstruction defines state transitions after stage completion.
// Zero value is RouteNone ("no instruction"), never a valid decision by
// itself; constructors below set the kind explicitly.
type RoutingInstruction struct {
	Kind    RoutingKind
	StageID string       // Jump target / explicit pause resume stage
	Address EntryAddress // JumpTo

	// Pause-only fields.
	Timeout       time.Duration
	Persist       bool
	WaitForEvent  string   // single event (backward compat)
	WaitForEvents []string // multiple events to wait for
	WaitMode      string   // "any" (default) or "all"
	Cron          string   // cron expression for auto-resume (e.g. "@every 5m")
	// TimeoutResumeStage (spec P0-G3): the stage an explicit
	// pause-with-branches resumes at when the wait TIMED OUT (distinct
	// from the event-resume stage). Empty: timeout falls back to StageID.
	TimeoutResumeStage string
	// CronOutcome (spec P0-G3): which branch a cron auto-resume follows —
	// "onResume" (default), "onTimeout". Read by bounded nodes that
	// declare both branch handles.
	CronOutcome string
}

func Advance() RoutingInstruction   { return RoutingInstruction{Kind: RouteAdvance} }
func Terminate() RoutingInstruction { return RoutingInstruction{Kind: RouteTerminate} }
func Jump(stageID string) RoutingInstruction {
	return RoutingInstruction{Kind: RouteJump, StageID: stageID}
}
func JumpTo(addr EntryAddress) RoutingInstruction {
	return RoutingInstruction{Kind: RouteJumpTo, Address: addr}
}
func Pause(stageID string, timeout time.Duration) RoutingInstruction {
	return RoutingInstruction{Kind: RoutePause, StageID: stageID, Timeout: timeout, Persist: true}
}

// PauseForEvent returns a RoutingInstruction that waits for a specific event type.
func PauseForEvent(eventType string, timeout time.Duration) RoutingInstruction {
	return RoutingInstruction{Kind: RoutePause, Timeout: timeout, Persist: true, WaitForEvent: eventType}
}

// PauseForEvents returns a RoutingInstruction that waits for multiple event types.
// mode should be "any" (resume when any event arrives) or "all" (resume when all arrive).
func PauseForEvents(events []string, mode string, timeout time.Duration) RoutingInstruction {
	if mode == "" {
		mode = "any"
	}
	return RoutingInstruction{Kind: RoutePause, Timeout: timeout, Persist: true, WaitForEvents: events, WaitMode: mode}
}

// PauseForCron returns a RoutingInstruction that auto-resumes after a cron delay.
// The cron expression supports "@every 5m", "30 9 * * *", etc.
func PauseForCron(eventType string, cron string) RoutingInstruction {
	return RoutingInstruction{Kind: RoutePause, Persist: true, WaitForEvent: eventType, Cron: cron}
}

// StepStageRouter evaluates routing instructions based on a state snapshot
// taken after stage steps complete.
type StepStageRouter func(ctx context.Context, state map[string]any, st store.Store) (RoutingInstruction, error)

// PipelineStageRouter evaluates routing instructions after subpipelines settle.
type PipelineStageRouter func(ctx context.Context, state map[string]any, results []PipelineRunResult, st store.Store) (RoutingInstruction, error)

// Stage represents a sequential step/subpipeline block within a Pipeline.
//
// Immutability contract: once a Stage is compiled (e.g. returned from the
// distribute node's DynamicPipelines fan-out in pkg/nodekit/build.go), the
// engine treats it — and everything it transitively owns (the Steps map,
// Router/PipelinesRouter closures, nested Pipelines) — as read-only for the
// rest of that run. Concurrent children of a distribute/fork are handed
// shallow copies of the SAME underlying Stage values (see
// #review-20260910-018): this is safe only because nothing writes into a
// Stage's fields, its Steps map, or values captured by its closures at
// runtime. context.go's DynamicPipelines patch path mutates a
// per-iteration struct copy, never the shared original. Any new code that
// writes to a Stage or its Steps map after compilation turns concurrent
// distribute/fork children into a data race — build a fresh Stage (or a
// real deep clone) instead of mutating a shared one.
type Stage struct {
	ID              string
	Label           string
	Timeout         time.Duration
	Steps           map[string]Step
	Router          StepStageRouter
	Pipelines       []PipelineDefinition
	PipelinesRouter PipelineStageRouter
	Config          map[string]any
	// DynamicPipelines generates sub-pipelines at runtime from the current state.
	// Used by distribute (parallel for-each): each array element becomes a
	// sub-pipeline. If set, Pipelines is ignored and DynamicPipelines is called
	// during execution to produce the sub-pipeline list.
	DynamicPipelines func(state map[string]any) []PipelineDefinition
}

// PipelineDefinition declares the static DAG/pipeline structure.
type PipelineDefinition struct {
	ID     string
	Label  string
	Stages []Stage
}

// PipelineRunResult represents the terminal or paused state of a pipeline execution.
type PipelineRunResult struct {
	Status        string              `json:"status"` // "succeeded" | "paused" | "failed" | "aborted"
	RunID         string              `json:"runId"`
	PipelineID    string              `json:"pipelineId"`
	FinalState    map[string]any      `json:"-"`
	Checkpoint    *PipelineCheckpoint `json:"checkpoint,omitempty"`
	WaitForEvent  string              `json:"waitForEvent,omitempty"`  // single event (backward compat)
	WaitForEvents []string            `json:"waitForEvents,omitempty"` // multiple events
	WaitMode      string              `json:"waitMode,omitempty"`      // "any" or "all"
	Error         error               `json:"error,omitempty"`
}

// 20261003 refactor (plan R.3): the former RunContext interface is deleted —
// it had exactly one implementation. *RunContextImpl is the concrete run
// context; registry.ActiveRun and tests already referenced it directly.

// Effect classifies whether a node's execution has real-world consequences
// (or other non-deterministic behavior) that must be durably recorded rather
// than safely re-derived by re-running the node, versus being a pure,
// deterministic function of its inputs that's safe to re-execute freely.
//
// This classification exists to support event-sourced recovery: a run can be
// reconstructed by replaying its pipeline definition, re-executing every
// EffectPure step fresh, while effectful steps have their prior outcome
// injected from a durable record instead of being re-run. See
// EXECUTION_ENGINE_REDESIGN_V2.md §2 for the full design this supports.
//
// The zero value, EffectUnspecified, is deliberately invalid — nodekit
// Register panics if a node is registered without an explicit
// classification. There is no default in either direction: assuming Pure is
// unsafe (a side-effecting node could be silently re-executed on replay,
// duplicating a real-world action like an HTTP call), and silently assuming
// SideEffecting for everything defeats the purpose of classifying at all
// (nothing would ever be cheaply re-derivable). Node authors must decide,
// and the registry enforces that they did.
//
// 20261003 refactor (plan D.4): the canonical enum lives here — pipeline
// reads Step.Effect and nodekit authors it — and the pkg/effect
// import-cycle workaround is deleted.
//
// Effect-safety taxonomy (spec P1-G7): the four classes are Pure,
// RetrySafe, Reconcilable and Irreversible. Every effectful step writes a
// durable step_intent before acting and a step_outcome once its outcome is
// definitively known; the classes differ in what happens when the outcome
// is UNKNOWN (crash between intent and outcome, or an ambiguous error):
//
//   - EffectRetrySafe: non-deterministic but re-performable (time, random
//     values, best-effort notifications). Unknown outcome is retried under
//     the same idempotency key.
//   - EffectReconcilable: the provider offers a status query; an unknown
//     outcome parks the run as needs-reconciliation until the reconciler
//     answers (INV-3).
//   - EffectIrreversible: never re-sent once an intent exists, whatever
//     the provider offers; an unknown outcome parks for an operator.
//
// EffectSideEffecting is the legacy spelling of EffectReconcilable kept for
// source compatibility with pre-taxonomy node registrations.
type Effect int

const (
	// EffectUnspecified is the zero value. Never a valid classification for
	// a registered node — Register rejects it.
	EffectUnspecified Effect = iota

	// EffectPure marks a node as a deterministic function of its config and
	// state, with no observable effect outside the pipeline run. Safe to
	// re-execute on replay/recovery; its outcome is never durably recorded.
	EffectPure

	// EffectReconcilable marks an effect whose provider can be queried for
	// the status of an accepted request. Unknown outcomes park the run for
	// reconciliation; a definitive answer resumes or fails it.
	EffectReconcilable Effect = 2

	// EffectSideEffecting is the legacy (pre-P1-G7) spelling of
	// EffectReconcilable: effectful, intent-bracketed, reconciled on
	// unknown outcomes. Kept at the same integer value so hand-built
	// steps that spell the class as a raw int keep their meaning.
	EffectSideEffecting = EffectReconcilable

	// EffectRetrySafe marks an effect that is non-deterministic but safe to
	// repeat under the same idempotency key (or that provably did not land).
	EffectRetrySafe Effect = 3

	// EffectIrreversible marks an effect that must never be re-sent once its
	// intent is recorded, regardless of what the provider reports. Unknown
	// outcomes park the run for an operator.
	EffectIrreversible Effect = 4
)

// String returns a human-readable name, used in panic/error messages and in
// the registry's JSON representation (Effect is exposed to registry
// consumers, e.g. the visual editor, as this string via its json tag).
// The legacy spelling "SideEffecting" is returned for EffectReconcilable so
// pre-taxonomy serialized definitions round-trip unchanged.
func (e Effect) String() string {
	switch e {
	case EffectPure:
		return "Pure"
	case EffectSideEffecting:
		return "SideEffecting"
	case EffectRetrySafe:
		return "RetrySafe"
	case EffectIrreversible:
		return "Irreversible"
	default:
		return "Unspecified"
	}
}

// Valid reports whether e is a real classification (not the zero value, and
// not an out-of-range value).
func (e Effect) Valid() bool {
	return e == EffectPure || e == EffectReconcilable || e == EffectRetrySafe || e == EffectIrreversible
}

// IsEffectful reports whether steps of this class are effect-bracketed:
// they write a step_intent before acting and a step_outcome when their
// outcome is known. Pure and Unspecified steps write neither.
func (e Effect) IsEffectful() bool {
	return e.Valid() && e != EffectPure
}

// ReconcilesOnUnknown reports whether an unknown outcome must park the run
// for reconciliation instead of being retried (INV-3).
func (e Effect) ReconcilesOnUnknown() bool {
	return e == EffectReconcilable || e == EffectIrreversible
}

// MarshalJSON renders Effect as its string name, so serialized node
// definitions expose a stable, readable value ("Pure" / "SideEffecting" /
// "Reconcilable" / "RetrySafe" / "Irreversible") rather than a bare integer
// that would be meaningless to consumers and would silently renumber if
// constants are ever reordered.
func (e Effect) MarshalJSON() ([]byte, error) {
	return []byte(`"` + e.String() + `"`), nil
}

// UnmarshalJSON accepts every historical and current class name; the legacy
// "SideEffecting" maps to EffectReconcilable.
func (e *Effect) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	switch s {
	case "Pure":
		*e = EffectPure
	case "SideEffecting", "Reconcilable":
		*e = EffectReconcilable
	case "RetrySafe":
		*e = EffectRetrySafe
	case "Irreversible":
		*e = EffectIrreversible
	default:
		*e = EffectUnspecified
	}
	return nil
}
