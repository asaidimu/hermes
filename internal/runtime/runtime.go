// @note #no-production-grade-persistent-s-a8ee856c observation P1 #review,#production-readiness,#persistence,#ha : No production-grade persistent store or HA story ships by default
// @author hermes-review
//
// store.Store defaults to store.NewMemoryStore for every run
// (newStore/storeFactory). The action log defaults to an in-memory
// implementation too (actionlog.NewMemoryActionLog is used throughout the
// tests and examples); no persistent event bus ships. Net effect: a single
// process crash loses every paused run and in-memory action log entry
// unless the embedding host has independently wired a persistent Store +
// ActionLog — none of which hermes ships an implementation of (no
// Postgres/SQLite-backed Store, no clustering/leader-election for running
// more than one runtime instance against the same workflows). This is the
// single biggest gap versus a tool like n8n, which persists executions and
// credentials in Postgres/SQLite out of the box and supports queue-mode
// HA. Until hermes ships at least one real persistent Store
// implementation, it should be described as an embeddable in-memory
// engine with pluggable persistence hooks, not as production-ready
// workflow infrastructure on its own.
//
// 20261003 refactor note (plan D.1): Options.StoreLoader and
// newStoreForID — the "recover a run's store by id" hook that participated
// in no recovery path (zero callers; the only "call site" was its own
// wiring) — were deleted under the delete policy. Restart recovery returns
// in Phase 5 (S.3) as ONE startup-rebuild procedure off the action log.

// Package runtime ports the TS WorkflowRuntime (utils/src/runtime/runtime/
// runtime.ts) and WorkflowsEngine orchestration (utils/src/workflows/engine.ts):
// a bus-driven orchestrator that dispatches trigger events to registered
// workflows, spawns per-run stores, initializes resource services, records
// timelines, and tracks run outcomes.
package runtime

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asaidimu/hermes/pkg/backoff"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/extension"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/scheduler"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/pkg/timeline"

	"go.uber.org/zap"
)

// 20261003 refactor (plan R.3): the former SecretProvider interface had zero
// implementations in the tree — hosts back the two operations with plain
// funcs on Options instead:
//
//   - SecretGet resolves a secret by key (nil, false) when unknown. Values
//     are consumed in-process by steps and must never be persisted or logged.
//   - SecretHas reports whether a key is resolvable WITHOUT reading its
//     value; used for pre-flight validation at workflow registration time.

// Event names used by the runtime (mirror the TS constants).
const (
	ManualEvent = "__manual__"
	AbortEvent  = "run:abort"
)

// ResumeAuthorizer decides whether actor may resume runID (spec P4-G6).
// rule is recorded verbatim on the refusal; allow=false refuses the resume
// before any paused state is consumed.
type ResumeAuthorizer func(ctx context.Context, runID, actor string) (allow bool, rule, reason string)

// Options configures a WorkflowRuntime.
type Options struct {
	// Bus is the root event bus. Subscribers (including callers) see all
	// pipeline/run events emitted during execution. When nil, the runtime
	// creates an isolated in-memory bus.
	Bus *events.MemoryScopedBus
	// StoreFactory mints a brand-new store per run. The returned store's ID()
	// becomes the run identifier: a run IS its state document, and creating
	// that document creates the run's identity (a system-minted UUIDv7). When
	// nil, a bare store.NewMemoryStore is used for every run.
	StoreFactory func() (store.Store, error)
	// SecretGet resolves credentials requested by nodes via their declared
	// Requirements. Values surface to steps only through NodeRunContext.Secret
	// lookups — they never persist to state, checkpoints, or events. When nil,
	// workflows whose nodes declare required secrets fail registration.
	SecretGet func(ctx context.Context, key string) (any, bool)
	// SecretHas reports whether a secret key is resolvable without reading
	// its value (Register-time pre-flight). When nil, no secret requirements
	// can be satisfied.
	SecretHas func(ctx context.Context, key string) bool
	Logger    *zap.SugaredLogger
	// Env holds global environment layers available to runs.
	Env map[string]any
	// Services are runtime-global services. Kept for API parity with the TS
	// constructor; services are made available through the run resource
	// resolver keyed by service ID.
	Services []pipeline.Service
	// EventSource is the inversion-of-control interface for wiring external
	// events to workflow triggers. When nil, a ManualEventSource is used.
	EventSource EventSource
	// Scheduler handles time-based scheduling (delays, cron). When nil, an
	// InMemoryScheduler is used.
	Scheduler scheduler.Scheduler
	// ActionLog is the unified, append-only observability log. Every
	// significant event during execution is recorded here, keyed by
	// (runID, rerunIndex). It is the source of truth for crash recovery
	// (via the Replayer) and for run history (ListRuns/GetEvents derive
	// from it). When nil, logging is disabled.
	ActionLog actionlog.Store
	// RunHistoryTTL bounds how long the runtime keeps per-run bookkeeping
	// in memory (#review-20260910-004).
	//
	// Regardless of this setting, a run's STATE STORE and rerun index are
	// evicted as soon as the run reaches a terminal status (succeeded,
	// failed, aborted) — paused runs keep theirs until they resume and
	// finish, since resume needs them. What the TTL additionally bounds is
	// the audit metadata that outlives a run on purpose: runMetas (ListRuns
	// history) and outcomes (GetRunOutcome results, which carry the full
	// FinalState map). When RunHistoryTTL > 0, a janitor purges that
	// metadata for terminal runs older than the TTL (checked every
	// TTL/10, at least once per minute); when 0 (the default), terminal
	// history is kept forever — matching the pre-fix behavior for hosts
	// that rely on unbounded ListRuns/GetRunOutcome.
	//
	// The durable record is unaffected: the action log remains the source
	// of truth for recovery and history.
	RunHistoryTTL time.Duration
	// DefinitionPolicy (v2.1 H1.2) governs what happens when a resume or
	// restart re-arm finds the registered workflow's structural
	// fingerprint (pipeline.WorkflowFingerprint) different from the one
	// the run was recorded under (stamped on its log entries):
	//
	//   "" / "warn" (default) — proceed, but log a Warn and tag the run
	//     meta DefinitionDrift=true. The pause is never silently lost;
	//     the drift is always visible in ListRuns.
	//   "require-same" — refuse: Resume returns a failed RunResult and a
	//     recovered pause stays un-armed, with a typed
	//     core.ErrCodeDefinitionDrift error. Replaying against a drifted
	//     definition would reconstruct WRONG state; a refused resume is
	//     recoverable, silently wrong state is not.
	//
	// Hashless entries (logs written before DefHash existed) always pass.
	DefinitionPolicy string
	// DisableFoldSnapshots (v2.1 H2.2) turns the pause-time fold-snapshot
	// cache off: every paused-run rebuild walks the full log, exactly as
	// before H2. Escape hatch for hosts and the A/B switch for the parity
	// tests and benchmarks.
	DisableFoldSnapshots bool
	// StoreGrace (v2.1 H3) overrides the tier-1 eviction horizon for
	// terminal runs' state stores (the janitor's "how long may a host read
	// a finished run's document"). Zero keeps the 10-minute default; a set
	// value wins over RunHistoryTTL for THIS tier only — audit history
	// (runMetas/outcomes) still follows RunHistoryTTL exactly as documented
	// on that field.
	StoreGrace time.Duration
	// MaxLogAge (v2.1 H3): when set AND the action log implements the
	// LogPruner capability, the janitor deletes WHOLE runs whose latest
	// attempt ended terminally (completed/failed) longer ago than this
	// horizon. Paused and in-flight runs are never pruned — the log is
	// their resume payload. Zero (default) disables pruning: the durable
	// log then grows unboundedly, which remains the honest default for an
	// audit trail. Backends without the capability ignore the setting.
	MaxLogAge time.Duration
	// MaxStateBytes (v2.1 H5): a hard budget on a run's initial state
	// (trigger payload + run linkage seeds), enforced at the spawn
	// boundary — an oversized run start fails with a typed
	// core.ErrCodeValidation error instead of polluting the store. Pause
	// time carries a WARN with the serialized size when the budget is
	// exceeded (foldsnapshot.go): enforcement at durability boundaries,
	// NOT per mutation — per-update measurement would reintroduce the
	// P4.2 hot-path cost. Zero (default) = no budget.
	MaxStateBytes int64
	// MaxActiveRuns (v2.1 H5): a GLOBAL gate on concurrently EXECUTING
	// segments (spawn + resume; paused runs release their slot — they are
	// bookkeeping, not CPU). Overflow fails the start with a typed
	// core.ErrCodeConflict, mirroring the per-workflow gate's drop
	// semantics. Zero (default) = unbounded.
	MaxActiveRuns int
	// EventTTL (v2.1 H5): buffered watch events older than this are
	// dropped at drain time instead of resuming a wait with stale data.
	// Zero (default) = no expiry.
	EventTTL time.Duration
	// LogFailurePolicy (spec P1-G1): "fail-closed" or "warn" (default).
	// Fail-closed aborts a step whose intent append fails BEFORE the effect
	// (INV-6) and parks a run whose outcome append fails as
	// needs-reconciliation.
	LogFailurePolicy string
	// StrictProfile (spec §2, P2-G4, P4-G5): a per-workflow durability
	// level. When true the runtime defaults to the fail-closed log policy
	// and the require-same definition drift policy. A durability level,
	// not a domain notion.
	StrictProfile bool
	// ErrorClassifier (spec P1-G5) classifies step errors for retry
	// policy; nil: pipeline.ClassifyError.
	ErrorClassifier pipeline.Classifier
	// CrashHook (spec P1-G6) is invoked at the six crash points of the
	// effectful step path. Test infrastructure only; nil in production.
	CrashHook func(point string)

	// Phase E extension seams (spec PE-G1..G4/G6). Every factory the
	// runtime prepares copies these into StepControls. The engine enforces
	// only the outcomes; all policy/rule content lives in the host.
	Interceptors       []extension.Interceptor
	Authorizer         extension.Authorizer
	RequireAuthorizer  bool
	Meters             *extension.Registry
	BlobStore          extension.BlobStore
	BlobThresholdBytes int
	ChildLauncher      pipeline.ChildRunLauncher
	// ResumeAuthorizer (spec P4-G6) decides whether actor may resume runID.
	// Nil means no actor check; actor/reason are always logged by
	// ResumeWithActor.
	ResumeAuthorizer ResumeAuthorizer
	// RefuseInitiatorResume refuses a resume whose actor equals the run's
	// recorded initiator (separation-of-duties policy, P4-G6).
	RefuseInitiatorResume bool

	// TriggerDedupe (spec P1-G9) records durable claims for triggers that
	// declare an idempotency business key. Nil: no dedupe (legacy).
	TriggerDedupe DedupeStore
	// TriggerDedupeWindow (spec P1-G9) bounds how long a claim suppresses
	// duplicate triggers. Zero: claims never expire.
	TriggerDedupeWindow time.Duration
	// Inbox (spec P2-G1) persists inbound events ahead of
	// acknowledgement; pending events drain at startup. Nil: no inbox
	// (the host dispatches on the bus directly).
	Inbox InboxStore
	// ReconcileBackoff (spec P3-G3) governs re-queries of runs parked
	// with unknown outcomes: full jitter over Base*2^n capped at Cap,
	// MaxAttempts before the run parks as needs-attention. Zero: no
	// automatic re-query.
	ReconcileBackoff backoff.Policy
	// Clock (spec P3-G3/P3-G7) is the time source (nil: time.Now) —
	// injectable for deterministic tests.
	Clock func() time.Time
	// After (spec P3-G3) schedules delayed work (nil: time.AfterFunc).
	// Tests may replace it to fire waits synchronously.
	After func(d time.Duration, f func())
	// RunDeadline (spec P3-G7): every run this runtime starts gets this
	// deadline (measured from run start). Zero: no deadline.
	RunDeadline time.Duration
	// ShutdownGrace (spec P4-G4): how long Shutdown waits for in-flight
	// segments to reach a stage boundary, pause, or terminal outcome
	// before tearing down. An effectful step already past its intent is
	// allowed to finish and record its outcome within this window. Zero
	// (default) preserves the legacy immediate-teardown behaviour.
	ShutdownGrace time.Duration
}

// Mode mirrors the TS WorkflowExecutionMode. It controls per-workflow run
// concurrency. "transient" (default) allows up to Concurrency concurrent runs
// and drops overflow; "serialized", "exclusive" and "loop" only allow one
// active run per workflow and drop/reject while one is running.
type Mode struct {
	Type        string
	Concurrency int
	Capacity    int
	OnActive    string
}

func (m Mode) concurrency() int {
	if m.Concurrency > 0 {
		return m.Concurrency
	}
	return 10
}

// RegisterOptions configures a workflow registration.
type RegisterOptions struct {
	Mode       Mode
	OnPrepare  func(*RunHandle) error
	OnComplete func(RunResult)
	OnPause    func(RunResult)
	OnResume   func(RunResult)
	OnCleanup  func()
	// StrictProfile (spec P4-G5) marks this workflow as subject to the
	// safe-boot gate: new runs are refused until recovery/reconciliation
	// finish (or BootComplete is called). Non-strict workflows on the
	// same runtime are unaffected. When the runtime itself was built with
	// Options.StrictProfile, every registration is treated as strict.
	StrictProfile bool
}

// RunHandle exposes a live run to onPrepare hooks (mirrors the TS RunContext
// surface used by tests: id, on/off, abort, write).
type RunHandle struct {
	RunID      string
	WorkflowID string
	TriggerID  string
	PipelineID string
	Store      store.Store
	Event      events.PipelineEvent
	Context    *pipeline.RunContextImpl
	Events     *events.MemoryScopedBus
}

func (h *RunHandle) ID() string { return h.RunID }

// On subscribes to run-scoped events (e.g. "step:failure").
func (h *RunHandle) On(eventType string, handler events.EventHandler) func() {
	return h.Events.Subscribe(eventType, handler)
}

func (h *RunHandle) Write(mutator store.Mutator) { h.Context.Write(mutator) }

func (h *RunHandle) Abort(err error) { h.Context.Abort(err) }

// RunResult is the terminal outcome of a run.
type RunResult struct {
	OK            bool
	RunID         string
	WorkflowID    string
	TriggerID     string
	PipelineID    string
	Status        string // "succeeded" | "failed" | "aborted" | "paused" | "resumed" (OnResume only)
	Error         error
	FinalState    map[string]any
	WaitForEvent  string                       `json:"waitForEvent,omitempty"`  // single event (backward compat)
	WaitForEvents []string                     `json:"waitForEvents,omitempty"` // multiple events
	WaitMode      string                       `json:"waitMode,omitempty"`      // "any" or "all"
	Checkpoint    *pipeline.PipelineCheckpoint `json:"checkpoint,omitempty"`
}

// RunOptions configures a Run(nodes, edges) invocation.
type RunOptions struct {
	// Initiator is the stable identity of the caller that started the run
	// (spec P4-G6). It is recorded in the run's metadata and action log so
	// a later actor-aware resume can enforce separation of duties.
	Initiator  string
	OnPrepare  func(*RunHandle) error
	OnComplete func(RunResult)
	OnPause    func(RunResult)
	OnResume   func(RunResult)
	Timeout    time.Duration
	Registry   pipeline.PipelineRegistry
}

// WorkflowRuntime orchestrates workflow runs. It is safe for concurrent use.
type WorkflowRuntime struct {
	bus          *events.MemoryScopedBus
	logger       *zap.SugaredLogger
	env          map[string]any
	secretGet    func(ctx context.Context, key string) (any, bool)
	secretHas    func(ctx context.Context, key string) bool
	storeFactory func() (store.Store, error)
	eventSource  EventSource
	scheduler    scheduler.Scheduler
	actionLog    actionlog.Store
	watchService *WatchService

	mu            sync.RWMutex
	workflows     map[string]*workflowRecord
	index         map[string][]*routeEntry
	subs          map[string]*busRef
	outcomes      map[string]RunResult
	active        map[string]*pipeline.RunContextImpl
	stores        map[string]store.Store
	paused        map[string]*pausedRun            // runID → paused run waiting for an event
	pausedByEvent map[string]map[string]*pausedRun // eventType → runID → paused run (P4.6 dispatch index)
	runMetas      map[string]*timeline.RunTimelineMeta
	// pendingPauses stages pauses Recover (S.3) found in the action log
	// but cannot arm yet: the owning workflow has not been registered.
	// bindPendingPauses consumes them at Register time.
	pendingPauses map[string]*pendingPause

	// (S.2) The former rt.rerunIdx map is deleted: the rerun index is
	// derived from the action log's LatestRerunIndex (nextRerunIndex),
	// which also survives janitor eviction instead of diverging from it.

	// definitionPolicy mirrors Options.DefinitionPolicy (H1.2 drift
	// gating; see checkDefinitionDrift). startedAt anchors Health().
	definitionPolicy string
	startedAt        time.Time
	// disableFoldSnapshots mirrors Options.DisableFoldSnapshots (H2.2).
	disableFoldSnapshots bool
	// storeGrace / maxLogAge mirror Options.StoreGrace / Options.MaxLogAge
	// (H3 retention contract).
	storeGrace time.Duration
	maxLogAge  time.Duration
	// maxStateBytes / maxActiveRuns / eventTTL mirror their Options (H5).
	maxStateBytes int64
	maxActiveRuns int
	eventTTL      time.Duration
	// runGate is the global segment semaphore (nil = unbounded).
	runGate chan struct{}

	// runHistoryTTL drives the terminal-history janitor (see
	// Options.RunHistoryTTL). janitorStop cancels its ticker loop;
	// janitorStopOnce makes Shutdown idempotent against double-close.
	runHistoryTTL   time.Duration
	janitorStop     chan struct{}
	janitorDone     chan struct{}
	janitorStopOnce sync.Once

	// Effect-safety state (spec Phase 1/3):
	// needsRecon parks runs whose effect outcome is unknown.
	needsRecon map[string]*parkedRecon
	// pendingRecons / pendingResumes stage Recover's findings until their
	// workflow registers (bindPendingEffects consumes them).
	pendingRecons  map[string]*pendingRecon
	pendingResumes map[string]*pendingResume
	// logPolicy / classifier / crashHook mirror their Options.
	logPolicy  string
	classifier pipeline.Classifier
	crashHook  func(point string)
	// Phase E seams mirror their Options (spec PE-G1..G4/G6).
	interceptors       []extension.Interceptor
	authorizer         extension.Authorizer
	requireAuthorizer  bool
	meters             *extension.Registry
	blobStore          extension.BlobStore
	blobThresholdBytes int
	childLauncher      pipeline.ChildRunLauncher
	// P4-G6 resume identity policy.
	resumeAuthorizer      ResumeAuthorizer
	refuseInitiatorResume bool
	// triggerDedupe + dedupeWindow mirror Options.TriggerDedupe.
	triggerDedupe DedupeStore
	dedupeWindow  time.Duration
	// inbox (spec P2-G1) mirrors Options.Inbox.
	inbox InboxStore
	// Phase 3 surfaces (spec): backoff policy, clock, scheduler hook,
	// run deadline.
	reconcileBackoffPolicy backoff.Policy
	clockFn                func() time.Time
	after                  func(time.Duration, func())
	runDeadline            time.Duration
	// reconRNG seeds the backoff jitter (deterministic under
	// Options.Clock-driven tests; seeded once per runtime).
	reconRNG *rand.Rand

	// Graceful shutdown (spec P4-G4):
	// shuttingDown is set by Shutdown; new segments are refused.
	shuttingDown atomic.Bool
	// inFlight counts executing segments (spawn + resume). Release on
	// every path that acquired a slot so Shutdown can wait.
	inFlight sync.WaitGroup
	// shutdownGrace mirrors Options.ShutdownGrace.
	shutdownGrace time.Duration

	// Safe boot (spec P4-G5):
	// strictProfile mirrors Options.StrictProfile (runtime-wide default).
	strictProfile bool
	// safeBootActive is true until recovery/reconciliation pending work is
	// drained or BootComplete is called. New runs of strict-profile
	// workflows are refused while it is true; other workflows are not.
	safeBootActive atomic.Bool
}

// pausedRun tracks a pipeline that is paused waiting for specific event(s).
type pausedRun struct {
	runID      string
	workflowID string
	triggerID  string
	pipelineID string
	// defHash (H1.2): the workflow fingerprint the pause was recorded
	// under; Resume re-checks it against the currently registered
	// workflow (a workflow may be re-registered with edits while runs
	// are paused).
	defHash       string
	waitForEvent  string   // single event (backward compat)
	waitForEvents []string // multiple events
	waitMode      string   // "any" or "all"
	store         store.Store
	checkpoint    *pipeline.PipelineCheckpoint
}

type busRef struct {
	refs  int
	unsub func()
}

type routeEntry struct {
	workflowID string
	triggerID  string
	trigger    pipeline.WorkflowTrigger
}

type workflowRecord struct {
	workflow *pipeline.Workflow
	opts     RegisterOptions
	mode     Mode
	gate     *executionGate

	mu sync.Mutex
	// wfResources caches workflow-scoped service handles across runs (the
	// init-once guard in initResources). The 20261003 audit (§E) flagged
	// this map as leaked because nothing ever iterated it for cleanup —
	// the D.2 demolition KEPT it for that reason: it is a live cache, not
	// write-only state. C2 added the teardown: Deregister and Shutdown
	// iterate it via workflowResourceCleanup.
	wfResources map[string]any
	// unsub is the EventSource.OnRegister cleanup func, retained from
	// Register (pre-C2 it was discarded — audit §E "event-source
	// unsubscribe") and invoked on Deregister.
	unsub func()
}

type executionGate struct {
	sem    chan struct{}
	mu     sync.Mutex
	active int
}

func newExecutionGate(mode Mode) *executionGate {
	if mode.Type == "" || mode.Type == "transient" {
		return &executionGate{sem: make(chan struct{}, mode.concurrency())}
	}
	return &executionGate{}
}

// tryAcquire reserves a concurrency slot. It returns a release function on
// success, or (false, nil) when the workflow's concurrency limit rejects the
// run (serialized/exclusive/loop: one active run at a time).
func (g *executionGate) tryAcquire() (bool, func()) {
	if g.sem != nil {
		select {
		case g.sem <- struct{}{}:
			return true, func() { <-g.sem }
		default:
			return false, nil
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active > 0 {
		return false, nil
	}
	g.active++
	return true, func() {
		g.mu.Lock()
		g.active--
		g.mu.Unlock()
	}
}

// NewWorkflowRuntime creates a runtime. A bus is created when Options.Bus is
// nil; an abort subscription is wired on the bus so AbortEvent dispatches to
// AbortRun. When Options.EventSource is nil, a ManualEventSource is used.
func NewWorkflowRuntime(opts Options) *WorkflowRuntime {
	rt := &WorkflowRuntime{
		logger:                 opts.Logger,
		env:                    opts.Env,
		secretGet:              opts.SecretGet,
		secretHas:              opts.SecretHas,
		storeFactory:           opts.StoreFactory,
		actionLog:              opts.ActionLog,
		workflows:              make(map[string]*workflowRecord),
		index:                  make(map[string][]*routeEntry),
		subs:                   make(map[string]*busRef),
		outcomes:               make(map[string]RunResult),
		active:                 make(map[string]*pipeline.RunContextImpl),
		stores:                 make(map[string]store.Store),
		paused:                 make(map[string]*pausedRun),
		pausedByEvent:          make(map[string]map[string]*pausedRun),
		runMetas:               make(map[string]*timeline.RunTimelineMeta),
		pendingPauses:          make(map[string]*pendingPause),
		needsRecon:             make(map[string]*parkedRecon),
		pendingRecons:          make(map[string]*pendingRecon),
		pendingResumes:         make(map[string]*pendingResume),
		runHistoryTTL:          opts.RunHistoryTTL,
		startedAt:              time.Now(),
		disableFoldSnapshots:   opts.DisableFoldSnapshots,
		storeGrace:             opts.StoreGrace,
		maxLogAge:              opts.MaxLogAge,
		maxStateBytes:          opts.MaxStateBytes,
		maxActiveRuns:          opts.MaxActiveRuns,
		eventTTL:               opts.EventTTL,
		runGate:                newRunGate(opts.MaxActiveRuns),
		logPolicy:              pipeline.NormalizeLogPolicy(opts.LogFailurePolicy),
		classifier:             opts.ErrorClassifier,
		crashHook:              opts.CrashHook,
		interceptors:           opts.Interceptors,
		authorizer:             opts.Authorizer,
		requireAuthorizer:      opts.RequireAuthorizer,
		meters:                 opts.Meters,
		blobStore:              opts.BlobStore,
		blobThresholdBytes:     opts.BlobThresholdBytes,
		childLauncher:          opts.ChildLauncher,
		resumeAuthorizer:       opts.ResumeAuthorizer,
		refuseInitiatorResume:  opts.RefuseInitiatorResume,
		triggerDedupe:          opts.TriggerDedupe,
		dedupeWindow:           opts.TriggerDedupeWindow,
		inbox:                  opts.Inbox,
		reconcileBackoffPolicy: opts.ReconcileBackoff,
		clockFn:                opts.Clock,
		after:                  opts.After,
		runDeadline:            opts.RunDeadline,
		reconRNG:               rand.New(rand.NewSource(time.Now().UnixNano())),
		shutdownGrace:          opts.ShutdownGrace,
		strictProfile:          opts.StrictProfile,
	}
	if rt.clockFn == nil {
		rt.clockFn = time.Now
	}
	// Strict profile (spec §2): a durability level. It defaults the log
	// policy to fail-closed and the drift policy to require-same — a
	// caller that set either explicitly keeps its choice.
	if opts.StrictProfile {
		if pipeline.NormalizeLogPolicy(opts.LogFailurePolicy) == pipeline.LogPolicyWarn && opts.LogFailurePolicy == "" {
			rt.logPolicy = pipeline.LogPolicyFailClosed
		}
	}
	rt.startHistoryJanitor()
	// rt.actionLog nil = logging disabled (R.3 deleted NopLog).
	if opts.EventSource != nil {
		rt.eventSource = opts.EventSource
	} else {
		rt.eventSource = NewManualEventSource()
	}
	if opts.Scheduler != nil {
		rt.scheduler = opts.Scheduler
	} else {
		rt.scheduler = scheduler.New()
	}
	if rt.logger == nil {
		rt.logger = zap.NewNop().Sugar()
	}
	// v2.1 H1.2: normalize the drift policy now that the logger exists.
	// Unknown values fail CLOSED toward the safe default (warn) with a
	// loud log — never silently change semantics.
	switch opts.DefinitionPolicy {
	case "", "warn":
		rt.definitionPolicy = "warn"
	case "require-same":
		rt.definitionPolicy = "require-same"
	default:
		rt.definitionPolicy = "warn"
		rt.logger.Warnf("unknown Options.DefinitionPolicy %q — using \"warn\"", opts.DefinitionPolicy)
	}
	// Strict profile (spec §2, P2-G4): the durability level defaults the
	// drift policy to require-same — applied AFTER normalization so a
	// caller that set the policy explicitly keeps its choice.
	if opts.StrictProfile && opts.DefinitionPolicy == "" {
		rt.definitionPolicy = "require-same"
	}
	rt.bus = opts.Bus
	if rt.bus == nil {
		// 20261003 refactor (plan D.1): the "durable" bus backend
		// (events.WithDurableBackend) was deleted — its store was an
		// in-memory map, its reader had zero callers, and its presence
		// implied durability the design did not deliver. Options.Bus stays
		// the injection point for any future genuinely-durable bus.
		rt.bus = events.NewMemoryScopedBus()
	}
	// @note #review-20260910-005 observation P2 resolved status=resolved priority=P2 tags=#review,#concurrency,#api : Watch resume runs the whole pipeline synchronously in the emitter's goroutine
	// @author hermes-review
	//
	// Reopened and re-resolved: the earlier fix here wrapped this callback
	// in a goroutine to stop a fire-and-forget Emit from blocking for the
	// whole resumed pipeline's duration. That broke chained re-pause
	// semantics: TestResumeRepauseSingleEvent/MultiEvent in
	// repause_test.go rely on ms.Emit("evt:1", ...) returning only after
	// the run has resumed AND re-paused on stage:pause2's watch — so that
	// the immediately-following ms.Emit("evt:2", ...) lands on a watch
	// registration that already exists. Made async, Emit returns before
	// Resume even starts; awaitPaused's `len(rt.paused) == 1` check then
	// passes vacuously against the STALE first pause, the test emits
	// evt:2 into a watch that doesn't exist yet, and the run hangs forever
	// waiting for an event that was already dropped.
	//
	// Kept synchronous, matching the original code and the line ~1241
	// buffered-redelivery path's contract (which also depends on
	// rt.paused being updated before it fires further work): chained
	// pause -> resume -> re-pause within one external event must complete
	// before the triggering Emit call returns, so a caller who then emits
	// the NEXT expected event finds the watch already registered. This
	// does mean a workflow-internal bus.Emit (or an HTTP webhook handler
	// built on one) blocks for the resumed segment's duration — that's
	// the tradeoff the test suite pins down as correct today. A safer fix
	// for the original blocking concern would need the watch service (or
	// its caller) to expose a way to wait for "resumed and re-paused (or
	// completed)" explicitly, rather than a bare goroutine hand-off.
	rt.watchService = NewWatchService(rt.bus, func(runID string, patch map[string]any) {
		rt.Resume(runID, patch)
	}, opts.EventTTL)
	rt.bus.Subscribe(AbortEvent, func(ctx context.Context, evt events.PipelineEvent) error {
		if runID, ok := evt.Payload["run"].(string); ok && runID != "" {
			rt.AbortRun(runID)
		}
		return nil
	})
	// S.3 (§A flagship fix): rebuild re-arm state from the action log.
	// Runs found paused there are staged in rt.pendingPauses and armed
	// when their workflow registers (bindPendingPauses); terminal runs
	// are recorded and never resurrected; in-flight runs are logged.
	// No-op without an action log or without the RunEnumerator
	// capability (docs/RECOVERY.md).
	rt.Recover(context.Background())
	// P4-G5: while recovery staged work remains (or the host opted into
	// the strict profile), keep the safe-boot gate closed so new runs of
	// strict-profile workflows are refused until BootComplete / drain.
	rt.refreshSafeBoot()
	return rt
}

// refreshSafeBoot sets safeBootActive when recovery still has staged work
// or the runtime is in the strict profile (spec P4-G5). Called after
// Recover and after each bind that may have drained pending maps.
func (rt *WorkflowRuntime) refreshSafeBoot() {
	rt.mu.Lock()
	pending := len(rt.pendingRecons) > 0 || len(rt.pendingResumes) > 0
	rt.mu.Unlock()
	if pending || rt.strictProfile {
		// Strict profile keeps the gate closed until BootComplete even
		// when Recover found nothing — hosts must acknowledge boot.
		if pending {
			rt.safeBootActive.Store(true)
			return
		}
		// Strict with no pending: still start closed; BootComplete opens it.
		if rt.strictProfile {
			rt.safeBootActive.Store(true)
		}
		return
	}
	rt.safeBootActive.Store(false)
}

// BootComplete opens the safe-boot gate (spec P4-G5). When override is true
// and recovery still has staged work, the call is logged as an operator
// action and the gate opens anyway. Non-strict workflows were never gated.
func (rt *WorkflowRuntime) BootComplete(override bool) {
	rt.mu.Lock()
	pending := len(rt.pendingRecons) > 0 || len(rt.pendingResumes) > 0
	rt.mu.Unlock()
	if pending && !override {
		rt.logger.Warn("boot complete refused: recovery still has staged work; pass override=true to force")
		return
	}
	if pending && override {
		rt.logOperatorAction(context.Background(), "", "safe-boot-override", "host",
			"BootComplete(override=true) while pending recovery work remained")
		rt.logger.Warn("safe-boot override: opening gate with staged recovery work still present")
	}
	rt.safeBootActive.Store(false)
}

// SafeBootActive reports whether the safe-boot gate is currently closed.
func (rt *WorkflowRuntime) SafeBootActive() bool {
	return rt.safeBootActive.Load()
}

// Bus returns the runtime's root event bus.
func (rt *WorkflowRuntime) Bus() *events.MemoryScopedBus { return rt.bus }

// Store returns the store created for a run (nil if the run never prepared).
func (rt *WorkflowRuntime) Store(runID string) store.Store {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.stores[runID]
}

// newRunGate builds the global segment semaphore (H5): nil when unbounded.
func newRunGate(max int) chan struct{} {
	if max <= 0 {
		return nil
	}
	return make(chan struct{}, max)
}

// acquireRunSegment reserves a global execution slot (H5) and registers the
// segment with the graceful-shutdown WaitGroup (P4-G4). Returns the release
// func on success, or (false, nil) when MaxActiveRuns is exceeded or the
// runtime is shutting down — mirroring the per-workflow gate's drop
// semantics. Every successful acquire MUST release exactly once.
func (rt *WorkflowRuntime) acquireRunSegment() (bool, func()) {
	if rt.shuttingDown.Load() {
		return false, nil
	}
	// Track the segment so Shutdown can wait for it to reach a boundary.
	rt.inFlight.Add(1)
	releaseGate := func() {}
	if rt.runGate != nil {
		select {
		case rt.runGate <- struct{}{}:
			releaseGate = func() { <-rt.runGate }
		default:
			rt.inFlight.Done()
			return false, nil
		}
	}
	// Re-check after the gate: Shutdown may have started while we waited
	// on the semaphore. Drop the slot rather than start new work.
	if rt.shuttingDown.Load() {
		releaseGate()
		rt.inFlight.Done()
		return false, nil
	}
	var once sync.Once
	return true, func() {
		once.Do(func() {
			releaseGate()
			rt.inFlight.Done()
		})
	}
}
