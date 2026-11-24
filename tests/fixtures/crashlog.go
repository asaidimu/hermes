package fixtures

import (
	"context"
	"sync"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
)

// CrashPoint names a moment in the effectful step execution path where a
// crash can be injected (spec P1-G6):
//
//	CP1 before intent; CP2 after intent, before call; CP3 after call,
//	before outcome; CP4 after outcome, before stage commit; CP5 after
//	commit, before stage_completed; CP6 after stage_completed, before
//	routing.
//
// The hook is invoked OUTSIDE every store lock, so a crash-injected
// goroutine that freezes forever cannot deadlock the replacement runtime
// sharing the same durable log.
const (
	CPBeforeIntent   = "CP1"
	CPAfterIntent    = "CP2"
	CPAfterCall      = "CP3"
	CPAfterOutcome   = "CP4"
	CPAfterCommit    = "CP5"
	CPAfterStageDone = "CP6"
)

// CrashInjector simulates process death at named crash points: the hook
// records the point, notifies the test, then blocks the crashing goroutine
// forever. The test abandons the runtime (all in-memory state is dropped
// with it) and builds a fresh runtime over the same durable action log —
// exactly the state a killed process leaves behind.
type CrashInjector struct {
	mu     sync.Mutex
	hits   []string
	notify chan string

	// Freeze, when nil, blocks forever. Tests that need a recoverable
	// pause instead of a permanent freeze (e.g. to keep a shared test
	// binary responsive) may replace it; production engine builds never
	// install a crash hook at all.
	Freeze func(point string)
}

// NewCrashInjector creates an injector whose Hit channel is buffered so
// the crashing goroutine never blocks on a slow test assertion.
func NewCrashInjector() *CrashInjector {
	return &CrashInjector{notify: make(chan string, 64)}
}

// Hook installs the injector into a pipeline factory as the crash-point
// hook (FactoryOptions.CrashHook).
func (ci *CrashInjector) Hook(point string) {
	ci.mu.Lock()
	ci.hits = append(ci.hits, point)
	freeze := ci.Freeze
	ci.mu.Unlock()
	if ci.notify != nil {
		select {
		case ci.notify <- point:
		default:
		}
	}
	if freeze != nil {
		freeze(point)
		return
	}
	select {} // process death: this goroutine never returns
}

// Hit reports whether the given crash point fired at least once.
func (ci *CrashInjector) Hit(point string) bool {
	ci.mu.Lock()
	defer ci.mu.Unlock()
	for _, h := range ci.hits {
		if h == point {
			return true
		}
	}
	return false
}

// Hits returns every crash point reached, in order.
func (ci *CrashInjector) Hits() []string {
	ci.mu.Lock()
	defer ci.mu.Unlock()
	return append([]string(nil), ci.hits...)
}

// Wait blocks until the given crash point fires or the timeout passes.
func (ci *CrashInjector) Wait(point string, timeout time.Duration) bool {
	deadline := time.After(timeout)
	for {
		if ci.Hit(point) {
			return true
		}
		select {
		case <-deadline:
			return ci.Hit(point)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// FailingLog wraps an action log and fails Append calls chosen by a
// predicate (spec P1-G1). Append-call counting lets tests target "the
// intent append" or "the outcome append" precisely.
type FailingLog struct {
	Inner actionlog.Store

	// FailOn returns a non-nil error to fail the Append with. Called
	// under the FailingLog's mutex, before Inner.Append.
	FailOn func(entry actionlog.Entry) error

	mu      sync.Mutex
	appends int
	failed  []actionlog.EntryKind
}

// NewFailingLog wraps inner with a failure predicate.
func NewFailingLog(inner actionlog.Store, failOn func(entry actionlog.Entry) error) *FailingLog {
	return &FailingLog{Inner: inner, FailOn: failOn}
}

// Append forwards to the inner log, injecting the predicate's error when
// it selects this entry.
func (f *FailingLog) Append(ctx context.Context, entry actionlog.Entry) (uint64, error) {
	f.mu.Lock()
	f.appends++
	if f.FailOn != nil {
		if err := f.FailOn(entry); err != nil {
			f.failed = append(f.failed, entry.Kind)
			f.mu.Unlock()
			return 0, err
		}
	}
	f.mu.Unlock()
	return f.Inner.Append(ctx, entry)
}

// Appends returns the number of Append calls seen.
func (f *FailingLog) Appends() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.appends
}

// FailedKinds returns the kinds of the entries whose appends were failed.
func (f *FailingLog) FailedKinds() []actionlog.EntryKind {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]actionlog.EntryKind(nil), f.failed...)
}

func (f *FailingLog) All(ctx context.Context, runID string, rerunIndex int) ([]actionlog.Entry, error) {
	return f.Inner.All(ctx, runID, rerunIndex)
}

func (f *FailingLog) ByStepID(ctx context.Context, runID string, rerunIndex int, stepID string) ([]actionlog.Entry, error) {
	return f.Inner.ByStepID(ctx, runID, rerunIndex, stepID)
}

func (f *FailingLog) LastByStageID(ctx context.Context, runID string, rerunIndex int, stageID string) (*actionlog.Entry, error) {
	return f.Inner.LastByStageID(ctx, runID, rerunIndex, stageID)
}

func (f *FailingLog) Count(ctx context.Context, runID string, rerunIndex int) (uint64, error) {
	return f.Inner.Count(ctx, runID, rerunIndex)
}

func (f *FailingLog) LatestRerunIndex(ctx context.Context, runID string) (int, error) {
	return f.Inner.LatestRerunIndex(ctx, runID)
}
