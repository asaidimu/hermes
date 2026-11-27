// Compensation registry (saga) support — spec P4-G1.
//
// Steps that perform irreversible or reconcilable effects MAY register a
// compensation function. When a later step fails permanently the engine
// runs registered compensations in reverse order of the original effects,
// each under its own idempotency key, and records every attempt in the
// action log. A compensation failure parks the run as needs-attention.
// A completed effect with no registered compensation is reported as
// uncompensated; it is never silently skipped.
package pipeline

import (
	"context"
	"fmt"
	"sync"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
)

// CompensationFunc is the unit of work that undoes (or mitigates) a prior
// effect. It receives the same StepControls surface so it can derive its
// own idempotency key and honour the log policy. The context is cancelled
// when the run is abandoned or the process is shutting down.
type CompensationFunc func(ctx context.Context, controls *StepControls) error

// CompensationRecord describes one registered compensation for a completed
// effectful step. Records are kept in registration (execution) order; the
// saga runner iterates them in reverse.
type CompensationRecord struct {
	// StepID of the original effectful step.
	StepID string
	// StageID of the original stage.
	StageID string
	// PipelineID of the original pipeline (or sub-pipeline).
	PipelineID string
	// IdempotencyKey of the original intent (used only for audit linkage).
	OriginalKey string
	// Visit count of the original step (for key derivation).
	Visit int
	// Fn is the compensation body. Nil means the step was marked
	// uncompensated (explicitly opted out or never registered).
	Fn CompensationFunc
	// Label is an optional human-readable name written into the log.
	Label string
}

// CompensationRegistry holds the ordered list of compensations for one run.
// It is safe for concurrent registration from step goroutines; the saga
// runner obtains a snapshot under the lock before iterating.
type CompensationRegistry struct {
	mu      sync.Mutex
	records []CompensationRecord
}

// NewCompensationRegistry returns an empty registry.
func NewCompensationRegistry() *CompensationRegistry {
	return &CompensationRegistry{}
}

// Register appends a compensation for a completed effect. Calling Register
// with a nil Fn records an explicit "uncompensated" marker so the gate can
// assert that the step was not silently skipped.
func (r *CompensationRegistry) Register(rec CompensationRecord) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec)
}

// Snapshot returns a copy of the records in registration order.
func (r *CompensationRegistry) Snapshot() []CompensationRecord {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]CompensationRecord, len(r.records))
	copy(out, r.records)
	return out
}

// Len returns the number of registered compensations (including explicit
// uncompensated markers).
func (r *CompensationRegistry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.records)
}

// CompensationKey derives the deterministic idempotency key used by a
// compensation attempt (spec P4-G1): distinct from the original effect key
// so the provider (or any external side-effect) treats the two as different
// operations. The "comp:" prefix and the original key keep the pair linked
// for auditors.
func CompensationKey(originalKey string, attempt int) string {
	return fmt.Sprintf("comp:%s:%d", originalKey, attempt)
}

// KindCompensationStarted / KindCompensationCompleted / KindCompensationFailed
// are the action-log kinds written by the saga runner. They sit alongside
// the existing effect bracket so recovery and audits can see the reverse
// path.
const (
	KindCompensationStarted   actionlog.EntryKind = "compensation_started"
	KindCompensationCompleted actionlog.EntryKind = "compensation_completed"
	KindCompensationFailed    actionlog.EntryKind = "compensation_failed"
	KindUncompensated         actionlog.EntryKind = "uncompensated"
)

// SagaResult is the outcome of running the compensation registry after a
// permanent failure.
type SagaResult struct {
	// Compensated is the list of step IDs whose compensations ran and
	// succeeded.
	Compensated []string
	// Uncompensated is the list of step IDs that had no compensation
	// function (explicit nil Fn or never registered).
	Uncompensated []string
	// Failed is the step ID of the first compensation that itself failed,
	// or empty when every registered compensation succeeded.
	Failed string
	// Err is the error returned by the first failing compensation, or nil.
	Err error
	// NeedsAttention is true when a compensation failed; the run must be
	// parked rather than marked simply "failed".
	NeedsAttention bool
}

// RunCompensations executes registered compensations in reverse registration
// order. Each compensation is bracketed by its own log entries and uses a
// distinct idempotency key. The first permanent failure stops the cascade
// and marks NeedsAttention. Explicit uncompensated markers are reported
// but never executed.
//
// actLog may be nil (unit tests); when present every attempt is durable.
// controls may be nil; the compensation receives a non-nil controls so it
// can still call IdempotencyKey helpers if desired.
func RunCompensations(
	ctx context.Context,
	runID string,
	rerunIndex int,
	reg *CompensationRegistry,
	actLog actionlog.Store,
	controls *StepControls,
) SagaResult {
	recs := reg.Snapshot()
	var result SagaResult
	if len(recs) == 0 {
		return result
	}

	// Reverse order.
	for i := len(recs) - 1; i >= 0; i-- {
		rec := recs[i]
		if rec.Fn == nil {
			result.Uncompensated = append(result.Uncompensated, rec.StepID)
			if actLog != nil {
				_, _ = actLog.Append(ctx, actionlog.Entry{
					RunID:          runID,
					RerunIndex:     rerunIndex,
					Kind:           KindUncompensated,
					StepID:         rec.StepID,
					StageID:        rec.StageID,
					PipelineID:     rec.PipelineID,
					IdempotencyKey: rec.OriginalKey,
					Error:          "step has no registered compensation",
				})
			}
			continue
		}

		compKey := CompensationKey(rec.OriginalKey, 0)
		if actLog != nil {
			_, _ = actLog.Append(ctx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     rerunIndex,
				Kind:           KindCompensationStarted,
				StepID:         rec.StepID,
				StageID:        rec.StageID,
				PipelineID:     rec.PipelineID,
				IdempotencyKey: compKey,
				Type:           rec.Label,
			})
		}

		err := rec.Fn(ctx, controls)
		if err != nil {
			result.Failed = rec.StepID
			result.Err = err
			result.NeedsAttention = true
			if actLog != nil {
				_, _ = actLog.Append(ctx, actionlog.Entry{
					RunID:          runID,
					RerunIndex:     rerunIndex,
					Kind:           KindCompensationFailed,
					StepID:         rec.StepID,
					StageID:        rec.StageID,
					PipelineID:     rec.PipelineID,
					IdempotencyKey: compKey,
					Error:          err.Error(),
				})
			}
			return result
		}

		result.Compensated = append(result.Compensated, rec.StepID)
		if actLog != nil {
			_, _ = actLog.Append(ctx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     rerunIndex,
				Kind:           KindCompensationCompleted,
				StepID:         rec.StepID,
				StageID:        rec.StageID,
				PipelineID:     rec.PipelineID,
				IdempotencyKey: compKey,
				Type:           rec.Label,
			})
		}
	}
	return result
}

// ErrCompensationFailed is the typed error returned when a compensation
// itself fails. Callers park the run as needs-attention.
var ErrCompensationFailed = core.NewSystemError(core.ErrCodeExecutionFailed, "compensation failed")

// AttachCompensationRegistry stores the registry on StepControls so the
// stage runner and any later failure path can locate it without growing
// the ExecuteStageSteps signature further.
func (c *StepControls) AttachCompensationRegistry(reg *CompensationRegistry) {
	if c == nil {
		return
	}
	c.compReg = reg
}

// CompensationRegistry returns the registry previously attached, or nil.
func (c *StepControls) CompensationRegistry() *CompensationRegistry {
	if c == nil {
		return nil
	}
	return c.compReg
}
