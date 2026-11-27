// Effect-safe step execution support (spec §3 INV-1..INV-4, INV-6, INV-8,
// Phase 1). This file holds the pieces the stage runner and the runtime
// share: deterministic idempotency keys, error classification, the
// needs-reconciliation signal, and the StepControls bundle that carries
// the effect-safety configuration into ExecuteStageSteps.
package pipeline

import (
	"context"
	"crypto/sha256"
	hexlib "encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/asaidimu/hermes/pkg/core"
)

// Run status values (PipelineRunResult.Status and runtime RunResult.Status).
// The first four are the historical statuses; the needs-* family is the
// effect-safety parking vocabulary (spec P1-G1/P1-G5, P3-G3/P3-G7).
const (
	StatusSucceeded           = "succeeded"
	StatusFailed              = "failed"
	StatusAborted             = "aborted"
	StatusPaused              = "paused"
	StatusNeedsReconciliation = "needs-reconciliation"
	StatusNeedsAttention      = "needs-attention"
	StatusExpired             = "expired"
)

// LogFailurePolicy values (spec P1-G1): what happens when a durable log
// append the step path needs fails.
const (
	// LogPolicyWarn is the legacy behaviour: log the failure, keep going.
	LogPolicyWarn = "warn"
	// LogPolicyFailClosed is the strict-profile default: a failed intent
	// append aborts the step before the effect (INV-6), and a failed
	// outcome append parks the run as needs-reconciliation.
	LogPolicyFailClosed = "fail-closed"
)

// NormalizeLogPolicy maps user input to a canonical policy (unknown → warn).
func NormalizeLogPolicy(p string) string {
	switch strings.TrimSpace(strings.ToLower(p)) {
	case "fail-closed", "failclosed", "fail_closed", "strict":
		return LogPolicyFailClosed
	default:
		return LogPolicyWarn
	}
}

// IdempotencyKey derives the deterministic, visit-aware key for one
// effectful step visit (spec P1-G3): f(run, pipeline, stage, step, visit).
// The same inputs always give the same key (across compiles, processes and
// restarts); different visits — loop iterations, stage re-entries after
// completion — give different keys; all retry attempts of one visit share
// one key. The 128-bit SHA-256 prefix makes distinct-tuple collisions
// negligible (gate P1-G3 pins 10,000 random inputs collision-free).
func IdempotencyKey(runID, pipelineID, stageID, stepID string, visit int) string {
	h := sha256.New()
	h.Write([]byte(runID))
	h.Write([]byte{0x1e})
	h.Write([]byte(pipelineID))
	h.Write([]byte{0x1e})
	h.Write([]byte(stageID))
	h.Write([]byte{0x1e})
	h.Write([]byte(stepID))
	h.Write([]byte{0x1e})
	h.Write([]byte(strconv.Itoa(visit)))
	return hexlib.EncodeToString(h.Sum(nil)[:16])
}

// ErrRunAlreadyCompleted is returned by the factory's rebuild resume path
// when the replayer reconstructed the run's FULL final state — every step
// settled — so there is nothing left to execute. Recovery callers must
// write the terminal facts (the crash may have eaten them) instead of
// treating the run as failed.
var ErrRunAlreadyCompleted = errors.New("run already completed (no resume needed)")

// NeedsReconciliationError signals that an effect's outcome is unknown and
// the run must park instead of failing or retrying (spec P1-G1/P1-G5):
// an ambiguous error from a reconcilable/irreversible effect, or a failed
// outcome append under the fail-closed policy. The intent stays open in
// the log; the reconciler (P1-G8) resolves it.
type NeedsReconciliationError struct {
	RunID      string
	PipelineID string
	StageID    string
	StepID     string
	Key        string
	// EffectClass of the step that produced the unknown outcome.
	EffectClass Effect
	Cause       error
}

func (e *NeedsReconciliationError) Error() string {
	where := e.StepID
	if e.StageID != "" && where != "" {
		where = e.StageID + "/" + where
	}
	msg := fmt.Sprintf("run %s: effect outcome unknown at %s (idempotency key %s, class %s); parking for reconciliation",
		e.RunID, where, shortKey(e.Key), e.EffectClass)
	if e.Cause != nil {
		msg += ": " + core.CauseMessage(e.Cause)
	}
	return msg
}

func (e *NeedsReconciliationError) Unwrap() error { return e.Cause }

// AsNeedsReconciliation extracts the parking signal from an error chain.
func AsNeedsReconciliation(err error) (*NeedsReconciliationError, bool) {
	var nr *NeedsReconciliationError
	if errors.As(err, &nr) {
		return nr, true
	}
	return nil, false
}

func shortKey(k string) string {
	if len(k) > 12 {
		return k[:12]
	}
	return k
}

// ErrorClass re-exports core's classification for pipeline consumers.
type ErrorClass = core.ErrorClass

// Classifier classifies a step error for retry policy. effect is the
// step's effect class: an "ambiguous" verdict only parks reconcilable and
// irreversible steps (retry-safe and pure steps may safely re-run).
type Classifier func(err error, effect Effect) ErrorClass

// ClassifyError is the default classifier (spec P1-G5):
//
//   - Errors carrying an explicit class marker (core.Transient/Permanent/
//     Ambiguous, or a classed error from a provider) keep it.
//   - Connection-refused and DNS resolution failures are transient.
//   - Net timeouts (timeouts after the request was sent) are ambiguous.
//   - Anything unclassified is ambiguous for reconcilable and irreversible
//     effects (fail closed, INV-3) and transient for pure/retry-safe ones.
func ClassifyError(err error, effect Effect) ErrorClass {
	if err == nil {
		return core.ClassTransient
	}
	if class, ok := core.ErrorClassOf(err); ok {
		if class == core.ClassAmbiguous && !effect.ReconcilesOnUnknown() {
			// An ambiguous outcome is safe to retry for retry-safe/pure
			// steps: they re-run under the same key or re-derive.
			return core.ClassTransient
		}
		return class
	}
	if errors.Is(err, context.Canceled) {
		return core.ClassPermanent
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return core.ClassTransient
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return core.ClassTransient
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		// A net timeout: the request may already have been sent.
		if netErr.Timeout() {
			if effect.ReconcilesOnUnknown() {
				return core.ClassAmbiguous
			}
			return core.ClassTransient
		}
		return core.ClassTransient
	}
	if errors.Is(err, context.DeadlineExceeded) {
		if effect.ReconcilesOnUnknown() {
			return core.ClassAmbiguous
		}
		return core.ClassTransient
	}
	// Unknown: fail closed for effects that cannot be blindly repeated.
	if effect.ReconcilesOnUnknown() {
		return core.ClassAmbiguous
	}
	return core.ClassTransient
}

// Crash-point names (spec P1-G6). The crash hook receives these strings;
// test infrastructure simulates process death at them. Production builds
// install no hook.
const (
	CrashBeforeIntent       = "CP1"
	CrashAfterIntent        = "CP2"
	CrashAfterCall          = "CP3"
	CrashAfterOutcome       = "CP4"
	CrashAfterCommit        = "CP5"
	CrashAfterStageComplete = "CP6"
)

// StepControls carries the effect-safety configuration into
// ExecuteStageSteps and RunContextImpl.Run without growing the
// already-long positional signatures. A nil *StepControls is valid: it
// behaves as the legacy (warn-policy, default classifier, no crash hook,
// no visit tracking) configuration.
type StepControls struct {
	// LogPolicy is the normalized LogFailurePolicy (spec P1-G1).
	LogPolicy string
	// Classifier classifies step errors; nil: ClassifyError.
	Classifier Classifier
	// CrashHook is invoked at the six crash points (spec P1-G6). Test
	// infrastructure only; nil in production.
	CrashHook func(point string)
	// Visit returns the completed-visit count of a stage in this run —
	// the visit component of idempotency keys (spec P1-G3). Nil: constant 0.
	Visit func(pipelineID, stageID string) int
	// compReg holds the compensation (saga) registry for this run
	// (spec P4-G1). Attached by the runtime; nil when the host does not
	// use compensations.
	compReg *CompensationRegistry
}

// policy returns the normalized log policy.
func (c *StepControls) policy() string {
	if c == nil {
		return LogPolicyWarn
	}
	return NormalizeLogPolicy(c.LogPolicy)
}

// classifier returns the effective classifier.
func (c *StepControls) classifier() Classifier {
	if c == nil || c.Classifier == nil {
		return ClassifyError
	}
	return c.Classifier
}

// crash invokes the crash hook when configured.
func (c *StepControls) crash(point string) {
	if c != nil && c.CrashHook != nil {
		c.CrashHook(point)
	}
}

// classifierOrNil returns the configured classifier (nil: default).
func (c *StepControls) classifierOrNil() Classifier {
	if c == nil {
		return nil
	}
	return c.Classifier
}

// crashHookOrNil returns the configured crash hook (nil: none).
func (c *StepControls) crashHookOrNil() func(string) {
	if c == nil {
		return nil
	}
	return c.CrashHook
}

// visit returns the completed-visit count for a stage.
func (c *StepControls) visit(pipelineID, stageID string) int {
	if c == nil || c.Visit == nil {
		return 0
	}
	return c.Visit(pipelineID, stageID)
}
