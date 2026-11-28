package core

import (
	"github.com/asaidimu/go-anansi/v8/core/common"
)

// SystemError aliases go-anansi's robust SystemError type.
type SystemError = common.SystemError
type Issue = common.Issue
type Issues = common.Issues

// Standard Error Codes for Pipelines
const (
	ErrCodeNotFound        = "NOT_FOUND"
	ErrCodeInvalidCommand  = "INVALID_COMMAND"
	ErrCodeExecutionFailed = "EXECUTION_FAILED"
	ErrCodeTimeout         = "TIMEOUT"
	ErrCodeCancelled       = "CANCELLED"
	ErrCodeValidation      = "VALIDATION_ERROR"
	ErrCodeConflict        = "CONFLICT"
	ErrCodeAbort           = "ABORTED"
	ErrCodeInternal        = "INTERNAL_ERROR"
	// ErrCodeDefinitionDrift (v2.1 H1.2): a resume/re-arm refused because the
	// registered workflow's structural fingerprint no longer matches the one
	// the run was recorded under (Options.DefinitionPolicy "require-same").
	ErrCodeDefinitionDrift = "DEFINITION_DRIFT"
	// ErrCodeLogWriteFailed (spec P1-G1): a durable action-log append the
	// step path needed failed; under the fail-closed log policy the step
	// aborts before performing its effect (INV-6: if an effectful log write
	// fails, the effect does not happen).
	ErrCodeLogWriteFailed = "LOG_WRITE_FAILED"
	// ErrCodeNeedsReconciliation (spec P1-G5/P1-G8): a step's outcome is
	// unknown (ambiguous error, or a failed outcome append); the run parks
	// as needs-reconciliation until the reconciler returns a definitive
	// result. Never retried blindly (INV-3).
	ErrCodeNeedsReconciliation = "NEEDS_RECONCILIATION"
	// ErrCodeNeedsAttention (spec P3-G3): attempts exhausted or the run
	// deadline passed; the run parks for an operator.
	ErrCodeNeedsAttention = "NEEDS_ATTENTION"
	// ErrCodeUnauthorized (spec PE-G2): an effect was denied by the
	// configured authoriser, or a resume actor was refused.
	ErrCodeUnauthorized = "UNAUTHORIZED"
	// ErrInstanceLock (spec P4-G3): another runtime instance holds the
	// lease on the same durable store.
	ErrInstanceLock = "INSTANCE_LOCKED"
	// ErrCodeOverflow (spec P2-G3): an exact integer operation would
	// overflow (or an exact division would not be integral) — the engine
	// never rounds silently.
	ErrCodeOverflow = "OVERFLOW"
	// ErrCodeSafeBoot (spec P4-G5): a new run of a strict-profile workflow
	// was refused because recovery/reconciliation has not finished. Other
	// (non-strict) workflows are unaffected. Hosts clear the gate with
	// BootComplete; an override is logged.
	ErrCodeSafeBoot = "SAFE_BOOT"
	// ErrCodeApprovalRequired (spec PE-G2): a pre-effect authoriser returned
	// needs-approval; the run parks through the pause machinery until a host
	// approves it. Not a failure and never an implicit retry.
	ErrCodeApprovalRequired = "APPROVAL_REQUIRED"
	// ErrCodeLimitExceeded (spec PE-G3/PE-G6): a metered reservation would
	// exceed its configured limit; refused before the work starts.
	ErrCodeLimitExceeded = "LIMIT_EXCEEDED"
	// ErrCodeAttributeLimit (spec PE-G5): typed attributes on a log entry or
	// event exceed the engine's size budget.
	ErrCodeAttributeLimit = "ATTRIBUTE_LIMIT"
)

// Standard Predefined Errors
var (
	ErrNotFound        = common.NewSystemError(ErrCodeNotFound, "resource not found")
	ErrInvalidCommand  = common.NewSystemError(ErrCodeInvalidCommand, "invalid command")
	ErrExecutionFailed = common.NewSystemError(ErrCodeExecutionFailed, "execution failed")
	ErrTimeout         = common.NewSystemError(ErrCodeTimeout, "operation timed out")
	ErrCancelled       = common.NewSystemError(ErrCodeCancelled, "operation cancelled")
	ErrValidation      = common.NewSystemError(ErrCodeValidation, "validation failed")
	ErrConflict        = common.NewSystemError(ErrCodeConflict, "conflict")
)

// NewSystemError creates a new SystemError using go-anansi's constructor.
func NewSystemError(code string, message string) *SystemError {
	// @note #review-20260822-022 issue P3 resolved status=resolved priority=P3 tags=#review,#naming : Variadic string for single message is awkward
	//
	// Resolved: replaced the variadic `message ...string` with a single named
	// `message string` parameter. All call sites in this repo already passed
	// exactly one message, so this is not a breaking change here and now
	// catches accidental multi-arg calls at compile time instead of silently
	// joining or dropping extras.
	return common.NewSystemError(code, message)
}

// SystemErrorFrom converts an arbitrary error to a SystemError.
func SystemErrorFrom(err error, code ...string) *SystemError {
	return common.SystemErrorFrom(err, code...)
}

// CauseMessage walks an error chain to the root cause and returns its message,
// mirroring the TS `causeMessage` helper used in step/stage failure aggregation.
func CauseMessage(err error) string {
	if err == nil {
		return ""
	}
	// @note #review-20260822-023 issue P3 resolved status=resolved priority=P3 tags=#review,#documentation : Cycle-detection logic undocumented
	//
	// Resolved: documented below why cycle detection is needed here.
	//
	// `seen` guards against infinite loops in the error chain. SystemError.Cause
	// and the generic Unwrap() path are both populated by callers, and nothing
	// prevents an error being wrapped so that unwrapping it eventually returns
	// to an error already seen (e.g. a Cause accidentally set to an ancestor,
	// or a third-party Unwrap implementation with a bug). Without this guard
	// such a cycle would hang the walk forever instead of failing safely.
	seen := make(map[error]bool)
	for {
		if seen[err] {
			return err.Error()
		}
		seen[err] = true

		if se, ok := err.(*SystemError); ok {
			if se.Message != "" && se.Cause == nil {
				return se.Message
			}
			// @note #review-20260822-007 issue P1 resolved status=resolved priority=P1 tags=#review,#bug : Unreachable branch in CauseMessage
			//
			// Fixed by removing the dead `if se.Cause == nil` branch which was only
			// reachable when se.Message was empty, returning a useless empty string.
			if se.Cause != nil {
				err = se.Cause
				continue
			}
		}
		type unwrapper interface{ Unwrap() error }
		if u, ok := err.(unwrapper); ok {
			next := u.Unwrap()
			if next == nil {
				// The wrapper IS the root (e.g. a goja exception wraps no
				// cause): unwrapping to nil must return the wrapper's own
				// message, not dereference the nil.
				return err.Error()
			}
			err = next
			continue
		}
		return err.Error()
	}
}
