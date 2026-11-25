// Phase 3 runtime surface (spec): operator overrides with audit
// (P3-G6), reconciliation backoff with persisted next-attempt times
// (P3-G3), and run deadlines (P3-G7). Domain-neutral throughout.
package runtime

import (
	"context"
	"encoding/json"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/backoff"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/pipeline"
)

// ---------------------------------------------------------------------------
// P3-G6: operator overrides — abandon and force-fail (retry is RetryRun)
// ---------------------------------------------------------------------------

// AbandonRun abandons a paused or parked run: an operator's terminal
// decision, recorded with actor and reason. The run ends aborted; no
// further effects are performed.
func (rt *WorkflowRuntime) AbandonRun(ctx context.Context, runID, actor, reason string) RunResult {
	rt.mu.Lock()
	paused, wasPaused := rt.paused[runID]
	pr, wasParked := rt.needsRecon[runID]
	delete(rt.paused, runID)
	delete(rt.needsRecon, runID)
	workflowID, triggerID, pipelineID := "", "", ""
	if wasPaused {
		if p := paused; p != nil {
			workflowID, triggerID, pipelineID = p.workflowID, p.triggerID, p.pipelineID
			rt.pauseIndexDeleteLocked(p)
		}
	}
	if wasParked && pr != nil {
		workflowID, triggerID, pipelineID = pr.workflowID, pr.triggerID, pr.pipelineID
	}
	if !wasPaused && !wasParked {
		rt.mu.Unlock()
		return RunResult{RunID: runID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeNotFound, "no paused or parked run found for "+runID)}
	}
	rt.mu.Unlock()

	rt.logOperatorAction(ctx, runID, "abandon", actor, reason)
	if pr != nil && len(pr.intents) > 0 {
		// Abandoning a run with open intents leaves the outcomes unknown —
		// recorded explicitly so the audit trail says so.
		for _, intent := range pr.intents {
			msg := "run abandoned with an open intent — outcome remains unknown"
			_, _ = rt.actionLog.Append(ctx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     intent.RerunIndex,
				PipelineID:     intent.PipelineID,
				Kind:           actionlog.KindStepOutcome,
				Type:           "step:outcome",
				StageID:        intent.StageID,
				StepID:         intent.StepID,
				IdempotencyKey: intent.IdempotencyKey,
				Error:          msg,
			})
		}
	}
	if rt.actionLog != nil {
		rt.actionLog.Append(ctx, actionlog.Entry{
			RunID:      runID,
			PipelineID: pipelineID,
			Kind:       actionlog.KindPipelineFailed,
			Type:       "pipeline:failure",
			Error:      "run abandoned by operator " + actor + ": " + reason,
		})
	}
	rt.setRunStatus(runID, "aborted")
	result := RunResult{
		RunID: runID, WorkflowID: workflowID, TriggerID: triggerID, PipelineID: pipelineID,
		OK: false, Status: "aborted",
		Error: core.NewSystemError(core.ErrCodeAbort, "run abandoned by operator"),
	}
	rt.mu.Lock()
	rt.outcomes[runID] = result
	rt.mu.Unlock()
	rt.scheduler.Cancel(runID)
	rt.watchService.OnRunEnded(runID)
	record := rt.workflows[workflowID]
	if record != nil {
		rt.callOnComplete(record, result)
	}
	return result
}

// ForceFailRun force-fails a paused or parked run (spec P3-G6). A run
// with an open intent — an effect whose outcome is unknown — requires
// the explicit unknown-outcome acknowledgement flag; without it the
// action is REFUSED (INV-3 extends to operators).
func (rt *WorkflowRuntime) ForceFailRun(ctx context.Context, runID string, ackUnknownOutcome bool, actor, reason string) RunResult {
	var openIntents []actionlog.Entry
	if reader, ok := rt.actionLog.(actionlog.IntentReader); ok {
		if intents, err := reader.OpenIntents(ctx, runID); err == nil {
			openIntents = intents
		}
	}
	if len(openIntents) > 0 && !ackUnknownOutcome {
		return RunResult{RunID: runID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeConflict,
				"run "+runID+" has "+itoa_(len(openIntents))+" open intent(s) whose outcomes are unknown; force-fail requires the explicit unknown-outcome acknowledgement flag")}
	}

	rt.mu.Lock()
	paused, wasPaused := rt.paused[runID]
	pr, wasParked := rt.needsRecon[runID]
	delete(rt.paused, runID)
	delete(rt.needsRecon, runID)
	workflowID, triggerID, pipelineID := "", "", ""
	if wasPaused && paused != nil {
		workflowID, triggerID, pipelineID = paused.workflowID, paused.triggerID, paused.pipelineID
		rt.pauseIndexDeleteLocked(paused)
	}
	if wasParked && pr != nil {
		workflowID, triggerID, pipelineID = pr.workflowID, pr.triggerID, pr.pipelineID
	}
	rt.mu.Unlock()
	if !wasPaused && !wasParked {
		return RunResult{RunID: runID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeNotFound, "no paused or parked run found for "+runID)}
	}

	rt.logOperatorAction(ctx, runID, "force-fail", actor, reason)
	if rt.actionLog != nil {
		msg := "run force-failed by operator " + actor + ": " + reason
		if len(openIntents) > 0 {
			msg += " (unknown outcomes acknowledged)"
		}
		rt.actionLog.Append(ctx, actionlog.Entry{
			RunID:      runID,
			PipelineID: pipelineID,
			Kind:       actionlog.KindPipelineFailed,
			Type:       "pipeline:failure",
			Error:      msg,
		})
	}
	rt.setRunStatus(runID, "failed")
	result := RunResult{
		RunID: runID, WorkflowID: workflowID, TriggerID: triggerID, PipelineID: pipelineID,
		OK: false, Status: "failed",
		Error: core.NewSystemError(core.ErrCodeExecutionFailed, "run force-failed by operator"),
	}
	rt.mu.Lock()
	rt.outcomes[runID] = result
	rt.mu.Unlock()
	rt.scheduler.Cancel(runID)
	rt.watchService.OnRunEnded(runID)
	record := rt.workflows[workflowID]
	if record != nil {
		rt.callOnComplete(record, result)
	}
	return result
}

func (rt *WorkflowRuntime) logOperatorAction(ctx context.Context, runID, action, actor, reason string) {
	if rt.actionLog == nil {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"action": action,
		"actor":  actor,
		"reason": reason,
		"runId":  runID,
	})
	rt.actionLog.Append(ctx, actionlog.Entry{
		RunID:   runID,
		Kind:    actionlog.KindOperatorAction,
		Type:    "operator:" + action,
		Payload: payload,
	})
}

func itoa_(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	pos := len(b)
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}

// ---------------------------------------------------------------------------
// P3-G3: reconciliation backoff with a persisted next-attempt time
// ---------------------------------------------------------------------------

// ReconcileRun consults the backoff policy (Options.ReconcileBackoff):
// an Unknown answer schedules a jittered re-query whose next-attempt
// time is PERSISTED (a reconcile_retry entry) — a restart re-arms from
// the persisted time, never resetting or skipping the wait. After the
// attempt cap the run parks as needs-attention and no further attempts
// occur.
func (rt *WorkflowRuntime) reconcileBackoff() backoff.Policy {
	if rt.reconcileBackoffPolicy.Base > 0 || rt.reconcileBackoffPolicy.MaxAttempts > 0 {
		return rt.reconcileBackoffPolicy
	}
	return backoff.Policy{}
}

// scheduleReconcileRetry arms the next re-query for a parked run.
func (rt *WorkflowRuntime) scheduleReconcileRetry(runID string, attempt int) {
	policy := rt.reconcileBackoff()
	if policy.Exhausted(attempt) {
		// After the attempt cap: needs-attention, no further attempts.
		rt.setRunStatus(runID, pipeline.StatusNeedsAttention)
		return
	}
	next := policy.NextAttempt(rt.clockFn(), attempt, rt.reconRNG)
	if rt.actionLog != nil {
		payload, _ := json.Marshal(map[string]any{
			"attempt":       attempt,
			"nextAttemptAt": next.UnixMilli(),
		})
		rt.actionLog.Append(context.Background(), actionlog.Entry{
			RunID:   runID,
			Kind:    actionlog.KindReconcileRetry,
			Type:    "reconcile:retry",
			Payload: payload,
		})
	}
	delay := time.Until(next)
	if rt.after != nil {
		rt.after(delay, func() {
			_ = rt.ReconcileRun(context.Background(), runID)
		})
	} else {
		time.AfterFunc(delay, func() {
			_ = rt.ReconcileRun(context.Background(), runID)
		})
	}
}

// rearmReconcileRetries re-arms persisted retry schedules at Recover:
// for every parked run with a reconcile_retry entry, the wait continues
// FROM THE PERSISTED TIME (already-elapsed waits fire immediately).
func (rt *WorkflowRuntime) rearmReconcileRetries(ctx context.Context) {
	if rt.actionLog == nil {
		return
	}
	enum, ok := rt.actionLog.(actionlog.RunEnumerator)
	if !ok {
		return
	}
	refs, err := enum.Runs(ctx)
	if err != nil {
		return
	}
	for _, ref := range refs {
		if isReservedRunID(ref.RunID) {
			continue
		}
		entries, err := rt.actionLog.All(ctx, ref.RunID, ref.RerunIndex)
		if err != nil {
			continue
		}
		var latest *actionlog.Entry
		for i := range entries {
			if entries[i].Kind == actionlog.KindReconcileRetry {
				latest = &entries[i]
			}
		}
		if latest == nil {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(latest.Payload, &payload) != nil {
			continue
		}
		nextMs, _ := payload["nextAttemptAt"].(float64)
		attempt, _ := payload["attempt"].(float64)
		delay := time.UnixMilli(int64(nextMs)).Sub(rt.clockFn())
		if rt.after != nil {
			rt.after(delay, func() {
				_ = rt.ReconcileRun(context.Background(), ref.RunID)
			})
		} else {
			time.AfterFunc(delay, func() {
				_ = rt.ReconcileRun(context.Background(), ref.RunID)
			})
		}
		_ = attempt
	}
}

// isReservedRunID reports whether the run id belongs to a record set
// (dedupe claims, inbox events), never a run.
func isReservedRunID(runID string) bool {
	return len(runID) > 7 && (runID[:7] == "dedupe:" || runID[:6] == "inbox:")
}

// ---------------------------------------------------------------------------
// P3-G7: run deadlines
// ---------------------------------------------------------------------------

// Options additions live in runtime.go; the deadline check itself runs
// in two places: Resume refuses a paused run past its checkpointed
// deadline (status expired, nothing resumed), and the factory-level
// deadline stops the run loop between stages (no effect after the
// deadline).
func (rt *WorkflowRuntime) checkRunDeadline(runID string, ckpt *pipeline.PipelineCheckpoint) error {
	if ckpt == nil || ckpt.Deadline == 0 {
		return nil
	}
	if rt.clockFn().UnixMilli() > ckpt.Deadline {
		return core.NewSystemError(core.ErrCodeTimeout,
			"run "+runID+" passed its deadline — not resumed (expired)")
	}
	return nil
}

// GetRunResult returns the run's recorded outcome (P3 introspection).
func (rt *WorkflowRuntime) GetRunResult(runID string) RunResult {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return rt.outcomes[runID]
}

// LogEntriesPublic returns the run's full log history, stitched across
// attempts (P3 introspection for gates and hosts).
func (rt *WorkflowRuntime) LogEntriesPublic(ctx context.Context, runID string) ([]actionlog.Entry, error) {
	latest, err := rt.actionLog.LatestRerunIndex(ctx, runID)
	if err != nil || latest < 0 {
		return nil, err
	}
	var out []actionlog.Entry
	for idx := 0; idx <= latest; idx++ {
		part, err := rt.actionLog.All(ctx, runID, idx)
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

// SetPausedDeadline forces a paused run's checkpoint deadline (test
// surface for P3-G7: a pause recorded without one can be expired).
func (rt *WorkflowRuntime) SetPausedDeadline(runID string, deadline time.Time) {
	rt.mu.Lock()
	paused := rt.paused[runID]
	rt.mu.Unlock()
	if paused == nil || paused.checkpoint == nil {
		return
	}
	paused.checkpoint.Deadline = deadline.UnixMilli()
	// Persist the updated checkpoint so Resume's deadline check sees it.
	if paused.store != nil && rt.actionLog != nil {
		paused.store.Update(context.Background(), func(state map[string]any) error {
			return pipeline.WriteCheckpoint(state, *paused.checkpoint)
		})
	}
}
