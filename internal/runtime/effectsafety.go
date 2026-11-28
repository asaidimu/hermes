// Effect-safety runtime surface (spec Phase 1/3): parking runs whose
// effect outcome is unknown, reconciling them, re-executing interrupted
// runs under the same identity, and trigger idempotency on a business key.
// Split out of runtime.go by R.1's per-concern file layout.
package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/backoff"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/replay"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/pkg/timeline"
	"github.com/asaidimu/hermes/pkg/watch"
)

// parkedRecon is a run whose effect outcome is unknown (ambiguous error,
// failed outcome append under fail-closed, or an open intent found at
// recovery). It is parked — not failed, not retried — until a reconciler
// returns a definitive answer (spec P1-G1/P1-G5/P1-G8, INV-3).
type parkedRecon struct {
	runID      string
	workflowID string
	triggerID  string
	pipelineID string
	store      store.Store
	// intents are the run's open intents (idempotency keys whose outcomes
	// are unknown).
	intents []actionlog.Entry
	// defHash (H1.2): the workflow fingerprint the run recorded; the
	// reconcile-continue path re-checks drift before re-executing.
	defHash string
}

// pendingRecon is a needs-reconciliation run discovered by Recover whose
// workflow was not registered yet; bound at Register time.
type pendingRecon struct {
	runID      string
	pipelineID string
	defHash    string
}

// pendingResume is an in-flight run discovered by Recover with NO open
// intents: it may be auto-resumed (spec P3-G1) once its workflow
// registers. The replayer derives the resume address from the log.
type pendingResume struct {
	runID      string
	pipelineID string
	defHash    string
}

// parkNeedsReconciliation records a run as parked, keyed for ReconcileRun.
func (rt *WorkflowRuntime) parkNeedsReconciliation(pr *parkedRecon) {
	rt.mu.Lock()
	if rt.needsRecon == nil {
		rt.needsRecon = make(map[string]*parkedRecon)
	}
	rt.needsRecon[pr.runID] = pr
	if meta, ok := rt.runMetas[pr.runID]; ok {
		meta.Status = timeline.StatusNeedsReconciliation
	}
	rt.mu.Unlock()
}

// NeedsReconciliationRun reports whether a run is parked awaiting
// reconciliation, and lists its open intents.
func (rt *WorkflowRuntime) NeedsReconciliationRun(runID string) ([]actionlog.Entry, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	pr, ok := rt.needsRecon[runID]
	if !ok {
		return nil, false
	}
	return append([]actionlog.Entry(nil), pr.intents...), true
}

// reexecuteRun continues a run from where its durable log says it stopped:
// the replayer rebuilds state and returns the resume address; the run
// executes under the SAME runID with a NEW rerunIndex. Shared by the
// in-flight recovery (P3-G1), operator retry (P3-G6) and the
// reconcile-continue path (P1-G8).
func (rt *WorkflowRuntime) reexecuteRun(record *workflowRecord, runID, triggerID, pipelineID string) RunResult {
	if record == nil {
		return RunResult{RunID: runID, Status: "failed", Error: core.NewSystemError(core.ErrCodeNotFound, "workflow no longer registered for run "+runID)}
	}
	// H5: the global segment gate — recovery retries occupy the same
	// budget as fresh runs. Unlike a rejected fresh run, a rejected
	// recovery already has a durable identity and log history; leave it
	// observable as needs-attention so it is never stranded in
	// "recording" forever (P3-G5).
	ok, release := rt.acquireRunSegment()
	if !ok {
		result := RunResult{
			RunID:      runID,
			WorkflowID: record.workflow.ID,
			TriggerID:  triggerID,
			PipelineID: pipelineID,
			Status:     pipeline.StatusNeedsAttention,
			Error: core.NewSystemError(core.ErrCodeConflict,
				"global run gate: Options.MaxActiveRuns concurrently executing segments reached"),
		}
		if !rt.shuttingDown.Load() {
			rt.mu.Lock()
			rt.outcomes[runID] = result
			rt.mu.Unlock()
			rt.setRunStatus(runID, pipeline.StatusNeedsAttention)
			rt.scheduler.Cancel(runID)
			rt.watchService.OnRunEnded(runID)
		}
		return result
	}
	defer release()

	pdef, ok := record.workflow.Pipelines[pipelineID]
	if !ok {
		if alt, altOK := record.workflow.Pipelines[triggerID]; altOK {
			pdef = alt
		}
	}
	if len(pdef.Stages) == 0 {
		return RunResult{RunID: runID, Status: "failed", Error: core.NewSystemError(core.ErrCodeNotFound,
			"no pipeline definition for run "+runID+" (trigger "+triggerID+")")}
	}

	bus := rt.bus.Scope(events.EventPath{}.Append("pipeline", runID, pdef.Label))
	rerunIndex := rt.nextRerunIndex(context.Background(), runID)
	rebuild := rt.rebuildCapability(context.Background(), runID, record, pdef)
	wfHash := pipeline.WorkflowFingerprint(record.workflow)

	factory := pipeline.NewFactory(pdef, pipeline.FactoryOptions{
		Logger:             rt.logger,
		ActionLog:          rt.actionLog,
		Rebuild:            rebuild,
		RerunIndex:         rerunIndex,
		RunEnv:             rt.env,
		SecretLookup:       rt.secretLookup(),
		WorkflowHash:       wfHash,
		LogPolicy:          rt.logPolicy,
		Classifier:         rt.classifier,
		CrashHook:          rt.crashHook,
		Interceptors:       rt.interceptors,
		Authorizer:         rt.authorizer,
		RequireAuthorizer:  rt.requireAuthorizer,
		Meters:             rt.meters,
		BlobStore:          rt.blobStore,
		BlobThresholdBytes: rt.blobThresholdBytes,
		ChildLauncher:      rt.childLauncher,
	})

	// A fresh store: the rebuild path reconstructs state from the log; the
	// runtime-seeded fields (__run_meta__ linkage) come along through
	// copyStoreState inside factory.Resume.
	st := store.NewMemoryStore(nil)
	runCtx, resumeErr := factory.Resume(context.Background(), runID, st, bus)
	if resumeErr != nil {
		// The rebuild may itself signal needs-reconciliation (open intents
		// elsewhere in the run, spec P1-G7): park again instead of failing.
		if nr, isNR := pipeline.AsNeedsReconciliation(resumeErr); isNR {
			rt.parkRunFromSignal(runID, record, triggerID, pipelineID, nr)
			return RunResult{
				RunID:      runID,
				WorkflowID: record.workflow.ID,
				TriggerID:  triggerID,
				PipelineID: pipelineID,
				Status:     pipeline.StatusNeedsReconciliation,
				Error:      nr,
			}
		}
		// The replayer reconstructed the run's FULL final state (every
		// step settled) but the crash ate the terminal facts: finalize
		// instead of failing — no run is left "recording" forever (P1-G6).
		if errors.Is(resumeErr, pipeline.ErrRunAlreadyCompleted) {
			return rt.finalizeRecoveredRun(record, runID, triggerID, pipelineID, rebuild, pdef)
		}
		return RunResult{RunID: runID, Status: "failed", Error: resumeErr}
	}

	resolver, cleanup := rt.initResources(record, bus, runID, pipelineID)
	if len(resolver) > 0 {
		runCtx.SetResourceResolver(func(key string) (any, bool) {
			v, ok := resolver[key]
			return v, ok
		})
	}
	rt.mu.Lock()
	rt.active[runID] = runCtx
	rt.mu.Unlock()

	res, runErr := runCtx.Run(context.Background())
	cleanup()
	rt.clearActive(runID)

	finalState := res.FinalState
	if finalState == nil {
		finalState, _ = runCtx.Store().ExportJSON()
	}

	result := RunResult{
		RunID:         runID,
		WorkflowID:    record.workflow.ID,
		TriggerID:     triggerID,
		PipelineID:    pipelineID,
		FinalState:    finalState,
		WaitForEvent:  res.WaitForEvent,
		WaitForEvents: res.WaitForEvents,
		WaitMode:      res.WaitMode,
		Checkpoint:    res.Checkpoint,
	}
	if runErr != nil {
		result.OK = false
		result.Error = runErr
		if res.Status == pipeline.StatusNeedsReconciliation {
			result.Status = pipeline.StatusNeedsReconciliation
			rt.parkRunFromSignal(runID, record, triggerID, pipelineID, runErr)
		} else if res.Status == "aborted" {
			result.Status = "aborted"
		} else {
			result.Status = "failed"
		}
	} else {
		result.OK = true
		result.Status = res.Status
		if result.Status == "" {
			result.Status = "succeeded"
		}
	}

	rt.mu.Lock()
	rt.outcomes[runID] = result
	rt.mu.Unlock()
	rt.setRunStatus(runID, result.Status)

	// Re-pause bookkeeping mirrors Resume's: register the new wait so the
	// next event finds the run.
	if result.Status == "paused" && res.Checkpoint != nil &&
		(res.WaitForEvent != "" || len(res.WaitForEvents) > 0) {
		rt.registerPausedRun(runID, record, triggerID, pipelineID, res, runCtx.Store())
	} else if result.Status == "paused" {
		rt.callOnPause(record, result)
	} else {
		rt.scheduler.Cancel(runID)
		rt.watchService.OnRunEnded(runID)
		rt.callOnComplete(record, result)
	}
	return result
}

// finalizeRecoveredRun closes a recovered run whose replay reached its
// full final state: writes the pipeline_completed fact, records the
// outcome, and completes the run. The rebuilt store provides the final
// state (rebuild is re-run for it).
func (rt *WorkflowRuntime) finalizeRecoveredRun(record *workflowRecord, runID, triggerID, pipelineID string, rebuild pipeline.RebuildFunc, pdef pipeline.PipelineDefinition) RunResult {
	var finalState map[string]any
	if rebuild != nil {
		if st2, _, err := rebuild(context.Background(), runID, pdef.ID); err == nil && st2 != nil {
			finalState, _ = st2.ExportJSON()
		}
	}
	if rt.actionLog != nil {
		rt.actionLog.Append(context.Background(), actionlog.Entry{
			RunID:      runID,
			PipelineID: pipelineID,
			Kind:       actionlog.KindPipelineCompleted,
			Type:       "pipeline:success",
			Duration:   0,
		})
		if anchoring, ok := rt.actionLog.(actionlog.ChainAnchoring); ok {
			_, _ = anchoring.AnchorChain(context.Background(), runID)
		}
	}
	result := RunResult{
		RunID:      runID,
		WorkflowID: record.workflow.ID,
		TriggerID:  triggerID,
		PipelineID: pipelineID,
		OK:         true,
		Status:     "succeeded",
		FinalState: finalState,
	}
	rt.mu.Lock()
	rt.outcomes[runID] = result
	rt.mu.Unlock()
	rt.setRunStatus(runID, "succeeded")
	rt.callOnComplete(record, result)
	return result
}

// parkRunFromSignal builds the parked record for a needs-reconciliation
// outcome, collecting the run's open intents from the log.
func (rt *WorkflowRuntime) parkRunFromSignal(runID string, record *workflowRecord, triggerID, pipelineID string, sig error) {
	nr, _ := pipeline.AsNeedsReconciliation(sig)
	if nr == nil {
		nr = &pipeline.NeedsReconciliationError{RunID: runID, PipelineID: pipelineID}
	}
	pr := &parkedRecon{
		runID:      runID,
		workflowID: record.workflow.ID,
		triggerID:  triggerID,
		pipelineID: pipelineID,
		defHash:    "",
	}
	if reader, ok := rt.actionLog.(actionlog.IntentReader); ok {
		if intents, err := reader.OpenIntents(context.Background(), runID); err == nil {
			pr.intents = intents
		}
	}
	rt.parkNeedsReconciliation(pr)
}

// registerPausedRun centralizes the paused-registry bookkeeping a pause
// result needs (mirror of Resume's re-pause block).
func (rt *WorkflowRuntime) registerPausedRun(runID string, record *workflowRecord, triggerID, pipelineID string, res pipeline.PipelineRunResult, st store.Store) {
	var eventTypes []string
	if len(res.WaitForEvents) > 0 {
		eventTypes = res.WaitForEvents
	} else {
		eventTypes = []string{res.WaitForEvent}
	}
	if err := rt.watchService.Register(runID, watch.WatchDescriptor{
		EventTypes: eventTypes,
		Mode:       res.WaitMode,
		Timeout:    res.Checkpoint.Timeout,
	}); err != nil {
		rt.logger.Error("reexecute: failed to register watch for re-paused run", "runId", runID, "error", err)
	}
	repaused := &pausedRun{
		runID:         runID,
		workflowID:    record.workflow.ID,
		triggerID:     triggerID,
		pipelineID:    pipelineID,
		defHash:       pipeline.WorkflowFingerprint(record.workflow),
		waitForEvent:  res.WaitForEvent,
		waitForEvents: res.WaitForEvents,
		waitMode:      res.WaitMode,
		store:         st,
		checkpoint:    res.Checkpoint,
	}
	rt.mu.Lock()
	rt.paused[runID] = repaused
	rt.pauseIndexPutLocked(repaused)
	rt.mu.Unlock()
	rt.writeFoldSnapshot(runID, st, repaused.defHash)
	rt.callOnPause(record, RunResult{
		RunID:         runID,
		WorkflowID:    record.workflow.ID,
		TriggerID:     triggerID,
		PipelineID:    pipelineID,
		Status:        "paused",
		WaitForEvent:  res.WaitForEvent,
		WaitForEvents: res.WaitForEvents,
		WaitMode:      res.WaitMode,
		Checkpoint:    res.Checkpoint,
		FinalState:    res.FinalState,
	})
	if buffered := rt.watchService.OnRunPaused(runID); buffered != nil {
		rt.Resume(runID, buffered.Patch)
	}
	rt.mu.Lock()
	current := rt.paused[runID]
	samePause := current != nil && current.checkpoint == res.Checkpoint
	rt.mu.Unlock()
	if samePause && res.Checkpoint.Cron != "" {
		rt.armCronAutoResume(runID, res.Checkpoint)
	}
}

// RetryRun re-executes a FAILED run under the same identity (spec P3-G6
// subset used by P1-G4's stage-retry proof): the replayer re-enters the
// failed stage — recorded outcomes inject, failed steps re-run — under a
// new rerun index, through the same global gate as any fresh segment.
// The actor and reason are recorded in the log before anything runs.
func (rt *WorkflowRuntime) RetryRun(ctx context.Context, runID, actor, reason string) RunResult {
	rt.mu.RLock()
	outcome, hasOutcome := rt.outcomes[runID]
	record := rt.workflows[outcome.WorkflowID]
	rt.mu.RUnlock()
	if !hasOutcome || record == nil {
		return RunResult{RunID: runID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeNotFound, "no retriable run found for "+runID)}
	}
	if outcome.Status == "succeeded" || outcome.Status == "paused" || outcome.Status == "aborted" {
		return RunResult{RunID: runID, WorkflowID: outcome.WorkflowID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeConflict,
				"run "+runID+" is "+outcome.Status+"; only failed runs can be retried")}
	}

	if rt.actionLog != nil {
		payload, _ := json.Marshal(map[string]any{
			"action": "retry",
			"actor":  actor,
			"reason": reason,
			"runId":  runID,
		})
		rt.actionLog.Append(ctx, actionlog.Entry{
			RunID:   runID,
			Kind:    actionlog.KindOperatorAction,
			Type:    "operator:retry",
			Payload: payload,
		})
	}
	return rt.reexecuteRun(record, runID, outcome.TriggerID, outcome.PipelineID)
}

// ReconcileRun resolves a parked run's open intents through the owning
// nodes' reconcilers (spec P1-G8): Succeeded records the outcome and
// continues the run; Failed permits one new attempt generation under the
// same logical key; Unknown leaves the run parked.
func (rt *WorkflowRuntime) ReconcileRun(ctx context.Context, runID string) RunResult {
	rt.mu.RLock()
	pr, parked := rt.needsRecon[runID]
	rt.mu.RUnlock()
	if !parked {
		return RunResult{RunID: runID, Status: "failed",
			Error: core.NewSystemError(core.ErrCodeNotFound, "no needs-reconciliation run found for "+runID)}
	}
	rt.mu.RLock()
	record := rt.workflows[pr.workflowID]
	rt.mu.RUnlock()
	if record == nil {
		return RunResult{RunID: runID, Status: pipeline.StatusNeedsReconciliation,
			Error: core.NewSystemError(core.ErrCodeNotFound, "workflow "+pr.workflowID+" no longer registered")}
	}

	// Intents may have been closed since parking (a concurrent reconcile):
	// re-derive from the log — it is the authority.
	reader, canRead := rt.actionLog.(actionlog.IntentReader)
	if !canRead {
		return RunResult{RunID: runID, Status: pipeline.StatusNeedsReconciliation,
			Error: core.NewSystemError(core.ErrCodeExecutionFailed, "action log cannot enumerate intents")}
	}
	intents, err := reader.OpenIntents(ctx, runID)
	if err != nil {
		return RunResult{RunID: runID, Status: pipeline.StatusNeedsReconciliation, Error: err}
	}
	if len(intents) == 0 {
		// Nothing left open: continue the run.
		rt.mu.Lock()
		delete(rt.needsRecon, runID)
		rt.mu.Unlock()
		return rt.reexecuteRun(record, runID, pr.triggerID, pr.pipelineID)
	}

	// The state the reconcilers see: the folded state as of the open step
	// (StateAt folds everything recorded before it).
	pdef, ok := record.workflow.Pipelines[pr.pipelineID]
	if !ok {
		if alt, altOK := record.workflow.Pipelines[pr.triggerID]; altOK {
			pdef = alt
		}
	}
	resolveDef := func(id string) (*pipeline.PipelineDefinition, bool) {
		if d, found := record.workflow.FindPipeline(id); found {
			return d, true
		}
		if id == pdef.ID {
			d := pdef
			return &d, true
		}
		return nil, false
	}
	var reconcileState map[string]any
	if rp := replay.NewReplayer(rt.actionLog, resolveDef); rp != nil {
		rp.SetBlobStore(rt.blobStore)
		if state, serr := rp.StateAt(ctx, runID, pdef.ID, replay.StepAddress{}); serr == nil {
			reconcileState = state
		}
	}
	if reconcileState == nil {
		reconcileState = map[string]any{}
	}

	for _, intent := range intents {
		nodeKind := intentNodeKind(intent)
		def, hasDef := nodekit.Get(nodeKind)
		if !hasDef || def.Reconcile == nil {
			rt.logger.Warn("reconcile: node kind has no reconciler; intent stays open",
				"runId", runID, "nodeKind", nodeKind, "key", intent.IdempotencyKey)
			continue
		}
		nCtx := nodekit.NodeRunContext{
			NodeID: intent.StepID,
			RunID:  runID,
			State:  reconcileState,
			Store:  pr.store,
			Logger: rt.logger,
			Env:    rt.env,
			Secret: rt.secretLookup(),
		}
		result := def.Reconcile(ctx, nCtx, nodekit.ReconcileIntent{
			RunID:          runID,
			PipelineID:     intent.PipelineID,
			StageID:        intent.StageID,
			StepID:         intent.StepID,
			NodeKind:       nodeKind,
			IdempotencyKey: intent.IdempotencyKey,
		})
		switch result.Decision {
		case nodekit.ReconcileSucceeded:
			outcome, _ := json.Marshal(map[string]any{"reconciled": true, "key": intent.IdempotencyKey})
			if result.Outcome != nil {
				outcome, _ = json.Marshal(result.Outcome)
			}
			if _, err := rt.actionLog.Append(ctx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     intent.RerunIndex,
				PipelineID:     intent.PipelineID,
				Kind:           actionlog.KindStepOutcome,
				Type:           "step:outcome",
				StageID:        intent.StageID,
				StepID:         intent.StepID,
				IdempotencyKey: intent.IdempotencyKey,
				Output:         outcome,
			}); err != nil {
				return RunResult{RunID: runID, Status: pipeline.StatusNeedsReconciliation,
					Error: core.NewSystemError(core.ErrCodeLogWriteFailed, "reconciled outcome could not be recorded").WithCause(err)}
			}
		case nodekit.ReconcileFailed:
			msg := "provider reports definitive failure"
			if result.Err != nil {
				msg = result.Err.Error()
			}
			if _, err := rt.actionLog.Append(ctx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     intent.RerunIndex,
				PipelineID:     intent.PipelineID,
				Kind:           actionlog.KindStepOutcome,
				Type:           "step:outcome",
				StageID:        intent.StageID,
				StepID:         intent.StepID,
				IdempotencyKey: intent.IdempotencyKey,
				Error:          msg,
			}); err != nil {
				return RunResult{RunID: runID, Status: pipeline.StatusNeedsReconciliation,
					Error: core.NewSystemError(core.ErrCodeLogWriteFailed, "reconciled failure could not be recorded").WithCause(err)}
			}
		default:
			// Unknown: the run stays parked (INV-3); the backoff policy
			// (P3-G3) re-queries on a jittered, persisted schedule.
			rt.setRunStatus(runID, pipeline.StatusNeedsReconciliation)
			if rt.reconcileBackoffPolicy != (backoff.Policy{}) {
				rt.scheduleReconcileRetry(runID, rt.reconcileAttemptCount(runID))
			}
			return RunResult{RunID: runID, WorkflowID: pr.workflowID, Status: pipeline.StatusNeedsReconciliation,
				Error: core.NewSystemError(core.ErrCodeNeedsReconciliation,
					"reconciler cannot determine outcome for key "+intent.IdempotencyKey+" yet; run stays parked")}
		}
	}

	rt.mu.Lock()
	delete(rt.needsRecon, runID)
	rt.mu.Unlock()
	return rt.reexecuteRun(record, runID, pr.triggerID, pr.pipelineID)
}

// reconcileAttemptCount counts the run's persisted retry schedule
// entries — the attempt index for the backoff policy.
func (rt *WorkflowRuntime) reconcileAttemptCount(runID string) int {
	if rt.actionLog == nil {
		return 0
	}
	ctx := context.Background()
	latest, err := rt.actionLog.LatestRerunIndex(ctx, runID)
	if err != nil || latest < 0 {
		return 0
	}
	count := 0
	for idx := 0; idx <= latest; idx++ {
		entries, err := rt.actionLog.All(ctx, runID, idx)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.Kind == actionlog.KindReconcileRetry {
				count++
			}
		}
	}
	return count
}

// intentNodeKind extracts the node kind a step_intent entry recorded.
func intentNodeKind(intent actionlog.Entry) string {
	if len(intent.Payload) == 0 {
		return ""
	}
	var payload map[string]any
	if json.Unmarshal(intent.Payload, &payload) != nil {
		return ""
	}
	kind, _ := payload["nodeKind"].(string)
	return kind
}

// ---------------------------------------------------------------------------
// Trigger idempotency on a business key (spec P1-G9)
// ---------------------------------------------------------------------------

// DedupeStore records durable trigger-dedupe claims: one claim per
// (workflow, trigger, key); claims outside the retention window may be
// re-claimed.
type DedupeStore interface {
	// Claim returns true when this call is the FIRST claim for the key
	// within the window (the caller may start a run), false when a prior
	// claim is still in force.
	Claim(ctx context.Context, workflowID, triggerID, key string, window time.Duration) (bool, error)
}

// logDedupe backs DedupeStore with the action log: claims are
// KindTriggerDedupe entries, so they survive restarts with the log.
type logDedupe struct {
	log  actionlog.Store
	mu   sync.Mutex
	seen map[string]time.Time // workflowID\x1ftriggerID\x1fkey → claim time
}

// NewLogDedupe builds a dedupe store over the given action log.
func NewLogDedupe(log actionlog.Store) DedupeStore {
	return &logDedupe{log: log, seen: make(map[string]time.Time)}
}

func (d *logDedupe) Claim(ctx context.Context, workflowID, triggerID, key string, window time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := workflowID + "\x1f" + triggerID + "\x1f" + key
	now := time.Now()
	if at, ok := d.seen[k]; ok && (window <= 0 || now.Sub(at) < window) {
		return false, nil
	}
	// Memo miss (fresh process, evicted): consult the durable record —
	// claims survive restarts because they ARE log entries (P1-G9).
	if prior, found, err := d.findClaim(ctx, workflowID, triggerID, key); err == nil && found &&
		(window <= 0 || now.Sub(prior) < window) {
		d.seen[k] = prior
		return false, nil
	}
	payload, _ := json.Marshal(map[string]any{
		"workflowId": workflowID,
		"triggerId":  triggerID,
		"key":        key,
	})
	_, err := d.log.Append(ctx, actionlog.Entry{
		RunID:      "dedupe:" + workflowID + ":" + triggerID,
		Kind:       actionlog.KindTriggerDedupe,
		Type:       "trigger:dedupe",
		Payload:    payload,
		Attributes: map[string]string{"key": key},
	})
	if err != nil {
		return false, err
	}
	d.seen[k] = now
	return true, nil
}

// findClaim scans the dedupe pseudo-run's entries for the newest prior
// claim of this key.
func (d *logDedupe) findClaim(ctx context.Context, workflowID, triggerID, key string) (time.Time, bool, error) {
	entries, err := d.log.All(ctx, "dedupe:"+workflowID+":"+triggerID, 0)
	if err != nil {
		return time.Time{}, false, err
	}
	var latest time.Time
	found := false
	for _, e := range entries {
		if e.Kind != actionlog.KindTriggerDedupe || len(e.Payload) == 0 {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(e.Payload, &payload) != nil {
			continue
		}
		if w, _ := payload["workflowId"].(string); w != workflowID {
			continue
		}
		if tr, _ := payload["triggerId"].(string); tr != triggerID {
			continue
		}
		if kk, _ := payload["key"].(string); kk != key {
			continue
		}
		if e.Timestamp.After(latest) {
			latest = e.Timestamp
			found = true
		}
	}
	return latest, found, nil
}
