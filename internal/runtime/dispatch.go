// Event dispatch and run entry paths: bus-event fan-out to triggers and
// paused runs, spawn/execute/invoke/abort, and the compile-and-run
// convenience. Split out of runtime.go by R.1 (pure move).
package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/pipeline"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/pkg/timeline"
	"github.com/asaidimu/hermes/pkg/watch"
)

// initiatorEventKey carries the run initiator from RunOptions to
// executePipeline without becoming a user-visible state field (P4-G6).
const initiatorEventKey = "__hermes_initiator__"

// dispatch fans a bus event out to every matching trigger and spawns runs in
// the background (mirrors WorkflowRuntime.dispatch + spawnRun). It also resumes
// any paused runs that are waiting for this event type.
func (rt *WorkflowRuntime) dispatch(eventType string, evt events.PipelineEvent) {
	// @note #review-20260822-039 issue P1 resolved status=resolved priority=P1 tags=#review,#concurrency : TOCTOU race in dispatch between lock acquisitions
	//
	// Resolved: Snapshot toResume candidates, route entries, and workflow records under a single lock acquisition.
	type matchedRoute struct {
		trigger   pipeline.WorkflowTrigger
		triggerID string
		record    *workflowRecord
	}

	rt.mu.Lock()
	var toResume []*pausedRun
	for _, pr := range rt.paused {
		// Single event match (backward compat).
		if pr.waitForEvent == eventType {
			toResume = append(toResume, pr)
			continue
		}
		// Multi-event match: check if this event is in the wait list.
		if len(pr.waitForEvents) > 0 {
			for _, we := range pr.waitForEvents {
				if we == eventType {
					// Record the received event.
					if pr.checkpoint.ReceivedEvents == nil {
						pr.checkpoint.ReceivedEvents = []string{}
					}
					// Avoid duplicates.
					found := false
					for _, re := range pr.checkpoint.ReceivedEvents {
						if re == eventType {
							found = true
							break
						}
					}
					if !found {
						pr.checkpoint.ReceivedEvents = append(pr.checkpoint.ReceivedEvents, eventType)
					}
					// Check if condition is met.
					if rt.multiEventConditionMet(pr) {
						toResume = append(toResume, pr)
					}
					break
				}
			}
		}
	}

	bucket := rt.index[eventType]
	routes := make([]matchedRoute, 0, len(bucket))
	for _, entry := range bucket {
		if rec, ok := rt.workflows[entry.workflowID]; ok && rec != nil {
			routes = append(routes, matchedRoute{
				trigger:   entry.trigger,
				triggerID: entry.triggerID,
				record:    rec,
			})
		}
	}
	rt.mu.Unlock()

	for _, pr := range toResume {
		go func(p *pausedRun) {
			rt.Resume(p.runID, evt.Payload)
		}(pr)
	}

	if len(routes) == 0 && len(toResume) == 0 {
		return
	}
	evt.Type = eventType
	if evt.Timestamp == 0 {
		evt.Timestamp = time.Now().UnixMilli()
	}

	for _, r := range routes {
		matched := true
		if r.trigger.Predicate != nil {
			matched = r.trigger.Predicate(evt)
		}
		if !matched {
			continue
		}

		// P1-G9: triggers that declare an idempotency business key claim
		// it durably before spawning — 50 concurrent deliveries of one
		// key start exactly one run, and the claim survives a restart.
		if rt.triggerDedupe != nil && r.trigger.IdempotencyKey != "" {
			if key, ok := evt.Payload[r.trigger.IdempotencyKey].(string); ok && key != "" {
				first, err := rt.triggerDedupe.Claim(context.Background(), r.record.workflow.ID, r.triggerID, key, rt.dedupeWindow)
				if err != nil {
					rt.logger.Error("trigger: dedupe claim failed; refusing to spawn", "workflowId", r.record.workflow.ID, "key", key, "error", err)
					continue
				}
				if !first {
					rt.logger.Info("trigger: duplicate delivery for idempotency key; no run started", "workflowId", r.record.workflow.ID, "triggerId", r.triggerID, "key", key)
					continue
				}
			}
		}

		ok, release := r.record.gate.tryAcquire()
		if !ok {
			rt.logger.Warn(`[WorkflowRuntime] run rejected by execution gate for workflow "` + r.record.workflow.ID + `"`)
			continue
		}
		go func(rec *workflowRecord, tid string, ev events.PipelineEvent) {
			defer release()
			rt.spawnRun(rec, tid, ev)
		}(r.record, r.triggerID, evt)
	}
}

// waitEventTypes returns the event types a paused run waits on (the
// dispatch index keys). Single-event waits report their one type;
// multi-event waits report the full list.
func (pr *pausedRun) waitEventTypes() []string {
	if len(pr.waitForEvents) > 0 {
		return pr.waitForEvents
	}
	if pr.waitForEvent != "" {
		return []string{pr.waitForEvent}
	}
	return nil
}

// pauseIndexPutLocked registers a paused run under every event type it
// waits for (P4.6 dispatch index). Caller holds rt.mu.
func (rt *WorkflowRuntime) pauseIndexPutLocked(pr *pausedRun) {
	for _, et := range pr.waitEventTypes() {
		m := rt.pausedByEvent[et]
		if m == nil {
			m = make(map[string]*pausedRun)
			rt.pausedByEvent[et] = m
		}
		m[pr.runID] = pr
	}
}

// pauseIndexDeleteLocked removes a paused run from the dispatch index.
// Caller holds rt.mu.
func (rt *WorkflowRuntime) pauseIndexDeleteLocked(pr *pausedRun) {
	for _, et := range pr.waitEventTypes() {
		if m := rt.pausedByEvent[et]; m != nil {
			delete(m, pr.runID)
		}
	}
}

// multiEventConditionMet checks if a multi-event pause condition is satisfied.
func (rt *WorkflowRuntime) multiEventConditionMet(pr *pausedRun) bool {
	received := pr.checkpoint.ReceivedEvents
	if received == nil {
		received = []string{}
	}
	if pr.waitMode == "all" {
		// All events must be received.
		return len(received) >= len(pr.waitForEvents)
	}
	// Default: "any" — at least one event received.
	return len(received) > 0
}

// spawnRun executes a pipeline for a trigger and fires onComplete. It runs
// synchronously within its goroutine; callers dispatch it in the background.
func (rt *WorkflowRuntime) spawnRun(record *workflowRecord, triggerID string, evt events.PipelineEvent) {
	result := rt.executePipeline(record, triggerID, evt)
	runID := result.RunID
	if result.Status == "paused" {
		// Track the paused run so it can be resumed when the awaited event(s) arrive.
		if result.Checkpoint != nil && (result.WaitForEvent != "" || len(result.WaitForEvents) > 0) {
			timeoutMs := result.Checkpoint.Timeout

			// Determine which event types to subscribe to.
			var eventTypes []string
			if len(result.WaitForEvents) > 0 {
				eventTypes = result.WaitForEvents
			} else {
				eventTypes = []string{result.WaitForEvent}
			}

			// Register with WatchService (pre-pause buffering)
			if err := rt.watchService.Register(runID, watch.WatchDescriptor{
				EventTypes: eventTypes,
				Mode:       result.WaitMode,
				Timeout:    timeoutMs,
			}); err != nil {
				rt.logger.Error("spawnRun: failed to register watch for paused run", "runId", runID, "error", err)
			}

			rt.mu.Lock()
			newPaused := &pausedRun{
				runID:         runID,
				workflowID:    record.workflow.ID,
				triggerID:     triggerID,
				pipelineID:    result.PipelineID,
				defHash:       pipeline.WorkflowFingerprint(record.workflow),
				waitForEvent:  result.WaitForEvent,
				waitForEvents: result.WaitForEvents,
				waitMode:      result.WaitMode,
				store:         rt.stores[runID],
				checkpoint:    result.Checkpoint,
			}
			rt.paused[runID] = newPaused
			rt.pauseIndexPutLocked(newPaused)
			if meta, ok := rt.runMetas[runID]; ok {
				meta.Status = timeline.StatusPaused
			}
			rt.mu.Unlock()

			// H2.2: persist the fold snapshot at the pause (before buffered
			// delivery — a chained re-pause's own bookkeeping overwrites with
			// the newer snapshot). Best-effort; the walk covers any miss.
			rt.writeFoldSnapshot(runID, newPaused.store, newPaused.defHash)

			rt.callOnPause(record, result)

			// Notify WatchService that run is now paused
			if bufferedEvent := rt.watchService.OnRunPaused(runID); bufferedEvent != nil {
				// Buffered event found - resume immediately (synchronous,
				// per the pinned chained-re-pause contract).
				rt.Resume(runID, bufferedEvent.Patch)
			}

			// C5-fix (20261003): arm the cron auto-resume only if the run is
			// STILL paused on THIS checkpoint after the buffered-event resume
			// settled — the resume may have re-paused the run on a newer wait
			// (which armed its own schedule) or completed it. Pre-fix the arm
			// was unconditional, so a stale schedule could land on top of a
			// newer wait and resume it as if cron-authorized (H5 ordering).
			rt.mu.Lock()
			current := rt.paused[runID]
			samePause := current != nil && current.checkpoint == result.Checkpoint
			rt.mu.Unlock()
			if samePause && result.Checkpoint.Cron != "" {
				rt.armCronAutoResume(runID, result.Checkpoint)
			}
		} else {
			rt.callOnPause(record, result)
		}
		return
	}
	if result.Status == pipeline.StatusNeedsReconciliation {
		// Park the run: not failed, not retried — an effect outcome is
		// unknown and reconciliation owns the next step (P1-G1/P1-G8).
		pr := &parkedRecon{
			runID:      runID,
			workflowID: record.workflow.ID,
			triggerID:  triggerID,
			pipelineID: result.PipelineID,
			store:      rt.stores[runID],
		}
		if reader, ok := rt.actionLog.(actionlog.IntentReader); ok {
			if intents, err := reader.OpenIntents(context.Background(), runID); err == nil {
				pr.intents = intents
			}
		}
		rt.parkNeedsReconciliation(pr)
		return
	}
	rt.callOnComplete(record, result)
}

// Invoke runs a trigger's pipeline directly and awaits the result (mirrors
// WorkflowRuntime.invoke). It bypasses the event bus and execution gate.
func (rt *WorkflowRuntime) Invoke(workflowID, triggerID string, evt events.PipelineEvent) RunResult {
	rt.mu.Lock()
	record := rt.workflows[workflowID]
	rt.mu.Unlock()
	if record == nil {
		return RunResult{
			OK:     false,
			Status: "failed",
			Error:  core.NewSystemError(core.ErrCodeNotFound, `[WorkflowRuntime] invoke() failed: workflow "`+workflowID+`" is not registered.`),
		}
	}
	if _, ok := record.workflow.Pipelines[triggerID]; !ok {
		return RunResult{
			OK:         false,
			WorkflowID: workflowID,
			Status:     "failed",
			Error: core.NewSystemError(core.ErrCodeNotFound,
				`[WorkflowRuntime] invoke() failed: no pipeline definition for workflow "`+workflowID+`" trigger "`+triggerID+`".`),
		}
	}
	result := rt.executePipeline(record, triggerID, evt)
	if result.Status == "paused" {
		rt.callOnPause(record, result)
	} else {
		rt.callOnComplete(record, result)
	}
	return result
}

// AbortRun aborts a running pipeline (mirrors WorkflowRuntime.abortRun).
func (rt *WorkflowRuntime) AbortRun(runID string) {
	rt.mu.Lock()
	ctx := rt.active[runID]
	rt.mu.Unlock()
	if ctx != nil {
		ctx.Abort(core.NewSystemError(core.ErrCodeAbort, "pipeline execution aborted"))
	}
}

// Run compiles a workflow graph, registers it, emits the manual trigger event,
// and awaits the run outcome. Used by the HTTP server adapter (Phase 7).
// A paused run returns its paused result (RunID, wait, Checkpoint) and keeps
// the workflow registered so rt.Resume(runID, payload) can continue it;
// the caller owns Deregister after the resumed run reaches a terminal state.
func (rt *WorkflowRuntime) Run(ctx context.Context, nodes []compiler.Node, edges []compiler.Edge, opts ...RunOptions) (RunResult, error) {
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	wf, err := compiler.Compile(nodes, edges, opt.Registry)
	if err != nil {
		return RunResult{}, err
	}

	done := make(chan RunResult, 1)
	if err := rt.Register(wf, RegisterOptions{
		Mode:      Mode{Type: "transient"},
		OnPrepare: opt.OnPrepare,
		OnComplete: func(res RunResult) {
			select {
			case done <- res:
			default:
			}
			if opt.OnComplete != nil {
				opt.OnComplete(res)
			}
		},
		OnPause: func(res RunResult) {
			select {
			case done <- res:
			default:
			}
			if opt.OnPause != nil {
				opt.OnPause(res)
			}
		},
		OnResume: opt.OnResume,
	}); err != nil {
		return RunResult{}, err
	}

	triggerPayload := map[string]any{}
	if opt.Initiator != "" {
		triggerPayload[initiatorEventKey] = opt.Initiator
	}
	rt.bus.Emit(ctx, ManualEvent, events.PipelineEvent{Payload: triggerPayload})

	timeout := opt.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	// @note #review-20260822-038 issue P1 resolved status=resolved priority=P1 tags=#review,#bug : Timer leak in select
	//
	// Resolved: Use time.NewTimer with explicit defer timer.Stop().
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-done:
		if res.Status != "paused" {
			rt.Deregister(wf.ID)
		}
		return res, nil
	case <-ctx.Done():
		rt.Deregister(wf.ID)
		return RunResult{}, ctx.Err()
	case <-timer.C:
		rt.Deregister(wf.ID)
		return RunResult{}, core.NewSystemError(core.ErrCodeTimeout, "workflow run timed out")
	}
}

// ---------------------------------------------------------------------------
// Pipeline execution
// ---------------------------------------------------------------------------

func (rt *WorkflowRuntime) executePipeline(record *workflowRecord, triggerID string, evt events.PipelineEvent) RunResult {
	initiator, _ := evt.Payload[initiatorEventKey].(string)
	// P4-G5: strict-profile workflows refuse NEW runs while the safe-boot
	// gate is closed (recovery/reconciliation unfinished, or strict host
	// has not called BootComplete). Recovery re-executions and paused
	// resumes use other entry points and are not gated here. Non-strict
	// workflows are unaffected.
	strict := rt.strictProfile || (record != nil && record.opts.StrictProfile)
	if strict && rt.safeBootActive.Load() {
		rt.logger.Warn("run rejected by safe-boot gate (recovery not complete)",
			"workflowId", record.workflow.ID, "triggerId", triggerID)
		return RunResult{
			WorkflowID: record.workflow.ID,
			TriggerID:  triggerID,
			Status:     "failed",
			Error: core.NewSystemError(core.ErrCodeSafeBoot,
				"safe boot: new runs of strict-profile workflows are refused until recovery finishes or BootComplete is called"),
		}
	}

	// H5: the GLOBAL segment gate. Acquired before anything is created — a
	// rejected start mints no store, no run id, no meta. The slot covers
	// the whole segment (Run to its terminal/pause boundary; a paused run
	// releases it — bookkeeping, not CPU). Overflow mirrors the
	// per-workflow gate: typed ErrCodeConflict drop.
	ok, release := rt.acquireRunSegment()
	if !ok {
		rt.logger.Warn("run rejected by the global run gate (Options.MaxActiveRuns)",
			"workflowId", record.workflow.ID, "triggerId", triggerID)
		return RunResult{
			WorkflowID: record.workflow.ID,
			TriggerID:  triggerID,
			Status:     "failed",
			Error: core.NewSystemError(core.ErrCodeConflict,
				"global run gate: Options.MaxActiveRuns concurrently executing segments reached"),
		}
	}
	defer release()

	wf := record.workflow
	def := wf.Pipelines[triggerID]
	if def.ID == "" {
		return rt.finishRun(record, RunResult{
			WorkflowID: wf.ID,
			TriggerID:  triggerID,
			Status:     "failed",
			Error:      core.NewSystemError(core.ErrCodeNotFound, "no pipeline definition for trigger "+triggerID),
		})
	}

	// Creating the state document creates the run: its minted _id_ is the run id.
	st, err := rt.newStore()
	if err != nil || st == nil {
		return rt.finishRun(record, RunResult{
			WorkflowID: wf.ID,
			TriggerID:  triggerID,
			Status:     "failed",
			Error:      core.NewSystemError(core.ErrCodeExecutionFailed, "failed to create store for run: "+fmt.Sprintf("%v", err)),
		})
	}
	runID := st.ID()

	// @note #review-20260910-006 observation P3 resolved status=resolved priority=P3 tags=#review,#audit : rerunIndex is never incremented, so resume attempts share one audit trail
	// @author hermes-review
	//
	// Resolved: this seeds attempt 0 for a brand-new run, which was always
	// correct on its own. The gap was that Resume re-read the old RAM
	// rerunIdx map instead of calling nextRerunIndex again, so every forced
	// recovery reused attempt 0's audit trail. Resume now calls
	// nextRerunIndex on each resume, so LatestRerunIndex advances past 0
	// and each retry gets its own trail, honoring the
	// FactoryOptions.RerunIndex contract end to end. S.2 deleted the RAM
	// map entirely — nextRerunIndex derives from the log, the only place
	// the index lives.
	rerunIndex := rt.nextRerunIndex(context.Background(), runID)

	// Per-run bookkeeping registration. Eviction policy: see the resolved
	// #review-20260910-004 note attached to purgeExpiredRuns — terminal
	// runs' stores are reclaimed by the janitor after the grace
	// horizon; runMetas/outcomes history is bounded by Options.RunHistoryTTL.
	wfHash := pipeline.WorkflowFingerprint(wf)
	rt.mu.Lock()
	rt.stores[runID] = st
	meta := &timeline.RunTimelineMeta{
		RunID:      runID,
		PipelineID: def.ID,
		StartTime:  time.Now().UnixMilli(),
		Status:     timeline.StatusRecording,
		DefHash:    wfHash,
	}
	if initiator != "" {
		meta.Metadata = map[string]any{"initiator": initiator}
	}
	rt.runMetas[runID] = meta
	rt.mu.Unlock()
	if initiator != "" {
		rt.logOperatorAction(context.Background(), runID, "start", initiator, "run initiated")
	}

	// The run's bus scopes under the root bus so all pipeline events bubble to
	// the runtime bus (external subscribers and timeline recorder see them).
	// @note #scoped-bus-opportunity-003 issue status=resolved priority=P2 tags=#event-bus,#isolation : Empty EventPath scoping provides no real isolation
	//
	// Resolved: see the matching note in Resume() above — scope with a real
	// ["pipeline", runID, label] path node instead of an empty EventPath{},
	// so PipelineEvent.Path (consumed by the frontend timeline) identifies
	// the run that produced each event.
	bus := rt.bus.Scope(events.EventPath{}.Append("pipeline", runID, def.Label))

	// P3-G7: the run's deadline (measured from start); zero = none.
	var deadline time.Time
	if rt.runDeadline > 0 {
		deadline = rt.clockFn().Add(rt.runDeadline)
	}
	factory := pipeline.NewFactory(def, pipeline.FactoryOptions{
		Logger:             rt.logger,
		ActionLog:          rt.actionLog,
		RerunIndex:         rerunIndex,
		RunEnv:             rt.env,
		SecretLookup:       rt.secretLookup(),
		WorkflowHash:       wfHash,
		LogPolicy:          rt.logPolicy,
		Classifier:         rt.classifier,
		CrashHook:          rt.crashHook,
		Deadline:           deadline,
		Interceptors:       rt.interceptors,
		Authorizer:         rt.authorizer,
		RequireAuthorizer:  rt.requireAuthorizer,
		Meters:             rt.meters,
		BlobStore:          rt.blobStore,
		BlobThresholdBytes: rt.blobThresholdBytes,
		ChildLauncher:      rt.childLauncher,
	})
	runCtx := factory.Prepare(runID, st, bus)

	// Seed run linkage so crash recovery can resolve the workflow directly,
	// plus the trigger event metadata. Payload keys become top-level state
	// fields so configs can address them with the standardized dotted path
	// (e.g. `status`, `userId`).
	// @note #review-20260822-047 issue status=resolved priority=P2 tags=#review,#error-handling : Store update errors discarded when seeding trigger metadata
	//
	// Resolved: log each discarded error instead of ignoring it, matching
	// the same best-effort-but-now-visible choice used for the other
	// discarded-store-update notes in this file (review-20260822-048) and
	// pkg/pipeline/context.go (review-20260822-033, review-20260825-001).
	// M7 (plan P4.9): ONE Update seeds run metadata, trigger event
	// metadata, and every trigger payload key — the old path took the
	// store write lock once per key. Errors are still logged, not
	// discarded (see the resolved #review-20260822-047); SetValue-style
	// writes cannot fail on either shipped Store implementation, so the
	// per-key best-effort semantics collapse into the whole-seed case.
	if err := st.Update(context.Background(), func(state map[string]any) error {
		state[store.RunMetaKey] = map[string]any{
			"workflowId": wf.ID,
			"triggerId":  triggerID,
			"pipelineId": def.ID,
		}
		state["__trigger_event__"] = map[string]any{
			"type":      evt.Type,
			"payload":   evt.Payload,
			"timestamp": evt.Timestamp,
		}
		if evt.Payload != nil {
			for key, val := range evt.Payload {
				if key == initiatorEventKey {
					continue
				}
				state[key] = val
			}
		}
		return nil
	}); err != nil {
		rt.logger.Error("trigger: failed to seed run state", "runId", runID, "workflowId", wf.ID, "error", err)
	}

	// H5: the state budget at the spawn boundary. The initial state
	// (payload + seeds) exceeding Options.MaxStateBytes fails the start
	// before any user code runs; the minted store document is cleaned out
	// of the runtime's bookkeeping (its durable row, if the backend
	// persists one, is left for the host's retention).
	if rt.maxStateBytes > 0 {
		if exported, err := st.ExportJSON(); err == nil {
			if b, err := json.Marshal(exported); err == nil && int64(len(b)) > rt.maxStateBytes {
				rt.mu.Lock()
				delete(rt.stores, runID)
				delete(rt.runMetas, runID)
				rt.mu.Unlock()
				rt.logger.Error("spawn rejected: initial state exceeds Options.MaxStateBytes",
					"runId", runID, "bytes", len(b), "budget", rt.maxStateBytes)
				return RunResult{
					RunID:      runID,
					WorkflowID: wf.ID,
					TriggerID:  triggerID,
					PipelineID: def.ID,
					Status:     "failed",
					Error: core.NewSystemError(core.ErrCodeValidation,
						fmt.Sprintf("initial state %d bytes exceeds Options.MaxStateBytes %d", len(b), rt.maxStateBytes)),
				}
			}
		}
	}

	resolver, cleanup := rt.initResources(record, bus, runID, def.ID)
	if len(resolver) > 0 {
		runCtx.SetResourceResolver(func(key string) (any, bool) {
			v, ok := resolver[key]
			return v, ok
		})
	}

	rt.mu.Lock()
	rt.active[runID] = runCtx
	rt.mu.Unlock()

	handle := &RunHandle{
		RunID:      runID,
		WorkflowID: wf.ID,
		TriggerID:  triggerID,
		PipelineID: def.ID,
		Store:      st,
		Event:      evt,
		Context:    runCtx,
		Events:     bus,
	}

	if record.opts.OnPrepare != nil {
		if err := record.opts.OnPrepare(handle); err != nil {
			cleanup()
			rt.clearActive(runID)
			return rt.finishRun(record, RunResult{
				RunID:      runID,
				WorkflowID: wf.ID,
				TriggerID:  triggerID,
				PipelineID: def.ID,
				Status:     "failed",
				Error:      core.NewSystemError(core.ErrCodeExecutionFailed, "onPrepare hook failed: "+err.Error()),
			})
		}
	}

	res, runErr := runCtx.Run(context.Background())

	cleanup()
	rt.clearActive(runID)

	// M1 (plan P4.9): reuse the segment's own final-state snapshot —
	// Run() exported it at its terminal/pause boundary; a fresh
	// st.ExportJSON() here copied the same state a second time.
	finalState := res.FinalState
	if finalState == nil {
		finalState, _ = st.ExportJSON()
	}

	result := RunResult{
		RunID:      runID,
		WorkflowID: wf.ID,
		TriggerID:  triggerID,
		PipelineID: def.ID,
		FinalState: finalState,
	}
	if runErr != nil {
		result.OK = false
		result.Status = "failed"
		if res.Status == "aborted" {
			result.Status = "aborted"
		}
		if res.Status == pipeline.StatusNeedsReconciliation {
			// The run is parked, not failed (P1-G1/P1-G5): spawnRun's
			// bookkeeping handles the parking.
			result.Status = pipeline.StatusNeedsReconciliation
		}
		if res.Status == pipeline.StatusExpired {
			// The deadline passed (P3-G7): expired, not failed.
			result.Status = pipeline.StatusExpired
		}
		result.Error = runErr
	} else {
		result.OK = true
		result.Status = res.Status
		if result.Status == "" {
			result.Status = "succeeded"
		}
	}

	// Propagate pause fields from pipeline result.
	if res.WaitForEvent != "" {
		result.WaitForEvent = res.WaitForEvent
	}
	if len(res.WaitForEvents) > 0 {
		result.WaitForEvents = res.WaitForEvents
	}
	if res.WaitMode != "" {
		result.WaitMode = res.WaitMode
	}
	if res.Checkpoint != nil {
		result.Checkpoint = res.Checkpoint
	}

	rt.mu.Lock()
	rt.outcomes[runID] = result
	rt.mu.Unlock()
	rt.setRunStatus(runID, result.Status)

	return result
}

// secretLookup adapts the configured secret funcs (Options.SecretGet, R.3)
// into the context-free
// lookup function steps receive. Secrets are resolved lazily at execution
// time; no request context is available (or needed) for host-backed stores.
func (rt *WorkflowRuntime) secretLookup() func(key string) (any, bool) {
	return func(key string) (any, bool) {
		if rt.secretGet == nil {
			return nil, false
		}
		return rt.secretGet(context.Background(), key)
	}
}

// newStore mints a brand-new run store. The store's ID() becomes the run
// identifier; a run IS its state document. Falls back to a bare MemoryStore
// when no factory is configured or the factory errors.
func (rt *WorkflowRuntime) newStore() (store.Store, error) {
	if rt.storeFactory != nil {
		st, err := rt.storeFactory()
		if err != nil || st == nil {
			if rt.logger != nil {
				rt.logger.Error("store factory failed, falling back to memory store", map[string]any{"error": fmt.Sprintf("%v", err)})
			}
			return store.NewMemoryStore(nil), nil
		}
		return st, nil
	}
	return store.NewMemoryStore(nil), nil
}
