package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/extension"
	"github.com/asaidimu/hermes/pkg/store"

	"go.uber.org/zap"
)

// @note #review-20260910-010 todo P2 resolved status=resolved priority=P2 tags=#review,#style : gofmt -s was not clean — 12 files failed gofmt -s -l at review time
// @author hermes-review
//
// Resolved: gofmt -s -l . (go1.27rc1) listed 12 files before this review's
// mechanical pass: pkg/actionlog/actionlog.go, pkg/effect/effect.go,
// pkg/nodekit/typed_test.go, pkg/nodes/pause/pause_test.go,
// pkg/pipeline/checkpoint.go, pkg/pipeline/stage.go,
// pkg/replay/replayer_test.go, pkg/runtime/requirements_test.go,
// pkg/runtime/runtime.go, pkg/runtime/runtime_test.go,
// tests/actionlog_test.go, tests/fork_while_workflow_test.go. This file's
// step-failure branch (the actLog block inside `if stepErr != nil`) was
// visibly misindented, and review edits had drifted files to space
// indentation. Both halves are closed: the tree was normalized with
// `gofmt -s -w .` (and stays clean), and the missing PREVENTION is in —
// `make check` runs a gofmt -s gate and `make test` includes it via
// vet+race (see the resolved #review-20260910-021), so CI now rejects the
// drift this note tracked.
// resolver (optional) resolves run-scoped resource keys ("resource:<id>") into handles.
// actLog (optional) records every step event for the unified observability log.
// rerunIndex stamps each entry so retries get separate audit trails.
func ExecuteStageSteps(
	ctx context.Context,
	runID string,
	pipelineID string,
	stage Stage,
	path events.EventPath,
	st store.Store,
	bus *events.MemoryScopedBus,
	logger *zap.SugaredLogger,
	skipStepID string,
	resolver func(key string) (any, bool),
	runEnv map[string]any,
	secretLookup func(key string) (any, bool),
	actLog actionlog.Store,
	rerunIndex int,
	controls *StepControls,
) error {
	if len(stage.Steps) == 0 {
		return nil
	}

	stagePath := path.Append("stage", stage.ID, stage.Label)

	// The stage's completed-visit count, computed ONCE on the run goroutine
	// (the visit map is not safe for concurrent step goroutines to touch):
	// every step of this visit derives its idempotency key from it.
	stageVisit := controls.visit(pipelineID, stage.ID)

	// PD-G6: dry runs write to a reserved namespace so normal run listings
	// never see simulated entries and no real log is mutated.
	if controls.dryRun() && actLog != nil {
		actLog = &actionlog.NamespaceStore{Store: actLog, Prefix: "sim:"}
	}

	stageCtx := ctx
	var cancel context.CancelFunc
	if stage.Timeout > 0 {
		stageCtx, cancel = context.WithTimeout(ctx, stage.Timeout)
		defer cancel()
	}

	var mu sync.Mutex
	mutators := make([]store.Mutator, 0, len(stage.Steps))
	var errsMu sync.Mutex
	stepErrs := make([]error, 0, len(stage.Steps))

	// @note #review-20260910-008 issue P1 resolved status=resolved priority=P1 tags=#review,#robustness,#panic : Step goroutines have no panic recovery — a panicking action kills the host process
	// @author hermes-review
	//
	// Resolved: panics are recovered at three layers, each converting into
	// the existing failure path instead of unwinding into the runtime:
	//
	// 1. executeStepAttempt recovers action panics (Go node runners,
	//    panics inside resource handles, third-party NodeRunners — goja
	//    already recovers JS internally) and returns them as
	//    ErrCodeExecutionFailed step errors with the stack logged via the
	//    step's logger, so the existing retry loop, step:failure event,
	//    action log entries, and stage failure aggregation apply unchanged.
	// 2. The step goroutine itself carries a safety-net recover for panics
	//    outside the action (bus event handlers, delta computation): it
	//    logs the stack and appends to stepErrs so the stage still fails
	//    cleanly without killing the host process or the concurrent
	//    siblings mid-stage.
	// 3. ExecuteSubPipelines' child goroutines recover panics from child
	//    pipeline execution into a failed PipelineRunResult, which the
	//    bounded stage's PipelinesRouter (try-catch) can catch like any
	//    child failure.
	// P4.5 (M2): the per-step body as a closure. Single-step stages
	// run it INLINE (no goroutine, no WaitGroup — the common case);
	// multi-step stages keep the concurrent fan-out. The safety-net
	// recover applies to both: a panic anywhere outside the action
	// (which has its own recovery in executeStepAttempt) must fail
	// the step, not the process.
	runStep := func(step *Step, sID string) {
		// Safety net: a panic anywhere in this step execution outside the
		// action (which has its own recovery in executeStepAttempt)
		// must fail the step, not the process.
		defer func() {
			if r := recover(); r != nil {
				logger.Error("step goroutine panicked", "stepId", sID, "stageId", stage.ID, "runId", runID, "panic", r, "stack", string(debug.Stack()))
				errsMu.Lock()
				stepErrs = append(stepErrs, core.NewSystemError(core.ErrCodeExecutionFailed,
					fmt.Sprintf("step %s panicked: %v", sID, r)))
				errsMu.Unlock()
			}
		}()
		stepPath := stagePath.Append("step", sID, step.Label)

		effectClass := Effect(step.Effect)
		effectful := effectClass.IsEffectful()

		// --- Effect-safety prologue (spec P1-G2/P1-G3/P1-G4) ------------------
		// Resolve this visit's deterministic key and its recorded history
		// before anything runs: a recorded outcome short-circuits the action
		// (INV-4), and an open intent from a prior life parks the step
		// instead of re-sending (INV-3).
		var key string
		var priorOutcome *actionlog.Entry
		var priorIntent *actionlog.Entry
		if effectful && actLog != nil {
			key = IdempotencyKey(runID, pipelineID, stage.ID, sID, stageVisit)
			if reader, ok := actLog.(actionlog.IntentReader); ok {
				if hist, herr := reader.EntriesByKey(stageCtx, runID, key); herr == nil {
					for i := range hist {
						switch hist[i].Kind {
						case actionlog.KindStepOutcome:
							priorOutcome = &hist[i]
						case actionlog.KindStepIntent:
							priorIntent = &hist[i]
						}
					}
				} else if logger != nil {
					logger.Warn("step: intent history lookup failed; treating key as unrecorded",
						"runId", runID, "stepId", sID, "error", herr)
				}
			}
		}

		// --- Extension-point prologue (Phase E) ------------------------------
		// Build the read-only view and run hooks/auth/meters only when a
		// host configured them: the no-hook path keeps the original hot
		// path (PE-G1's 2% overhead budget).
		chain := controls.interceptors()
		var view extension.StepView
		var attrs extension.Annotations
		var reservations []extension.Reservation
		var readings map[string]int64
		var stepErr error

		if len(chain) > 0 || effectful {
			var viewErr error
			view, viewErr = stepViewFromStore(st, runID, pipelineID, stage, sID, step, key)
			if viewErr != nil {
				stepErr = core.NewSystemError(core.ErrCodeExecutionFailed,
					fmt.Sprintf("step %s: state snapshot failed: %v", sID, viewErr)).WithCause(viewErr)
			}
		}
		if stepErr == nil && len(chain) > 0 {
			var beforeAttrs extension.Annotations
			beforeAttrs, stepErr = invokeBeforeInterceptors(stageCtx, chain, view)
			attrs = attrs.Merge(beforeAttrs)
		}
		if stepErr == nil && effectful {
			authAttrs, decision, authErr := authorizeStep(stageCtx, controls, view, effectClass)
			attrs = attrs.Merge(authAttrs)
			if authErr != nil {
				appendAuthDecision(stageCtx, actLog, runID, rerunIndex, pipelineID, stage.ID, sID, key, attrs, decision, authErr)
				stepErr = authErr
			}
		}
		if stepErr == nil && effectful {
			var meterErr error
			reservations, readings, meterErr = reserveMeters(stageCtx, controls, view)
			if meterErr != nil {
				appendAuthDecision(stageCtx, actLog, runID, rerunIndex, pipelineID, stage.ID, sID, key, attrs,
					extension.AuthorizeResult{Decision: extension.Deny, Rule: "meter-limit"}, meterErr)
				stepErr = meterErr
			}
		}

		stepAttrs := map[string]string(attrs)
		bus.Emit(stageCtx, "step:start", events.PipelineEvent{
			RunID:      runID,
			PipelineID: pipelineID,
			Path:       stepPath,
			Attributes: stepAttrs,
			Payload: map[string]any{
				"stepId":    sID,
				"stepLabel": step.Label,
			},
		})

		// Pure steps keep the generic start record; effectful steps write the
		// intent bracket instead (X-G3: the bracket REPLACES the start record,
		// so an effectful step adds no appends beyond the pre-taxonomy two).
		if actLog != nil && !effectful {
			payload, _ := json.Marshal(map[string]any{
				"stepId":    sID,
				"stepLabel": step.Label,
			})
			actLog.Append(stageCtx, actionlog.Entry{
				RunID:      runID,
				RerunIndex: rerunIndex,
				PipelineID: pipelineID,
				Kind:       actionlog.KindStepStarted,
				Type:       "step:start",
				StageID:    stage.ID,
				StepID:     sID,
				Payload:    payload,
				Attributes: stepAttrs,
			})
		}

		stepStart := time.Now()
		var mutator store.Mutator

		// INV-4: a recorded outcome is never re-executed — on resume, replay
		// or recovery. The recorded delta becomes the step's mutator; the
		// action is never invoked. A FAILED outcome (Error set) permits one
		// new attempt generation under the same key (P1-G8) and falls through
		// to normal execution.
		if stepErr == nil && priorOutcome != nil && priorOutcome.Error == "" {
			mutator, stepErr = deltaMutator(priorOutcome.Output)
			if stepErr == nil {
				// No new effect happened: reservations are returned, and
				// After hooks still observe the visit (PE-G1).
				releaseReservations(reservations)
				attrs = attrs.Merge(invokeAfterInterceptors(stageCtx, chain, view, nil))
				duration := time.Since(stepStart).Milliseconds()
				bus.Emit(stageCtx, "step:success", events.PipelineEvent{
					RunID:      runID,
					PipelineID: pipelineID,
					Path:       stepPath,
					Duration:   duration,
					Attributes: stepAttrs,
					Payload: map[string]any{
						"stepId":          sID,
						"stepLabel":       step.Label,
						"durationMs":      duration,
						"replayedOutcome": true,
					},
				})
				if mutator != nil {
					mu.Lock()
					mutators = append(mutators, mutator)
					mu.Unlock()
				}
				return
			}
			// A malformed recorded delta fails the step loudly below.
		}

		retries := step.Retries
		if retries < 0 {
			retries = 0
		}

		// P4.5: context/closure creation hoisted out of the retry
		// loop — per-attempt work is now only the timeout context
		// and the snapshot copy.
		pCtx := NewPipelineContext(runID, pipelineID, stage.ID, sID, stepPath, logger,
			WithResourceResolver(resolver), WithRunEnv(runEnv), WithSecretLookup(secretLookup),
			WithIdempotencyKey(key), WithActionLog(actLog),
			WithChildLauncher(controls.childLauncher()))

		// PD-G6: a dry run never reaches the real action or writes a real
		// intent. A declared stand-in produces the mutator; without one the
		// effectful step is a no-op.
		skipAction := false
		if stepErr == nil && controls.dryRun() && effectful {
			skipAction = true
			if standIn := controls.standIn(step.NodeKind, effectClass.String()); standIn != nil {
				var simState map[string]any
				if st != nil {
					_ = st.Read(func(s map[string]any) error {
						simState = store.DeepCopyMap(s)
						return nil
					})
				}
				mutator, stepErr = standIn(stageCtx, pCtx, simState)
			} else {
				mutator = func(_ map[string]any) error { return nil }
			}
		}

		// P1-G6 CP2 guard: an open intent from a prior life for a
		// reconcilable/irreversible effect is never re-sent — park (INV-3).
		// Retry-safe effects fall through and re-execute under the same key.
		if stepErr == nil && effectful && priorOutcome == nil && priorIntent != nil && effectClass.ReconcilesOnUnknown() {
			stepErr = &NeedsReconciliationError{
				RunID:       runID,
				PipelineID:  pipelineID,
				StageID:     stage.ID,
				StepID:      sID,
				Key:         key,
				EffectClass: effectClass,
				Cause: core.NewSystemError(core.ErrCodeNeedsReconciliation,
					"open intent for key "+key+" — effect outcome unknown; refusing to re-send"),
			}
		} else if stepErr == nil && !skipAction && effectful && actLog != nil && priorIntent == nil {
			// --- Intent write (INV-1/INV-6) ------------------------------------
			controls.crash(CrashBeforeIntent)
			intentPayload, _ := json.Marshal(map[string]any{
				"stepId":    sID,
				"stepLabel": step.Label,
				"effect":    effectClass.String(),
				"nodeKind":  step.NodeKind,
				"attempt":   0,
			})
			if _, ierr := actLog.Append(stageCtx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     rerunIndex,
				PipelineID:     pipelineID,
				Kind:           actionlog.KindStepIntent,
				Type:           "step:intent",
				StageID:        stage.ID,
				StepID:         sID,
				Payload:        intentPayload,
				IdempotencyKey: key,
				Attributes:     stepAttrs,
				MeterReadings:  readings,
			}); ierr != nil {
				if controls.policy() == LogPolicyFailClosed {
					// The effect does not happen (INV-6): fail the step before
					// the action is ever invoked.
					stepErr = core.NewSystemError(core.ErrCodeLogWriteFailed,
						fmt.Sprintf("step %s: intent log append failed — effect not performed", sID)).WithCause(ierr)
				} else if logger != nil {
					logger.Warn("step: intent log append failed (warn policy); proceeding without durable intent",
						"runId", runID, "stepId", sID, "error", ierr)
				}
			}
			controls.crash(CrashAfterIntent)
		}

		// Attempts run ONLY when no pre-loop error is set: a failed
		// intent append (fail-closed, INV-6) or an open-intent park (INV-3)
		// must skip the action entirely. Attempt failures inside the loop
		// continue naturally (the loop condition never inspects stepErr).
		if !skipAction && stepErr == nil {
			for attempt := 0; attempt <= retries; attempt++ {
				if stageCtx.Err() != nil {
					stepErr = stageCtx.Err()
					break
				}

				stepAttemptCtx := stageCtx
				var stepCancel context.CancelFunc
				if step.Timeout > 0 {
					stepAttemptCtx, stepCancel = context.WithTimeout(stageCtx, step.Timeout)
				}

				// @note #review-20260910-009 issue P2 resolved status=resolved priority=P2 tags=#review,#concurrency,#api : Actions executed while the store read lock was held — Store.Update from an action self-deadlocked
				// @author hermes-review
				//
				// Resolved: the action runs on a DEEP-COPIED snapshot, OUTSIDE the
				// store lock (full contract retained from the pre-effect-safety body).
				var stateCopy map[string]any
				snapshotErr := st.Read(func(state map[string]any) error {
					stateCopy = store.DeepCopyMap(state)
					return nil
				})
				if snapshotErr == nil {
					mutator, stepErr = executeStepAttempt(stepAttemptCtx, pCtx, *step, stateCopy)
				} else {
					stepErr = snapshotErr
				}
				if stepCancel != nil {
					stepCancel()
				}

				if stepErr == nil {
					break
				}

				// --- Error classification (spec P1-G5) --------------------------------
				// Only transient errors are retried. Ambiguous outcomes park
				// reconcilable/irreversible effects; permanent errors fail
				// immediately. Pure and retry-safe steps keep the legacy
				// retry-any-error semantics (their re-execution is safe).
				if effectful {
					class := controls.classifier()(stepErr, effectClass)
					if class == core.ClassPermanent {
						break
					}
					if class == core.ClassAmbiguous && effectClass.ReconcilesOnUnknown() {
						stepErr = &NeedsReconciliationError{
							RunID:       runID,
							PipelineID:  pipelineID,
							StageID:     stage.ID,
							StepID:      sID,
							Key:         key,
							EffectClass: effectClass,
							Cause:       stepErr,
						}
						break
					}
				}

				if attempt < retries && stepErr != nil {
					logger.Warn(fmt.Sprintf("Step %s failed (attempt %d/%d), retrying: %v", sID, attempt+1, retries+1, stepErr))
					bus.Emit(stageCtx, "step:retry", events.PipelineEvent{
						RunID:      runID,
						PipelineID: pipelineID,
						Path:       stepPath,
						Payload: map[string]any{
							"stepId":  sID,
							"attempt": attempt + 1,
							"error":   stepErr.Error(),
						},
					})
					if actLog != nil {
						payload, _ := json.Marshal(map[string]any{
							"stepId":  sID,
							"attempt": attempt + 1,
						})
						actLog.Append(stageCtx, actionlog.Entry{
							RunID:      runID,
							RerunIndex: rerunIndex,
							PipelineID: pipelineID,
							Kind:       actionlog.KindStepRetry,
							Type:       "step:retry",
							StageID:    stage.ID,
							StepID:     sID,
							Payload:    payload,
							Error:      stepErr.Error(),
							Attempt:    attempt + 1,
						})
					}
				}
			}
		}

		// After hooks observe the settled outcome but cannot change it
		// (PE-G1). Their annotations join the same log/event attributes.
		attrs = attrs.Merge(invokeAfterInterceptors(stageCtx, chain, view, stepErr))
		stepAttrs = map[string]string(attrs)
		if stepErr != nil {
			releaseReservations(reservations)
		} else {
			commitReservations(reservations)
		}
		approvalPark, _ := AsNeedsApproval(stepErr)

		duration := time.Since(stepStart).Milliseconds()
		if stepErr != nil {
			// A parked needs-reconciliation step keeps its intent OPEN (the
			// outcome is unknown); every other effectful failure records a
			// failed outcome so a later attempt generation may re-run under
			// the same key (P1-G8) without resurrecting the park. Approval
			// parks write no outcome at all: no effect happened, so a later
			// resume re-runs the authorizer before the action (PE-G2).
			if effectful && actLog != nil && key != "" && approvalPark == nil {
				if _, nr := AsNeedsReconciliation(stepErr); !nr {
					payload, _ := json.Marshal(map[string]any{
						"stepId":     sID,
						"stepLabel":  step.Label,
						"durationMs": duration,
						"error":      core.SystemErrorJSON(stepErr),
					})
					actLog.Append(stageCtx, actionlog.Entry{
						RunID:          runID,
						RerunIndex:     rerunIndex,
						PipelineID:     pipelineID,
						Kind:           actionlog.KindStepOutcome,
						Type:           "step:outcome",
						StageID:        stage.ID,
						StepID:         sID,
						Payload:        payload,
						Error:          core.CauseMessage(stepErr),
						Duration:       duration,
						IdempotencyKey: key,
						Attributes:     stepAttrs,
						MeterReadings:  readings,
					})
				}
			}
			// Record the failure for every step (observability).
			if actLog != nil && approvalPark == nil {
				payload, _ := json.Marshal(map[string]any{
					"stepId":     sID,
					"stepLabel":  step.Label,
					"durationMs": duration,
					"error":      core.SystemErrorJSON(stepErr),
				})
				actLog.Append(stageCtx, actionlog.Entry{
					RunID:      runID,
					RerunIndex: rerunIndex,
					PipelineID: pipelineID,
					Kind:       actionlog.KindStepFailed,
					Type:       "step:failure",
					StageID:    stage.ID,
					StepID:     sID,
					Payload:    payload,
					Error:      stepErr.Error(),
					Duration:   duration,
					Attributes: stepAttrs,
				})
			}
			if approvalPark != nil {
				payload, _ := json.Marshal(map[string]any{
					"stepId":   sID,
					"rule":     approvalPark.Rule,
					"reason":   approvalPark.Error(),
					"decision": string(extension.NeedsApproval),
				})
				if actLog != nil {
					_, _ = actLog.Append(stageCtx, actionlog.Entry{
						RunID:          runID,
						RerunIndex:     rerunIndex,
						PipelineID:     pipelineID,
						Kind:           actionlog.KindOperatorAction,
						Type:           "step:needs-approval",
						StageID:        stage.ID,
						StepID:         sID,
						Payload:        payload,
						IdempotencyKey: key,
						Attributes:     stepAttrs,
					})
				}
				bus.Emit(stageCtx, "step:pause", events.PipelineEvent{
					RunID:      runID,
					PipelineID: pipelineID,
					Path:       stepPath,
					Duration:   duration,
					Attributes: stepAttrs,
					Payload: map[string]any{
						"stepId": sID,
						"rule":   approvalPark.Rule,
					},
				})
				errsMu.Lock()
				stepErrs = append(stepErrs, stepErr)
				errsMu.Unlock()
				return
			}
			bus.Emit(stageCtx, "step:failure", events.PipelineEvent{
				RunID:      runID,
				PipelineID: pipelineID,
				Path:       stepPath,
				Duration:   duration,
				Payload: map[string]any{
					"stepId":     sID,
					"stepLabel":  step.Label,
					"durationMs": duration,
					"error":      core.SystemErrorJSON(stepErr),
				},
			})
			errsMu.Lock()
			stepErrs = append(stepErrs, stepErr)
			errsMu.Unlock()
			return
		}

		bus.Emit(stageCtx, "step:success", events.PipelineEvent{
			RunID:      runID,
			PipelineID: pipelineID,
			Path:       stepPath,
			Duration:   duration,
			Attributes: stepAttrs,
			Payload: map[string]any{
				"stepId":     sID,
				"stepLabel":  step.Label,
				"durationMs": duration,
			},
		})

		// Effectful steps: the outcome bracket entry REPLACES the generic
		// step_completed record (X-G3 append budget). Pure steps keep it.
		if effectful && actLog != nil {
			controls.crash(CrashAfterCall)
			var output json.RawMessage
			if mutator != nil {
				delta := computeStateDelta(st, mutator)
				if delta != nil {
					var offloaded bool
					delta, offloaded = offloadDelta(stageCtx, controls.blobStore(), controls.blobThreshold(), key, delta)
					if offloaded {
						// Bounded state: the committed mutator keeps the same
						// scoped diff but stores references, not payloads.
						mutator = deltaMutatorFromMap(delta)
					}
					output, _ = json.Marshal(delta)
				}
			}
			payload, _ := json.Marshal(map[string]any{
				"stepId":     sID,
				"stepLabel":  step.Label,
				"durationMs": duration,
			})
			_, oerr := actLog.Append(stageCtx, actionlog.Entry{
				RunID:          runID,
				RerunIndex:     rerunIndex,
				PipelineID:     pipelineID,
				Kind:           actionlog.KindStepOutcome,
				Type:           "step:success",
				StageID:        stage.ID,
				StepID:         sID,
				Payload:        payload,
				Output:         output,
				Duration:       duration,
				IdempotencyKey: key,
				Attributes:     stepAttrs,
				MeterReadings:  readings,
			})
			controls.crash(CrashAfterOutcome)
			if oerr != nil {
				if controls.policy() == LogPolicyFailClosed {
					// The effect happened but is not durably recorded: park for
					// reconciliation instead of reporting success (P1-G1). The
					// mutator is NOT committed — the log is the authority and the
					// reconciler re-establishes the outcome.
					errsMu.Lock()
					stepErrs = append(stepErrs, &NeedsReconciliationError{
						RunID:       runID,
						PipelineID:  pipelineID,
						StageID:     stage.ID,
						StepID:      sID,
						Key:         key,
						EffectClass: effectClass,
						Cause: core.NewSystemError(core.ErrCodeLogWriteFailed,
							"outcome log append failed — outcome unknown").WithCause(oerr),
					})
					errsMu.Unlock()
					return
				}
				if logger != nil {
					logger.Warn("step: outcome log append failed (warn policy); proceeding without durable outcome",
						"runId", runID, "stepId", sID, "error", oerr)
				}
			}
			if mutator != nil {
				mu.Lock()
				mutators = append(mutators, mutator)
				mu.Unlock()
			}
			return
		}

		// Record the completion for every PURE step (observability): the
		// state delta (what the mutator changes) plus duration.
		// P4.2 (H2): the delta is only consumed by the action log —
		// computing it (2× deep copy + full diff) when actLog is nil
		// was pure waste, and on large states it dominated the step
		// path. Guard first, compute only when there is a consumer.
		var output json.RawMessage
		if actLog != nil {
			if mutator != nil {
				// Compute the state delta by applying the mutator
				// to a temporary copy of the current state.
				delta := computeStateDelta(st, mutator)
				if delta != nil {
					var offloaded bool
					delta, offloaded = offloadDelta(stageCtx, controls.blobStore(), controls.blobThreshold(), key, delta)
					if offloaded {
						// Bounded state: the committed mutator keeps the same
						// scoped diff but stores references, not payloads.
						mutator = deltaMutatorFromMap(delta)
					}
					output, _ = json.Marshal(delta)
				}
			}
			payload, _ := json.Marshal(map[string]any{
				"stepId":     sID,
				"stepLabel":  step.Label,
				"durationMs": duration,
			})
			actLog.Append(stageCtx, actionlog.Entry{
				RunID:      runID,
				RerunIndex: rerunIndex,
				PipelineID: pipelineID,
				Kind:       actionlog.KindStepCompleted,
				Type:       "step:success",
				StageID:    stage.ID,
				StepID:     sID,
				Payload:    payload,
				Output:     output,
				Duration:   duration,
				Attributes: stepAttrs,
			})
		}

		if mutator != nil {
			mu.Lock()
			mutators = append(mutators, mutator)
			mu.Unlock()
		}
	}

	if len(stage.Steps) == 1 {
		for stepID, stepDef := range stage.Steps {
			runStep(&stepDef, stepID)
		}
	} else {
		var wg sync.WaitGroup
		for stepID, stepDef := range stage.Steps {
			step := stepDef
			sID := stepID
			wg.Add(1)
			go func() {
				defer wg.Done()
				runStep(&step, sID)
			}()
		}
		wg.Wait()
	}

	// Typed parks outrank the aggregate: the run's status depends on the
	// error surviving the stage boundary (P1-G1/P1-G5, PE-G2).
	for _, e := range stepErrs {
		if na, ok := AsNeedsApproval(e); ok {
			return na
		}
	}
	for _, e := range stepErrs {
		if nr, ok := AsNeedsReconciliation(e); ok {
			return nr
		}
	}

	// Mirror the TS aggregate stage failure: "N step(s) failed in <label>:<id>: causes"
	if len(stepErrs) > 0 {
		msgs := make([]string, 0, len(stepErrs))
		for _, e := range stepErrs {
			msgs = append(msgs, core.CauseMessage(e))
		}
		suffix := ""
		if len(msgs) > 1 {
			suffix = "s"
		}
		return core.NewSystemError(
			core.ErrCodeExecutionFailed,
			fmt.Sprintf("%d step%s failed in %s:%s: %s", len(stepErrs), suffix, stage.Label, stage.ID, strings.Join(msgs, ", ")),
		).WithCause(stepErrs[0])
	}

	// Atomic commit of all step mutators to store
	if len(mutators) > 0 {
		commitErr := st.Update(ctx, func(state map[string]any) error {
			for _, m := range mutators {
				if err := m(state); err != nil {
					return err
				}
			}
			return nil
		})
		if commitErr != nil {
			return core.NewSystemError(core.ErrCodeExecutionFailed, "failed to commit stage mutators").WithCause(commitErr)
		}
	}

	// P1-G6 CP5: after the mutator commit, before the stage-completed
	// record and routing. The durable state here is "steps recorded,
	// stage not yet closed".
	controls.crash(CrashAfterCommit)

	return nil
}

// deltaMutator turns a recorded outcome delta (the JSON object an effectful
// step's step_outcome entry carries in Output) back into the mutator that
// re-applies it when a recorded outcome is injected instead of re-executed
// (INV-4). A nil/empty delta maps to a nil mutator (the step had no state
// effect).
func deltaMutator(output json.RawMessage) (store.Mutator, error) {
	if len(output) == 0 {
		return nil, nil
	}
	// Exact-integer decode (P2-G3): int64 values survive the round trip.
	delta, derr := DecodeDeltaJSON(output)
	if derr != nil {
		return nil, derr
	}
	if len(delta) == 0 {
		return nil, nil
	}
	return func(state map[string]any) error {
		for k, v := range delta {
			state[k] = v
		}
		return nil
	}, nil
}

// executeStepAttempt runs one attempt of a step's action. A panic inside the
// action (node runner bug, nil-map write, panicking resource handle or
// third-party NodeRunner — see #review-20260910-008) is recovered and
// converted into the normal step error path, so it participates in retries
// and the standard failure reporting instead of terminating the host process.
func executeStepAttempt(ctx context.Context, pCtx *PipelineContext, step Step, state map[string]any) (mutator store.Mutator, err error) {
	if step.Action == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = core.NewSystemError(core.ErrCodeExecutionFailed,
				fmt.Sprintf("step %s panicked: %v", step.ID, r))
			if lg := pCtx.Logger(); lg != nil {
				lg.Error("step action panicked", "stepId", step.ID, "panic", r, "stack", string(debug.Stack()))
			}
		}
	}()
	return step.Action(ctx, pCtx, state)
}

// computeStateDelta applies a mutator to a deep copy of the current store
// state and returns only the keys that changed. Used to record the state
// delta of an effectful step in the action log so the Replayer can inject
// it during replay without re-executing the step's side effects.
func computeStateDelta(st store.Store, mutator store.Mutator) map[string]any {
	// Snapshot current state.
	var before map[string]any
	_ = st.Read(func(state map[string]any) error {
		before = store.DeepCopyMap(state)
		return nil
	})
	if before == nil {
		before = make(map[string]any)
	}

	// Apply the mutator to a copy.
	after := store.DeepCopyMap(before)
	if err := mutator(after); err != nil {
		return nil
	}

	// P4.2 (H2): a mutator may declare its write set during apply
	// (store.Touch — nodekit.PatchMutator does). The diff then scopes to
	// the declared keys only, instead of deep-comparing the whole state.
	// Mutators that declare nothing keep the whole-state diff: the
	// resulting delta is identical either way (compat preserved).
	touched := store.TakeTouchedKeys(after)
	delta := make(map[string]any)
	if touched != nil {
		for _, k := range touched {
			newV, exists := after[k]
			oldV, had := before[k]
			if !exists {
				if had {
					delta[k] = nil // key deleted
				}
				continue
			}
			if !had || !reflect.DeepEqual(oldV, newV) {
				delta[k] = newV
			}
		}
		if len(delta) == 0 {
			return nil
		}
		return delta
	}

	// Diff: only keys that changed.
	for k, v := range after {
		if oldV, ok := before[k]; !ok || !reflect.DeepEqual(oldV, v) {
			delta[k] = v
		}
	}
	// Keys deleted.
	for k := range before {
		if _, ok := after[k]; !ok {
			delta[k] = nil
		}
	}
	if len(delta) == 0 {
		return nil
	}
	return delta
}
