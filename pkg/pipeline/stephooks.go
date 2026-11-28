package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/extension"
	"github.com/asaidimu/hermes/pkg/store"
)

// This file holds the neutral extension-point plumbing used by the step
// runner (spec Phase E / PD-G6). Every helper is nil-safe and allocates only
// when a host has actually configured the corresponding seam, so the
// no-hook path stays on the original hot path.

func stepViewFromStore(st store.Store, runID, pipelineID string, stage Stage, stepID string, step *Step, key string) (extension.StepView, error) {
	view := extension.StepView{
		RunID:          runID,
		PipelineID:     pipelineID,
		StageID:        stage.ID,
		StepID:         stepID,
		NodeKind:       step.NodeKind,
		Effect:         Effect(step.Effect).String(),
		IdempotencyKey: key,
	}
	if st == nil {
		return view, nil
	}
	err := st.Read(func(state map[string]any) error {
		view.State = store.DeepCopyMap(state)
		return nil
	})
	return view, err
}

func cloneStepView(view extension.StepView) extension.StepView {
	copy := view
	copy.State = store.DeepCopyMap(view.State)
	return copy
}

// invokeBeforeInterceptors runs Before hooks in registration order. A veto
// or a panic fails the step cleanly; later hooks do not run for that step,
// and no other step or run is affected.
func invokeBeforeInterceptors(ctx context.Context, chain []extension.Interceptor, view extension.StepView) (annotations extension.Annotations, err error) {
	for i, hook := range chain {
		if hook == nil {
			continue
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = core.NewSystemError(core.ErrCodeExecutionFailed,
						fmt.Sprintf("interceptor %d panicked before step: %v", i, r))
				}
			}()
			ann, hookErr := hook.Before(ctx, cloneStepView(view))
			annotations = annotations.Merge(ann)
			if hookErr != nil {
				err = core.NewSystemError(core.ErrCodeExecutionFailed,
					fmt.Sprintf("interceptor %d vetoed step: %v", i, hookErr)).WithCause(hookErr)
			}
		}()
		if err != nil {
			return annotations, err
		}
	}
	return annotations, nil
}

// invokeAfterInterceptors runs After hooks in registration order. Their
// annotations are recorded, but neither an error nor a panic can change the
// step's outcome (PE-G1).
func invokeAfterInterceptors(ctx context.Context, chain []extension.Interceptor, view extension.StepView, stepErr error) extension.Annotations {
	var annotations extension.Annotations
	for i, hook := range chain {
		if hook == nil {
			continue
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					annotations = annotations.Merge(extension.Annotations{
						fmt.Sprintf("interceptor.after.%d.panic", i): fmt.Sprint(r),
					})
				}
			}()
			ann, hookErr := hook.After(ctx, cloneStepView(view), stepErr)
			annotations = annotations.Merge(ann)
			if hookErr != nil {
				annotations = annotations.Merge(extension.Annotations{
					fmt.Sprintf("interceptor.after.%d.error", i): hookErr.Error(),
				})
			}
		}()
	}
	return annotations
}

// authorizeStep asks the host-supplied authorizer for a pre-effect decision.
// The engine contains no rule content: it only enforces allow / deny /
// needs-approval and records the rule label verbatim.
func authorizeStep(ctx context.Context, controls *StepControls, view extension.StepView, effectClass Effect) (extension.Annotations, extension.AuthorizeResult, error) {
	auth := controls.authorizer()
	if auth == nil {
		if !controls.requireAuthorizer() {
			return nil, extension.AuthorizeResult{Decision: extension.Allow, Rule: "implicit-allow"}, nil
		}
		denied := &AuthorizationDeniedError{
			StepID: view.StepID,
			Rule:   "missing-authorizer",
			Detail: "a strict-profile host requires an authorizer for effectful steps",
		}
		return extension.Annotations{
			"auth.decision": string(extension.Deny),
			"auth.rule":     denied.Rule,
		}, extension.AuthorizeResult{Decision: extension.Deny, Rule: denied.Rule, Message: denied.Detail}, denied
	}

	result := auth.Authorize(ctx, cloneStepView(view))
	attrs := extension.Annotations{
		"auth.decision": string(result.Decision),
		"auth.rule":     result.Rule,
	}
	switch result.Decision {
	case extension.Allow:
		return attrs, result, nil
	case extension.NeedsApproval:
		err := &NeedsApprovalError{
			RunID:       view.RunID,
			PipelineID:  view.PipelineID,
			StageID:     view.StageID,
			StepID:      view.StepID,
			Key:         view.IdempotencyKey,
			Rule:        result.Rule,
			EffectClass: effectClass,
		}
		return attrs, result, err
	case extension.Deny:
		err := &AuthorizationDeniedError{
			StepID: view.StepID,
			Rule:   result.Rule,
			Detail: result.Message,
		}
		return attrs, result, err
	default:
		err := &AuthorizationDeniedError{
			StepID: view.StepID,
			Rule:   result.Rule,
			Detail: fmt.Sprintf("unknown authorizer decision %q", result.Decision),
		}
		return attrs, extension.AuthorizeResult{Decision: extension.Deny, Rule: result.Rule}, err
	}
}

// appendAuthDecision records a pre-effect decision and its rule label on
// the durable log (spec PE-G2/P4-G6). Engine policy is limited to the
// decision; the rule string is stored verbatim.
func appendAuthDecision(ctx context.Context, log actionlog.Store, runID string, rerunIndex int, pipelineID, stageID, stepID, key string, attrs extension.Annotations, decision extension.AuthorizeResult, err error) {
	if log == nil {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"stepId":   stepID,
		"decision": string(decision.Decision),
		"rule":     decision.Rule,
		"message":  decision.Message,
		"error":    errorString(err),
	})
	all := attrs.Merge(extension.Annotations{
		"auth.decision": string(decision.Decision),
		"auth.rule":     decision.Rule,
	})
	_, _ = log.Append(ctx, actionlog.Entry{
		RunID:          runID,
		RerunIndex:     rerunIndex,
		PipelineID:     pipelineID,
		Kind:           actionlog.KindOperatorAction,
		Type:           "auth:decision",
		StageID:        stageID,
		StepID:         stepID,
		Payload:        payload,
		Error:          errorString(err),
		IdempotencyKey: key,
		Attributes:     map[string]string(all),
	})
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// reserveMeters reserves one abstract unit from every configured meter
// before the effect starts. A refusal releases earlier reservations so a
// partially admitted step cannot leak capacity.
func reserveMeters(ctx context.Context, controls *StepControls, view extension.StepView) ([]extension.Reservation, map[string]int64, error) {
	registry := controls.meters()
	if registry == nil {
		return nil, nil, nil
	}
	var reserved []extension.Reservation
	readings := make(map[string]int64)
	scope := extension.Scope{
		RunID:      view.RunID,
		PipelineID: view.PipelineID,
		StageID:    view.StageID,
		StepID:     view.StepID,
	}
	for _, meter := range registry.All() {
		r, err := meter.Reserve(ctx, scope, 1)
		if err != nil {
			releaseReservations(reserved)
			return nil, nil, core.NewSystemError(core.ErrCodeLimitExceeded,
				fmt.Sprintf("step %s: meter %q refused reservation: %v", view.StepID, meter.Name(), err)).WithCause(err)
		}
		reserved = append(reserved, r)
		readings[meter.Name()] = r.Units()
	}
	return reserved, readings, nil
}

func commitReservations(reservations []extension.Reservation) {
	for _, r := range reservations {
		if r != nil {
			_ = r.Commit()
		}
	}
}

func releaseReservations(reservations []extension.Reservation) {
	for _, r := range reservations {
		if r != nil {
			_ = r.Release()
		}
	}
}

// offloadDelta stores values above threshold by reference and returns a
// replacement delta whose values are opaque BlobRef markers. The ref ID is
// derived from the idempotency key and the payload so retries and restarts
// converge on the same blob.
func offloadDelta(ctx context.Context, blobs extension.BlobStore, threshold int, key string, delta map[string]any) (map[string]any, bool) {
	if blobs == nil || len(delta) == 0 {
		return delta, false
	}
	out := make(map[string]any, len(delta))
	changed := false
	for k, value := range delta {
		raw, err := json.Marshal(value)
		if err == nil && len(raw) >= threshold {
			sum := sha256.Sum256(raw)
			ref := fmt.Sprintf("%s:%x", key, sum[:8])
			if err := blobs.Put(ctx, ref, raw); err == nil {
				out[k] = map[string]any{"__blob_ref__": ref, "size": len(raw)}
				changed = true
				continue
			}
		}
		out[k] = value
	}
	return out, changed
}

// deltaMutatorFromMap applies an already-computed (possibly offloaded)
// delta, keeping P4.2's Touch-based scoped diff intact.
func deltaMutatorFromMap(delta map[string]any) store.Mutator {
	keys := make([]string, 0, len(delta))
	for k := range delta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return func(state map[string]any) error {
		for k, value := range delta {
			state[k] = value
		}
		store.Touch(state, keys...)
		return nil
	}
}
