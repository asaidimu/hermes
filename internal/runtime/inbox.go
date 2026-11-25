// Durable inbound-event inbox (spec P2-G1): an inbound event is persisted
// BEFORE it is acknowledged to the transport; duplicates by provider ID
// are ignored; events that arrived while the runtime was down are drained
// on start. The transport is the host's — the engine only sees the
// InboxStore seam.
package runtime

import (
	"context"
	"encoding/json"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/events"
)

// InboxRunID is the reserved pseudo-run the inbox's records live on
// (never classified by Recover, never resumed).
const InboxRunID = "inbox:events"

// InboundEvent is one persisted inbound fact.
type InboundEvent struct {
	// ID is the provider-assigned event identity (dedupe key).
	ID string
	// Type is the workflow event type the payload dispatches as.
	Type string
	// Payload is the event body.
	Payload map[string]any
	// ReceivedAt is when the inbox accepted it.
	ReceivedAt time.Time
}

// InboxStore persists inbound events ahead of acknowledgement (spec
// P2-G1). Implementations must survive process death with the same
// durability as the action log.
type InboxStore interface {
	// Deliver persists the event and returns whether this delivery was
	// the FIRST for its provider ID (a duplicate is ignored — the
	// existing record stands).
	Deliver(ctx context.Context, evt InboundEvent) (duplicate bool, err error)
	// Pending lists undelivered events in arrival order.
	Pending(ctx context.Context) ([]InboundEvent, error)
	// MarkProcessed records that an event has been dispatched.
	MarkProcessed(ctx context.Context, id string) error
}

// logInbox backs InboxStore with the action log: events (and their
// processed markers) are entries on the reserved inbox pseudo-run, so
// they carry the same durability — and the same hash chain — as runs.
type logInbox struct {
	log actionlog.Store
}

// NewLogInbox builds an InboxStore over the given action log.
func NewLogInbox(log actionlog.Store) InboxStore {
	return &logInbox{log: log}
}

func (in *logInbox) Deliver(ctx context.Context, evt InboundEvent) (bool, error) {
	// Idempotency: a provider ID already delivered is ignored (P2-G1:
	// "a duplicate delivery with the same provider ID is ignored").
	if existing, err := in.find(ctx, evt.ID); err != nil {
		return false, err
	} else if existing != nil {
		return true, nil
	}
	payload, _ := json.Marshal(map[string]any{
		"id":         evt.ID,
		"type":       evt.Type,
		"payload":    evt.Payload,
		"receivedAt": evt.ReceivedAt.Format(time.RFC3339Nano),
	})
	if _, err := in.log.Append(ctx, actionlog.Entry{
		RunID:          InboxRunID,
		Kind:           actionlog.KindInboxEvent,
		Type:           "inbox:event",
		IdempotencyKey: evt.ID,
		Payload:        payload,
	}); err != nil {
		return false, err
	}
	return false, nil
}

func (in *logInbox) Pending(ctx context.Context) ([]InboundEvent, error) {
	entries, err := in.log.All(ctx, InboxRunID, 0)
	if err != nil {
		return nil, err
	}
	processed := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e.Kind != actionlog.KindInboxProcessed {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(e.Payload, &payload) == nil {
			if id, ok := payload["id"].(string); ok {
				processed[id] = true
			}
		}
	}
	var pending []InboundEvent
	for _, e := range entries {
		if e.Kind != actionlog.KindInboxEvent {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(e.Payload, &payload) != nil {
			continue
		}
		id, _ := payload["id"].(string)
		if processed[id] {
			continue
		}
		evt := InboundEvent{ID: id}
		evt.Type, _ = payload["type"].(string)
		if raw, ok := payload["payload"].(map[string]any); ok {
			evt.Payload = raw
		}
		if ts, ok := payload["receivedAt"].(string); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
				evt.ReceivedAt = parsed
			}
		}
		pending = append(pending, evt)
	}
	return pending, nil
}

func (in *logInbox) MarkProcessed(ctx context.Context, id string) error {
	payload, _ := json.Marshal(map[string]any{"id": id})
	_, err := in.log.Append(ctx, actionlog.Entry{
		RunID:   InboxRunID,
		Kind:    actionlog.KindInboxProcessed,
		Type:    "inbox:processed",
		Payload: payload,
	})
	return err
}

func (in *logInbox) find(ctx context.Context, id string) (*InboundEvent, error) {
	entries, err := in.log.All(ctx, InboxRunID, 0)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.Kind != actionlog.KindInboxEvent || e.IdempotencyKey != id {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(e.Payload, &payload) != nil {
			continue
		}
		evt := &InboundEvent{ID: id}
		evt.Type, _ = payload["type"].(string)
		if raw, ok := payload["payload"].(map[string]any); ok {
			evt.Payload = raw
		}
		return evt, nil
	}
	return nil, nil
}

// DeliverEvent is the host transport's entry point (spec P2-G1): the
// event is persisted durably BEFORE anything else happens, then
// dispatched on the runtime bus, then marked processed. The persist is
// the acknowledgement point — a process that dies between the persist
// and the dispatch leaves the event in the inbox, and the next start's
// drain re-delivers it.
func (rt *WorkflowRuntime) DeliverEvent(ctx context.Context, eventType string, payload map[string]any, providerID string) (duplicate bool, err error) {
	if rt.inbox == nil {
		return false, core.NewSystemError(core.ErrCodeValidation, "no inbox store configured on this runtime")
	}
	evt := InboundEvent{
		ID:         providerID,
		Type:       eventType,
		Payload:    payload,
		ReceivedAt: time.Now(),
	}
	dup, err := rt.inbox.Deliver(ctx, evt)
	if err != nil {
		return false, err
	}
	if dup {
		return true, nil
	}
	if payload != nil {
		p := events.PipelineEvent{Payload: payload}
		rt.Bus().Emit(ctx, eventType, p)
	} else {
		rt.Bus().Emit(ctx, eventType, events.PipelineEvent{})
	}
	return false, rt.inbox.MarkProcessed(ctx, providerID)
}

// drainInbox re-delivers every event that was persisted but never
// dispatched (the process died between acknowledgement and processing),
// marking each processed after its dispatch. Called from Recover.
func (rt *WorkflowRuntime) drainInbox(ctx context.Context) {
	if rt.inbox == nil {
		return
	}
	pending, err := rt.inbox.Pending(ctx)
	if err != nil {
		rt.logger.Error("inbox: pending drain failed", "error", err)
		return
	}
	for _, evt := range pending {
		// Duplicate deliveries (the same provider ID marked processed
		// elsewhere) are filtered by the store; re-dispatch otherwise.
		rt.Bus().Emit(ctx, evt.Type, events.PipelineEvent{Payload: evt.Payload})
		if err := rt.inbox.MarkProcessed(ctx, evt.ID); err != nil {
			rt.logger.Error("inbox: mark-processed failed", "id", evt.ID, "error", err)
		}
	}
	if len(pending) > 0 {
		rt.logger.Info("inbox: drained pending events delivered at start", "count", len(pending))
	}
}
