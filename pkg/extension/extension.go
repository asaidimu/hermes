// Package extension defines the engine's generic extension seams: interceptors,
// pre-effect authorisation, meters and limits, and payload offloading.
//
// Nothing here interprets the values it carries. Decisions, readings and
// references are produced by hosts and node packages above the engine; the
// engine only enforces the outcomes and records them. The types deliberately
// use no domain vocabulary (spec §1 layering rule, X-G7).
package extension

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// StepView is the read-only view of a step visit handed to hooks. State is a
// deep copy: mutating it cannot affect the run.
type StepView struct {
	RunID          string
	PipelineID     string
	StageID        string
	StepID         string
	NodeKind       string
	Effect         string
	IdempotencyKey string
	State          map[string]any
}

// Scope identifies the limit scope a reservation belongs to. Empty fields
// widen the scope: StepID is the finest, StageID the next, RunID the widest.
type Scope struct {
	RunID      string
	PipelineID string
	StageID    string
	StepID     string
}

// Annotations are small key/value records attached to log entries by hooks.
// They are recorded and indexed, never interpreted by the engine.
type Annotations map[string]string

// Merge copies other into a, with other winning on conflicts.
func (a Annotations) Merge(other Annotations) Annotations {
	if len(other) == 0 {
		return a
	}
	if a == nil {
		a = make(Annotations, len(other))
	}
	for k, v := range other {
		a[k] = v
	}
	return a
}

// Keys returns sorted keys (deterministic log payloads).
func (a Annotations) Keys() []string {
	keys := make([]string, 0, len(a))
	for k := range a {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Interceptor wraps step execution. Before may veto by returning an error;
// After receives the step error and may annotate but cannot change the outcome.
type Interceptor interface {
	Before(ctx context.Context, view StepView) (Annotations, error)
	After(ctx context.Context, view StepView, stepErr error) (Annotations, error)
}

// InterceptorFuncs adapts two functions to the Interceptor interface. A nil
// function is a no-op.
type InterceptorFuncs struct {
	BeforeFunc func(ctx context.Context, view StepView) (Annotations, error)
	AfterFunc  func(ctx context.Context, view StepView, stepErr error) (Annotations, error)
}

func (f InterceptorFuncs) Before(ctx context.Context, view StepView) (Annotations, error) {
	if f.BeforeFunc == nil {
		return nil, nil
	}
	return f.BeforeFunc(ctx, view)
}

func (f InterceptorFuncs) After(ctx context.Context, view StepView, stepErr error) (Annotations, error) {
	if f.AfterFunc == nil {
		return nil, nil
	}
	return f.AfterFunc(ctx, view, stepErr)
}

// Decision is the pre-effect authorisation outcome.
type Decision string

const (
	Allow         Decision = "allow"
	Deny          Decision = "deny"
	NeedsApproval Decision = "needs-approval"
)

// AuthorizeResult carries a decision and the label of the rule that produced
// it. Rule is recorded verbatim; the engine never reads its content.
type AuthorizeResult struct {
	Decision Decision
	Rule     string
	Message  string
}

// Authorizer decides whether an effect may run. Implementations live in hosts.
type Authorizer interface {
	Authorize(ctx context.Context, view StepView) AuthorizeResult
}

// AuthorizerFunc adapts a function to Authorizer.
type AuthorizerFunc func(ctx context.Context, view StepView) AuthorizeResult

func (f AuthorizerFunc) Authorize(ctx context.Context, view StepView) AuthorizeResult {
	return f(ctx, view)
}

// Reservation is one metered unit of work. Commit finalises it; Release
// returns it unused (called automatically when a step fails or is aborted).
type Reservation interface {
	Commit() error
	Release() error
	Units() int64
}

// Meter reserves capacity in abstract units. Reserve must refuse BEFORE the
// units are consumed when the scope's limit would be exceeded.
type Meter interface {
	Name() string
	Reserve(ctx context.Context, scope Scope, units int64) (Reservation, error)
}

// Registry is a thread-safe set of named meters.
type Registry struct {
	mu     sync.RWMutex
	meters map[string]Meter
}

func NewRegistry(meters ...Meter) *Registry {
	r := &Registry{meters: make(map[string]Meter, len(meters))}
	for _, m := range meters {
		r.Register(m)
	}
	return r
}

func (r *Registry) Register(m Meter) {
	if m == nil || m.Name() == "" {
		return
	}
	r.mu.Lock()
	r.meters[m.Name()] = m
	r.mu.Unlock()
}

func (r *Registry) All() []Meter {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Meter, 0, len(r.meters))
	for _, m := range r.meters {
		out = append(out, m)
	}
	return out
}

// LimitError reports a refused reservation before consumption.
type LimitError struct {
	Meter string
	Units int64
	Cause error
}

func (e *LimitError) Error() string {
	msg := fmt.Sprintf("meter %q: reservation of %d units refused", e.Meter, e.Units)
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

func (e *LimitError) Unwrap() error { return e.Cause }

// BlobStore stores large payloads by reference. Implementations are supplied
// by hosts; the engine stores only the reference in run state and the log.
type BlobStore interface {
	Put(ctx context.Context, id string, data []byte) error
	Get(ctx context.Context, id string) ([]byte, bool)
	Delete(ctx context.Context, id string) error
}

// BlobRef is the marker left in state and log deltas for an offloaded value.
// Ref is opaque to the engine; resolution is delegated to the BlobStore.
type BlobRef struct {
	Ref  string `json:"__blob_ref__"`
	Size int    `json:"size"`
}

// IsBlobRef reports whether v is a blob reference marker.
func IsBlobRef(v any) (BlobRef, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		return BlobRef{}, false
	}
	ref, ok := m["__blob_ref__"].(string)
	if !ok {
		return BlobRef{}, false
	}
	size, _ := m["size"].(int)
	if size == 0 {
		if f, ok := m["size"].(float64); ok {
			size = int(f)
		}
	}
	if size == 0 {
		if n, ok := m["size"].(int64); ok {
			size = int(n)
		}
	}
	return BlobRef{Ref: ref, Size: size}, true
}

// Resolve returns the bytes for ref, or a typed error naming the reference.
func Resolve(ctx context.Context, store BlobStore, ref BlobRef) ([]byte, error) {
	if store == nil {
		return nil, fmt.Errorf("blob %s: no blob store configured", ref.Ref)
	}
	data, ok := store.Get(ctx, ref.Ref)
	if !ok {
		return nil, fmt.Errorf("blob %s: reference not found", ref.Ref)
	}
	return data, nil
}

// Description builds a stable rule label for an effect. Used as the default
// authorisation subject; it contains no domain content.
func Description(view StepView) string {
	parts := []string{view.NodeKind, view.Effect}
	if view.IdempotencyKey != "" {
		parts = append(parts, view.IdempotencyKey[:min(len(view.IdempotencyKey), 12)])
	}
	return strings.Join(parts, ":")
}
