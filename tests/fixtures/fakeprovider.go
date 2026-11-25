package fixtures

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/asaidimu/hermes/pkg/core"
)

// FaultMode selects how the FakeProvider misbehaves for one accepted call.
type FaultMode string

const (
	// FaultNone performs the effect and returns a success response.
	FaultNone FaultMode = ""
	// FaultDropResponse performs the effect but the response is lost on
	// the wire: the caller observes an ambiguous connection-dropped error.
	FaultDropResponse FaultMode = "drop-response"
	// FaultDelay performs the effect and delays the response by Script.Delay.
	FaultDelay FaultMode = "delay"
	// FaultDuplicateCallback performs the effect, returns success, and then
	// invokes the OnDuplicate hook for the key (a duplicate completion
	// notification, as a real provider would redeliver).
	FaultDuplicateCallback FaultMode = "duplicate-callback"
	// FaultTimeoutAfterSend performs the effect but the caller times out
	// waiting for the response: ambiguous timeout-after-send.
	FaultTimeoutAfterSend FaultMode = "timeout-after-send"
	// FaultDefinitiveFailure rejects the request without performing any
	// effect and reports a permanent validation-style error.
	FaultDefinitiveFailure FaultMode = "definitive-failure"
	// FaultTransient fails WITHOUT performing the effect (e.g. connection
	// refused before the request left): a transient, retryable error.
	FaultTransient FaultMode = "transient"
)

// ScriptedResponse prescribes the provider's behaviour for one accepted
// (non-deduped) call. Calls are consumed in order; when the script is
// exhausted, plain successes are returned.
type ScriptedResponse struct {
	Mode  FaultMode
	Delay time.Duration
	// Result is the response payload returned to the caller on success.
	Result any
	// Err, when set, is returned verbatim to the caller (already carrying
	// its error class marker).
	Err error
}

// EffectRecord is one accepted effect at the provider, keyed by the
// idempotency key the caller sent.
type EffectRecord struct {
	Key      string
	Payload  any
	Result   any
	Accepted time.Time
	// Calls counts every delivery attempt the provider saw for this key
	// (including deduped re-deliveries of an already-accepted key).
	Calls int
}

// StatusResult is the provider's answer to a status query.
type StatusResult struct {
	// State is "succeeded", "failed" or "unknown".
	State string
	// Outcome is the recorded response payload when State is "succeeded".
	Outcome any
}

// FakeProvider simulates an external service for effect-safety gates. It
// dedupes by idempotency key (INV-2), counts effects per key, exposes a
// status-query endpoint (P1-G8/P2-G2), and scripts fault modes (P0, P1, X).
type FakeProvider struct {
	mu sync.Mutex

	script []ScriptedResponse
	// effects holds one record per ACCEPTED effect, keyed by idempotency key.
	effects map[string]*EffectRecord
	// attempts counts EVERY delivery attempt per key, accepted or not —
	// "all attempts sent the same key" assertions read this.
	attempts map[string]int
	// callOrder records the keys of accepted (non-deduped) calls in order.
	callOrder []string

	// OnDuplicate is invoked after a duplicate-callback fault so the test
	// can redeliver a completion notification through its own channel.
	OnDuplicate func(key string)

	// StatusScript optionally overrides the status answer per key.
	StatusScript func(key string) (StatusResult, bool)

	// QueryCount counts status queries served.
	QueryCount int

	// Now overrides the clock used for Accepted timestamps (nil: time.Now).
	Now func() time.Time
}

// NewFakeProvider returns a provider consuming the given script.
func NewFakeProvider(script ...ScriptedResponse) *FakeProvider {
	return &FakeProvider{
		script:   append([]ScriptedResponse(nil), script...),
		effects:  make(map[string]*EffectRecord),
		attempts: make(map[string]int),
	}
}

func (p *FakeProvider) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

// Call performs one delivery attempt for key. If the key was already
// accepted, the recorded result is returned and NO new effect happens
// (provider-side idempotency). Otherwise the next scripted response (or a
// plain success when the script is exhausted) applies and the effect is
// recorded before the caller observes the outcome.
func (p *FakeProvider) Call(ctx context.Context, key string, payload any) (any, error) {
	p.mu.Lock()
	p.attempts[key]++
	if rec, ok := p.effects[key]; ok {
		rec.Calls++
		p.mu.Unlock()
		return rec.Result, nil
	}

	resp := ScriptedResponse{Mode: FaultNone, Result: map[string]any{"key": key, "ok": true}}
	if len(p.script) > 0 {
		resp = p.script[0]
		p.script = p.script[1:]
	}
	switch resp.Mode {
	case FaultDefinitiveFailure:
		// Rejected before any effect: nothing recorded under the key.
		p.mu.Unlock()
		if resp.Err != nil {
			return nil, resp.Err
		}
		return nil, core.Permanent(errors.New("provider rejected request: validation failed"))
	case FaultTransient:
		// Failed before any effect: nothing recorded, transient error.
		p.mu.Unlock()
		if resp.Err != nil {
			return nil, core.Transient(resp.Err)
		}
		return nil, core.Transient(errors.New("transient provider failure"))
	default:
		rec := &EffectRecord{
			Key:      key,
			Payload:  payload,
			Result:   resp.Result,
			Accepted: p.now(),
			Calls:    1,
		}
		p.effects[key] = rec
		p.callOrder = append(p.callOrder, key)
		p.mu.Unlock()
	}

	switch resp.Mode {
	case FaultDropResponse:
		// Effect happened; the caller sees a dropped-connection error.
		return nil, core.Ambiguous(errors.New("connection dropped mid-response"))
	case FaultTimeoutAfterSend:
		return nil, core.Ambiguous(fmt.Errorf("timeout after request sent (key %s)", key))
	case FaultDelay:
		select {
		case <-time.After(resp.Delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case FaultDuplicateCallback:
		if p.OnDuplicate != nil {
			p.OnDuplicate(key)
		}
	}
	if resp.Err != nil {
		return resp.Result, resp.Err
	}
	return resp.Result, nil
}

// Status queries the provider's record for a key (the status-query
// endpoint used by reconciliation).
func (p *FakeProvider) Status(ctx context.Context, key string) (StatusResult, error) {
	p.mu.Lock()
	p.QueryCount++
	if p.StatusScript != nil {
		if res, ok := p.StatusScript(key); ok {
			p.mu.Unlock()
			return res, nil
		}
	}
	rec, ok := p.effects[key]
	p.mu.Unlock()
	if !ok {
		return StatusResult{State: "unknown"}, nil
	}
	if rec.Result == nil {
		return StatusResult{State: "failed"}, nil
	}
	return StatusResult{State: "succeeded", Outcome: rec.Result}, nil
}

// EffectCount returns the number of effects performed for key (0 or 1 for
// a well-behaved caller; more means the engine re-sent).
func (p *FakeProvider) EffectCount(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.effects[key]; ok {
		return 1
	}
	return 0
}

// CallsFor returns the number of delivery attempts seen for key (every
// attempt, accepted or not).
func (p *FakeProvider) CallsFor(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.attempts[key]
}

// TotalEffects returns the count of distinct accepted keys.
func (p *FakeProvider) TotalEffects() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.effects)
}

// Keys returns the accepted effect keys in acceptance order.
func (p *FakeProvider) Keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.callOrder...)
}

// QueryCountSnapshot returns the number of status queries served
// (lock-synchronized: safe to read while reconcilers run).
func (p *FakeProvider) QueryCountSnapshot() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.QueryCount
}

// Record returns a copy of the effect record for key.
func (p *FakeProvider) Record(key string) (EffectRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rec, ok := p.effects[key]; ok {
		return *rec, true
	}
	return EffectRecord{}, false
}

// Reconciler adapts the provider into a nodekit-shaped reconcile function
// (spec P1-G8): Succeeded with the recorded outcome, Failed when the
// recorded result is nil, Unknown when the key was never accepted.
func (p *FakeProvider) Reconciler() func(ctx context.Context, key string) (StatusResult, error) {
	return func(ctx context.Context, key string) (StatusResult, error) {
		return p.Status(ctx, key)
	}
}
