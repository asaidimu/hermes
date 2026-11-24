package fixtures

import (
	"context"
	"fmt"
	"sync"
)

// SyntheticMeter is a meter with scripted per-call costs in abstract
// units (spec PE-G3). It records reservations, commits and releases so
// limit gates can assert that committed use never exceeds the limit and
// that failed steps release their reservations.
type SyntheticMeter struct {
	Name string

	mu sync.Mutex
	// ScriptedCosts are consumed one per Record call; exhausted -> Cost.
	ScriptedCosts []int64
	Cost          int64

	// Limit refuses a reservation that would exceed it (0: unlimited).
	Limit int64

	// State counters.
	Reserved  int64
	Committed int64
	Released  int64
	Refused   int
	Calls     int

	// OnRefuse, when set, is invoked on every refused reservation.
	OnRefuse func(units int64)
}

// NewSyntheticMeter builds a meter with the given per-call cost script.
func NewSyntheticMeter(name string, costs []int64, limit int64) *SyntheticMeter {
	return &SyntheticMeter{Name: name, ScriptedCosts: append([]int64(nil), costs...), Limit: limit}
}

// nextCost returns the cost of the next call.
func (m *SyntheticMeter) nextCost() int64 {
	if len(m.ScriptedCosts) > 0 {
		c := m.ScriptedCosts[0]
		m.ScriptedCosts = m.ScriptedCosts[1:]
		return c
	}
	return m.Cost
}

// Record consumes one scripted cost and reserves it, mirroring a
// reserve-before-consume metering API. It returns a typed error when the
// reservation would exceed Limit.
func (m *SyntheticMeter) Record(ctx context.Context, label string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Calls++
	units := m.nextCost()
	if m.Limit > 0 && m.Reserved+units > m.Limit {
		m.Refused++
		if m.OnRefuse != nil {
			m.OnRefuse(units)
		}
		return 0, fmt.Errorf("meter %s: reservation of %d units would exceed limit %d", m.Name, units, m.Limit)
	}
	m.Reserved += units
	return units, nil
}

// Commit finalizes a reservation: reserved units become committed use.
func (m *SyntheticMeter) Commit(units int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Reserved -= units
	m.Committed += units
}

// Release returns an uncommitted reservation.
func (m *SyntheticMeter) Release(units int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Reserved -= units
	m.Released += units
}

// Usage returns (reserved, committed) snapshot.
func (m *SyntheticMeter) Usage() (int64, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Reserved, m.Committed
}

// Refusals returns the count of refused reservations.
func (m *SyntheticMeter) Refusals() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Refused
}

// AuthDecision is one scripted authoriser decision (spec PE-G2).
type AuthDecision struct {
	// Decision is "allow", "deny" or "needs-approval".
	Decision string
	// Rule labels the rule that produced the decision; recorded in the log.
	Rule string
	// Message adds context to deny/needs-approval outcomes.
	Message string
}

// ScriptedAuthorizer returns scripted allow / deny / needs-approval
// decisions, each with a rule label (spec PE-G2). Decisions are consumed
// in order; exhaustion returns allow.
type ScriptedAuthorizer struct {
	mu       sync.Mutex
	script   []AuthDecision
	seen     []string
	Deciders map[string]AuthDecision
}

// NewScriptedAuthorizer scripts the given decisions in order.
func NewScriptedAuthorizer(script ...AuthDecision) *ScriptedAuthorizer {
	return &ScriptedAuthorizer{script: append([]AuthDecision(nil), script...)}
}

// Decide returns the next scripted decision for the effect described by
// subject (e.g. "kind:key"). Fixed deciders keyed by subject win over the
// sequential script.
func (a *ScriptedAuthorizer) Decide(ctx context.Context, subject string) AuthDecision {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seen = append(a.seen, subject)
	if a.Deciders != nil {
		if d, ok := a.Deciders[subject]; ok {
			return d
		}
	}
	if len(a.script) > 0 {
		d := a.script[0]
		a.script = a.script[1:]
		return d
	}
	return AuthDecision{Decision: "allow", Rule: "default-allow"}
}

// Seen returns the subjects the authoriser was asked about, in order.
func (a *ScriptedAuthorizer) Seen() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.seen...)
}

// BlobHandle is one stored payload in the FakeBlobStore.
type BlobHandle struct {
	ID     string
	Bytes  []byte
	Writes int
}

// FakeBlobStore is an in-memory payload store that counts reads and
// writes (spec PE-G4).
type FakeBlobStore struct {
	mu     sync.Mutex
	blobs  map[string]*BlobHandle
	reads  int
	writes int
	// MaxBytes, when > 0, refuses writes above the cap.
	MaxBytes int
}

// NewFakeBlobStore creates an empty blob store.
func NewFakeBlobStore() *FakeBlobStore {
	return &FakeBlobStore{blobs: make(map[string]*BlobHandle)}
}

// Put stores bytes under id.
func (b *FakeBlobStore) Put(ctx context.Context, id string, data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.MaxBytes > 0 && len(data) > b.MaxBytes {
		return fmt.Errorf("blob %s: %d bytes exceeds cap %d", id, len(data), b.MaxBytes)
	}
	b.writes++
	if h, ok := b.blobs[id]; ok {
		h.Bytes = data
		h.Writes++
		return nil
	}
	b.blobs[id] = &BlobHandle{ID: id, Bytes: data, Writes: 1}
	return nil
}

// Get returns the payload bytes for id.
func (b *FakeBlobStore) Get(ctx context.Context, id string) ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	h, ok := b.blobs[id]
	if !ok {
		return nil, false
	}
	b.reads++
	return h.Bytes, true
}

// Delete removes a payload.
func (b *FakeBlobStore) Delete(ctx context.Context, id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.blobs, id)
}

// Stats returns (reads, writes, stored count).
func (b *FakeBlobStore) Stats() (int, int, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reads, b.writes, len(b.blobs)
}

// StoredIDs lists the stored payload ids.
func (b *FakeBlobStore) StoredIDs() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	ids := make([]string, 0, len(b.blobs))
	for id := range b.blobs {
		ids = append(ids, id)
	}
	return ids
}
