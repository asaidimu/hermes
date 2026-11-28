package definitions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Errors returned by the definition layer. They are typed so hosts can react
// without inspecting message text.
var (
	ErrStoreDisabled      = errors.New("definition store is disabled")
	ErrVersionImmutable   = errors.New("definition version is immutable")
	ErrIdentityMismatch   = errors.New("definition identity does not match its graph")
	ErrDefinitionCap      = errors.New("dynamic definition cap exceeded")
	ErrUnknownVersion     = errors.New("unknown definition version")
	ErrRunAlreadyBound    = errors.New("run is already bound to a definition version")
	ErrPureRunnerRequired = errors.New("dry run requires a pure runner")
	ErrStandInRequired    = errors.New("dry run requires a declared stand-in")
)

// Provenance is an opaque record attached at registration. The engine stores
// the bytes verbatim; it never parses, validates or interprets Raw.
type Provenance struct {
	Author     string    `json:"author,omitempty"`
	SourceHash string    `json:"sourceHash,omitempty"`
	CreatedAt  time.Time `json:"createdAt,omitempty"`
	UpdatedAt  time.Time `json:"updatedAt,omitempty"`
	Raw        []byte    `json:"raw,omitempty"`
}

// Clone copies the record, including the raw byte slice.
func (p Provenance) Clone() Provenance {
	out := p
	if p.Raw != nil {
		out.Raw = append([]byte(nil), p.Raw...)
	}
	return out
}

// Definition is one stored graph version plus its opaque provenance. Identity
// is derived from Graph; CreatedAt is engine metadata, not provenance content.
type Definition struct {
	Identity   Identity   `json:"identity"`
	Graph      Graph      `json:"graph"`
	Provenance Provenance `json:"provenance,omitempty"`
	CreatedAt  time.Time  `json:"createdAt,omitempty"`
}

// Clone returns a deep copy of the definition.
func (d *Definition) Clone() *Definition {
	if d == nil {
		return nil
	}
	out := *d
	out.Graph = d.Graph.Clone()
	out.Provenance = d.Provenance.Clone()
	return &out
}

// Store persists immutable definition versions. List is the boot enumeration
// seam; Enabled lets a host (or a negative test) turn persistence off.
type Store interface {
	Put(ctx context.Context, d *Definition) error
	Get(ctx context.Context, versionID string) (*Definition, bool, error)
	List(ctx context.Context) ([]*Definition, error)
	ByBase(ctx context.Context, baseID string) ([]*Definition, error)
	Delete(ctx context.Context, versionID string) error
	Enabled() bool
}

// MemoryStore is an in-memory Store with deep-copy boundaries and immutable
// versions. It is used by the lifecycle gates and by hosts that do not need
// durable persistence.
type MemoryStore struct {
	mu      sync.RWMutex
	defs    map[string]*Definition
	enabled bool
}

func NewMemoryStore(enabled bool) *MemoryStore {
	return &MemoryStore{defs: map[string]*Definition{}, enabled: enabled}
}

func (s *MemoryStore) Enabled() bool { return s != nil && s.enabled }

func (s *MemoryStore) Put(_ context.Context, d *Definition) error {
	if !s.Enabled() {
		return ErrStoreDisabled
	}
	if d == nil || d.Identity.VersionID == "" {
		return fmt.Errorf("%w: missing version id", ErrUnknownVersion)
	}
	copyDef := d.Clone()
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, exists := s.defs[copyDef.Identity.VersionID]; exists {
		if !sameDefinition(old, copyDef) {
			return fmt.Errorf("%w: %s", ErrVersionImmutable, copyDef.Identity.VersionID)
		}
		return nil
	}
	s.defs[copyDef.Identity.VersionID] = copyDef
	return nil
}

func (s *MemoryStore) Get(_ context.Context, versionID string) (*Definition, bool, error) {
	if !s.Enabled() {
		return nil, false, ErrStoreDisabled
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.defs[versionID]
	if !ok {
		return nil, false, nil
	}
	return d.Clone(), true, nil
}

func (s *MemoryStore) List(_ context.Context) ([]*Definition, error) {
	if !s.Enabled() {
		return nil, ErrStoreDisabled
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Definition, 0, len(s.defs))
	for _, d := range s.defs {
		out = append(out, d.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Identity.VersionID < out[j].Identity.VersionID })
	return out, nil
}

func (s *MemoryStore) ByBase(ctx context.Context, baseID string) ([]*Definition, error) {
	all, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*Definition, 0, len(all))
	for _, d := range all {
		if d.Identity.BaseID == baseID {
			out = append(out, d)
		}
	}
	return out, nil
}

func (s *MemoryStore) Delete(_ context.Context, versionID string) error {
	if !s.Enabled() {
		return ErrStoreDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.defs, versionID)
	return nil
}

// EncodeDefinition serialises a definition for a durable store implementation.
// DecodeDefinition is the exact inverse, including provenance bytes.
func EncodeDefinition(d *Definition) ([]byte, error) {
	if d == nil {
		return nil, fmt.Errorf("cannot encode a nil definition")
	}
	return json.Marshal(d)
}

func DecodeDefinition(raw []byte) (*Definition, error) {
	var d Definition
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	return &d, nil
}

func sameDefinition(a, b *Definition) bool {
	if a == nil || b == nil || a.Identity != b.Identity || !a.CreatedAt.Equal(b.CreatedAt) {
		return false
	}
	if !bytes.Equal(a.Provenance.Raw, b.Provenance.Raw) ||
		a.Provenance.Author != b.Provenance.Author ||
		a.Provenance.SourceHash != b.Provenance.SourceHash ||
		!a.Provenance.CreatedAt.Equal(b.Provenance.CreatedAt) ||
		!a.Provenance.UpdatedAt.Equal(b.Provenance.UpdatedAt) {
		return false
	}
	ab, errA := EncodeDefinition(&Definition{Identity: a.Identity, Graph: a.Graph})
	bb, errB := EncodeDefinition(&Definition{Identity: b.Identity, Graph: b.Graph})
	return errA == nil && errB == nil && bytes.Equal(ab, bb)
}
