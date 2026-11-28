// Effect-safety and tamper-evidence extensions to the action log
// (spec P1-G2/P1-G6/P1-G8, P4-G2, PE-G5). The log remains layer-1: these
// helpers speak only in entries, ids and hashes — never in pipeline or
// node concepts.
package actionlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/asaidimu/hermes/pkg/core"
)

// ---------------------------------------------------------------------------
// Intent / outcome bracket (spec P1-G2)
// ---------------------------------------------------------------------------

// IntentReader is an optional Store capability: querying the durable
// effect bracket by idempotency key. The step executor uses it to find a
// prior recorded outcome for a key (INV-4: a recorded outcome is never
// re-executed) and the recovery manager uses OpenIntents to find runs
// whose effect outcome is unknown (P1-G6/P1-G8).
type IntentReader interface {
	// EntriesByKey returns every entry carrying the given idempotency
	// key across ALL attempts of the run, in stitched (attempt, seq)
	// order.
	EntriesByKey(ctx context.Context, runID, key string) ([]Entry, error)
	// OpenIntents returns every KindStepIntent entry whose idempotency
	// key has no KindStepOutcome in the run's history — the intents whose
	// effect outcome is unknown.
	OpenIntents(ctx context.Context, runID string) ([]Entry, error)
}

// MaxAttributeBytes bounds the total serialized size of one entry's
// attributes (spec PE-G5: "size-limited with a typed error beyond the
// limit").
const MaxAttributeBytes = 4096

// validateAttributes rejects oversized attribute maps at Append time with
// a typed error naming the offending key.
func validateAttributes(attrs map[string]string) error {
	if len(attrs) == 0 {
		return nil
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		return core.NewSystemError(core.ErrCodeAttributeLimit,
			fmt.Sprintf("action log entry rejected: attributes are not serializable: %v", err))
	}
	if len(b) > MaxAttributeBytes {
		// Name the largest attribute so the caller knows what to trim.
		largest := ""
		var largestLen int
		for k, v := range attrs {
			if l := len(k) + len(v); l > largestLen {
				largestLen = l
				largest = k
			}
		}
		return core.NewSystemError(core.ErrCodeAttributeLimit,
			fmt.Sprintf("action log entry rejected: attributes exceed the %d-byte limit (largest key %q contributes %d bytes)",
				MaxAttributeBytes, largest, largestLen))
	}
	return nil
}

// AttributeReader is an optional Store capability for querying entries by a
// typed attribute (spec PE-G5). The engine records and indexes attributes
// without interpreting their values.
type AttributeReader interface {
	ByAttribute(ctx context.Context, runID string, rerunIndex int, key, value string) ([]Entry, error)
}

// QueryByAttribute is a backend-agnostic implementation for stores whose
// persistence layer has no native attribute index yet. Stores may override
// it with a native query; the observable contract is identical.
func QueryByAttribute(ctx context.Context, s Store, runID string, rerunIndex int, key, value string) ([]Entry, error) {
	if s == nil {
		return nil, nil
	}
	entries, err := s.All(ctx, runID, rerunIndex)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, e := range entries {
		if e.Attributes[key] == value {
			out = append(out, e)
		}
	}
	return out, nil
}

// ByAttribute implements AttributeReader for the in-memory log.
func (m *MemoryActionLog) ByAttribute(ctx context.Context, runID string, rerunIndex int, key, value string) ([]Entry, error) {
	return QueryByAttribute(ctx, m, runID, rerunIndex, key, value)
}

// ByAttribute implements AttributeReader for the durable log. Attribute
// indexes are intentionally not added to the schema: PE-G5 keeps the engine
// generic, so the query filters the run's entries in memory.
func (a *AnansiStore) ByAttribute(ctx context.Context, runID string, rerunIndex int, key, value string) ([]Entry, error) {
	return QueryByAttribute(ctx, a, runID, rerunIndex, key, value)
}

// stitchedEntries reads a run's full history in stitched order: attempts
// ascending, entries in seq order within each attempt.
func stitchedEntries(ctx context.Context, s Store, runID string) ([]Entry, error) {
	latest, err := s.LatestRerunIndex(ctx, runID)
	if err != nil {
		return nil, err
	}
	if latest < 0 {
		return nil, nil
	}
	var out []Entry
	for idx := 0; idx <= latest; idx++ {
		part, err := s.All(ctx, runID, idx)
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

// EntriesByKey implements IntentReader for the in-memory log.
func (m *MemoryActionLog) EntriesByKey(_ context.Context, runID, key string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Entry
	attempts := make([]int, 0, len(m.entries[runID]))
	for idx := range m.entries[runID] {
		attempts = append(attempts, idx)
	}
	sort.Ints(attempts)
	for _, idx := range attempts {
		for _, e := range m.entries[runID][idx] {
			if e.IdempotencyKey == key {
				out = append(out, e)
			}
		}
	}
	return out, nil
}

// OpenIntents implements IntentReader for the in-memory log.
func (m *MemoryActionLog) OpenIntents(_ context.Context, runID string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	closed := make(map[string]bool)
	attempts := make([]int, 0, len(m.entries[runID]))
	for idx := range m.entries[runID] {
		attempts = append(attempts, idx)
	}
	sort.Ints(attempts)
	var intents []Entry
	for _, idx := range attempts {
		for _, e := range m.entries[runID][idx] {
			switch e.Kind {
			case KindStepOutcome:
				closed[e.IdempotencyKey] = true
			case KindStepIntent:
				intents = append(intents, e)
			}
		}
	}
	var open []Entry
	for _, e := range intents {
		if !closed[e.IdempotencyKey] {
			open = append(open, e)
		}
	}
	return open, nil
}

// EntriesByKey implements IntentReader for the ansi-backed durable log.
func (s *AnansiStore) EntriesByKey(ctx context.Context, runID, key string) ([]Entry, error) {
	entries, err := stitchedEntries(ctx, s, runID)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, e := range entries {
		if e.IdempotencyKey == key {
			out = append(out, e)
		}
	}
	return out, nil
}

// OpenIntents implements IntentReader for the ansi-backed durable log.
func (s *AnansiStore) OpenIntents(ctx context.Context, runID string) ([]Entry, error) {
	entries, err := stitchedEntries(ctx, s, runID)
	if err != nil {
		return nil, err
	}
	closed := make(map[string]bool)
	var intents []Entry
	for _, e := range entries {
		switch e.Kind {
		case KindStepOutcome:
			closed[e.IdempotencyKey] = true
		case KindStepIntent:
			intents = append(intents, e)
		}
	}
	var open []Entry
	for _, e := range intents {
		if !closed[e.IdempotencyKey] {
			open = append(open, e)
		}
	}
	return open, nil
}

// ---------------------------------------------------------------------------
// Tamper-evident hash chain (spec P4-G2)
// ---------------------------------------------------------------------------

// ChainHead anchors the tail of a run's hash chain at a durability
// milestone (terminal fact or pause). A truncated tail fails verification
// against the anchored length + hash; an in-flight run without an anchor
// is verified link-by-link only.
type ChainHead struct {
	RunID    string `json:"runId"`
	Length   uint64 `json:"length"`   // stitched entry count at anchor time
	HeadHash string `json:"headHash"` // hash of the last stitched entry
}

// ChainAnchoring is an optional Store capability: writing and reading
// chain anchors. The engine anchors at pipeline completion, failure and
// pause — durability boundaries, never per append.
type ChainAnchoring interface {
	// AnchorChain computes and persists the chain head for the run as it
	// stands NOW. Returns the anchor it wrote.
	AnchorChain(ctx context.Context, runID string) (ChainHead, error)
	// ReadChainHead returns the run's anchor, or (zero, false) when none
	// was written.
	ReadChainHead(ctx context.Context, runID string) (ChainHead, bool, error)
}

// canonicalJSON renders the entry's chain-relevant form: the full entry
// with the hash fields cleared, so the digest covers every other field.
func canonicalJSON(e Entry) []byte {
	cp := e
	cp.Hash = ""
	cp.PrevHash = ""
	b, err := json.Marshal(cp)
	if err != nil {
		// json.Marshal of an Entry cannot fail in practice (all fields are
		// JSON-safe); fall back to a stable error marker rather than
		// panicking inside the log hot path.
		return []byte(fmt.Sprintf("unmarshalable-entry:%s:%d", e.RunID, e.Seq))
	}
	return b
}

// chainHash computes the digest of an entry chained onto prevHash.
func chainHash(e Entry, prevHash string) string {
	h := sha256.New()
	h.Write([]byte(prevHash))
	h.Write(canonicalJSON(e))
	return hex.EncodeToString(h.Sum(nil))
}

// AnchorChain implements ChainAnchoring for the in-memory log.
func (m *MemoryActionLog) AnchorChain(_ context.Context, runID string) (ChainHead, error) {
	entries, err := stitchedEntries(context.Background(), m, runID)
	if err != nil {
		return ChainHead{}, err
	}
	var head ChainHead
	if len(entries) > 0 {
		head = ChainHead{RunID: runID, Length: uint64(len(entries)), HeadHash: entries[len(entries)-1].Hash}
	} else {
		head = ChainHead{RunID: runID}
	}
	m.mu.Lock()
	m.heads[runID] = head
	m.mu.Unlock()
	return head, nil
}

// ReadChainHead implements ChainAnchoring for the in-memory log.
func (m *MemoryActionLog) ReadChainHead(_ context.Context, runID string) (ChainHead, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.heads[runID]
	return h, ok, nil
}

// VerifyChain verifies a run's whole hash chain: every link's PrevHash
// must match the previous entry's Hash, every entry's Hash must match its
// recomputed digest, and — when the run was anchored — the stitched tail
// must match the anchored length and head hash (tail truncation is
// otherwise undetectable). Entries with empty Hash values are legacy
// pre-chain entries: the chain starts at the first hashed entry.
//
// Returns (ok=true, nil) when the chain verifies. When it does not,
// firstBad is the 1-based stitched sequence number of the first entry
// that fails (len(entries)+1 when the failure is an anchor mismatch or a
// missing link at the tail).
func VerifyChain(ctx context.Context, s Store, runID string) (firstBad uint64, ok bool, err error) {
	entries, err := stitchedEntries(ctx, s, runID)
	if err != nil {
		return 0, false, err
	}

	prev := ""
	chainStarted := false
	for i, e := range entries {
		if e.Hash == "" && e.PrevHash == "" {
			// Legacy unchained entry: skip (cannot verify, cannot break).
			continue
		}
		if !chainStarted {
			// First chained entry: its PrevHash may be empty (chain start
			// on a legacy log) — accept either the empty genesis or the
			// previous legacy entry's (empty) hash.
			prev = e.PrevHash
			chainStarted = true
		} else if e.PrevHash != prev {
			return uint64(i + 1), false, nil
		}
		if recomputed := chainHash(e, e.PrevHash); recomputed != e.Hash {
			return uint64(i + 1), false, nil
		}
		prev = e.Hash
	}

	if anchoring, canAnchor := s.(ChainAnchoring); canAnchor {
		anchored, has, err := anchoring.ReadChainHead(ctx, runID)
		if err != nil {
			return 0, false, err
		}
		if has {
			if anchored.Length != uint64(len(entries)) || (len(entries) > 0 && anchored.HeadHash != entries[len(entries)-1].Hash) {
				return uint64(len(entries) + 1), false, nil
			}
		}
	}
	return 0, true, nil
}
