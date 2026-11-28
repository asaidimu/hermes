// Package actionlog implements the unified, append-only Action Log.
//
// The log records every significant event during pipeline execution:
// pipeline/stage/step lifecycle events, routing decisions, state deltas,
// errors, and pause/resume metadata. It serves two purposes:
//
//   - Crash recovery: the Replayer reads the log to reconstruct state
//     by re-executing pure steps and injecting recorded deltas for
//     effectful steps.
//   - Observability: the full log is the audit trail for debugging,
//     with state derivable at any point by replaying entries forward.
//
// Each run's log is keyed by (runID, rerunIndex). Retries of the same
// run get separate log documents for audit purposes.
package actionlog

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// EntryKind classifies an action log entry.
type EntryKind string

const (
	// Pipeline lifecycle
	KindPipelineStarted   EntryKind = "pipeline_started"
	KindPipelineCompleted EntryKind = "pipeline_completed"
	KindPipelineFailed    EntryKind = "pipeline_failed"

	// Stage lifecycle
	KindStageStarted   EntryKind = "stage_started"
	KindStageCompleted EntryKind = "stage_completed"
	KindStageFailed    EntryKind = "stage_failed"

	// Step lifecycle (all steps, pure and effectful)
	KindStepStarted   EntryKind = "step_started"
	KindStepCompleted EntryKind = "step_completed"
	KindStepFailed    EntryKind = "step_failed"
	KindStepRetry     EntryKind = "step_retry"

	// Effectful step bracket (spec P1-G2): every effectful step first
	// appends a step_intent carrying its idempotency key (INV-1: no
	// effect without a durable intent record first), and appends exactly
	// one step_outcome when its outcome is definitively known. The intent
	// stays "open" until the outcome lands; an open intent after a crash
	// or an ambiguous error is what drives reconciliation (P1-G5/P1-G8).
	// KindStepCompleted/KindStepFailed remain the generic observability
	// records; the intent/outcome pair is the effect-safety bracket.
	KindStepIntent  EntryKind = "step_intent"
	KindStepOutcome EntryKind = "step_outcome"

	// Effectful step outcomes: S.1 (plan Phase 5) — the former
	// KindEffectCompleted/KindEffectFailed duplicates are deleted;
	// KindStepCompleted / KindStepFailed are the only completion
	// records (the replayer folds their outputs in seq order).

	// Routing decisions
	KindRouted EntryKind = "routed"

	// Pause/resume
	KindCheckpoint EntryKind = "checkpoint"
	KindResumed    EntryKind = "resumed"

	// Sub-pipelines
	KindSubpipelineForked EntryKind = "subpipeline_forked"
	KindSubpipelineJoined EntryKind = "subpipeline_joined"

	// Trigger idempotency (spec P1-G9): one durable claim per
	// (workflow, trigger, business key); duplicates within the retention
	// window start no second run.
	KindTriggerDedupe EntryKind = "trigger_dedupe"

	// Operator actions (spec P3-G6): retry / abandon / force-fail with
	// actor and reason, recorded in the log.
	KindOperatorAction EntryKind = "operator_action"

	// Durable inbox (spec P2-G1): an inbound event persisted BEFORE it is
	// acknowledged, and its processed marker. Entries live on the
	// reserved "inbox:events" pseudo-run.
	KindInboxEvent     EntryKind = "inbox_event"
	KindInboxProcessed EntryKind = "inbox_processed"

	// Reconciliation backoff (spec P3-G3): the persisted next-attempt
	// time for a parked run's re-query — a restart re-arms from it,
	// never resetting or skipping the wait.
	KindReconcileRetry EntryKind = "reconcile_retry"
)

// Entry is a durable fact in the action log. Records every significant
// event during pipeline execution for debugging, audit, and crash recovery.
type Entry struct {
	RunID      string    `json:"runId"`
	RerunIndex int       `json:"rerunIndex"`
	Seq        uint64    `json:"seq"`
	Kind       EntryKind `json:"kind"`
	// PipelineID identifies the pipeline (root or subpipeline instance)
	// whose execution produced this entry. Root entries carry the run's
	// primary pipeline id; subpipeline entries carry the child definition
	// id (e.g. "<nodeId>__body" for try-catch bodies, "<nodeId>__0" for
	// distribute item 0). Entries written before this field existed (and
	// entries outside any pipeline context) leave it empty; consumers
	// treat empty as "the run's primary pipeline" for backward
	// compatibility. See #review-20260910-015.
	PipelineID string          `json:"pipelineId,omitempty"`
	StageID    string          `json:"stageId,omitempty"`
	StepID     string          `json:"stepId,omitempty"`
	Handle     string          `json:"handle,omitempty"`  // routing handle
	Type       string          `json:"type,omitempty"`    // frontend event type (e.g. "step:success")
	Payload    json.RawMessage `json:"payload,omitempty"` // event-specific data
	Output     json.RawMessage `json:"output,omitempty"`  // state delta
	Error      string          `json:"error,omitempty"`
	Duration   int64           `json:"duration,omitempty"` // ms
	Attempt    int             `json:"attempt,omitempty"`  // retry attempt number
	Timestamp  time.Time       `json:"timestamp"`
	// DefHash (v2.1 H1.2): the workflow-level structural fingerprint
	// (pipeline.WorkflowFingerprint) of the workflow this run executed
	// under, stamped on KindPipelineStarted and KindCheckpoint entries by
	// the runtime's factories. Additive field: logs written before it
	// existed read as empty, and every consumer treats empty as "check
	// skipped" — never as drift.
	DefHash string `json:"defHash,omitempty"`
	// IdempotencyKey (spec P1-G2/P1-G3): the deterministic, visit-aware
	// key of the effect this entry brackets. Set on KindStepIntent and
	// KindStepOutcome entries; empty on everything else.
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	// Attributes (spec PE-G5): small typed key-value pairs nodes and
	// hooks attach to entries. The engine records and indexes them
	// without interpreting them; size-limited at Append (see
	// MaxAttributeBytes).
	Attributes map[string]string `json:"attrs,omitempty"`
	// MeterReadings (spec PE-G3): the units reserved by each named meter
	// for the step that produced this entry. Recorded verbatim; the
	// engine enforces limits through the meter, never by reading these.
	MeterReadings map[string]int64 `json:"meters,omitempty"`
	// Hash / PrevHash (spec P4-G2): the tamper-evident chain. Hash is the
	// SHA-256 of the entry's canonical form chained onto PrevHash; the
	// chain continues across rerun attempts (the first entry of attempt N
	// chains onto the last entry of attempt N-1). Entries written before
	// the chain existed have empty values and are treated as unchained.
	Hash     string `json:"hash,omitempty"`
	PrevHash string `json:"prevHash,omitempty"`
}

// Store is the persistence interface for action log entries. Implementations
// must be safe for concurrent use and persist immediately on Append.
//
// Authority contract (S.2): the action log is the AUTHORITATIVE record of
// every run-status fact — pipeline/stage/step lifecycle, routing,
// checkpoints, resume. RAM structures in the runtime (runMetas, outcomes,
// rerun bookkeeping) are write-through caches derived from it; when a
// cache and the log disagree, the log wins (reconcileRunMeta rebuilds run
// meta from the log on cache miss; the startup rebuild (S.3) replays the
// log after a restart). Backends therefore must never drop or reorder
// entries for a live run, and LatestRerunIndex must reflect every appended
// attempt immediately.
type Store interface {
	// Append adds an entry to the log. Implementations must assign a
	// monotonically increasing Seq and set Timestamp if zero. The entry
	// must be persisted immediately (no batching) for durability.
	Append(ctx context.Context, entry Entry) (uint64, error)

	// All returns all entries for a run at the given rerunIndex, in Seq
	// order. Returns nil (not an error) when no entries exist.
	All(ctx context.Context, runID string, rerunIndex int) ([]Entry, error)

	// ByStepID returns entries for a specific step within a run, in Seq
	// order.
	ByStepID(ctx context.Context, runID string, rerunIndex int, stepID string) ([]Entry, error)

	// LastByStageID returns the most recent routing entry for a stage,
	// if any.
	LastByStageID(ctx context.Context, runID string, rerunIndex int, stageID string) (*Entry, error)

	// Count returns the total number of entries for a run at the given
	// rerunIndex.
	Count(ctx context.Context, runID string, rerunIndex int) (uint64, error)

	// LatestRerunIndex returns the highest rerunIndex for a runID, or -1
	// if no log exists for the run.
	LatestRerunIndex(ctx context.Context, runID string) (int, error)
}

var _ Store = (*AnansiStore)(nil)

// RunRef identifies one run attempt present in a Store.
type RunRef struct {
	RunID      string
	RerunIndex int
}

// RunEnumerator is an optional Store capability: enumerating the run
// attempts currently persisted. The startup rebuild (plan S.3) uses it
// after a restart to find runs whose recovery must be completed. A
// Store without the interface enumerates nothing — call sites check
// the capability with a type assertion.
type RunEnumerator interface {
	Runs(ctx context.Context) ([]RunRef, error)
}

// FoldSnapshot (v2.1 H2) is a DERIVED CACHE of one run attempt's folded
// state at the moment its latest pause was recorded — never a second
// source of truth. The runtime writes it at pause time; a later rebuild
// may seed from it INSTEAD of walking entries 1..Seq, but only when the
// read-side gate proves it fresh (the attempt's last entry is the very
// checkpoint at snap.Seq, under the same definition fingerprint). It is
// safe to delete any snapshot at any time: the walk always reproduces it.
type FoldSnapshot struct {
	RunID      string `json:"runId"`
	RerunIndex int    `json:"rerunIndex"`
	// Seq is the action-log sequence number of the KindCheckpoint entry
	// this snapshot corresponds to — the freshness gate anchors on it.
	Seq     uint64          `json:"seq"`
	DefHash string          `json:"defHash"`
	State   json.RawMessage `json:"state"`
}

// FoldSnapshotStore is an optional Store capability (RunEnumerator
// pattern): persisting fold snapshots beside the entries. Keyed
// (runID, rerunIndex) — one snapshot per attempt, the latest pause wins.
// Implementations must tolerate arbitrary overwrite order and must NEVER
// surface snapshots through All/Count/Runs: they are a side cache,
// invisible to the fold, the timeline, and the wire.
type FoldSnapshotStore interface {
	SaveFoldSnapshot(ctx context.Context, snap FoldSnapshot) error
	LoadFoldSnapshot(ctx context.Context, runID string, rerunIndex int) (*FoldSnapshot, error)
}

// LogUsage (v2.1 H3) is the storage footprint of an action log backend.
type LogUsage struct {
	Runs    int64 `json:"runs"`
	Entries int64 `json:"entries"`
	// Bytes is the backend's own serialized footprint (entry payloads for
	// memory, row bytes for sqlite). Approximate by design — diagnostics,
	// not billing.
	Bytes int64 `json:"bytes"`
}

// UsageReporter is an optional Store capability: reporting the log's
// storage footprint. Cold-path diagnostics — implementations may scan.
type UsageReporter interface {
	StorageUsage(ctx context.Context) (LogUsage, error)
}

// LogPruner is an optional Store capability (v2.1 H3): deleting WHOLE runs
// whose latest attempt ended terminally before the cutoff. Paused and
// in-flight runs are never pruned — their log IS their resume payload.
// MemoryActionLog deliberately does not implement it: an in-memory log has
// no durable footprint to reclaim, and dropping entries would silently
// erase the audit trail for zero memory benefit (the runtime holds the
// entries anyway). The fold snapshots of pruned runs go with them.
type LogPruner interface {
	PruneRuns(ctx context.Context, olderThan time.Time) (int, error)
}

// NamespaceStore is a Store decorator that isolates a run's entries under a
// reserved prefix (spec PD-G6: dry runs write to a separate log namespace).
// The underlying store is unchanged; normal run listings query the original
// run ID and therefore never see simulated entries.
type NamespaceStore struct {
	Store
	Prefix string
}

func (n *NamespaceStore) key(runID string) string {
	if n == nil || n.Prefix == "" || runID == "" {
		return runID
	}
	return n.Prefix + runID
}

func (n *NamespaceStore) Append(ctx context.Context, entry Entry) (uint64, error) {
	entry.RunID = n.key(entry.RunID)
	return n.Store.Append(ctx, entry)
}

func (n *NamespaceStore) All(ctx context.Context, runID string, rerunIndex int) ([]Entry, error) {
	return n.Store.All(ctx, n.key(runID), rerunIndex)
}

func (n *NamespaceStore) ByStepID(ctx context.Context, runID string, rerunIndex int, stepID string) ([]Entry, error) {
	return n.Store.ByStepID(ctx, n.key(runID), rerunIndex, stepID)
}

func (n *NamespaceStore) LastByStageID(ctx context.Context, runID string, rerunIndex int, stageID string) (*Entry, error) {
	return n.Store.LastByStageID(ctx, n.key(runID), rerunIndex, stageID)
}

func (n *NamespaceStore) Count(ctx context.Context, runID string, rerunIndex int) (uint64, error) {
	return n.Store.Count(ctx, n.key(runID), rerunIndex)
}

func (n *NamespaceStore) LatestRerunIndex(ctx context.Context, runID string) (int, error) {
	return n.Store.LatestRerunIndex(ctx, n.key(runID))
}

func (n *NamespaceStore) ByAttribute(ctx context.Context, runID string, rerunIndex int, key, value string) ([]Entry, error) {
	if reader, ok := n.Store.(AttributeReader); ok {
		return reader.ByAttribute(ctx, n.key(runID), rerunIndex, key, value)
	}
	return QueryByAttribute(ctx, n.Store, n.key(runID), rerunIndex, key, value)
}

// MemoryActionLog is an in-memory Store implementation for testing and
// development. Not durable — data is lost on process exit. Callers that
// need persistence should provide a Store backed by a database.
type MemoryActionLog struct {
	mu      sync.Mutex
	entries map[string]map[int][]Entry // runID -> rerunIndex -> entries
	seqs    map[string]map[int]uint64  // runID -> rerunIndex -> next seq
	// lastHashes (P4-G2) chains the in-memory log: (runID, idx) -> hash
	// of that attempt's last appended entry.
	lastHashes map[string]map[int]string
	// heads (P4-G2): per-run chain anchors written by AnchorChain.
	heads map[string]ChainHead
	// snapshots (v2.1 H2.1): the FoldSnapshotStore side cache. Lost with
	// the process exactly like the entries themselves — a memory log has
	// no durability to accelerate.
	snapshots map[memSnapshotKey]*FoldSnapshot
}

// NewMemoryActionLog creates a new in-memory action log.
func NewMemoryActionLog() *MemoryActionLog {
	return &MemoryActionLog{
		entries:    make(map[string]map[int][]Entry),
		seqs:       make(map[string]map[int]uint64),
		lastHashes: make(map[string]map[int]string),
		heads:      make(map[string]ChainHead),
	}
}

func (m *MemoryActionLog) Append(_ context.Context, entry Entry) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}

	runID := entry.RunID
	rerunIdx := entry.RerunIndex

	if m.entries[runID] == nil {
		m.entries[runID] = make(map[int][]Entry)
		m.seqs[runID] = make(map[int]uint64)
		m.lastHashes[runID] = make(map[int]string)
	}

	nextSeq := m.seqs[runID][rerunIdx] + 1
	entry.Seq = nextSeq

	if err := validateAttributes(entry.Attributes); err != nil {
		return 0, err
	}

	// P4-G2: chain onto the previous entry — the last of this attempt,
	// or the last of the PREVIOUS attempt when opening a new one.
	if nextSeq > 1 {
		prev := m.entries[runID][rerunIdx]
		entry.PrevHash = prev[len(prev)-1].Hash
	} else if rerunIdx > 0 {
		prev := m.entries[runID][rerunIdx-1]
		if len(prev) > 0 {
			entry.PrevHash = prev[len(prev)-1].Hash
		}
	}
	entry.Hash = chainHash(entry, entry.PrevHash)

	m.seqs[runID][rerunIdx] = nextSeq
	m.lastHashes[runID][rerunIdx] = entry.Hash
	m.entries[runID][rerunIdx] = append(m.entries[runID][rerunIdx], entry)
	return nextSeq, nil
}

func (m *MemoryActionLog) All(_ context.Context, runID string, rerunIndex int) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := m.entries[runID][rerunIndex]
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]Entry, len(entries))
	copy(out, entries)
	return out, nil
}

func (m *MemoryActionLog) ByStepID(_ context.Context, runID string, rerunIndex int, stepID string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var result []Entry
	for _, e := range m.entries[runID][rerunIndex] {
		if e.StepID == stepID {
			result = append(result, e)
		}
	}
	return result, nil
}

func (m *MemoryActionLog) LastByStageID(_ context.Context, runID string, rerunIndex int, stageID string) (*Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := m.entries[runID][rerunIndex]
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].StageID == stageID && entries[i].Kind == KindRouted {
			e := entries[i]
			return &e, nil
		}
	}
	return nil, nil
}

func (m *MemoryActionLog) Count(_ context.Context, runID string, rerunIndex int) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.entries[runID][rerunIndex])), nil
}

func (m *MemoryActionLog) LatestRerunIndex(_ context.Context, runID string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	indices := m.entries[runID]
	if len(indices) == 0 {
		return -1, nil
	}
	max := -1
	for idx := range indices {
		if idx > max {
			max = idx
		}
	}
	return max, nil
}

// Runs enumerates every run attempt held in memory (RunEnumerator
// capability, used by the S.3 startup rebuild).
func (m *MemoryActionLog) Runs(_ context.Context) ([]RunRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var refs []RunRef
	for runID, attempts := range m.entries {
		for rerunIndex := range attempts {
			refs = append(refs, RunRef{RunID: runID, RerunIndex: rerunIndex})
		}
	}
	return refs, nil
}

// --- FoldSnapshotStore capability (v2.1 H2.1) -------------------------------

type memSnapshotKey struct {
	runID      string
	rerunIndex int
}

// SaveFoldSnapshot stores/overwrites the attempt's snapshot (latest pause
// wins).
func (m *MemoryActionLog) SaveFoldSnapshot(_ context.Context, snap FoldSnapshot) error {
	if snap.RunID == "" {
		return fmt.Errorf("fold snapshot rejected: RunID is empty")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snapshots == nil {
		m.snapshots = make(map[memSnapshotKey]*FoldSnapshot)
	}
	cp := snap
	m.snapshots[memSnapshotKey{snap.RunID, snap.RerunIndex}] = &cp
	return nil
}

// LoadFoldSnapshot returns the attempt's snapshot, or (nil, nil) when none
// exists — absent is a normal state, not an error.
func (m *MemoryActionLog) LoadFoldSnapshot(_ context.Context, runID string, rerunIndex int) (*FoldSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := m.snapshots[memSnapshotKey{runID, rerunIndex}]
	if snap == nil {
		return nil, nil
	}
	cp := *snap
	return &cp, nil
}

// StorageUsage reports the in-memory footprint (UsageReporter capability).
// Cold path: it marshals every entry to size it honestly.
func (m *MemoryActionLog) StorageUsage(_ context.Context) (LogUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	usage := LogUsage{}
	seen := map[string]bool{}
	for runID, attempts := range m.entries {
		seen[runID] = true
		for _, entries := range attempts {
			for _, e := range entries {
				usage.Entries++
				if b, err := json.Marshal(e); err == nil {
					usage.Bytes += int64(len(b))
				}
			}
		}
	}
	usage.Runs = int64(len(seen))
	return usage, nil
}
