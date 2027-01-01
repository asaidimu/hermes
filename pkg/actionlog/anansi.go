package actionlog

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	"github.com/asaidimu/go-anansi/v8/core/data"
	"github.com/asaidimu/go-anansi/v8/core/document"
	"github.com/asaidimu/go-anansi/v8/core/persistence/base"
	anansicollection "github.com/asaidimu/go-anansi/v8/core/persistence/collection"
	"github.com/asaidimu/go-anansi/v8/core/query"
	"github.com/asaidimu/go-anansi/v8/core/schema"
	"github.com/asaidimu/go-anansi/v8/core/schema/definition"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// FoldSnapshotDoc is the persisted representation of ONE fold snapshot
// (v2.1 H2.1): one document per run attempt, keyed deterministically by
// (runId, rerunIndex) — the latest pause overwrites via Replace.
type FoldSnapshotDoc struct {
	document.DocumentModel
	RunID      string `anansi:"runId"`
	RerunIndex int    `anansi:"rerunIndex"`
	Data       string `anansi:"data"` // full FoldSnapshot JSON
}

// ChainHeadDoc (P4-G2) persists a run's chain anchor: one document per
// run, keyed by runId, written at durability milestones (terminal fact,
// pause) — never per append.
type ChainHeadDoc struct {
	document.DocumentModel
	RunID    string `anansi:"runId"`
	Length   uint64 `anansi:"length"`
	HeadHash string `anansi:"headHash"`
}

// LogEntry is the persisted representation of ONE action log entry.
// One document per entry, keyed by (runId, rerunIndex, seq) — the
// append is a single INSERT (O(1) tail write), and All is an ordered
// range scan over the run's rows.
//
// 20261003 refactor (plan P4.1): the previous layout stored a whole
// run attempt's log as ONE JSON array inside a single document, so
// every append re-read, re-marshaled, and re-wrote the full array —
// two DB round trips per append, O(entries²) bytes per run, behind one
// store-wide mutex. The per-entry layout is the only layout (no
// production data existed to migrate; plan Trap #3).
//
// The document ID is a deterministic function of the entry's own
// identity (entryDocID) — the runID is data inside the document, never
// baked into the Store instance's scope.
type LogEntry struct {
	document.DocumentModel
	RunID      string `anansi:"runId"`
	RerunIndex int    `anansi:"rerunIndex"`
	Seq        uint64 `anansi:"seq"`
	Data       string `anansi:"data"` // full Entry JSON
}

// ensureDocumentFactory configures anansi's singleton document factory.
var ensureDocumentFactory sync.Once

// NewAnansiStore creates a durable action log Store backed by the named
// anansi collection, deriving its schema from LogEntry and creating the
// collection when it does not exist yet. One document per entry
// (runId, rerunIndex, seq).
//
// 20261003 refactor (plan D.3): the former AnansiStoreFactory — a struct
// holding one ModelCollection field with a single method — is collapsed
// into this constructor.
func NewAnansiStore(ctx context.Context, persist base.Persistence, collectionName string) (*AnansiStore, error) {
	ensureDocumentFactory.Do(func() {
		_ = data.ConfigureDocumentFactory(data.DocumentFactoryConfig{}, nil)
	})

	models, err := ensureCollection[*LogEntry](ctx, persist, collectionName, &LogEntry{})
	if err != nil {
		return nil, err
	}

	// @note #i452mg issue : Hidden Collections
	//
	// These two collections are created implicitly, but their creation is not
	// visible to the caller.  One issue that this has caused is, in a system
	// where nomenclature determines what is considered hidden, these were falling
	// through

	// v2.1 H2.1: the fold-snapshot side collection, created alongside the
	// entries. Separate collection — snapshots must never appear in
	// All/Count/Runs (they are a derived cache, invisible to the fold).
	snapModels, err := ensureCollection[*FoldSnapshotDoc](ctx, persist, collectionName+"_fold_snapshots_", &FoldSnapshotDoc{})
	if err != nil {
		return nil, err
	}

	// P4-G2: the chain-head side collection (one anchor document per run).
	headModels, err := ensureCollection[*ChainHeadDoc](ctx, persist, collectionName+"_chain_heads_", &ChainHeadDoc{})
	if err != nil {
		return nil, err
	}

	return &AnansiStore{models: models, snapshots: snapModels, heads: headModels}, nil
}

// ensureCollection extracts the DTO schema, creates the collection when
// missing, and returns its typed model collection. Shared by the entries
// collection and the fold-snapshot side collection (H2.1).
func ensureCollection[P anansicollection.ModelIdentity](ctx context.Context, persist base.Persistence, name string, dto P) (*anansicollection.ModelCollection[P], error) {
	schemaBytes, err := schema.SchemaFrom[P]()
	if err != nil {
		return nil, err
	}
	var sc definition.Schema
	if err := json.Unmarshal(schemaBytes, &sc); err != nil {
		return nil, err
	}
	sc.Name = name

	ok, err := persist.HasCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	if !ok {
		if _, err := persist.CreateCollection(ctx, &sc); err != nil {
			return nil, err
		}
	}

	coll, err := persist.Collection(ctx, name)
	if err != nil {
		return nil, err
	}
	return anansicollection.NewModelCollection[P](coll, zap.NewNop())
}

// actionLogNamespace namespaces the deterministic log document IDs so they
// are stable across processes and cannot collide with other hash uses.
var actionLogNamespace = uuid.NewSHA1(uuid.NameSpaceURL, []byte("github.com/asaidimu/hermes/pkg/actionlog"))

// uuid7Layout forces a 16-byte digest into anansi's required UUIDv7
// shape: version nibble 0b0111, RFC 4122 variant, 32-hex text. The
// 48-bit timestamp field carries hash bits — not a creation time —
// precisely because the ID must not depend on when it was minted.
func uuid7Layout(sum [sha1.Size]byte) string {
	var id uuid.UUID
	copy(id[:], sum[:16])
	id[6] = (id[6] & 0x0f) | 0x70
	id[8] = (id[8] & 0x3f) | 0x80
	return strings.ReplaceAll(id.String(), "-", "")
}

// snapshotDocID derives the deterministic document ID for one fold
// snapshot. One per (runID, rerunIndex): the latest pause replaces it.
func snapshotDocID(runID string, rerunIndex int) string {
	name := actionLogNamespace.String() + ":snapshot:" + runID + ":" + fmt.Sprint(rerunIndex)
	return uuid7Layout(sha1.Sum([]byte(name)))
}

// SaveFoldSnapshot upserts the attempt's snapshot (H2.1). Best-effort by
// contract — the runtime logs save failures and the walk covers the miss —
// but errors are still returned honestly for tests and loud hosts.
func (s *AnansiStore) SaveFoldSnapshot(ctx context.Context, snap FoldSnapshot) error {
	if snap.RunID == "" {
		return fmt.Errorf("fold snapshot rejected: RunID is empty")
	}
	dataBytes, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	id := snapshotDocID(snap.RunID, snap.RerunIndex)
	doc := &FoldSnapshotDoc{
		RunID:      snap.RunID,
		RerunIndex: snap.RerunIndex,
		Data:       string(dataBytes),
	}

	// Upsert via delete-then-create on the deterministic ID. (FindByID
	// panics on missing records in the current anansi version — the read
	// path below avoids it too.) writeMu serializes the pair so two
	// concurrent saves cannot interleave delete/create for one attempt.
	s.tableMu.Lock()
	defer s.tableMu.Unlock()
	_ = s.snapshots.DeleteByID(ctx, id) // not-found is fine
	model := document.New(doc)
	model.ID = id
	_, err = s.snapshots.Create(ctx, model)
	return err
}

// LoadFoldSnapshot returns the attempt's snapshot, or (nil, nil) when none
// is persisted — absent is a normal state (fresh attempt, snapshots
// disabled, pruned), never an error.
func (s *AnansiStore) LoadFoldSnapshot(ctx context.Context, runID string, rerunIndex int) (*FoldSnapshot, error) {
	id := snapshotDocID(runID, rerunIndex)
	q := query.NewQueryBuilder().
		Where(data.DocumentIDField).Eq(id).
		Limit(1).
		Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.snapshots.Read(ctx, &q)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, nil // absent: normal
	}
	var snap FoldSnapshot
	if err := json.Unmarshal([]byte(docs[0].Data), &snap); err != nil {
		return nil, err // corrupt: reported, the caller falls back to the walk
	}
	return &snap, nil
}

// entryDocID derives the deterministic document ID for one log entry.
// Document identity is a pure function of the identity carried by the
// entry — never of any store-level scope: the same
// (runID, rerunIndex, seq) maps to the same document in every process
// and after every restart.
func entryDocID(runID string, rerunIndex int, seq uint64) string {
	name := actionLogNamespace.String() + ":entry:" + runID + ":" + fmt.Sprint(rerunIndex) + ":" + fmt.Sprint(seq)
	return uuid7Layout(sha1.Sum([]byte(name)))
}

// runKey identifies one run attempt inside the store's sharded state.
type runKey struct {
	runID      string
	rerunIndex int
}

// seqShard holds the lazily-initialized next-Seq counters for a stripe
// of run keys.
type seqShard struct {
	mu    sync.Mutex
	nexts map[runKey]uint64
	// lastHash (P4-G2): (runID, idx) -> hash of the attempt's last
	// appended entry, so Append can chain without a DB read.
	lastHash map[runKey]string
}

// seqShardCount is the lock-striping width for seq assignment. Stripes
// are addressed by FNV-1a of the runID; 256 stripes keep unrelated
// runs off the same mutex with high probability while bounding memory.
const seqShardCount = 256

// AnansiStore is a durable multi-run Store implementation backed by an anansi
// ModelCollection. It holds no run scope of its own: every operation takes the
// (runID, rerunIndex) it operates on, and Append routes each entry to a
// document derived from the entry's own RunID/RerunIndex/Seq. Every Append
// persists immediately — a single INSERT, no batching, no array rewrite —
// so at most one entry is lost on crash.
//
// Seq assignment is guarded by per-shard mutexes (plan P4.1 lock
// sharding): appends for unrelated runs no longer serialize behind one
// store-wide mutex. Each (runID, rerunIndex) counter is initialized
// lazily from the stored maximum on first touch, so numbering survives
// process restarts; the persisted Seq field is authoritative on read.
type AnansiStore struct {
	models *anansicollection.ModelCollection[*LogEntry]
	// snapshots (v2.1 H2.1): the FoldSnapshotStore side collection.
	snapshots *anansicollection.ModelCollection[*FoldSnapshotDoc]
	// heads (P4-G2): the chain-anchor side collection.
	heads  *anansicollection.ModelCollection[*ChainHeadDoc]
	shards [seqShardCount]seqShard

	// tableMu serializes DB access: writes exclusive, reads shared —
	// mirroring sqlite's own shared-cache table locking so a hot-path
	// read (the per-step intent lookup, spec P1) can never collide with a
	// concurrent append's INSERT ("database table is locked"), which
	// would silently punch seq gaps and drop durable intent/outcome
	// records. The expensive work (seq assignment, marshal) stays outside
	// the critical sections.
	tableMu sync.RWMutex
}

var _ Store = (*AnansiStore)(nil)
var _ RunEnumerator = (*AnansiStore)(nil)
var _ FoldSnapshotStore = (*AnansiStore)(nil)
var _ UsageReporter = (*AnansiStore)(nil)
var _ LogPruner = (*AnansiStore)(nil)
var _ IntentReader = (*AnansiStore)(nil)
var _ ChainAnchoring = (*AnansiStore)(nil)

// shardFor returns the seq-assignment shard for a run.
func (s *AnansiStore) shardFor(runID string) *seqShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(runID))
	return &s.shards[h.Sum32()%seqShardCount]
}

// nextSeqLocked assigns the next Seq for a run attempt, initializing the
// in-memory counter from the stored maximum on first touch. Callers hold
// the shard mutex.
func (s *AnansiStore) nextSeqLocked(ctx context.Context, key runKey) (uint64, error) {
	shard := s.shardFor(key.runID)
	if shard.nexts == nil {
		shard.nexts = make(map[runKey]uint64)
	}
	if next, ok := shard.nexts[key]; ok {
		return next, nil
	}

	// First touch this process: derive from the stored maximum so
	// numbering is stable across restarts. Gaps are fine (they already
	// were — see the historical note on failed marshals).
	max, err := s.maxSeq(ctx, key.runID, key.rerunIndex)
	if err != nil {
		return 0, err
	}
	next := max + 1
	shard.nexts[key] = next
	return next, nil
}

// maxSeq queries the highest persisted Seq for a run attempt.
func (s *AnansiStore) maxSeq(ctx context.Context, runID string, rerunIndex int) (uint64, error) {
	q := query.NewQueryBuilder().
		Where("runId").Eq(runID).
		Where("rerunIndex").Eq(rerunIndex).
		OrderByDesc("seq").
		Limit(1).
		Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &q)
	if err != nil {
		return 0, err
	}
	if len(docs) == 0 {
		return 0, nil
	}
	return docs[0].Seq, nil
}

func (s *AnansiStore) Append(ctx context.Context, entry Entry) (uint64, error) {
	// Identity must come from the entry, not the store: an entry without
	// a RunID has nowhere to land. Fail loudly instead of silently
	// merging it into a foreign run's log (see the historical note below
	// on the review that fixed this contract).
	if entry.RunID == "" {
		return 0, fmt.Errorf("action log entry rejected: RunID is empty — set RunID (and RerunIndex) on the entry before Append")
	}
	if entry.RerunIndex < 0 {
		return 0, fmt.Errorf("action log entry rejected: RerunIndex %d is negative for run %s", entry.RerunIndex, entry.RunID)
	}
	if err := validateAttributes(entry.Attributes); err != nil {
		return 0, err
	}

	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}

	// Seq assignment under the run's shard lock. The DB write happens
	// OUTSIDE the shard mutex (no I/O inside critical sections) — a
	// failed write leaves a seq gap, which is harmless because readers
	// order by the persisted Seq, not by row order.
	key := runKey{runID: entry.RunID, rerunIndex: entry.RerunIndex}
	shard := s.shardFor(entry.RunID)
	shard.mu.Lock()
	if shard.nexts == nil {
		shard.nexts = make(map[runKey]uint64)
		shard.lastHash = make(map[runKey]string)
	}
	seq, err := s.nextSeqLocked(ctx, key)
	if err != nil {
		shard.mu.Unlock()
		return 0, err
	}

	// P4-G2: chain onto this attempt's last hash, or — when opening a new
	// attempt — the previous attempt's persisted last entry.
	prevHash := shard.lastHash[key]
	if seq == 1 && entry.RerunIndex > 0 {
		if prev, perr := s.lastEntryHash(ctx, entry.RunID, entry.RerunIndex-1); perr == nil {
			prevHash = prev
		}
	}
	entry.PrevHash = prevHash
	entry.Hash = chainHash(entry, prevHash)

	shard.nexts[key] = seq + 1
	shard.lastHash[key] = entry.Hash
	shard.mu.Unlock()

	entry.Seq = seq
	dataBytes, err := json.Marshal(entry)
	if err != nil {
		return 0, err
	}

	model := document.New(&LogEntry{
		RunID:      entry.RunID,
		RerunIndex: entry.RerunIndex,
		Seq:        entry.Seq,
		Data:       string(dataBytes),
	})
	model.ID = entryDocID(entry.RunID, entry.RerunIndex, entry.Seq)
	s.tableMu.Lock()
	_, err = s.models.Create(ctx, model)
	s.tableMu.Unlock()
	if err != nil {
		return 0, err
	}

	return entry.Seq, nil
}

// lastEntryHash returns the chain hash of a run attempt's final persisted
// entry ("" when the attempt has no entries). Used to chain a new attempt's
// first entry onto the previous attempt's tail.
func (s *AnansiStore) lastEntryHash(ctx context.Context, runID string, rerunIndex int) (string, error) {
	q := query.NewQueryBuilder().
		Where("runId").Eq(runID).
		Where("rerunIndex").Eq(rerunIndex).
		OrderByDesc("seq").
		Limit(1).
		Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &q)
	if err != nil {
		return "", err
	}
	if len(docs) == 0 {
		return "", nil
	}
	var e Entry
	if err := json.Unmarshal([]byte(docs[0].Data), &e); err != nil {
		return "", err
	}
	return e.Hash, nil
}

// headDocID derives the deterministic document ID for a run's chain
// anchor.
func headDocID(runID string) string {
	name := actionLogNamespace.String() + ":chainhead:" + runID
	return uuid7Layout(sha1.Sum([]byte(name)))
}

// AnchorChain implements ChainAnchoring (P4-G2): recomputes the run's
// stitched tail and upserts the anchor document.
func (s *AnansiStore) AnchorChain(ctx context.Context, runID string) (ChainHead, error) {
	entries, err := stitchedEntries(ctx, s, runID)
	if err != nil {
		return ChainHead{}, err
	}
	head := ChainHead{RunID: runID}
	if len(entries) > 0 {
		head.Length = uint64(len(entries))
		head.HeadHash = entries[len(entries)-1].Hash
	}

	id := headDocID(runID)
	s.tableMu.Lock()
	defer s.tableMu.Unlock()
	_ = s.heads.DeleteByID(ctx, id) // absent is fine
	model := document.New(&ChainHeadDoc{
		RunID:    runID,
		Length:   head.Length,
		HeadHash: head.HeadHash,
	})
	model.ID = id
	if _, err := s.heads.Create(ctx, model); err != nil {
		return ChainHead{}, err
	}
	return head, nil
}

// ReadChainHead implements ChainAnchoring for the durable log.
func (s *AnansiStore) ReadChainHead(ctx context.Context, runID string) (ChainHead, bool, error) {
	q := query.NewQueryBuilder().
		Where("runId").Eq(runID).
		Limit(1).
		Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.heads.Read(ctx, &q)
	if err != nil {
		return ChainHead{}, false, err
	}
	if len(docs) == 0 {
		return ChainHead{}, false, nil
	}
	return ChainHead{RunID: docs[0].RunID, Length: docs[0].Length, HeadHash: docs[0].HeadHash}, true, nil
}

// Historical note (kept for the record, #review-20260910-014): the store
// used to be scoped to a single (runID, rerunIndex) document and
// overwrote entry.RunID/RerunIndex with its own scope, silently merging
// every run's log into one foreign runID. runID is now detached from
// store identity entirely — Append routes by entry identity and rejects
// entries without a RunID. The per-Append O(n) array rewrite that note
// also flagged is gone with the per-entry row layout (plan P4.1).

func (s *AnansiStore) All(ctx context.Context, runID string, rerunIndex int) ([]Entry, error) {
	q := query.NewQueryBuilder().
		Where("runId").Eq(runID).
		Where("rerunIndex").Eq(rerunIndex).
		OrderByAsc("seq").
		Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &q)
	if err != nil {
		return nil, err
	}
	entries := make([]Entry, 0, len(docs))
	for _, d := range docs {
		var e Entry
		if err := json.Unmarshal([]byte(d.Data), &e); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (s *AnansiStore) ByStepID(ctx context.Context, runID string, rerunIndex int, stepID string) ([]Entry, error) {
	entries, err := s.All(ctx, runID, rerunIndex)
	if err != nil {
		return nil, err
	}
	var result []Entry
	for _, e := range entries {
		if e.StepID == stepID {
			result = append(result, e)
		}
	}
	return result, nil
}

func (s *AnansiStore) LastByStageID(ctx context.Context, runID string, rerunIndex int, stageID string) (*Entry, error) {
	entries, err := s.All(ctx, runID, rerunIndex)
	if err != nil {
		return nil, err
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].StageID == stageID && entries[i].Kind == KindRouted {
			e := entries[i]
			return &e, nil
		}
	}
	return nil, nil
}

func (s *AnansiStore) Count(ctx context.Context, runID string, rerunIndex int) (uint64, error) {
	entries, err := s.All(ctx, runID, rerunIndex)
	if err != nil {
		return 0, err
	}
	return uint64(len(entries)), nil
}

func (s *AnansiStore) LatestRerunIndex(ctx context.Context, runID string) (int, error) {
	q := query.NewQueryBuilder().Where("runId").Eq(runID).Build()
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &q)
	if err != nil {
		return -1, err
	}
	max := -1
	seen := make(map[int]bool)
	for _, d := range docs {
		if !seen[d.RerunIndex] {
			seen[d.RerunIndex] = true
			if d.RerunIndex > max {
				max = d.RerunIndex
			}
		}
	}
	return max, nil
}

// StorageUsage reports the durable footprint (UsageReporter capability,
// v2.1 H3): distinct run ids, entry rows, and serialized row bytes. A full
// scan — diagnostics, not a hot-path read.
func (s *AnansiStore) StorageUsage(ctx context.Context) (LogUsage, error) {
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &query.Query{})
	if err != nil {
		return LogUsage{}, err
	}
	usage := LogUsage{}
	seen := map[string]bool{}
	for _, d := range docs {
		seen[d.RunID] = true
		usage.Entries++
		usage.Bytes += int64(len(d.Data))
	}
	usage.Runs = int64(len(seen))
	return usage, nil
}

// PruneRuns deletes whole runs whose latest attempt ended TERMINALLY
// (KindPipelineCompleted/KindPipelineFailed) with a timestamp before the
// cutoff (LogPruner capability, v2.1 H3). Paused and in-flight runs are
// never touched — the log is their resume payload. The pruned runs' fold
// snapshots go with them (the walk could reproduce them, but the entries
// they were derived from are gone — keeping them would be a lie).
// Cold path: one full scan to classify, then per-run deletes.
func (s *AnansiStore) PruneRuns(ctx context.Context, olderThan time.Time) (int, error) {
	s.tableMu.RLock()
	docs, err := s.models.Read(ctx, &query.Query{})
	s.tableMu.RUnlock()
	if err != nil {
		return 0, err
	}
	// Latest attempt + last entry per run.
	type lastInfo struct {
		rerunIndex int
		seq        uint64
		kind       EntryKind
		timestamp  time.Time
	}
	last := map[string]lastInfo{}
	for _, d := range docs {
		var e Entry
		if err := json.Unmarshal([]byte(d.Data), &e); err != nil {
			return 0, err
		}
		cur, ok := last[e.RunID]
		if !ok || e.RerunIndex > cur.rerunIndex || (e.RerunIndex == cur.rerunIndex && e.Seq > cur.seq) {
			last[e.RunID] = lastInfo{rerunIndex: e.RerunIndex, seq: e.Seq, kind: e.Kind, timestamp: e.Timestamp}
		}
	}

	pruned := 0
	for runID, info := range last {
		terminal := info.kind == KindPipelineCompleted || info.kind == KindPipelineFailed
		if !terminal || !info.timestamp.Before(olderThan) {
			continue
		}
		filter := query.NewQueryBuilder().Where("runId").Eq(runID).Build().Filters
		if _, err := s.models.DeleteMany(ctx, filter, false); err != nil {
			return pruned, err
		}
		if err := s.snapshots.DeleteByID(ctx, snapshotDocID(runID, info.rerunIndex)); err != nil {
			// Snapshot absence is fine; report real errors only via the
			// next create/save — a failed delete here means the row is
			// already gone.
			_ = err
		}
		pruned++
	}
	return pruned, nil
}

// Runs enumerates every run attempt persisted in the collection
// (RunEnumerator capability). The startup rebuild (plan S.3) uses this
// to find runs whose recovery must be completed after a restart; it is
// a cold-path scan, not a hot-path read.
func (s *AnansiStore) Runs(ctx context.Context) ([]RunRef, error) {
	s.tableMu.RLock()
	defer s.tableMu.RUnlock()
	docs, err := s.models.Read(ctx, &query.Query{})
	if err != nil {
		return nil, err
	}
	seen := make(map[runKey]bool)
	var refs []RunRef
	for _, d := range docs {
		key := runKey{runID: d.RunID, rerunIndex: d.RerunIndex}
		if !seen[key] {
			seen[key] = true
			refs = append(refs, RunRef{RunID: d.RunID, RerunIndex: d.RerunIndex})
		}
	}
	return refs, nil
}
