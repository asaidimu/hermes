package gates

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/instancelock"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// P4-G2: hash-chained, tamper-evident log
// ---------------------------------------------------------------------------

// gateStore is a minimal mutation-friendly Store serving entries the
// test tampers with (the chain hashes come from the MemoryActionLog that
// produced them).
type gateStore struct {
	entries  []actionlog.Entry // attempt 0
	attempt1 []actionlog.Entry
	head     *actionlog.ChainHead
}

func (g *gateStore) Append(context.Context, actionlog.Entry) (uint64, error) {
	return 0, errors.New("gateStore is read-only")
}

func (g *gateStore) All(_ context.Context, runID string, rerunIndex int) ([]actionlog.Entry, error) {
	if rerunIndex == 1 {
		return g.attempt1, nil
	}
	return g.entries, nil
}
func (g *gateStore) ByStepID(context.Context, string, int, string) ([]actionlog.Entry, error) {
	return nil, nil
}
func (g *gateStore) LastByStageID(context.Context, string, int, string) (*actionlog.Entry, error) {
	return nil, nil
}
func (g *gateStore) Count(_ context.Context, runID string, rerunIndex int) (uint64, error) {
	if rerunIndex == 1 {
		return uint64(len(g.attempt1)), nil
	}
	return uint64(len(g.entries)), nil
}
func (g *gateStore) LatestRerunIndex(context.Context, string) (int, error) {
	if g.attempt1 != nil {
		return 1, nil
	}
	if g.entries != nil {
		return 0, nil
	}
	return -1, nil
}
func (g *gateStore) AnchorChain(context.Context, string) (actionlog.ChainHead, error) {
	if g.head == nil {
		return actionlog.ChainHead{}, nil
	}
	return *g.head, nil
}
func (g *gateStore) ReadChainHead(context.Context, string) (actionlog.ChainHead, bool, error) {
	if g.head == nil {
		return actionlog.ChainHead{}, false, nil
	}
	return *g.head, true, nil
}

// buildChainedLog produces an anchored chain of n entries (plus an
// optional second rerun attempt) through a real MemoryActionLog.
func buildChainedLog(t *testing.T, n int, secondAttempt int) (*actionlog.MemoryActionLog, *gateStore) {
	t.Helper()
	log := actionlog.NewMemoryActionLog()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		_, err := log.Append(ctx, actionlog.Entry{
			RunID: "run-chain", RerunIndex: 0, Kind: actionlog.KindStepStarted,
			StepID: "s-" + itoa64(int64(i)), Seq: 0,
		})
		require.NoError(t, err)
	}
	for i := 0; i < secondAttempt; i++ {
		_, err := log.Append(ctx, actionlog.Entry{
			RunID: "run-chain", RerunIndex: 1, Kind: actionlog.KindStepCompleted,
			StepID: "c-" + itoa64(int64(i)),
		})
		require.NoError(t, err)
	}
	head, err := log.AnchorChain(ctx, "run-chain")
	require.NoError(t, err)

	e0, _ := log.All(ctx, "run-chain", 0)
	e1, _ := log.All(ctx, "run-chain", 1)
	return log, &gateStore{entries: e0, attempt1: e1, head: &head}
}

func TestGate_P4_G2_HashChainedTamperEvidentLog(t *testing.T) {
	ctx := context.Background()

	t.Run("an intact chain verifies across rerun segments", func(t *testing.T) {
		_, gs := buildChainedLog(t, 5, 3)
		bad, ok, err := actionlog.VerifyChain(ctx, gs, "run-chain")
		require.NoError(t, err)
		require.True(t, ok, "the chain verifies")
		require.Equal(t, uint64(0), bad)
	})

	t.Run("modifying a stored entry fails verification and names the first bad seq", func(t *testing.T) {
		_, gs := buildChainedLog(t, 6, 0)
		// Tamper with the third entry's payload (seq 3).
		tampered := make([]actionlog.Entry, len(gs.entries))
		copy(tampered, gs.entries)
		tampered[2].Error = "tampered"
		gs.entries = tampered

		bad, ok, err := actionlog.VerifyChain(ctx, gs, "run-chain")
		require.NoError(t, err)
		require.False(t, ok, "a modified entry fails verification")
		require.Equal(t, uint64(3), bad, "verification names the first bad sequence number")
	})

	t.Run("deleting a middle entry fails verification", func(t *testing.T) {
		_, gs := buildChainedLog(t, 6, 0)
		gs.entries = append(gs.entries[:2], gs.entries[3:]...)

		bad, ok, err := actionlog.VerifyChain(ctx, gs, "run-chain")
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, uint64(3), bad, "the link break is named")
	})

	t.Run("truncating the tail fails against the anchor", func(t *testing.T) {
		_, gs := buildChainedLog(t, 6, 0)
		gs.entries = gs.entries[:4]

		bad, ok, err := actionlog.VerifyChain(ctx, gs, "run-chain")
		require.NoError(t, err)
		require.False(t, ok, "tail truncation is detected through the anchored head")
		require.Equal(t, uint64(5), bad, "the anchor mismatch is named past the truncation")
	})

	t.Run("verification of 100,000 entries completes within the budget", func(t *testing.T) {
		_, gs := buildChainedLog(t, 100000, 0)
		start := time.Now()
		bad, ok, err := actionlog.VerifyChain(ctx, gs, "run-chain")
		elapsed := time.Since(start)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, uint64(0), bad)
		require.Less(t, elapsed, 5*time.Second, "the agreed budget for 100k entries")
	})
}

// ---------------------------------------------------------------------------
// P4-G3: single-instance lock
// ---------------------------------------------------------------------------

func TestGate_P4_G3_SingleInstanceLock(t *testing.T) {
	dir, cleanup, err := fixtures.TempDir("gate-p4g3")
	require.NoError(t, err)
	defer cleanup()
	lockPath := dir + "/runtime.lock"

	t.Run("a second runtime on the same database fails with a typed error", func(t *testing.T) {
		first, err := instancelock.Acquire(lockPath, "runtime-a", 10*time.Second)
		require.NoError(t, err)
		defer first.Release()

		_, err = instancelock.Acquire(lockPath, "runtime-b", 10*time.Second)
		require.Error(t, err)
		require.True(t, errors.Is(err, instancelock.ErrLocked), "typed instance-lock failure, got: %v", err)
		require.True(t, containsCode(err, core.ErrInstanceLock) || errors.Is(err, instancelock.ErrLocked))
	})

	t.Run("a lock left by a killed process is recovered after its lease expires", func(t *testing.T) {
		// A killed process cannot Release: take the lock and abandon it
		// WITHOUT release (the heartbeat goroutine stops with the test
		// process's exit semantics simulated by a stale record).
		victim, err := instancelock.Acquire(lockPath, "runtime-victim", 40*time.Millisecond)
		require.NoError(t, err)
		// Simulate the kill: stop refreshing (drop the heartbeat) by
		// writing a record with a heartbeat in the past.
		victim.Release() // clean the live lock...
		// ...and re-create a STALE record exactly as a SIGKILL would leave:
		// the file with a heartbeat that no longer refreshes.
		stale := `{"holderId":"runtime-victim","heartbeatMs":` + itoa64(time.Now().Add(-2*time.Second).UnixMilli()) + `,"leaseMs":40}`
		require.NoError(t, os.WriteFile(lockPath, []byte(stale), 0o644))

		time.Sleep(10 * time.Millisecond) // the lease (40ms) is already past

		recovered, err := instancelock.Acquire(lockPath, "runtime-successor", 10*time.Second)
		require.NoError(t, err, "a stale lock is recovered after its lease expires")
		defer recovered.Release()
		require.True(t, recovered.Held())
	})
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [24]byte
	pos := len(b)
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}
