// Gate T0 self-tests: every fixture in this package proves its own
// behaviour here (spec §4: "Gate T0 passes when each fixture has its own
// self-test").
package fixtures

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/core"
	"github.com/stretchr/testify/require"
)

func TestFakeProviderDedupesByKey(t *testing.T) {
	p := NewFakeProvider()
	ctx := context.Background()

	res1, err := p.Call(ctx, "k1", map[string]any{"n": 1})
	require.NoError(t, err)
	require.NotNil(t, res1)

	// Re-delivery of the same key: same result, still exactly one effect.
	res2, err := p.Call(ctx, "k1", map[string]any{"n": 1})
	require.NoError(t, err)
	require.Equal(t, res1, res2)
	require.Equal(t, 1, p.EffectCount("k1"))
	require.Equal(t, 2, p.CallsFor("k1"))

	require.Equal(t, 0, p.EffectCount("nope"))
	require.Equal(t, 1, p.TotalEffects())
	require.Equal(t, []string{"k1"}, p.Keys())
}

func TestFakeProviderFaultModes(t *testing.T) {
	ctx := context.Background()

	t.Run("drop response", func(t *testing.T) {
		p := NewFakeProvider(ScriptedResponse{Mode: FaultDropResponse})
		_, err := p.Call(ctx, "k", nil)
		require.Error(t, err)
		class, ok := core.ErrorClassOf(err)
		require.True(t, ok, "drop-response must carry an explicit class")
		require.Equal(t, core.ClassAmbiguous, class)
		// The effect happened even though the caller saw an error.
		require.Equal(t, 1, p.EffectCount("k"))
	})

	t.Run("timeout after send", func(t *testing.T) {
		p := NewFakeProvider(ScriptedResponse{Mode: FaultTimeoutAfterSend})
		_, err := p.Call(ctx, "k", nil)
		class, ok := core.ErrorClassOf(err)
		require.True(t, ok)
		require.Equal(t, core.ClassAmbiguous, class)
		require.Equal(t, 1, p.EffectCount("k"))
	})

	t.Run("definitive failure", func(t *testing.T) {
		p := NewFakeProvider(ScriptedResponse{Mode: FaultDefinitiveFailure})
		_, err := p.Call(ctx, "k", nil)
		require.Error(t, err)
		class, ok := core.ErrorClassOf(err)
		require.True(t, ok)
		require.Equal(t, core.ClassPermanent, class)
		require.Equal(t, 0, p.EffectCount("k"), "rejected requests must not perform effects")
	})

	t.Run("delay and duplicate callback", func(t *testing.T) {
		var dup []string
		var mu sync.Mutex
		p := NewFakeProvider(
			ScriptedResponse{Mode: FaultDelay, Delay: 5 * time.Millisecond},
			ScriptedResponse{Mode: FaultDuplicateCallback, Result: "dup"},
		)
		p.OnDuplicate = func(k string) {
			mu.Lock()
			dup = append(dup, k)
			mu.Unlock()
		}
		start := time.Now()
		_, err := p.Call(ctx, "k1", nil)
		require.NoError(t, err)
		require.GreaterOrEqual(t, time.Since(start), 5*time.Millisecond)

		_, err = p.Call(ctx, "k2", nil)
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, []string{"k2"}, dup)
	})
}

func TestFakeProviderStatusQuery(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProvider()
	_, _ = p.Call(ctx, "known", nil)

	unknown, err := p.Status(ctx, "missing")
	require.NoError(t, err)
	require.Equal(t, "unknown", unknown.State)

	ok, err := p.Status(ctx, "known")
	require.NoError(t, err)
	require.Equal(t, "succeeded", ok.State)
	require.NotNil(t, ok.Outcome)
	require.Equal(t, 2, p.QueryCount, "each Status call counts")

	p.StatusScript = func(key string) (StatusResult, bool) {
		return StatusResult{State: "failed"}, key == "known"
	}
	failed, err := p.Status(ctx, "known")
	require.NoError(t, err)
	require.Equal(t, "failed", failed.State)
}

func TestCrashInjector(t *testing.T) {
	ci := NewCrashInjector()
	require.False(t, ci.Hit(CPAfterIntent))

	// The hook must be callable from a goroutine and permanently freeze it
	// (process-death simulation); the test proves the freeze by noticing the
	// goroutine never finishes.
	done := make(chan struct{})
	go func() {
		ci.Hook(CPBeforeIntent)
		close(done)
	}()
	require.True(t, ci.Wait(CPBeforeIntent, time.Second))
	select {
	case <-done:
		t.Fatal("crash hook returned — a crash must freeze the goroutine")
	case <-time.After(50 * time.Millisecond):
		// still frozen: correct
	}
	require.Equal(t, []string{CPBeforeIntent}, ci.Hits())
}

func TestCrashInjectorCustomFreeze(t *testing.T) {
	ci := NewCrashInjector()
	unfrozen := make(chan struct{})
	ci.Freeze = func(point string) { close(unfrozen) }
	ci.Hook(CPAfterOutcome)
	require.True(t, ci.Hit(CPAfterOutcome))
	select {
	case <-unfrozen:
	default:
		t.Fatal("custom freeze was not invoked")
	}
}

func TestFailingLog(t *testing.T) {
	inner := actionlog.NewMemoryActionLog()
	var seenKinds []actionlog.EntryKind
	fl := NewFailingLog(inner, func(entry actionlog.Entry) error {
		seenKinds = append(seenKinds, entry.Kind)
		if entry.Kind == actionlog.KindStepIntent {
			return errors.New("injected append failure")
		}
		return nil
	})

	// The intent append fails...
	_, err := fl.Append(context.Background(), actionlog.Entry{RunID: "r", Kind: actionlog.KindStepIntent})
	require.Error(t, err)

	// ...but every other append reaches the inner log.
	_, err = fl.Append(context.Background(), actionlog.Entry{RunID: "r", Kind: actionlog.KindStepStarted})
	require.NoError(t, err)
	require.Equal(t, 2, fl.Appends())
	require.Equal(t, []actionlog.EntryKind{actionlog.KindStepIntent}, fl.FailedKinds())

	entries, err := inner.All(context.Background(), "r", 0)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, actionlog.KindStepStarted, entries[0].Kind)
}

func TestFakeClock(t *testing.T) {
	c := NewFakeClock(time.Unix(1000, 0))
	require.Equal(t, time.Unix(1000, 0), c.Now())

	go func() {
		c.Sleep(10 * time.Second)
	}()
	time.Sleep(10 * time.Millisecond) // let the sleeper park
	c.Advance(5 * time.Second)
	require.Equal(t, time.Unix(1005, 0), c.Now())
	c.Advance(5 * time.Second)
	require.Equal(t, time.Unix(1010, 0), c.Now())

	// Deterministic RNG.
	r1 := SeededRNG(42)
	r2 := SeededRNG(42)
	for i := 0; i < 100; i++ {
		require.Equal(t, r1.Int63(), r2.Int63())
	}
}

func TestSyntheticMeter(t *testing.T) {
	m := NewSyntheticMeter("units", []int64{3, 4, 2}, 5)
	ctx := context.Background()

	u, err := m.Record(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, int64(3), u)

	// 3 reserved + 4 new would exceed the limit of 5.
	_, err = m.Record(ctx, "b")
	require.Error(t, err)
	require.Equal(t, 1, m.Refusals())

	m.Commit(3)
	u, err = m.Record(ctx, "c")
	require.NoError(t, err)
	require.Equal(t, int64(2), u)
	m.Release(2)
	res, com := m.Usage()
	require.Equal(t, int64(0), res)
	require.Equal(t, int64(3), com)
	require.Equal(t, int64(2), m.Released)
}

func TestScriptedAuthorizer(t *testing.T) {
	a := NewScriptedAuthorizer(
		AuthDecision{Decision: "allow", Rule: "fx-rule-allow"},
		AuthDecision{Decision: "deny", Rule: "fx-rule-deny", Message: "not permitted"},
		AuthDecision{Decision: "needs-approval", Rule: "fx-rule-review"},
	)
	ctx := context.Background()

	d := a.Decide(ctx, "fx-node:1")
	require.Equal(t, "allow", d.Decision)
	d = a.Decide(ctx, "fx-node:2")
	require.Equal(t, "deny", d.Decision)
	require.Equal(t, "fx-rule-deny", d.Rule)
	d = a.Decide(ctx, "fx-node:3")
	require.Equal(t, "needs-approval", d.Decision)
	// Script exhausted: default allow.
	d = a.Decide(ctx, "fx-node:4")
	require.Equal(t, "allow", d.Decision)
	require.Equal(t, []string{"fx-node:1", "fx-node:2", "fx-node:3", "fx-node:4"}, a.Seen())
}

func TestFakeBlobStore(t *testing.T) {
	b := NewFakeBlobStore()
	ctx := context.Background()
	require.NoError(t, b.Put(ctx, "blob-1", []byte("payload-a")))
	require.NoError(t, b.Put(ctx, "blob-1", []byte("payload-b")))
	require.NoError(t, b.Put(ctx, "blob-2", []byte("payload-c")))

	data, ok := b.Get(ctx, "blob-1")
	require.True(t, ok)
	require.Equal(t, "payload-b", string(data))
	_, ok = b.Get(ctx, "missing")
	require.False(t, ok)

	reads, writes, stored := b.Stats()
	require.Equal(t, 1, reads)
	require.Equal(t, 3, writes)
	require.Equal(t, 2, stored)

	b.Delete(ctx, "blob-1")
	_, _, stored = b.Stats()
	require.Equal(t, 1, stored)
}

func TestCanaryScanner(t *testing.T) {
	c := NewCanaryScanner()
	secret := c.Secret()
	require.NotEmpty(t, secret)

	// Clean state: no leak.
	require.False(t, c.ScanState(map[string]any{"ok": "fine"}))
	// Leaked secret: found, including nested.
	require.True(t, c.ScanState(map[string]any{"nested": map[string]any{"leak": secret}}))
	require.True(t, c.ScanBytes([]byte("prefix "+secret+" suffix")))
	require.False(t, c.ScanString("completely unrelated"))
	require.True(t, c.ScanString(secret))

	// Lookup resolves only the canary key.
	v, ok := c.Lookup("canary")
	require.True(t, ok)
	require.Equal(t, secret, v)
	_, ok = c.Lookup("other")
	require.False(t, ok)

	// Log scanning finds the canary in any entry.
	log := actionlog.NewMemoryActionLog()
	_, _ = log.Append(context.Background(), actionlog.Entry{RunID: "r", Kind: actionlog.KindStepCompleted, Error: "boom " + secret})
	require.True(t, c.ScanLog(log))
	require.True(t, c.ScanEntries(nil) == false)
}

func TestGraphFuzzer(t *testing.T) {
	RegisterSyntheticNodes()
	g := NewGraphFuzzer(7, FxKinds())

	gr := g.GenerateValid()
	require.True(t, gr.HasTrigger)
	require.False(t, gr.HasUnknownKind)
	for _, n := range gr.Nodes {
		if n.Kind == "trigger" {
			continue
		}
		require.Contains(t, FxKinds(), n.Kind)
	}

	invalid := g.Generate(true)
	if invalid.HasUnknownKind {
		for _, n := range invalid.Nodes {
			if n.Kind != "trigger" && len(n.Kind) > 10 && n.Kind[:10] == "fx-unknown" {
				require.NotContains(t, FxKinds(), n.Kind)
			}
		}
	}

	// Determinism: same seed, same graph sequence.
	g1 := NewGraphFuzzer(99, FxKinds())
	g2 := NewGraphFuzzer(99, FxKinds())
	for i := 0; i < 10; i++ {
		a, b := g1.Generate(false), g2.Generate(false)
		require.Len(t, b.Nodes, len(a.Nodes))
		require.Len(t, b.Edges, len(a.Edges))
	}
}

func TestGraphFuzzerOracle(t *testing.T) {
	g := NewGraphFuzzer(1, FxKinds())
	// Hand-built diamond: a -> b -> d, a -> c -> d.
	gr := Graph{
		Nodes: []compiler.Node{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}},
		Edges: []compiler.Edge{
			{ID: "e1", Source: "a", Target: "b", Role: compiler.EdgeFlow},
			{ID: "e2", Source: "a", Target: "c", Role: compiler.EdgeFlow},
			{ID: "e3", Source: "b", Target: "d", Role: compiler.EdgeFlow},
			{ID: "e4", Source: "c", Target: "d", Role: compiler.EdgeFlow},
		},
	}
	// Avoiding {c}: a->b->d exists.
	ok, valid := g.OraclePathAvoids(gr, "a", "d", []string{"c"})
	require.True(t, valid)
	require.True(t, ok)
	// Avoiding {b, c}: no path.
	ok, _ = g.OraclePathAvoids(gr, "a", "d", []string{"b", "c"})
	require.False(t, ok)
	// Banning an endpoint: no path by definition.
	ok, _ = g.OraclePathAvoids(gr, "a", "d", []string{"a"})
	require.False(t, ok)
}

func TestDurableLogRoundTrip(t *testing.T) {
	dir, cleanup, err := TempDir("fx-durable")
	require.NoError(t, err)
	defer cleanup()

	log, closeLog, err := OpenDurableLog(dir)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = log.Append(ctx, actionlog.Entry{RunID: "run-1", RerunIndex: 0, Kind: actionlog.KindPipelineStarted})
	require.NoError(t, err)

	// "Crash": drop the handle without shutdown, then re-open the same file.
	closeLog()
	log2, closeLog2, err := OpenDurableLog(dir)
	require.NoError(t, err)
	defer closeLog2()

	entries, err := log2.All(ctx, "run-1", 0)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, actionlog.KindPipelineStarted, entries[0].Kind)

	runs, err := log2.Runs(ctx)
	require.NoError(t, err)
	require.Len(t, runs, 1)
}

func TestBuildSimpleWorkflow(t *testing.T) {
	wf := BuildSimpleWorkflow("wf-1", "trig", nil)
	require.Equal(t, "wf-1", wf.ID)
	require.Contains(t, wf.Pipelines, "trig")
	require.Equal(t, "__manual__", wf.Triggers["trig"].Event)
}
