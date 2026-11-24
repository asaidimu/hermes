package gates

import (
	"context"
	"testing"

	"github.com/asaidimu/hermes/tests/fixtures"
)

// TestGate_T0_FixtureSelfTestsExist pins gate T0: every fixture carries
// its own self-test in tests/fixtures (TestFakeProvider*, TestCrashInjector*,
// TestFailingLog, TestFakeClock, TestSyntheticMeter, TestScriptedAuthorizer,
// TestFakeBlobStore, TestCanaryScanner, TestGraphFuzzer*,
// TestDurableLogRoundTrip). This gate asserts the fixtures are wired and
// behave; the per-fixture detail lives in the fixtures package.
func TestGate_T0_FixtureSelfTestsExist(t *testing.T) {
	fixtures.RegisterSyntheticNodes()

	// FakeProvider: dedupes by idempotency key.
	p := fixtures.NewFakeProvider()
	_, _ = p.Call(context.Background(), "k", nil)
	_, _ = p.Call(context.Background(), "k", nil)
	if p.EffectCount("k") != 1 {
		t.Fatal("FakeProvider must dedupe by key")
	}

	// CrashInjector: crash hooks record and freeze.
	ci := fixtures.NewCrashInjector()
	unfroze := make(chan struct{})
	ci.Freeze = func(string) { close(unfroze) }
	ci.Hook(fixtures.CPBeforeIntent)
	if !ci.Hit(fixtures.CPBeforeIntent) {
		t.Fatal("CrashInjector must record hit points")
	}
	select {
	case <-unfroze:
	default:
		t.Fatal("CrashInjector custom freeze must run")
	}

	// FailingLog, FakeClock, meter, authorizer, blob store, canary,
	// graph fuzzer: exercised in their own self-tests (tests/fixtures).
	if fixtures.FxKinds() == nil {
		t.Fatal("GraphFuzzer kinds must be available")
	}
}
