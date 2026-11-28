# Cross-cutting gates X-G1, X-G2, X-G3, X-G5

- [*] Add `tests/gates/cross_gates_test.go` with `package gates`, testify `require`, and the four required `TestGate_X_G<n>_<Slug>` functions.
  - **Context:** Spec §6 defines the cross-cutting compatibility/race/performance/chaos criteria. Registry and docs entries are intentionally deferred to the user.
  - **Details:** No recursive `go test`; no edits to `pkg/`, `internal/`, existing tests, `registry.go`, or the spec document.
- [*] X-G1: pin `tests/layering_test.go` by SHA256, assert it still declares `TestPackageLayering`, and run a pragmatic AST smoke check for unsynchronised package-level mutable globals in `pkg/extension` and `pkg/graph`.
- [*] X-G2: pin all five golden replay vectors by SHA256, pin the old soft-failure/fork-failure source snippets, and exercise an in-process FakeProvider/actionlog/replay compatibility probe.
- [*] X-G3: assert pure/effectful log append budgets and measure in-process `testing.Benchmark` ns/op with generous envelopes.
- [*] X-G5: run 10,000 seeded scenarios mixing seven FakeProvider fault modes and CP1..CP6 crash points; assert INV-1..INV-4 and deterministic completion under ~10s.
- [*] Verify with `gofmt`, the targeted X-G1/G2/G3/G5 command, and the X-G6 traceability command.
