# Hermes Effect-Safety Refactor — Implementation Status

Source specification: `docs/REFACTOR_SPEC.md` (v0.2 draft, baseline hermes
v1.3.0 `1c1e58b`). Gate tests live in `tests/gates/`
(`TestGate_<ID>_<Slug>`, X-G6-traceable through the registry in
`tests/gates/registry.go`); fixtures in `tests/fixtures/`.
Run everything with `go test ./...` (CI adds `-race`).

**Status:** every gate in the refactor specification now has an
implemented, traceable gate test. Phases 0–4, Phase E, Phase D, and all
cross-cutting gates are gated end to end. The full tree and the race run
are the final verification steps after any further change.

## Gated

| Gate | Covers |
| --- | --- |
| T0 | All nine fixtures with self-tests. |
| P0-G1..G4 | Branch failure policies; effectful-container refusal; pause branches (event/timeout/cron, restart re-arm); completed effects surviving failing siblings. |
| P1-G1..G9 | Log write policies; intent/outcome bracket; deterministic visit-aware keys; at-most-once under retries; error classification; the CP1–CP6 crash matrix on a durable log; the four-class taxonomy; the reconciler contract; trigger idempotency on a business key. |
| P2-G1..G4 | Durable inbox (persist-before-ack, drain at start, provider-ID dedupe); pause-timeout reconciliation; exact numeric round trips + exact/overflowing arithmetic + strict-profile drift default. |
| P3-G1..G7 | In-flight resume under a new rerun index; open intents never auto-resumed; full-jitter backoff with persisted next-attempt times and the needs-attention cap; per-provider circuit breakers; global `MaxActiveRuns` cap honoured by recovery (concurrent segments bounded, refused recoveries settle as `needs-attention`); operator retry/abandon/force-fail with audit and the unknown-outcome acknowledgement; run deadlines. |
| P4-G1..G5 | Compensation registry (saga); tamper-evident hash chain; single-instance lease lock; graceful shutdown; safe boot (strict-profile new runs refused until BootComplete / recovery drain; override logged; non-strict unaffected). |
| P4-G6 | Authenticated resume: `ResumeWithActor` records actor/reason/rule before consuming the pause, rejects initiator self-resume, and leaves a refusal resumable by another actor. Initiator identity is seeded from `RunOptions.Initiator` and falls back to the `operator:start` log entry. |
| PE-G1 | Ordered interceptor chain on every step visit; `Before` may veto and panic-isolated; `After` annotates but cannot change the outcome; no-hook path stays on the original hot path. |
| PE-G2 | Pre-effect authorizer with allow/deny/needs-approval; rule label recorded verbatim; deny happens before any effect; needs-approval parks through the durable checkpoint machinery and re-runs the authorizer on resume; strict-profile hosts require an authorizer. |
| PE-G3 | Meter reservations with reserve/commit/release, scope metadata, refusal before the effect, release on failure, and readings recorded on durable log entries. |
| PE-G4 | Large state values offloaded by opaque reference; recorded deltas and replay carry references; replay resolves the original payload through the host blob store; retention cleanup deletes referenced payloads with terminal runs. |
| PE-G5 | Typed attributes flow from hooks/auth decisions into log entries and events; `ByAttribute` query; oversize attributes fail with `ATTRIBUTE_LIMIT` and append nothing. |
| PE-G6 | Dynamic child runs through a host-supplied launcher propagated to nodes; metered child limits; lineage recorded on the parent log; a cancelled parent context stops launches. |
| PE-G7 | Secret canary absent from state, action log, emitted events, and outbound request log. |
| PE-G8 | HTTP host allow-list, private-address blocking, response cap with typed error, and interruptible code steps. |
| PD-G1..G7 | Admission validator chain with zero domain rules; content-derived version IDs; immutable definition store and boot re-registration; refcounted lifecycle manager; version pinning; dry-run simulation with a separate log namespace; registration provenance. |
| PD-G8 | Canonical graph traversal helpers (path-existence queries and cycle detection) fuzzed against an oracle. |
| X-G1 | Layering pin plus static smoke test for unsynchronised package globals. CI must still run `go test -race ./...` for the real race check. |
| X-G2 | Golden replay vectors pinned byte-for-byte, legacy soft-failure semantics pinned, and an in-process compatibility probe covering no-effect replay. |
| X-G3 | Log-append budgets for pure/effectful steps and generous in-process benchmark envelopes. |
| X-G4 | README node table equals the runtime registry. |
| X-G5 | Deterministic 10,000-scenario chaos soak over all provider fault modes, crash points, and effect classes; INV-1..INV-4 must hold. |
| X-G6 | Every ID in `tests/gates/registry.go` has a `TestGate_<ID>_*` test. |
| X-G7 | Engine-neutrality denylist over core packages. |

## Implementation notes

- Phase E seams are neutral types in `pkg/extension`. Runtime options
  (`internal/runtime.Options`) are copied into `pipeline.FactoryOptions`,
  then into each run's `StepControls`; subpipelines inherit the same
  seams. No domain vocabulary entered the core packages.
- Approval parking writes no outcome entry, so a resume re-runs the
  authorizer before any effect. The checkpoint's `WaitForEvent` carries
  the opaque rule label (`approval:<rule>`).
- Offloading replaces both the recorded delta and the committed state
  mutator with reference markers; replay resolves them through the
  configured `BlobStore`, so folded state matches the original payload.
- Phase D mechanisms live in `pkg/definitions` and are wired into the
  gate harness through `Manager`/`BootOptions` callbacks. Hosts that
  boot the runtime should obtain workflows via `Manager.Workflow` rather
  than calling `compiler.Compile` directly: `DefaultCompile` substitutes
  the content-derived version ID for the compiler's random workflow ID.
- `tests/fixtures/meters.go` now satisfies `extension.Meter` and
  `extension.Authorizer` directly.
- Recovery attempts that lose the P3-G5 global gate race are recorded as
  `needs-attention` rather than left in `recording`: the run already has a
  durable identity and log history, so a capacity refusal must remain
  observable and retryable.

## Verification

```bash
go test ./... -count=1
go test -race ./... -count=1
go test ./tests/gates -run '^TestGate_X_G6_GateTraceability$' -count=1
```
