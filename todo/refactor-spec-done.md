# Hermes refactor specification — completed TODO

Converted from `docs/REFACTOR_SPEC.md`
(spec v0.2 draft, baseline hermes v1.3.0 `1c1e58b`). The source document is
preserved unchanged. Every item below is done; gates are traceable through
`tests/gates/registry.go` and documented in `docs/SPEC_GATES.md`.

## 1. Purpose, scope and conventions

- [*] Keep Hermes a neutral durable-execution primitive for irreversible external effects.
  - **Context:** Engine provides mechanisms only; no domain policy lives in core packages.
  - **Details:** Effect safety, log integrity, durable inbound events, lossless numerics, recovery, operational controls, extension seams and dynamic definitions are implemented.
- [*] Keep distributed/multi-node execution, hosted service, visual editor and domain logic out of scope.
  - **Context:** Spec §1 non-goals; unchanged intentionally.
- [*] Enforce the layering rule by test.
  - **Details:** `TestGate_X_G7_EngineNeutrality` denylists domain vocabulary in `pkg/pipeline`, `pkg/nodekit`, `pkg/actionlog`, `pkg/replay` and `internal/runtime`.
- [*] Follow RFC 2119 MUST/SHOULD/MAY semantics in the implementation and docs.
- [*] Name every gate test `TestGate_<ID>_<Slug>` under `tests/gates/`.
  - **Details:** Enforced by `TestGate_X_G6_GateTraceability` against `tests/gates/registry.go`.
- [*] Keep gate fixtures synthetic and domain-neutral.
  - **Details:** Fixtures use `fx-*` names and plain integers/strings only.
- [*] Implement the proposed strict profile as a durability level, not a domain notion.
  - **Details:** Fail-closed log writes, `require-same` drift policy and safe boot are wired into `internal/runtime.Options.StrictProfile`.

## 2. System invariants

- [*] INV-1: no effect without a durable intent record first.
  - **Enforced by:** P1-G2, P1-G6, X-G5.
- [*] INV-2: at most one provider effect per idempotency key.
  - **Enforced by:** P1-G3, P1-G4, P1-G6, P3-G5, X-G5.
- [*] INV-3: unknown outcomes are never treated as failures or blindly retried.
  - **Enforced by:** P1-G5, P1-G8, P2-G2, P3-G2.
- [*] INV-4: recorded outcomes are never re-executed on resume/replay/recovery.
  - **Enforced by:** P0-G4, P1-G4, P1-G7, P3-G1, P3-G8.
- [*] INV-5: child pipeline failure is never silently swallowed.
  - **Enforced by:** P0-G1 and the fork/distribute failure-policy paths.
- [*] INV-6: action log is authoritative; effectful log-write failure blocks the effect.
  - **Enforced by:** P1-G1 fail-closed policy.
- [*] INV-7: numeric values survive checkpoint/log/replay exactly.
  - **Enforced by:** P2-G3 with int64 and decimal-string round trips.
- [*] INV-8: effect authorisation is a pluggable pre-effect decision; engine holds no policy.
  - **Enforced by:** PE-G2 and P4-G6.
- [*] INV-9: dynamic definitions have content-derived IDs, persist before running and are immutable once registered.
  - **Enforced by:** PD-G2, PD-G3, PD-G5.
- [*] INV-10: registered meter limits are enforced before consumption.
  - **Enforced by:** PE-G3.

## 3. Test infrastructure (T0)

- [*] T0 fixture self-tests exist — `TestGate_T0_FixtureSelfTestsExist` in `tests/gates/t0_test.go`.
- [*] `FakeProvider` dedupes by idempotency key, counts effects and offers all fault modes plus status queries.
- [*] `CrashInjector` freezes at CP1–CP6 and lets a replacement runtime reopen the same durable log.
- [*] `FailingLog` fails chosen `Append` calls for fail-closed log policy tests.
- [*] `FakeClock` and seeded RNG control retry, deadline, expiry and jitter behaviour.
- [*] `SyntheticMeter` provides scripted per-call costs in abstract units.
- [*] `ScriptedAuthorizer` returns allow/deny/needs-approval with rule labels.
- [*] `FakeBlobStore` counts payload reads/writes and stores bytes in memory.
- [*] `CanaryScanner` plants and scans canaries in state, log, events and outbound requests.
- [*] `GraphFuzzer` generates valid and invalid workflow graphs for property gates.

## 4. Phase 0 — correctness fixes

- [*] P0-G1 fork/distribute propagate child failure — `TestGate_P0_G1_ForkFailurePropagation` and `TestGate_P0_G1_DistributeFailurePropagation`.
  - **Details:** `failFast`, `collect` and `bestEffort` policies; failed branches always appear in results.
- [*] P0-G2 effectful steps compile into single-step stages — `TestGate_P0_G2_EffectfulContainerRejected`.
- [*] P0-G3 `onResume` and `onTimeout` lead to distinct branches — `TestGate_P0_G3_PauseBranches`.
  - **Details:** Event, timeout and cron outcomes remain identical after restart.
- [*] P0-G4 a failed sibling never hides a completed effect — `TestGate_P0_G4_CompletedEffectSurvivesSiblingFailure`.

## 5. Phase 1 — effect safety

- [*] P1-G1 checked log writes with `LogFailurePolicy` — `TestGate_P1_G1_LogFailurePolicy`.
  - **Details:** Fail-closed blocks actions before intent writes and parks outcome failures as needs-reconciliation; `warn` preserves legacy behaviour.
- [*] P1-G2 intent/outcome bracket every effect — `TestGate_P1_G2_IntentOutcomeBracket`.
- [*] P1-G3 deterministic, visit-aware idempotency keys — `TestGate_P1_G3_IdempotencyKeys`.
  - **Details:** Restart-stable, loop-visit distinct, retry-stable and collision-free over 10,000 random tuples.
- [*] P1-G4 at-most-once under retries — `TestGate_P1_G4_AtMostOnceUnderRetries`.
- [*] P1-G5 transient/permanent/ambiguous error classification — `TestGate_P1_G5_ErrorClassification`.
- [*] P1-G6 CP1–CP6 crash-point matrix — `TestGate_P1_G6_CrashPointMatrix`.
  - **Details:** Provider effects per key stay at most one; runs settle terminal, paused or needs-reconciliation.
- [*] P1-G7 four-class effect taxonomy — `TestGate_P1_G7_EffectTaxonomy`.
  - **Details:** Pure/retry-safe/reconcilable/irreversible classes with explicit registration required.
- [*] P1-G8 reconciler contract — `TestGate_P1_G8_ReconcilerContract`.
  - **Details:** `Succeeded`, `Failed` and `Unknown` drive continue, one new attempt generation and backoff parking.
- [*] P1-G9 trigger idempotency on a business key — `TestGate_P1_G9_TriggerIdempotency`.
  - **Details:** 50 concurrent same-key triggers start one run; dedupe survives restart and respects retention.

## 6. Phase 2 — events, numerics and drift

- [*] P2-G1 durable inbox persisted before acknowledgement — `TestGate_P2_G1_DurableInbox`.
  - **Details:** Crash after ack still processes exactly once; duplicates by provider ID ignored; downtime events drain at start.
- [*] P2-G2 pause timeout triggers reconciliation, not failure — `TestGate_P2_G2_PauseTimeoutReconciles`.
- [*] P2-G3 exact numeric fidelity — `TestGate_P2_G3_NumericFidelity`.
  - **Details:** int64/decimal strings round-trip exactly; arithmetic node never rounds and reports typed overflow.
- [*] P2-G4 strict-profile `require-same` drift default — `TestGate_P2_G4_StrictDriftDefault`.
  - **Details:** Non-strict workflows keep `warn`; re-registering the matching definition resumes the pause.

## 7. Phase 3 — recovery manager

- [*] P3-G1 in-flight runs without open intents resume from the last boundary — `TestGate_P3_G1_InFlightResumeFromBoundary`.
- [*] P3-G2 open-intent runs are never auto-resumed before reconciliation — `TestGate_P3_G2_OpenIntentNeverAutoResumed`.
- [*] P3-G3 full-jitter backoff with persisted next-attempt times and attempt cap — `TestGate_P3_G3_BackoffWithJitter`.
- [*] P3-G4 per-provider circuit breaker — `TestGate_P3_G4_CircuitBreaker`.
- [*] P3-G5 recovery honours the global cap — `TestGate_P3_G5_RecoveryGlobalCap`.
  - **Details:** 100 recoverable runs restart with `MaxActiveRuns: 5`; observed peak concurrent segments is at most 5; every run settles terminal or `needs-*`. Capacity-refused recoveries settle as `needs-attention` instead of being stranded as `recording`.
  - **Files:** `tests/gates/phase3_test.go`, `internal/runtime/effectsafety.go`, `tests/gates/registry.go`.
- [*] P3-G6 operator retry/abandon/force-fail with actor/reason/time audit — `TestGate_P3_G6_OperatorOverrides`.
  - **Details:** Force-fail on an open intent requires explicit unknown-outcome acknowledgement.
- [*] P3-G7 run deadlines — `TestGate_P3_G7_RunDeadlines`.
  - **Details:** Expired runs perform no effects after deadline and are not resumed.

## 8. Phase 4 — controls and operations

- [*] P4-G1 compensation registry (saga) — `TestGate_P4_G1_CompensationSaga`.
  - **Details:** Reverse-order compensations with their own idempotency keys; failures park as needs-attention; uncompensated steps are reported.
- [*] P4-G2 hash-chained tamper-evident log — `TestGate_P4_G2_HashChainedTamperEvidentLog`.
- [*] P4-G3 single-instance lock — `TestGate_P4_G3_SingleInstanceLock`.
  - **Details:** Typed start error for a second runtime; stale lease recovered after expiry.
- [*] P4-G4 graceful shutdown — `TestGate_P4_G4_GracefulShutdown`.
  - **Details:** Runs reach stage boundary/pause within grace; past-intent effects finish and no intent remains open.
- [*] P4-G5 safe boot — `TestGate_P4_G5_SafeBoot`.
  - **Details:** Strict-profile new runs refused until recovery/reconciliation drain or `BootComplete`; override is logged; non-strict unaffected.
- [*] P4-G6 authenticated resume actor — `TestGate_P4_G6_AuthenticatedResume`.
  - **Details:** `ResumeWithActor` records actor/reason/rule before consuming a pause; initiator self-resume and authorizer rejections are refused and logged.

## 9. Phase E — extension points

- [*] PE-G1 ordered interceptor chain — `TestGate_PE_G1_InterceptorChain`.
  - **Details:** Before/after hooks with node kind, effect class, idempotency key and read-only state; veto, annotate and panic isolation; no-hook path unchanged.
- [*] PE-G2 pre-effect authorizer — `TestGate_PE_G2_PreEffectAuthorization`.
  - **Details:** Allow/deny/needs-approval with rule label; deny blocks the effect; approval uses existing pause machinery; strict profile can require configuration; engine holds no rules.
- [*] PE-G3 named meters and limits — `TestGate_PE_G3_Meters`.
  - **Details:** Reserve/commit/release, run/stage/subtree scopes, refusal before effects, release on failure and readings on log entries.
- [*] PE-G4 payload offloading — `TestGate_PE_G4_PayloadOffloading`.
  - **Details:** Large values stored by opaque reference; bounded state; replay resolves references; retention removes payloads.
- [*] PE-G5 typed log/event attributes — `TestGate_PE_G5_TypedAttributes`.
  - **Details:** Round-trip through log/replay, keyed queries and typed size-limit errors.
- [*] PE-G6 dynamic child runs — `TestGate_PE_G6_ChildRuns`.
  - **Details:** Host launcher, metered depth/count limits, lineage logging and parent cancellation stopping descendants.
- [*] PE-G7 secret hygiene — `TestGate_PE_G7_SecretHygiene`.
  - **Details:** Canary secret appears zero times in state, log, events and outbound request logs.
- [*] PE-G8 node hardening — `TestGate_PE_G8_NodeHardening`.
  - **Details:** HTTP host allow-list, response-size cap, private-address blocking and interruptible code node within 100 ms of cancellation.

## 10. Phase D — dynamic definitions

- [*] PD-G1 admission validators and structural limits — `TestGate_PD_G1_AdmissionValidatorChain`.
  - **Details:** All violations listed; passing graphs registered; no validators/default limits preserve legacy behaviour; engine ships no domain rules.
- [*] PD-G2 content-derived workflow IDs and node-ID namespacing — `TestGate_PD_G2_ContentDerivedVersionIDs`.
  - **Details:** Stable across compiles/restarts; edits create new versions; reused node IDs do not cross-bind.
- [*] PD-G3 definition store with boot re-registration — `TestGate_PD_G3_StoreBootReRegistration`.
  - **Details:** Dynamic definition re-registered before recovery; disabled-store negative test proves the gate meaningful.
- [*] PD-G4 lifecycle management — `TestGate_PD_G4_LifecycleManager`.
  - **Details:** Long runs not deregistered by `Run` timeout; release after last terminal run; registered-definition cap and resource stability.
- [*] PD-G5 version pinning — `TestGate_PD_G5_VersionPinning`.
  - **Details:** v1 runs resume on v1 after v2 registration; new runs use v2; both stay registered while needed.
- [*] PD-G6 dry run — `TestGate_PD_G6_DryRunSimulation`.
  - **Details:** Zero external effects, separate log namespace, unchanged run listings, pure steps execute and effectful steps use stand-ins.
- [*] PD-G7 registration provenance — `TestGate_PD_G7_RegistrationProvenance`.
  - **Details:** Opaque author/source-hash/timestamp record persists and is returned uninterpreted.
- [*] PD-G8 graph query helpers — `TestGate_PD_G8_GraphQueryHelpers`.
  - **Details:** Reachability/path-exists-avoiding-set/dominator helpers match a brute-force oracle over fuzzed graphs.

## 11. Cross-cutting gates

- [*] X-G1 race and layering — `TestGate_X_G1_RaceAndLayering`; full `go test -race ./...` also passes.
  - **Caveat:** The in-process gate is a static layering/global smoke test; CI must keep the real race run.
- [*] X-G2 compatibility — `TestGate_X_G2_Compatibility`.
  - **Details:** Existing suite green; legacy soft-failure semantics pinned; golden replay vectors unchanged or versioned with an old-log loader.
- [*] X-G3 performance — `TestGate_X_G3_Performance`.
  - **Details:** Pure-step benchmarks within budget and effectful steps add at most one extra log append.
- [*] X-G4 docs match code — `TestGate_X_G4_ReadmeNodeListMatchesRegistry`; `docs/SPEC_GATES.md` updated with every gate and invariant.
- [*] X-G5 deterministic chaos soak — `TestGate_X_G5_ChaosSoak`.
  - **Details:** 10,000 randomised runs over all fault modes and crash points; INV-1–INV-4 hold.
- [*] X-G6 gate traceability — `TestGate_X_G6_GateTraceability`.
  - **Details:** `tests/gates/registry.go` lists every gate, including P3-G5; every listed ID has a matching test.
- [*] X-G7 engine neutrality — `TestGate_X_G7_EngineNeutrality`.
  - **Details:** Core packages contain no domain vocabulary; domain packages may import core, never the reverse.

## 12. Release criteria

- [*] R1 strict profile: T0, Phase 0–4 and X-G1–X-G7 all pass.
  - **Meaning:** Safe for steps with irreversible external effects.
- [*] R2 extension points: R1 plus Phase E all pass.
  - **Meaning:** Hosts and node packages can add authorisation, limits, hooks, offloading and child runs.
- [*] R3 dynamic definitions: R2 plus Phase D all pass.
  - **Meaning:** Run-time-supplied definitions are validated, identified, persisted and managed safely.

## 13. Outside this specification

- [*] Currencies, amounts, rounding and ledgers stay in a domain package above the engine's lossless numerics.
- [*] Payment/tax adapters and their status-query semantics stay in node packages implementing effect/reconciler interfaces.
- [*] LLM/agent nodes, model calls, prompts and transcripts stay in node packages and hosts using meters, interceptors, offloading and child runs.
- [*] Token and cost accounting stays in a host-supplied meter implementation.
- [*] Prompt-injection handling and data redaction stay in host authorizer/interceptor implementations.
- [*] Approval rules, spend limits and allow-lists stay in host authorizer/validator implementations.
- [*] Workflow generation, repair and review flow stays in a host service using admission validators and the definition store.
- [*] Gateway, deployment topology and callback relay stay in host deployment; engine exposes only the inbox source interface.
- [*] Legal and data-protection review stays with the organisation operating the host.

## 14. Final state

- [*] All gates are traceable through tests, registry and docs.
- [*] Phase D mechanisms live in `pkg/definitions`; hosts obtain compiled workflows via `Manager.Workflow`/`DefaultCompile`.
- [*] Phase E seams live in `pkg/extension`; graph helpers live in `pkg/graph`.
- [*] `go test ./... -count=1` passes.
- [*] `go test -race ./... -count=1` passes.
- [*] Changes remain uncommitted; `origin/main` was not pushed.
