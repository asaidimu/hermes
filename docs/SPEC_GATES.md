# Hermes Effect-Safety Refactor — Implementation Status

Spec v0.2 (draft), baseline hermes v1.3.0 `1c1e58b`. This document maps the
spec to what the code implements. Tests live in `tests/gates/`
(`TestGate_<ID>_<Slug>`); fixtures in `tests/fixtures/`.

**Status summary:** Phase 0 is complete and gated. The Phase 1 core
machinery is implemented and gated (a subset of its gates; the
crash-point matrix P1-G6, reconciler contract P1-G8 and trigger
idempotency P1-G9 are implemented in the engine but their gates are not
yet written). Phases 2–4, E and D are not started; see the table.

## Invariants implemented

| ID | Status |
| --- | --- |
| INV-1 | Implemented — effectful steps append `step_intent` before the action. |
| INV-2 | Implemented — deterministic visit-aware keys exposed to node code; recorded outcomes injected, never re-executed. |
| INV-3 | Implemented — ambiguous errors and open intents park as `needs-reconciliation`; never retried blindly. |
| INV-4 | Implemented — outcome injection on re-execution, replay and recovery. |
| INV-5 | Implemented (P0-G1) — fork/distribute failure policies. |
| INV-6 | Implemented — fail-closed log policy aborts the effect when the intent append fails. |
| INV-7 | Not started (P2-G3). |
| INV-8 | Interface present (authorizer types, PE-G2); gate not written. |
| INV-9 / INV-10 | Not started (Phase D, PE-G3). |

## Gate coverage

| Gate | Status | Notes |
| --- | --- | --- |
| T0 | ✅ gated | All nine fixtures with self-tests. |
| P0-G1 | ✅ gated | fork + distribute × failFast/collect/bestEffort. |
| P0-G2 | ✅ gated | Compiler refuses mixed containers; pure multi-step containers compile. |
| P0-G3 | ✅ gated | onResume/onTimeout/cron branches; restart-on-durable-log re-arm. |
| P0-G4 | ✅ gated | Completed effect + outcome in the log survives a failing sibling. |
| P1-G1 | ✅ gated | fail-closed intent abort; outcome-append park; warn legacy. |
| P1-G2 | ✅ gated | Intent/outcome bracket; pure steps write neither. |
| P1-G3 | ✅ gated | Determinism, visits, 10,000-input collision check, one key per visit. |
| P1-G4 | ⚙️ engine | At-most-once under retries proven at provider level in P1-G3; the sibling-failure stage-retry path is implemented (replay stops at failed stages) but the gate is not written. |
| P1-G5 | ✅ gated | Classifier table + ambiguous-park integration. |
| P1-G6 | ⚙️ engine | CP1–CP6 hooks, `CrashInjector`, open-intent recovery classification and auto-resume are implemented; the F-level matrix gate is not written. |
| P1-G7 | ✅ gated | Four-class taxonomy, built-in class table, open-intent semantics. |
| P1-G8 | ⚙️ engine | `ReconcileRun`, node reconcilers, park/continue implemented; gate not written. |
| P1-G9 | ⚙️ engine | `DedupeStore` + log-backed claims + trigger wiring implemented; gate not written. |
| P2-G1..G4 | ❌ not started | Inbox, pause-timeout reconciliation, numeric fidelity, strict-profile drift default (strict-profile defaulting itself is implemented in `Options.StrictProfile`). |
| P3-G1..G8 | ⚙️ partial | Recovery manager core (auto-resume of in-flight runs under a new rerun index through the global gate) is implemented; backoff, circuit breaker, operator overrides, deadlines, loop-granularity gates not written. |
| P4-G1..G6 | ⚙️ partial | Hash chain + anchors + `VerifyChain` (P4-G2) and needs-reconciliation parking are implemented; gates not written. |
| PE-G1..G8 | ❌ not started | Attributes plumbing exists on entries (PE-G5 field). |
| PD-G1..G8 | ❌ not started | |
| X-G2 | ✅ | Suite green; old-behaviour tests updated in the same change (listed in commit messages). |
| X-G6 | ✅ gated | Registry + meta-test over the implemented subset. |
| X-G1/X-G3..X-G7 | ❌ not gated | Race runs clean locally on core packages; README/RECOVERY docs not yet updated. |

## Engine changes by commit

1. **feat(fixtures)** — T0 fixtures; actionlog gains `step_intent`/`step_outcome`,
   `IdempotencyKey`, `Attributes`, the SHA-256 hash chain with milestone
   anchors, and the `IntentReader` capability.
2. **feat(pipeline)** — effect-safety execution core: taxonomy, keys,
   bracket, classification, parking, reconcile, re-execution, trigger
   dedupe; sqlite table locking fixed (RWMutex) so hot-path reads cannot
   drop durable appends.
3. **fix(pipeline)** — Phase 0 fixes: branch policies, container refusal,
   pause branches, node reclassification; plus latent-bug fixes found by
   the gates (`CauseMessage` nil-unwrap panic, distribute's dead inner
   jump, schema-less raw `NodeDefinition` config plans).

## How to continue

Every gate follows the same recipe: drive `tests/gates` with the fixtures;
the engine hooks they need (crash points, reconcilers, dedupe, recovery
manager) already exist. The remaining phases are mostly additive surfaces
(inbox source, meters, interceptors, validators) over the same bracket.
