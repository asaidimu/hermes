# Hermes Effect-Safety Refactor — Implementation Status

Spec v0.2 (draft), baseline hermes v1.3.0 `1c1e58b`. Gate tests live in
`tests/gates/` (`TestGate_<ID>_<Slug>`, X-G6-traceable through the
registry in `tests/gates/registry.go`); fixtures in `tests/fixtures/`.
Run everything with `go test ./...` (CI adds `-race`).

**Status:** Phases 0–3 are implemented and gated end to end, plus P4-G1
(compensation saga registry), P4-G2 (hash chain), P4-G3 (instance lock)
and the X-G4/G6/G7 cross gates.
Not started: P4-G4/G5/G6, Phase E and Phase D, X-G1/G2/G3/X-G5 (their
invariants are partly covered by the existing suite: the full tree is
green, golden vectors are unchanged, and the layering test passes).

## Gated

| Gate | Covers |
| --- | --- |
| T0 | All nine fixtures with self-tests. |
| P0-G1..G4 | Branch failure policies; effectful-container refusal; pause branches (event/timeout/cron, restart re-arm); completed effects surviving failing siblings. |
| P1-G1..G9 | Log write policies; intent/outcome bracket; deterministic visit-aware keys; at-most-once under retries; error classification; the CP1–CP6 crash matrix on a durable log; the four-class taxonomy; the reconciler contract; trigger idempotency on a business key. |
| P2-G1..G4 | Durable inbox (persist-before-ack, drain at start, provider-ID dedupe); pause-timeout reconciliation; exact numeric round trips + exact/overflowing arithmetic + strict-profile drift default. |
| P3-G1..G4, G6, G7 | In-flight resume under a new rerun index; open intents never auto-resumed; full-jitter backoff with persisted next-attempt times and the needs-attention cap; per-provider circuit breakers; operator retry/abandon/force-fail with audit and the unknown-outcome acknowledgement; run deadlines. |
| P4-G1, P4-G2, P4-G3 | Compensation registry (saga): reverse-order compensations with own keys and log entries, needs-attention on compensation failure, explicit uncompensated reporting; tamper-evident hash chain; single-instance lease lock. |
| X-G4, X-G6, X-G7 | README node table equals the registry (the stale `gemini` row was real drift — fixed); gate traceability; engine-neutrality denylist over the core packages. |

## Not implemented

P4-G4 (graceful shutdown), P4-G5 (safe boot), P4-G6 (authenticated
resume actors); all of Phase E (interceptors, authorizers, meters, blob
offloading, attributes plumbing beyond the entry field, child runs,
secret-hygiene gate, node hardening); all of Phase D (dynamic
definitions); X-G1/G2/G3/G5 as dedicated gates.

## How to continue

Every remaining phase builds on surfaces that already exist: the bracket
and its `StepControls`, the parked-run/needs-reconciliation state
machine, the durable entry vocabulary (operator actions, retry
schedules), the fixtures, and the gate harness. Phase E hooks attach at
`StepControls`; Phase D attaches at the compiler's admission path.
