# Hermes Refactor Specification: Effect-Safe Execution and Extension Points

*Spec v0.2 (draft). Baseline: hermes v1.3.0, commit `1c1e58b`. The engine is a neutral primitive for durable workflow execution with irreversible external effects. It has no notion of money, agents, models or any other domain; those live in packages and hosts above it (section 8). Findings come from reading the source; no gate below has been run yet.*

## 1. Purpose, scope and non-goals

**Purpose.** Give Hermes durable-execution guarantees strong enough for steps with irreversible external effects, and general extension points so nodes, packages and hosts built above it can add domain behaviour without changing the engine.

**In scope:** effect safety (intent, idempotency, reconciliation), log integrity, inbound-event durability, lossless numeric state, automatic recovery, operational controls, generic extension points (interceptors, effect authorisation, meters and limits, payload offloading, child runs), and dynamic definition management (identity, persistence, lifecycle, versioning).

**Non-goals:** distributed or multi-node execution, a hosted service, a visual editor, and any domain logic.

**Layering rule.** The engine provides mechanisms. Domain concepts and policy (currencies and amounts, payment providers, agents, models, tokens, prompts, approval rules, legal and deployment choices) live in nodes, packages and hosts above it. Gate X-G7 enforces this by test.

## 2. Conventions

- **MUST / SHOULD / MAY** follow RFC 2119.
- **Gate IDs** look like `P1-G4`: phase, then gate number. Every gate is a Go test named `TestGate_<ID>_<Slug>` in `tests/gates/`. A gate passes only when its test passes under `go test -race`.
- **Test levels:** **U** unit, **I** integration (real runtime plus a sqlite-backed log), **F** fault injection at defined crash points, **P** property-based, **B** benchmark.
- **Fixtures** use synthetic names and plain integers. Nothing in a gate encodes a domain.
- **Strict profile** *(proposed)*: a per-workflow setting that turns on fail-closed log writes, the `require-same` drift policy and safe boot. It is a durability level, not a domain notion.
- Names marked *(proposed)* are not final. Behaviour stated as a Pass criterion is binding.

## 3. System invariants

Every gate exists to protect one or more of these. The chaos gate (X-G5) checks them all.

| ID | Invariant |
| :-- | :-- |
| INV-1 | No irreversible or reconcilable effect is performed without a durable intent record written first. |
| INV-2 | For one idempotency key, the provider observes at most one effect. |
| INV-3 | An unknown outcome is never treated as a failure and never retried blindly. |
| INV-4 | A recorded outcome is never re-executed, on resume, replay or recovery. |
| INV-5 | A child pipeline failure is never silently swallowed. |
| INV-6 | The action log is authoritative. If an effectful log write fails, the effect does not happen. |
| INV-7 | Numeric values in state survive checkpoint, log and replay exactly. The engine never rounds or truncates silently, and attaches no meaning to a value. |
| INV-8 | Authorisation of an effect is a pluggable decision made before it runs. The engine enforces the outcome and holds no policy content. |
| INV-9 | A dynamically supplied definition has a stable, content-derived identity, is persisted before it runs, and does not change once registered. |
| INV-10 | Limits on registered meters are enforced before consumption, never after. |

## 4. Test infrastructure (prerequisite)

No phase gate can be written until these exist. Gate **T0** passes when each fixture has its own self-test.

| Fixture | Behaviour |
| :-- | :-- |
| `FakeProvider` | Simulates an external service. Dedupes by idempotency key. Fault modes: drop response after accepting, delay, duplicate callback, timeout-after-send, definitive failure. Counts effects per key. Offers a status-query endpoint. |
| `CrashInjector` | Kills the runtime at named crash points (CP1 to CP6, see P1-G6) by abandoning in-memory state and starting a new runtime on the same durable log. |
| `FailingLog` | Wraps an action log and returns errors on chosen `Append` calls. |
| `FakeClock` + seeded RNG | Controls time and jitter for retry, deadline and expiry tests. |
| `SyntheticMeter` | A meter with scripted per-call costs in abstract units, for limit and reservation tests. |
| `ScriptedAuthorizer` | Returns scripted allow, deny or needs-approval decisions, each with a rule label. |
| `FakeBlobStore` | In-memory payload store that counts reads and writes. |
| `CanaryScanner` | Plants unique canary strings (a secret, an arbitrary identifier) and scans state, log, events and outbound requests for them. |
| `GraphFuzzer` | Generates random valid and invalid workflow graphs for property tests. |

## 5. Phases and gates

Each phase ends at a **release gate** (R1, R2, R3, see section 7).

### Phase 0: correctness fixes

**Goal:** remove defects that can lose or duplicate effect-relevant work before anything new is built.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| P0-G1 | Fork and distribute propagate child failure. A per-node policy `failFast` (default), `collect` or `bestEffort` *(proposed)* decides behaviour. | I | Two-branch fork, one branch fails. `failFast`: run ends `failed`, error names the branch. `collect`: run continues and the state holds a per-branch result listing the failure. `bestEffort`: continues. A failed branch is never absent from the result under any policy. Same cases for distribute with one failing item of five. |
| P0-G2 | Effectful steps compile only into single-step stages. | U | A container with two or more steps where any step is not pure fails to compile with a message naming the container and the step. The same steps as separate stages compile. All existing pure-only multi-step fixtures still compile. |
| P0-G3 | `onResume` and `onTimeout` lead to different branches. | I | A pause node with `onResume` to A and `onTimeout` to B. Event arrival runs A only. Timeout runs B only. Cron resume follows the configured outcome. Results are identical after a restart on a durable log. |
| P0-G4 | A failed sibling does not hide a completed effect. | I | Stage with an effectful step that succeeds and a sibling that fails. Even if P0-G2 is bypassed by a test flag, the log holds the completed effect with its outcome, and a stage retry does not repeat it (proved fully by P1-G4). |

### Phase 1: effect safety

**Goal:** guarantee INV-1 to INV-4 and INV-6 for every effectful step.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| P1-G1 | Log writes are checked. A runtime option `LogFailurePolicy` *(proposed)*: `failClosed` (default under the strict profile) or `warn`. | U/I | With `FailingLog` failing the intent append, the step action is never invoked and the run fails with a typed error. With the outcome append failing, the run is flagged `needs-reconciliation`, not `succeeded`. Under `warn` the legacy behaviour is preserved and a warning is logged. |
| P1-G2 | Intent and outcome entries (`step_intent`, `step_outcome`, *proposed*) bracket every effect. | I | A spy node reads the log from inside its action: the intent entry already exists with a lower sequence number than any outcome entry. After success exactly one outcome exists. Pure steps write neither. |
| P1-G3 | Idempotency keys are deterministic and visit-aware. Key = f(run, stage, step, visit count). Exposed to node code as `IdempotencyKey` *(proposed)*. | P | The same inputs give the same key across a process restart. Different visits in a loop give different keys. All retry attempts of one visit share one key. 10,000 random inputs produce no collision between distinct tuples. |
| P1-G4 | At-most-once under retries. | I | A step with `Retries: 3` fails transiently twice then succeeds against `FakeProvider`. Provider effect count for the key is 1, and all attempts sent the same key. A stage retry after a sibling failure (P0-G4) re-uses the recorded outcome and the provider count stays 1. |
| P1-G5 | Errors are classified transient, permanent or ambiguous through a classifier interface *(proposed)*. | U | Table test: connection refused and DNS failure are transient. Timeout after request sent, and a dropped connection mid-response, are ambiguous. Provider validation errors are permanent. Unknown errors are ambiguous for reconcilable and irreversible effects. Only transient errors are retried. Ambiguous errors move the run to `needs-reconciliation` with the intent still open. |
| P1-G6 | Crash-point matrix. CP1 before intent; CP2 after intent, before call; CP3 after call, before outcome; CP4 after outcome, before stage commit; CP5 after commit, before `stage_completed`; CP6 after `stage_completed`, before routing. | F | For each CP, kill and restart on the same durable log, then run recovery and reconciliation. Provider effect count for the key is at most 1. The run ends terminal, paused or `needs-reconciliation`, never lost. CP1 and CP6 recover without reconciliation. CP2 to CP4 with an open intent are never re-sent unless the provider reports definitive failure. |
| P1-G7 | Four-class effect taxonomy: pure, retry-safe (non-deterministic), reconcilable, irreversible. Registration without an explicit class still panics. | U/I | Replay re-executes pure steps. Retry-safe steps re-execute only when no outcome is recorded. Reconcilable and irreversible steps with a recorded intent are never re-executed. Every built-in node has a class, and a test lists them. |
| P1-G8 | Reconciler contract: `Reconcile(intent)` returns `Succeeded(outcome)`, `Failed` or `Unknown` *(proposed)*. | I | A run in `needs-reconciliation` with `FakeProvider` reporting success continues using the recorded outcome with zero further provider calls. Definitive failure permits one new attempt generation under the same logical key. `Unknown` leaves the run parked and re-queries on backoff (P3-G3). |
| P1-G9 | Trigger idempotency on a business key. | I | 50 concurrent triggers with the same key start exactly one run. Different keys start different runs. The dedupe record survives a restart. Keys outside the retention window may start a new run. |

### Phase 2: inbound events, numeric fidelity, drift

**Goal:** no inbound fact is lost, no numeric value is altered, and no definition change slips through.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| P2-G1 | Durable inbox: an inbound event is persisted before it is acknowledged. Events enter through an inbox source interface *(proposed)*; the transport is the host's. | F/I | Kill the runtime after the acknowledgement and before processing. After restart the event is processed exactly once. A duplicate delivery with the same provider ID is ignored. Events that arrived while the runtime was down are picked up from the inbox on start. |
| P2-G2 | A pause timeout triggers reconciliation, not failure, for nodes that declare a status query. | I | Pause awaiting a callback that never arrives. At timeout the status query runs, a success result resumes the run with that outcome, and a still-unknown result keeps the run parked. |
| P2-G3 | Numeric fidelity. Integers up to int64 and decimal strings survive unchanged through state, checkpoint, log delta and replay. | U/P | A round trip of `9007199254740993` and of 1,000 random int64 and decimal-string values is exact at every stage. The built-in `arithmetic` node computes integer operations exactly or fails with a typed overflow error, and never rounds. A float assigned to a field declared exact is rejected with a typed error. The engine attaches no meaning (unit, scale, currency) to any value. |
| P2-G4 | Definition drift default is `require-same` under the strict profile. | I | Resume after a config edit is refused with the drift error and the pause stays resumable. After re-registering the matching definition, resume succeeds. A workflow outside the strict profile still defaults to `warn`. |

### Phase 3: recovery manager

**Goal:** interrupted runs resume safely and automatically, within strict limits.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| P3-G1 | In-flight runs with no open intent resume from the last stage boundary. | F/I | Kill mid-run between stages, restart. The run continues once, under a new rerun index, and finishes. The state equals an uninterrupted run. The replayer returns the first incomplete stage, or a boundary marker is written and read. |
| P3-G2 | A run with an open intent is never auto-resumed before reconciliation. | F | Kill at CP3. After restart the manager reports `needs-reconciliation` and makes no provider call until the reconciler returns a definitive result. |
| P3-G3 | Backoff with jitter. | U | With `FakeClock` and seeded RNG, attempt n waits a duration in `[0, min(cap, base * 2^n)]` (full jitter). The next-attempt time is persisted, so a restart does not reset or skip it. After the attempt cap or deadline the run is `needs-attention` and no further attempts occur. |
| P3-G4 | Per-provider circuit breaker. | U/I | After N consecutive failures no calls go to that provider for the open interval. One probe is allowed in half-open state. Closing requires a success. Other providers are unaffected. |
| P3-G5 | Recovery honours the global cap. | I | 100 recoverable runs with `MaxActiveRuns` of 5: peak concurrently executing segments never exceeds 5 and all 100 eventually reach a terminal or `needs-*` state. |
| P3-G6 | Operator override: retry, abandon, force-fail, each with actor and reason recorded in the log. | I | Each action writes an entry with actor, reason and time. Force-fail on a run with an open intent requires an explicit unknown-outcome acknowledgement flag, otherwise it is refused. |
| P3-G7 | Run deadlines. | I | A run past its deadline is not resumed and becomes `expired` or `needs-attention`, and no effect is performed after the deadline. |
| P3-G8 | Loops resume at iteration granularity. | F/I | Kill a run inside a loop after 3 completed iterations that each performed an effect. After restart it resumes at iteration 4, and the provider effect count for iterations 1 to 3 stays 1 each, under distinct per-visit keys. |

### Phase 4: controls and operations

**Goal:** the controls an auditor and an SME owner expect.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| P4-G1 | Compensation registry (saga). | I | Steps 1 and 2 have registered compensations; step 3 fails permanently. Compensations run in reverse order with their own idempotency keys and are logged. A compensation failure parks the run as `needs-attention`. A step with no registered compensation is reported as uncompensated, never silently skipped. |
| P4-G2 | Hash-chained, tamper-evident log. | U | Modifying any stored entry, deleting a middle entry, or truncating the tail makes verification fail and name the first bad sequence number. The chain verifies across rerun segments. Verification of 100,000 entries completes within an agreed time budget. |
| P4-G3 | Single-instance lock. | I/F | A second runtime on the same database fails to start with a typed error. A lock left by a killed process (`kill -9`) is recovered after its lease expires. |
| P4-G4 | Graceful shutdown. | I | On shutdown, runs reach the next stage boundary or pause within the grace period. An effectful step already past its intent is allowed to finish and record its outcome. No intent is left open by a clean shutdown. |
| P4-G5 | Safe boot. | I | Until recovery and reconciliation finish, new runs of strict-profile workflows are rejected or queued, and other workflows are unaffected. An explicit override flag is logged. |
| P4-G6 | Authenticated resume actor. | I | A resume or approval records the acting identity. When configured, an actor equal to the initiator is refused. An actor rejected by the configured authoriser is refused and logged. |

### Phase E: extension points

**Goal:** give hosts and node packages general hooks, so domain behaviour can be added above the engine with no engine change. Each gate tests the mechanism with synthetic fixtures only.

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| PE-G1 | Interceptor chain: ordered before and after hooks around steps and stages, with access to node kind, effect class, idempotency key and a read-only state view *(proposed)*. | I/B | Hooks run in registration order. A hook may veto (the step is not invoked and a typed error is logged) or annotate. A panicking hook fails its step cleanly and does not affect other runs. With no hooks registered, step overhead regresses by at most 2 percent on the existing benchmarks. |
| PE-G2 | Pre-effect authoriser returning allow, deny or needs-approval, with a rule label *(proposed)*. | I | With `ScriptedAuthorizer`, deny means the action is never invoked and the decision and label are logged. Needs-approval pauses the run through the existing pause machinery and resumes on approval. The strict profile can require an authoriser to be configured. The engine contains no rule content. |
| PE-G3 | Meters and limits: named meters in abstract units, a reservation API (reserve, commit, release), and limits scoped to a run, stage or subtree *(proposed)*. | U/I | With `SyntheticMeter`, a call whose reservation would exceed the limit is refused before the action is invoked. Committed use never exceeds the limit. An unreleased reservation is released when its step fails or the run is aborted. Meter readings appear on log entries. |
| PE-G4 | Payload offloading: large values are stored by reference through a blob store interface *(proposed)*. | B/I | With 10 MB payloads over 200 steps, run state stays below a stated bound independent of payload size. Delta computation time at step 200 is at most 2 times that at step 10. Replay resolves references. References are removed with the run's retention. |
| PE-G5 | Typed attributes on log entries and events: nodes and hooks attach small key-value attributes that the engine records and indexes without interpreting *(proposed)*. | U | Attributes round-trip through the log and replay, are size-limited with a typed error beyond the limit, and can be queried by key. |
| PE-G6 | Child runs: a step can start child runs or pipelines dynamically, with depth and count limits expressed as meters. | I | Limits refuse over-limit spawning before it happens. Parent and child lineage is logged. Aborting a parent stops all descendants within a stated time, and no new effect is recorded after the abort is acknowledged. |
| PE-G7 | Secret hygiene. | I | After a full run with `CanaryScanner`, a planted secret appears zero times in state, log, events and outbound request logs. |
| PE-G8 | Node hardening: the `http` node supports a host allow-list and a response-size cap, and the `code` node is interruptible. | U | A request to a host outside the allow-list is blocked. A response over the cap fails with a typed error. Context cancellation interrupts a running script within 100 ms. Existing private-address blocking still passes. |

### Phase D: dynamic definitions

**Goal:** a workflow graph supplied at run time, whether authored in an editor, loaded from storage or produced by any other program, is validated, identified, persisted and managed like a built one. Hosts add their own policy through the validator chain (PD-G1).

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| PD-G1 | Admission validators: a pluggable chain run at registration, plus configurable structural limits (maximum stages, fork width, nesting, required loop caps) *(proposed)*. | U/I | A graph violating any validator or limit is refused with all violations listed. A graph that passes is registered. With no validators and default limits, existing behaviour is unchanged. The engine ships no domain rules. |
| PD-G2 | Content-derived workflow IDs and optional node-ID namespacing. | I | The same graph yields the same workflow ID across compiles and restarts. An edit yields a new version ID. Two graphs that reuse node IDs run concurrently and across a restart without cross-binding, and each paused run resumes in its own workflow. |
| PD-G3 | Definition store with boot re-registration *(proposed interface)*. | F | Kill with a paused run of a dynamic definition. After restart the definition is re-registered before recovery runs and the run resumes. A negative test with the store disabled shows the run orphaned, proving the test is meaningful. |
| PD-G4 | Lifecycle management. | I | A run longer than the default `Run` timeout is not deregistered by it. A definition is released after its last run is terminal. A cap on registered dynamic definitions is enforced. After 1,000 dynamic definitions complete, the registered count returns to baseline and goroutine count and heap stay within a stated tolerance. |
| PD-G5 | Version pinning. | I | A run started on v1 resumes on v1 after v2 is registered. New runs use v2. Both versions stay registered while any v1 run is live. |
| PD-G6 | Dry run. | I | A simulated run performs zero external effects, writes to a separate log namespace, and leaves normal run listings unchanged. Pure steps execute; effectful steps use declared stand-ins. |
| PD-G7 | Registration provenance. | U | Registration accepts an opaque provenance record (author, source hash, timestamps) that is persisted with the definition and returned on read. The engine does not interpret it. |
| PD-G8 | Graph query helpers for validators: reachability, path-exists and dominator queries over a compiled graph *(proposed)*. | P | Over `GraphFuzzer` graphs, the helper's answer to whether a path from A to B avoids every node in a set S matches a brute-force oracle on 10,000 graphs. |

## 6. Cross-cutting gates

| ID | Gate | Test | Pass criterion |
| :-- | :-- | :-- | :-- |
| X-G1 | Race and layering. | I | `go test -race ./...` passes, and `tests/layering_test.go` passes unchanged. |
| X-G2 | Compatibility. | I | The existing suite stays green. Tests that asserted the old swallow-failure behaviour are listed and updated in the same change. Golden replay vectors are unchanged, or migrated with a version bump and a loader for old logs. |
| X-G3 | Performance. | B | Existing benchmarks in `pkg/pipeline`, `pkg/actionlog` and `pkg/replay` regress by no more than 10 percent for pure steps. An effectful step adds at most one extra log append. |
| X-G4 | Docs match code. | U | A test compares the node list in the README to the registry and fails on drift. `SPEC.md` and `docs/RECOVERY.md` are updated in the same change and carry the new invariants. |
| X-G5 | Chaos soak. | F | 10,000 randomised runs mixing every fault mode of `FakeProvider` with random crash points and recoveries. Invariants INV-1 to INV-4 hold: provider effects per key are at most 1, no run is lost, and no run is stuck without a terminal, paused or `needs-*` state. |
| X-G6 | Gate traceability. | U | A registry file lists every gate ID in this document. A meta-test fails if any listed gate has no test named `TestGate_<ID>_*`. |
| X-G7 | Engine neutrality. | U | Core packages (`pkg/pipeline`, `pkg/nodekit`, `pkg/actionlog`, `pkg/replay`, `internal/runtime`) contain no domain vocabulary. A denylist test scans identifiers, comments and string literals for domain terms (currency and payment names, `agent`, `llm`, `prompt` and similar) and fails on any match outside a small reviewed allowlist. The layering test is extended so domain packages may import core, and core never imports them. |

## 7. Release criteria

| Release | Required gates | Meaning |
| :-- | :-- | :-- |
| **R1: strict profile** | T0, Phase 0 to Phase 4, X-G1 to X-G7 | Safe for steps with irreversible external effects. |
| **R2: extension points** | R1, plus Phase E | Hosts and node packages can add authorisation, limits, hooks, offloading and child runs. |
| **R3: dynamic definitions** | R2, plus Phase D | Definitions supplied at run time are managed safely. |

A release is blocked if any listed gate fails. How a host uses a release is the host's decision.

## 8. Outside this spec

The engine offers the mechanisms in Phases 1 to 4, E and D. Everything below is built above it and is not specified here.

| Concern | Belongs in |
| :-- | :-- |
| Currencies, amounts, rounding, ledgers | A domain package built on the engine's lossless numerics |
| Payment and tax-authority adapters, and their status-query semantics | Node packages that implement the effect and reconciler interfaces |
| LLM and agent nodes, model calls, prompts, transcripts | Node packages and hosts, using meters, interceptors, payload offloading and child runs |
| Token and cost accounting | A meter implementation supplied by the node package |
| Prompt-injection handling and data redaction | Authoriser and interceptor implementations in the host |
| Approval rules, spend limits, allow-lists | Authoriser and validator implementations in the host |
| Workflow generation, repair and review flow | A host service using admission validators and the definition store |
| Gateway, deployment topology, callback relay | Host deployment; the engine exposes only the inbox source interface |
| Legal and data-protection review | The organisation operating the host |
