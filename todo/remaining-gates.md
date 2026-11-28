# Remaining refactor gates — implementation plan

Context: `docs/SPEC_GATES.md` listed remaining work after integrating the P4-G1 bundle:
P4-G6, all of Phase E (PE-G1..G8), all of Phase D (PD-G1..G8), and dedicated
cross gates X-G1/G2/G3/G5. Every gate needs a `TestGate_<ID>_<Slug>` in
`tests/gates/`, an entry in `tests/gates/registry.go`, and updates to
`docs/SPEC_GATES.md` in the same change (spec X-G4/X-G6).

- [*] Foundation: neutral `pkg/extension` seam types, `pkg/graph` query helpers, core error codes, and `StepControls` hook fields.
- [*] P4-G6 authenticated resume actors — actor/reason logged, initiator-self refused when configured, authorizer rejections refused + logged.
- [*] PE-G1 interceptor chain — ordered before/after hooks with node kind, effect class, idempotency key, read-only state; veto/annotate/panic isolation; no-hook overhead bound.
- [*] PE-G2 pre-effect authorizer — allow/deny/needs-approval with rule label; deny blocks action and logs; needs-approval parks via pause machinery and resumes on approval; strict profile can require one; engine holds no rules.
- [*] PE-G3 meters and limits — named meters, reserve/commit/release, run/stage/subtree scopes, refusal before action, release on failure, readings on log entries.
- [*] PE-G4 payload offloading — blob store interface, large values by reference, bounded state, replay resolves references, retention cleanup.
- [*] PE-G5 typed attributes — small key/value attributes on log entries and events, size-limited at append, queryable by key.
- [*] PE-G6 child runs — dynamic child runs/pipelines, depth/count limits via meters, lineage logged, parent abort stops descendants.
- [*] PE-G7 secret hygiene — canary never appears in state/log/events/outbound request logs.
- [*] PE-G8 node hardening — http host allow-list + response cap; interruptible code node; private-address block preserved.
- [*] PD-G1 admission validators — pluggable chain + structural limits at registration, all violations listed, engine ships no domain rules.
- [*] PD-G2 content-derived workflow IDs and optional node-ID namespacing across compiles/restarts.
- [*] PD-G3 definition store with boot re-registration before recovery binding.
- [*] PD-G4 lifecycle — long runs not deregistered, release after last terminal run, cap on definitions, resource stability.
- [*] PD-G5 version pinning — run resumes on pinned version, new runs use latest, both live while needed.
- [*] PD-G6 dry run — zero external effects, separate log namespace, pure steps execute, effectful stand-ins.
- [*] PD-G7 registration provenance — opaque record persisted with definition and returned on read.
- [*] PD-G8 graph query helpers — reachability, path-exists avoiding a node set, dominators; property vs brute-force oracle.
- [*] P3-G5 recovery global cap — 100 recoverable runs with `MaxActiveRuns` of 5, peak concurrent segments bounded by 5, and every recovered run settles terminal or `needs-*` (capacity refusals are `needs-attention`, never stranded `recording`).
- [*] X-G1 dedicated race/layering gate without recursive go-test calls.
- [*] X-G2 compatibility — existing suite/golden vectors unchanged; old-behaviour tests listed.
- [*] X-G3 performance — benchmark envelope and append-budget checks.
- [*] X-G5 chaos soak — randomized faults/crash points, invariants INV-1..INV-4 across runs.
- [*] Final verification: `go test ./...` and `go test -race ./...` passed; docs status updated.
