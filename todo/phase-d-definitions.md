# Phase D gates PD-G1..PD-G7 — definitions layer

Context: parent session is wiring the runtime/step path concurrently. This work owns
only `pkg/definitions/`, `pkg/definitions/*_test.go`, and a new
`tests/gates/phaseD_gates_test.go`. Do NOT edit registry, docs, todo/remaining-gates.md,
runtime/pipeline/core/nodes/extension, or existing gate tests. Preserve the untracked
specification markdown file.

- [ ] Read spec Phase D + X-G7, existing gate harness, compiler, layering rules.
- [ ] Design neutral definitions layer: validator chain + structural limits (PD-G1).
- [ ] Content-derived IDs + node-ID namespacing helper (PD-G2).
- [ ] Definition Store interface + in-memory store + boot re-registration simulation (PD-G3).
- [ ] Lifecycle manager: refcounts, terminal release, cap, long-run safety (PD-G4).
- [ ] Version pinning: base+version IDs, live runs keep older version (PD-G5).
- [ ] Dry-run simulation via injected pure runner + stand-ins + separate log namespace (PD-G6).
- [ ] Opaque provenance record byte-for-byte round-trip (PD-G7).
- [ ] Write `tests/gates/phaseD_gates_test.go` with one TestGate_PD_G<n>_<Slug> per gate.
- [ ] gofmt touched files; run targeted gate tests, X-G6 traceability, layering, full suite.
- [ ] Report files created/modified, gate test names, wiring-depth caveats.
