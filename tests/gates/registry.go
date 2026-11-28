package gates

// gateRegistry lists every gate this suite implements (spec §5/§6, X-G6
// traceability). Gates not yet implemented are marked pending — the
// meta-test fails only for LISTED gates whose test is missing, and every
// listed entry here has one.
var gateRegistry = []string{
	// T0
	"T0",
	// Phase 0
	"P0-G1", "P0-G2", "P0-G3", "P0-G4",
	// Phase 1
	"P1-G1", "P1-G2", "P1-G3", "P1-G4", "P1-G5",
	"P1-G6", "P1-G7", "P1-G8", "P1-G9",
	// Phase 2
	"P2-G1", "P2-G2", "P2-G3", "P2-G4",
	// Phase 3
	"P3-G1", "P3-G2", "P3-G3", "P3-G4", "P3-G5", "P3-G6", "P3-G7",
	// Phase 4
	"P4-G1", "P4-G2", "P4-G3", "P4-G4", "P4-G5", "P4-G6",
	// Phase E — extension points
	"PE-G1", "PE-G2", "PE-G3", "PE-G4", "PE-G5", "PE-G6", "PE-G7", "PE-G8",
	// Phase D — dynamic definitions
	"PD-G1", "PD-G2", "PD-G3", "PD-G4", "PD-G5", "PD-G6", "PD-G7", "PD-G8",
	// Cross-cutting
	"X-G1", "X-G2", "X-G3", "X-G4", "X-G5", "X-G6", "X-G7",
}
