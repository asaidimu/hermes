// Package fixtures provides the synthetic test infrastructure required by
// the effect-safety gate suite (spec §4, gate T0). Everything here is
// domain-neutral: plain strings, integers, abstract units. No fixture
// encodes any real-world business concept.
//
// Each fixture carries its own self-test in this package; gate T0 passes
// when every self-test is green.
package fixtures
