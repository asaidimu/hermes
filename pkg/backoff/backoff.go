// Package backoff implements the full-jitter backoff policy for
// reconciliation re-queries (spec P3-G3): attempt n waits a duration in
// [0, min(cap, base * 2^n)] — exponential growth with a cap, uniform
// random jitter inside the window so concurrent retry storms decorrelate.
// Domain-neutral: durations and attempt counts only.
package backoff

import (
	"math"
	"math/rand"
	"time"
)

// Policy configures full-jitter backoff.
type Policy struct {
	// Base is the exponential seed: the attempt-n ceiling is
	// min(Cap, Base * 2^n).
	Base time.Duration
	// Cap bounds any single wait.
	Cap time.Duration
	// MaxAttempts caps re-queries; after the last attempt the caller
	// parks for an operator (needs-attention) instead of retrying.
	MaxAttempts int
}

// FullJitter returns the wait for attempt n: a uniform sample from
// [0, min(cap, base*2^n)]. Deterministic under the given rng (seeded:
// reproducible tests).
func (p Policy) FullJitter(attempt int, rng *rand.Rand) time.Duration {
	ceiling := p.Ceiling(attempt)
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(rng.Int63n(int64(ceiling)))
}

// Ceiling returns min(cap, base * 2^attempt) — the top of the jitter
// window, saturating instead of overflowing.
func (p Policy) Ceiling(attempt int) time.Duration {
	if p.Base <= 0 {
		return p.Cap
	}
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= 62 {
		return p.Cap
	}
	scaled := p.Base * (1 << uint(attempt))
	if scaled <= 0 || (p.Cap > 0 && scaled > p.Cap) {
		return p.Cap
	}
	return scaled
}

// Exhausted reports whether the attempt budget is spent (P3-G3: after
// the attempt cap the run is needs-attention and no further attempts
// occur).
func (p Policy) Exhausted(attempt int) bool {
	return p.MaxAttempts > 0 && attempt >= p.MaxAttempts
}

// NextAttempt computes the next-attempt time from now.
func (p Policy) NextAttempt(now time.Time, attempt int, rng *rand.Rand) time.Time {
	return now.Add(p.FullJitter(attempt, rng))
}

var _ = math.MaxInt64 // pin math for future ceiling work
