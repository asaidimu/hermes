// Package circuit implements a per-provider circuit breaker (spec
// P3-G4): after N consecutive failures, calls to THAT provider are
// refused for the open interval; one probe is allowed in half-open;
// closing requires a success. Independent providers are unaffected.
// Domain-neutral: named endpoints and counters only.
package circuit

import (
	"errors"
	"sync"
	"time"
)

// State is a breaker's position in the closed → open → half-open cycle.
type State string

const (
	StateClosed   State = "closed"    // calls flow; failures counted
	StateOpen     State = "open"      // calls refused until the interval passes
	StateHalfOpen State = "half-open" // one probe allowed
)

// ErrOpen is returned when a call is refused by an open breaker.
var ErrOpen = errors.New("circuit open: provider temporarily unreachable")

// Config configures every breaker.
type Config struct {
	// FailureThreshold: consecutive failures that trip the breaker.
	FailureThreshold int
	// OpenInterval: how long the breaker stays open before half-open.
	OpenInterval time.Duration
	// Now is the clock (nil: time.Now).
	Now func() time.Time
}

// Breakers manages one breaker per provider name.
type Breakers struct {
	mu     sync.Mutex
	cfg    Config
	states map[string]*breaker
}

type breaker struct {
	state         State
	consecutive   int
	openedAt      time.Time
	probeInFlight bool
}

// New creates a breaker set.
func New(cfg Config) *Breakers {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Breakers{cfg: cfg, states: make(map[string]*breaker)}
}

func (b *Breakers) now() time.Time { return b.cfg.Now() }

// Allow reports whether a call to provider may proceed. A probe in
// half-open is marked in-flight (exactly one).
func (bs *Breakers) Allow(provider string) error {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	br := bs.states[provider]
	if br == nil {
		return nil
	}
	switch br.state {
	case StateOpen:
		if bs.now().Sub(br.openedAt) >= bs.cfg.OpenInterval {
			// The interval passed: half-open, one probe allowed.
			br.state = StateHalfOpen
			br.probeInFlight = true
			return nil
		}
		return ErrOpen
	case StateHalfOpen:
		if br.probeInFlight {
			return ErrOpen // only ONE probe at a time
		}
		br.probeInFlight = true
		return nil
	default:
		return nil
	}
}

// RecordSuccess closes the breaker (resetting the failure count).
func (bs *Breakers) RecordSuccess(provider string) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	br := bs.states[provider]
	if br == nil {
		return
	}
	br.state = StateClosed
	br.consecutive = 0
	br.probeInFlight = false
}

// RecordFailure counts a failure; the threshold trips the breaker open.
func (bs *Breakers) RecordFailure(provider string) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	br := bs.states[provider]
	if br == nil {
		br = &breaker{state: StateClosed}
		bs.states[provider] = br
	}
	br.consecutive++
	br.probeInFlight = false
	// A failed HALF-OPEN probe re-opens immediately: the provider just
	// proved it is still failing (waiting for the full threshold again
	// would hammer it through the probe slot).
	if br.state == StateHalfOpen || br.consecutive >= bs.cfg.FailureThreshold {
		br.state = StateOpen
		br.openedAt = bs.now()
	}
}

// State returns the provider's breaker state (half-open decays to open
// only via Allow/interval, never spontaneously).
func (bs *Breakers) State(provider string) State {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if br := bs.states[provider]; br != nil {
		return br.state
	}
	return StateClosed
}
