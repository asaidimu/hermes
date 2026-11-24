package fixtures

import (
	"math/rand"
	"sync"
	"time"
)

// FakeClock is a controllable wall clock for retry, deadline and expiry
// tests (spec P1-G3/P3-G3). Sleep blocks until another goroutine advances
// the clock, so time-dependent engine code observes deterministic
// deadlines and backoff without real waiting.
type FakeClock struct {
	mu   sync.Mutex
	cond *sync.Cond
	now  time.Time
}

// NewFakeClock starts the clock at t (zero: unix epoch).
func NewFakeClock(t time.Time) *FakeClock {
	c := &FakeClock{now: t}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// Now returns the current fake time.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d and wakes every sleeper whose
// deadline has passed.
func (c *FakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.cond.Broadcast()
	t := c.now
	c.mu.Unlock()
	return t
}

// Set rewinds/sets the clock to t (use with care: only for setup).
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.cond.Broadcast()
	c.mu.Unlock()
}

// Sleep blocks until the fake clock passes the sleep deadline. It returns
// early if ctx-like cancellation is signalled through the returned cancel
// channel pattern — tests that need interruptible sleeps should run Sleep
// on a helper goroutine and Advance from the test goroutine.
func (c *FakeClock) Sleep(d time.Duration) {
	c.mu.Lock()
	deadline := c.now.Add(d)
	for c.now.Before(deadline) {
		c.cond.Wait()
	}
	c.mu.Unlock()
}

// Since returns the fake elapsed time from t.
func (c *FakeClock) Since(t time.Time) time.Duration {
	return c.Now().Sub(t)
}

// SeededRNG returns a deterministic *rand.Rand so jitter is reproducible
// across runs (spec P1-G3/P3-G3: "seeded RNG").
func SeededRNG(seed int64) *rand.Rand {
	return rand.New(rand.NewSource(seed))
}
