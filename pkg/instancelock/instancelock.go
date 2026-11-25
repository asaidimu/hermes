// Package instancelock implements the single-instance lease lock (spec
// P4-G3): one runtime at a time may serve a durable store. A holder
// refreshes a lease heartbeat; a lock left by a killed process (no
// heartbeat, SIGKILL cannot run cleanup) is recovered once its lease
// expires. Domain-neutral: identities, paths and durations only.
package instancelock

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// ErrLocked is the typed failure of a second acquire on a live lock.
var ErrLocked = errors.New("instance lock: another runtime instance holds the lease")

// ErrReleased is returned when operating on a lock this process no
// longer holds.
var ErrReleased = errors.New("instance lock: this process no longer holds the lease")

// record is the lock file's content.
type record struct {
	HolderID    string `json:"holderId"`
	HeartbeatMs int64  `json:"heartbeatMs"`
	LeaseMs     int64  `json:"leaseMs"`
}

// Lock is a held lease on one durable store.
type Lock struct {
	path  string
	id    string
	lease time.Duration
	mu    sync.Mutex
	held  bool
	stop  chan struct{}
	done  chan struct{}
}

// Acquire takes the lock at path for holder id with the given lease. A
// live lock (heartbeat within the lease) is refused with ErrLocked; a
// stale one (the holder died before its lease expired) is recovered.
func Acquire(path, id string, lease time.Duration) (*Lock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	if lease <= 0 {
		lease = 15 * time.Second
	}

	if raw, err := os.ReadFile(path); err == nil {
		var prior record
		if json.Unmarshal(raw, &prior) == nil && prior.HolderID != "" {
			lastBeat := time.UnixMilli(prior.HeartbeatMs)
			if time.Since(lastBeat) < time.Duration(prior.LeaseMs)*time.Millisecond && prior.HolderID != id {
				return nil, fmt.Errorf("%w (holder %s, last heartbeat %s ago)",
					ErrLocked, prior.HolderID, time.Since(lastBeat).Round(time.Millisecond))
			}
			// Stale: the holder's lease expired — recover it.
		}
	}

	l := &Lock{path: path, id: id, lease: lease, held: true, stop: make(chan struct{}), done: make(chan struct{})}
	if err := l.writeHeartbeat(); err != nil {
		return nil, err
	}
	// The heartbeat keeps the lease alive; a kill -9 leaves the file
	// behind, and the NEXT Acquire recovers it after the lease expires.
	interval := lease / 3
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	go func() {
		defer close(l.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-l.stop:
				return
			case <-ticker.C:
				l.mu.Lock()
				held := l.held
				l.mu.Unlock()
				if !held {
					return
				}
				_ = l.writeHeartbeat()
			}
		}
	}()
	return l, nil
}

func (l *Lock) writeHeartbeat() error {
	raw, err := json.Marshal(record{
		HolderID:    l.id,
		HeartbeatMs: time.Now().UnixMilli(),
		LeaseMs:     l.lease.Milliseconds(),
	})
	if err != nil {
		return err
	}
	return os.WriteFile(l.path, raw, 0o644)
}

// Held reports whether this process still holds the lock.
func (l *Lock) Held() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

// Release drops the lock (idempotent; a killed process simply leaves
// the stale file for the next Acquire to recover).
func (l *Lock) Release() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if !l.held {
		l.mu.Unlock()
		return
	}
	l.held = false
	l.mu.Unlock()
	close(l.stop)
	<-l.done
	_ = os.Remove(l.path)
}
