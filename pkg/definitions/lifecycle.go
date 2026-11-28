package definitions

import (
	"sort"
	"sync"
	"time"
)

// Lifecycle tracks how many live runs hold each dynamic definition version.
// A definition stays registered until its last run reaches a terminal state.
// Convenience timeouts are recorded but never release a definition by
// themselves: a long-running step must not deregister its own definition.
type Lifecycle struct {
	mu             sync.RWMutex
	maxDefinitions int
	entries        map[string]*lifecycleEntry
	runVersion     map[string]string
	timeouts       map[string]time.Time
}

type lifecycleEntry struct {
	active map[string]bool
}

// NewLifecycle builds a tracker with an optional cap. maxDefinitions <= 0
// means unbounded.
func NewLifecycle(maxDefinitions int) *Lifecycle {
	return &Lifecycle{
		maxDefinitions: maxDefinitions,
		entries:        map[string]*lifecycleEntry{},
		runVersion:     map[string]string{},
		timeouts:       map[string]time.Time{},
	}
}

// Acquire binds a run to a definition version, registering the version on
// first use. It fails before registration when the cap would be exceeded.
func (l *Lifecycle) Acquire(versionID, runID string) error {
	if versionID == "" || runID == "" {
		return ErrUnknownVersion
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if bound, ok := l.runVersion[runID]; ok {
		if bound == versionID {
			return nil
		}
		return ErrRunAlreadyBound
	}
	if _, ok := l.entries[versionID]; !ok && l.maxDefinitions > 0 && len(l.entries) >= l.maxDefinitions {
		return ErrDefinitionCap
	}
	entry := l.entries[versionID]
	if entry == nil {
		entry = &lifecycleEntry{active: map[string]bool{}}
		l.entries[versionID] = entry
	}
	entry.active[runID] = true
	l.runVersion[runID] = versionID
	delete(l.timeouts, runID)
	return nil
}

// MarkConvenienceTimeout records that a host's convenience timer elapsed.
// The run is still live, so its definition remains registered.
func (l *Lifecycle) MarkConvenienceTimeout(runID string, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.timeouts[runID] = at
}

// TimeoutMark returns the convenience timeout marker for a run.
func (l *Lifecycle) TimeoutMark(runID string) (time.Time, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	at, ok := l.timeouts[runID]
	return at, ok
}

// Terminal records a terminal run and releases its definition when it was the
// last active run. It reports whether a definition was actually released.
func (l *Lifecycle) Terminal(runID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	versionID, ok := l.runVersion[runID]
	if !ok {
		return false
	}
	delete(l.runVersion, runID)
	delete(l.timeouts, runID)
	entry := l.entries[versionID]
	if entry == nil {
		return false
	}
	delete(entry.active, runID)
	if len(entry.active) != 0 {
		return false
	}
	delete(l.entries, versionID)
	return true
}

// ActiveRuns reports the live run count for a version.
func (l *Lifecycle) ActiveRuns(versionID string) int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	entry := l.entries[versionID]
	if entry == nil {
		return 0
	}
	return len(entry.active)
}

// IsRegistered reports whether a version currently has a live run.
func (l *Lifecycle) IsRegistered(versionID string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries[versionID] != nil
}

// Definitions returns the currently registered version IDs in sorted order.
func (l *Lifecycle) Definitions() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]string, 0, len(l.entries))
	for id := range l.entries {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// BoundVersion returns the version a run is pinned to.
func (l *Lifecycle) BoundVersion(runID string) (string, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	v, ok := l.runVersion[runID]
	return v, ok
}
