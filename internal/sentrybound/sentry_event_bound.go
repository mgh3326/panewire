// Package sentrybound bounds how many error events one failure sends to Sentry.
// The hub's spawn client and the node's warning path both use it, so a single
// repeated failure cannot use the whole error-event allowance.
package sentrybound

import (
	"strings"
	"sync"
	"time"
)

const (
	// Window is how long events of a key are held after one of them is sent.
	Window = 10 * time.Minute
	// MaxKeys caps the keys remembered at once. The least recently used key is
	// forgotten first, and its held count with it.
	MaxKeys = 512

	keySeparator = "\x1f"
)

// State is the serialisable memory of the bound: the last send instant and
// held count per key, plus the use counter the least-recently-used eviction
// orders by. The zero value is empty and ready to use.
type State struct {
	Keys map[string]*KeyState `json:"keys,omitempty"`
	// Uses numbers every event that names a key; the smallest number on a key
	// is the least recently used key.
	Uses uint64 `json:"uses,omitempty"`
}

// KeyState is one key's last send and the events held since it.
type KeyState struct {
	SentAt time.Time `json:"sent_at"`
	Held   int       `json:"held,omitempty"`
	Used   uint64    `json:"used,omitempty"`
}

// Decide applies one event of key at instant at and reports whether it is
// sent. When it is sent after held events, heldBack counts the events held
// since the key's previous send; otherwise heldBack is 0. A clock that moved
// back is not a hold: the event is sent and the window restarts, so a backward
// step cannot silence a key until the clock catches up.
func (s *State) Decide(key string, at time.Time) (send bool, heldBack int) {
	if s.Keys == nil {
		s.Keys = make(map[string]*KeyState)
	}
	s.Uses++
	state, ok := s.Keys[key]
	if !ok || state == nil {
		if !ok && len(s.Keys) >= MaxKeys {
			s.forgetLeastRecentlyUsed()
		}
		s.Keys[key] = &KeyState{SentAt: at, Used: s.Uses}
		return true, 0
	}
	state.Used = s.Uses
	if elapsed := at.Sub(state.SentAt); elapsed >= 0 && elapsed < Window {
		state.Held++
		return false, 0
	}
	heldBack = state.Held
	state.Held = 0
	state.SentAt = at
	return true, heldBack
}

// forgetLeastRecentlyUsed drops the key with the smallest use number. It scans
// the map, which holds at most MaxKeys entries, and runs only when a new key
// arrives at the cap.
func (s *State) forgetLeastRecentlyUsed() {
	var oldestKey string
	oldestUse := ^uint64(0)
	for key, state := range s.Keys {
		if state.Used < oldestUse {
			oldestKey, oldestUse = key, state.Used
		}
	}
	delete(s.Keys, oldestKey)
}

// Limiter sends the first event of a key at once, then holds further events of
// that key until Window has passed since the last send. The zero value is ready
// to use. It runs no goroutine or timer: each call checks and updates state
// under one mutex, and its only work is map work.
type Limiter struct {
	mu   sync.Mutex
	keys map[string]*KeyState
	uses uint64
}

// Key names the failure an event belongs to: its fingerprint joined with a
// separator, or its message when it has no fingerprint.
func Key(fingerprint []string, message string) string {
	if len(fingerprint) == 0 {
		return message
	}
	return strings.Join(fingerprint, keySeparator)
}

// Allow reports whether an event for key is sent at now. When it is sent after
// held events, heldBack counts the events held since the key's previous send;
// otherwise heldBack is 0. now is called once, under the limiter's mutex, as the
// first step of the check, so the instant it returns is the instant the window
// is judged against.
func (l *Limiter) Allow(key string, now func() time.Time) (send bool, heldBack int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	state := State{Keys: l.keys, Uses: l.uses}
	send, heldBack = state.Decide(key, now())
	l.keys, l.uses = state.Keys, state.Uses
	return send, heldBack
}
