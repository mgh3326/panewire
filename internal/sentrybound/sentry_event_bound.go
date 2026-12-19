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

// Limiter sends the first event of a key at once, then holds further events of
// that key until Window has passed since the last send. The zero value is ready
// to use. It runs no goroutine or timer: each call checks and updates state
// under one mutex, and its only work is map work.
type Limiter struct {
	mu   sync.Mutex
	keys map[string]*keyState
	// uses numbers every call that names a key; the smallest number on a key
	// is the least recently used key.
	uses uint64
}

type keyState struct {
	sentAt time.Time
	held   int
	used   uint64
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
	at := now()
	if l.keys == nil {
		l.keys = make(map[string]*keyState)
	}
	l.uses++
	state, ok := l.keys[key]
	if !ok {
		if len(l.keys) >= MaxKeys {
			l.forgetLeastRecentlyUsed()
		}
		l.keys[key] = &keyState{sentAt: at, used: l.uses}
		return true, 0
	}
	state.used = l.uses
	// A clock that moved back is not a hold: the event is sent and the window
	// restarts, so a backward step cannot silence a key until the clock catches up.
	if elapsed := at.Sub(state.sentAt); elapsed >= 0 && elapsed < Window {
		state.held++
		return false, 0
	}
	heldBack = state.held
	state.held = 0
	state.sentAt = at
	return true, heldBack
}

// forgetLeastRecentlyUsed drops the key with the smallest use number. It scans
// the map, which holds at most MaxKeys entries, and runs only when a new key
// arrives at the cap.
func (l *Limiter) forgetLeastRecentlyUsed() {
	var oldestKey string
	oldestUse := ^uint64(0)
	for key, state := range l.keys {
		if state.used < oldestUse {
			oldestKey, oldestUse = key, state.used
		}
	}
	delete(l.keys, oldestKey)
}
