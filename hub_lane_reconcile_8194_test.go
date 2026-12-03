package panewire

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestLaneListFailureCountsOnlyWithLiveHubSession pins hk 8194 item 2: a
// lane-list read that fails while the node's hub session is down (a restart or
// a reconnect) is not a silent error, and it leaves an earlier streak standing.
// A read that fails while the session is connected counts once per streak.
func TestLaneListFailureCountsOnlyWithLiveHubSession(t *testing.T) {
	now := time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)
	client := &HubClient{now: func() time.Time { return now }}
	failing := false
	read := client.countLaneListFailures(func(context.Context) (map[string]hubLaneProjection, error) {
		if failing {
			return nil, errors.New("lane list unavailable")
		}
		return map[string]hubLaneProjection{}, nil
	})
	silent := func() int64 { return client.nodeLoopSnapshot()[nodeLaneReconcile].SilentErrors }
	failRead := func() {
		t.Helper()
		failing = true
		if _, err := read(context.Background()); err == nil {
			t.Fatal("lane list read succeeded, want the fixture failure")
		}
	}

	// No hub session has ever connected: the failure is not counted.
	failRead()
	if got := silent(); got != 0 {
		t.Fatalf("silent errors with no session=%d, want 0", got)
	}

	// Connected: the failure counts, and a second failure in the same streak
	// does not count again.
	session := &hubClientConnection{closed: make(chan struct{})}
	client.signalsPeer.Store(session)
	failRead()
	failRead()
	if got := silent(); got != 1 {
		t.Fatalf("silent errors while connected=%d, want 1", got)
	}

	// The session ends: a failure with no live session is not counted, and it
	// does not clear the streak, so the next failure on the new session is
	// still inside the same streak.
	close(session.closed)
	failRead()
	if got := silent(); got != 1 {
		t.Fatalf("silent errors after the session ended=%d, want 1", got)
	}
	reconnected := &hubClientConnection{closed: make(chan struct{})}
	client.signalsPeer.Store(reconnected)
	failRead()
	if got := silent(); got != 1 {
		t.Fatalf("silent errors after reconnect, same streak=%d, want 1", got)
	}

	// A successful read retires the streak, so the next connected failure counts.
	failing = false
	if _, err := read(context.Background()); err != nil {
		t.Fatalf("successful lane list read returned %v", err)
	}
	failRead()
	if got := silent(); got != 2 {
		t.Fatalf("silent errors after a clear and a new streak=%d, want 2", got)
	}
}

// TestLaneListFailureStartedLiveButSessionEndedNotCounted pins hk 8199: a
// lane-list read that starts with a live hub session and fails after that
// session closed is a restart or reconnect, not a silent error. The session
// sample must hold at both ends of the read.
func TestLaneListFailureStartedLiveButSessionEndedNotCounted(t *testing.T) {
	now := time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)
	client := &HubClient{now: func() time.Time { return now }}
	session := &hubClientConnection{closed: make(chan struct{})}
	client.signalsPeer.Store(session)
	read := client.countLaneListFailures(func(context.Context) (map[string]hubLaneProjection, error) {
		close(session.closed)
		return nil, errors.New("lane list interrupted by session end")
	})

	if _, err := read(context.Background()); err == nil {
		t.Fatal("lane list read succeeded, want the fixture failure")
	}
	if got := client.nodeLoopSnapshot()[nodeLaneReconcile].SilentErrors; got != 0 {
		t.Fatalf("silent errors for a read that ended with its session=%d, want 0", got)
	}
}
