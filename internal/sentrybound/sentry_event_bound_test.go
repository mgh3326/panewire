package sentrybound

import (
	"fmt"
	"testing"
	"time"
)

var boundStart = time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)

func TestSentryEventBoundLimiterSendsOneOfIdenticalBurstThenHeldBackCount(t *testing.T) {
	var l Limiter
	sent := 0
	for range 100 {
		if send, _ := l.Allow("relay-dropped|x", boundStart); send {
			sent++
		}
	}
	if sent != 1 {
		t.Fatalf("sent %d of 100 events at one instant, want exactly 1", sent)
	}

	send, heldBack := l.Allow("relay-dropped|x", boundStart.Add(Window))
	if !send || heldBack != 99 {
		t.Fatalf("after the window: send=%v heldBack=%d, want send with heldBack=99", send, heldBack)
	}
	if send, heldBack := l.Allow("relay-dropped|x", boundStart.Add(Window)); send || heldBack != 0 {
		t.Fatalf("the send restarts the window: send=%v heldBack=%d", send, heldBack)
	}
}

func TestSentryEventBoundLimiterKeysAreIndependent(t *testing.T) {
	var l Limiter
	if send, _ := l.Allow("a", boundStart); !send {
		t.Fatal("first event of key a not sent")
	}
	if send, _ := l.Allow("b", boundStart); !send {
		t.Fatal("first event of key b held behind key a")
	}
	if send, _ := l.Allow("a", boundStart); send {
		t.Fatal("repeat of key a sent inside the window")
	}
}

func TestSentryEventBoundLimiterEvictsLeastRecentlyUsedKeyAtCap(t *testing.T) {
	var l Limiter
	for i := range MaxKeys {
		if send, _ := l.Allow(fmt.Sprintf("k%d", i), boundStart); !send {
			t.Fatalf("first event of k%d held", i)
		}
	}
	// Touching k0 (a held event) makes it recent, so k1 is the least recently used key.
	if send, _ := l.Allow("k0", boundStart); send {
		t.Fatal("k0 sent inside the window")
	}
	if send, _ := l.Allow(fmt.Sprintf("k%d", MaxKeys), boundStart); !send {
		t.Fatal("first event of the 513th key held")
	}
	if got := len(l.keys); got != MaxKeys {
		t.Fatalf("remembered %d keys, want the cap %d", got, MaxKeys)
	}
	// k1 was dropped, so its next event is a first event; k0 was touched and is still held.
	if send, heldBack := l.Allow("k1", boundStart); !send || heldBack != 0 {
		t.Fatalf("evicted k1: send=%v heldBack=%d, want a first event", send, heldBack)
	}
	if send, _ := l.Allow("k0", boundStart); send {
		t.Fatal("k0 was dropped although it was touched after k1")
	}
}

func TestSentryEventBoundLimiterBackwardClockStepSendsInsteadOfHolding(t *testing.T) {
	var l Limiter
	l.Allow("k", boundStart)
	if send, _ := l.Allow("k", boundStart.Add(-time.Hour)); !send {
		t.Fatal("event after a backward clock step was held")
	}
}

func TestSentryEventBoundKeyJoinsFingerprintOrFallsBackToMessage(t *testing.T) {
	if Key([]string{"relay-dropped", "x"}, "msg") == Key([]string{"relay-dropped", "y"}, "msg") {
		t.Fatal("different fingerprints share a key")
	}
	if got := Key(nil, "RELAY_DROPPED x"); got != "RELAY_DROPPED x" {
		t.Fatalf("no-fingerprint key=%q, want the message", got)
	}
}
