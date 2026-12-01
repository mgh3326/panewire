package panewire

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReleaseCurrentReceiptSettlesAfterReconnect(t *testing.T) {
	path := filepath.Join(t.TempDir(), "permit")
	store, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	p.Incumbent = p.Order.Release
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	receipt := releaseWireResult(p, "terminal", "node.release.current", p.Order.Release, 0, true).Receipt
	restarted, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	peer := releasePermitPeer{Machine: p.Order.Machine, Session: "reconnected", ConnectedAt: p.GrantedAt, Current: true, Version: p.Order.Release}
	if ok, err := restarted.settle(receipt, peer); ok || err != nil {
		t.Fatalf("stale reconnect settled: %t %v", ok, err)
	}
	peer.ConnectedAt = p.GrantedAt.Add(time.Second)
	peer.Version = "v1.0.0"
	if ok, err := restarted.settle(receipt, peer); ok || err != nil {
		t.Fatalf("wrong version settled: %t %v", ok, err)
	}
	peer.Version = p.Order.Release
	if ok, err := restarted.settle(receipt, peer); !ok || err != nil {
		t.Fatalf("lost current receipt did not settle after reconnect: %t %v", ok, err)
	}
	if err := restarted.reserve(testReleaseActivationPermit("machine-b", "attempt-b")); err != nil {
		t.Fatalf("slot was not reusable: %v", err)
	}
}

func TestReleaseSettlementRequiresDurableEvent(t *testing.T) {
	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.dir, "outbox"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	receipt := releaseWireResult(p, "terminal", "node.release.deferred", "", 0, true).Receipt
	peer := releasePermitPeer{Machine: p.Order.Machine, Session: p.Session, Current: true}
	if ok, err := store.settle(receipt, peer); ok || err == nil {
		t.Fatalf("settled without writable outbox: %t %v", ok, err)
	}
	if err := store.reserve(testReleaseActivationPermit("machine-b", "attempt-b")); !errors.Is(err, errReleasePermitBusy) {
		t.Fatalf("lost active permit on outbox write failure: %v", err)
	}
}

func TestReleaseOutboxReplaysAfterSettlementAndPublicationFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "permit")
	store, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	history := releaseWireResult(p, "trial", "node.release.trial_started", "", 1, false).Receipt
	if err := store.queueReleaseEvent(history); err != nil {
		t.Fatal(err)
	}
	receipt := releaseWireResult(p, "terminal", "node.release.installed", p.Order.Release, 2, true).Receipt
	peer := releasePermitPeer{Machine: p.Order.Machine, Session: "new-peer", ConnectedAt: p.GrantedAt.Add(time.Second), Current: true, Version: p.Order.Release}
	if ok, err := store.settle(receipt, peer); !ok || err != nil {
		t.Fatalf("settlement: %t %v", ok, err)
	}
	// Restore from the disk image after settlement, before any publication.
	restarted, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	published := map[string]int{}
	failCheckpoint := true
	restarted.drainReleaseEvents(func(event releasePermitReceipt) {
		published[event.EventID]++
		if failCheckpoint {
			failCheckpoint = false
			if err := os.WriteFile(filepath.Join(path, "events"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err := os.Remove(filepath.Join(path, "events")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		restarted.drainReleaseEvents(func(event releasePermitReceipt) { published[event.EventID]++ })
	}
	if len(published) != 2 || published[history.EventID]+published[receipt.EventID] != 3 {
		t.Fatalf("want history and terminal, with only the failed checkpoint replayed: %+v", published)
	}
}
