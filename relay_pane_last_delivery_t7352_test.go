package panewire

import (
	"context"
	"testing"
	"time"
)

// TestRelayDeliveredLastAtSurvivesPrune: another pane's delivery prunes the
// replay ledger's old rows, but a quiet pane's last delivery must still be
// its last delivery; the replay retention itself is unchanged.
func TestRelayDeliveredLastAtSurvivesPrune(t *testing.T) {
	store := NewMemoryStore(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	if err := store.RecordRelayDelivered(ctx, "lane-a", 1, "pane-a", "sha-a", base); err != nil {
		t.Fatal(err)
	}
	// Four days later, another pane's delivery prunes pane-a's replay row.
	if err := store.RecordRelayDelivered(ctx, "lane-b", 2, "pane-b", "sha-b", base.Add(4*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.RelayDeliveredByKey(ctx, "lane-a", 1); err != nil || found {
		t.Fatalf("replay retention changed: row kept=%t err=%v", found, err)
	}
	got, ok, err := store.RelayDeliveredLastAt(ctx, "pane-a")
	if err != nil || !ok || got.UnixMilli() != base.UnixMilli() {
		t.Fatalf("pane-a last delivery after prune = %v ok=%t err=%v, want %v", got, ok, err, base)
	}
	// A newer delivery to the same pane moves its last delivery forward.
	later := base.Add(5 * 24 * time.Hour)
	if err := store.RecordRelayDelivered(ctx, "lane-a", 3, "pane-a", "sha-a2", later); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := store.RelayDeliveredLastAt(ctx, "pane-a"); err != nil || !ok || got.UnixMilli() != later.UnixMilli() {
		t.Fatalf("pane-a after newer delivery = %v ok=%t err=%v", got, ok, err)
	}
	if _, ok, err := store.RelayDeliveredLastAt(ctx, "pane-never"); err != nil || ok {
		t.Fatalf("unknown pane: ok=%t err=%v", ok, err)
	}
}
