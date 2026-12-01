package panewire

import (
	"context"
	"path/filepath"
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
	if got, ok, err := store.RelayFirstDeliveredLastAt(ctx, "pane-a"); err != nil || !ok || got.UnixMilli() != base.UnixMilli() {
		t.Fatalf("pane-a first delivery after prune = %v ok=%t err=%v, want %v", got, ok, err, base)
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
	if got, ok, err := store.RelayFirstDeliveredLastAt(ctx, "pane-a"); err != nil || !ok || got.UnixMilli() != later.UnixMilli() {
		t.Fatalf("pane-a first delivery after new event = %v ok=%t err=%v, want %v", got, ok, err, later)
	}
	if got, ok, err := store.RelayDeliveredLastAt(ctx, "pane-a"); err != nil || !ok || got.UnixMilli() != later.UnixMilli() {
		t.Fatalf("pane-a after newer delivery = %v ok=%t err=%v", got, ok, err)
	}
	if _, ok, err := store.RelayDeliveredLastAt(ctx, "pane-never"); err != nil || ok {
		t.Fatalf("unknown pane: ok=%t err=%v", ok, err)
	}
}

// TestRelayPaneLastDeliverySeededOnOpen: a store upgraded from before the
// per-pane table existed has its surviving replay rows seeded into it, so each
// pane's newest surviving delivery is still its last delivery.
func TestRelayPaneLastDeliverySeededOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	// Pre-upgrade state: replay rows exist, the per-pane table is empty.
	for i, at := range []time.Time{base, base.Add(time.Hour)} {
		if _, err := store.db.Exec(`INSERT INTO relay_delivered(lane,event_id,pane,payload_sha,delivered_at) VALUES(?,?,?,?,?)`, "lane-a", i+1, "pane-a", "sha", at.UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Exec(`INSERT INTO relay_delivered(lane,event_id,pane,payload_sha,delivered_at) VALUES(?,?,?,?,?)`, "lane-b", 9, "pane-b", "sha", base.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`DELETE FROM relay_pane_last_delivery`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`DELETE FROM relay_pane_first_delivery`); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.db.Close()
	got, ok, err := reopened.RelayDeliveredLastAt(context.Background(), "pane-a")
	if err != nil || !ok || got.UnixMilli() != base.Add(time.Hour).UnixMilli() {
		t.Fatalf("pane-a seeded last delivery = %v ok=%t err=%v, want %v", got, ok, err, base.Add(time.Hour))
	}
	if got, ok, err := reopened.RelayDeliveredLastAt(context.Background(), "pane-b"); err != nil || !ok || got.UnixMilli() != base.UnixMilli() {
		t.Fatalf("pane-b seeded last delivery = %v ok=%t err=%v", got, ok, err)
	}
	if got, ok, err := reopened.RelayFirstDeliveredLastAt(context.Background(), "pane-a"); err != nil || !ok || got.UnixMilli() != base.Add(time.Hour).UnixMilli() {
		t.Fatalf("pane-a seeded first delivery = %v ok=%t err=%v", got, ok, err)
	}
}
