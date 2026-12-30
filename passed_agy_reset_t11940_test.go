package panewire

// hk 11940: a limit screen still open after its own reset holds nothing, on the
// node or on the hub. Fake herdr only.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPassedAgyResetHoldsNothing_t11940(t *testing.T) {
	for _, tc := range []struct {
		name             string
		screen           func(*testing.T) string
		decision, reason string
	}{
		{"dialog", t11936Screen, "handover", "choice_dialog"},
		{"warning", t11936Closed, "wait", "reset_passed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The screen names the minute before the one it is first seen in.
			reset := time.Now().Truncate(time.Minute).Add(-time.Minute)
			screen := strings.ReplaceAll(tc.screen(t), "Jan 6 at 12:07 PM", reset.Local().Format("Jan 2 at 3:04 PM"))
			path := filepath.Join(t.TempDir(), "screen")
			if err := os.WriteFile(path, []byte(screen), 0600); err != nil {
				t.Fatal(err)
			}
			t11936FakeHerdr(t, "agy", screen)
			rig := newRoleStopRigScreen(t, "implementer", time.Hour, roleStopTask, path, "")
			client := realClockClient(t)
			rig.q.hold = func(key string, until time.Time) { client.PublishPoolHold(key, until) }
			rig.run()

			if decision, reason := rig.decision(t); decision != tc.decision || reason != tc.reason {
				t.Fatalf("decision=%s reason=%s, want %s %s", decision, reason, tc.decision, tc.reason)
			}
			var recorded string
			if err := rig.store.db.QueryRowContext(context.Background(), `SELECT reset FROM quota_stop_decisions WHERE job='job-active'`).Scan(&recorded); err != nil {
				t.Fatal(err)
			}
			if want := reset.UTC().Format(time.RFC3339); recorded != want {
				t.Fatalf("reset=%s, want the passed %s", recorded, want)
			}
			// takeHolds fails on a hold past the hub's 8-day bound.
			hub := coolingOnlyHub()
			if cooling := takeHolds(t, hub, client, client.nowUTC()); len(cooling) != 0 || len(client.poolHolds) != 0 {
				t.Fatalf("cooling=%v holds=%d, want none", cooling, len(client.poolHolds))
			}
			// The hand-over's reason carries the same reset to the hub.
			hub.observePoolCooling("quota_stop pool=agy reset_at="+recorded, client.nowUTC())
			if cooling := hub.fleetSnapshot(client.nowUTC()).Cooling; len(cooling) != 0 {
				t.Fatalf("cooling=%v, want none for a passed reset", cooling)
			}
		})
	}
}
