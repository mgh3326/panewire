package panewire

import (
	"strings"
	"testing"
)

func TestSpawnedNoticeNamesUnregisteredLane(t *testing.T) {
	ok := hubSpawnOutcome{Host: "node-b", Profile: "sonnet", Pane: "w:p9", Model: "m"}
	if text := spawnNotificationText("job", "req", ok); strings.Contains(text, "LANE_UNREGISTERED") || spawnNotificationType(ok) != "report" {
		t.Fatalf("registered spawn notice changed: %q %s", text, spawnNotificationType(ok))
	}
	ok.LaneUnregistered = true
	text := spawnNotificationText("job", "req", ok)
	if !strings.HasPrefix(text, "[panewire] SPAWNED job ") || !strings.Contains(text, "LANE_UNREGISTERED") {
		t.Fatalf("SPAWNED notice does not name the problem: %q", text)
	}
	// The node's reconcile pass, not the spawn, sends the notice that needs a
	// person; until then the SPAWNED notice is a report, not a failure.
	if spawnNotificationType(ok) != "report" {
		t.Fatalf("unregistered lane notice type=%s, want report", spawnNotificationType(ok))
	}
	if !strings.Contains(text, "not registered yet") || !strings.Contains(text, "tries again every 5 minutes") {
		t.Fatalf("SPAWNED notice does not say the lane is pending: %q", text)
	}
	failed := ok
	failed.RC, failed.Stage, failed.Reason = 1, "landing", "spawn_failed:timeout"
	if spawnNotificationType(failed) != "automation-failed" {
		t.Fatalf("failed spawn type=%s, want automation-failed", spawnNotificationType(failed))
	}
}
