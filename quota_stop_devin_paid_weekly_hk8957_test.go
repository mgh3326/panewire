package panewire

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestQuotaStopImplementerWeeklyPaidBannerHandsOverFreeRung_hk8957(t *testing.T) {
	screen := filepath.Join(t.TempDir(), "devin-paid-weekly.txt")
	body := "   ▲ Quota exhausted\n" +
		"     Your weekly usage quota has been exhausted. Your ChatGPT plan pays for GPT models in Devin.\n"
	if err := os.WriteFile(screen, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	rig := newRoleStopRigScreen(t, "implementer", time.Hour, roleStopTask, screen, "devin-swe2")
	rig.run()
	if decision, reason := rig.decision(t); decision != "handover" || reason != "reset_unknown" {
		t.Fatalf("weekly paid screen decision = %s %s, want handover reset_unknown", decision, reason)
	}
	if len(rig.announce) != 1 {
		t.Fatalf("hand-over announcements = %d, want one", len(rig.announce))
	}
	stop := rig.announce[0]
	if stop.Pool != "devin" || !stop.Reset.IsZero() {
		t.Fatalf("handed-over stop = %+v, want paid devin pool with unknown reset", stop)
	}
}
