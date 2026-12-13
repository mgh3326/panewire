package fleet

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota/devin"
	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestDevinPaidWeeklyStopOnFreeRungHoldsPaidBandOnly_hk8957(t *testing.T) {
	const screen = "   ▲ Quota exhausted\n" +
		"     Your weekly usage quota has been exhausted. Your ChatGPT plan pays for GPT models in Devin.\n"
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	stop, ok := quotastop.ClassifyAgent(screen, "devin", now, time.UTC)
	if !ok || stop.Pool != "devin" || !stop.Reset.IsZero() {
		t.Fatalf("weekly paid screen = (%+v, %t), want devin stop with unknown reset", stop, ok)
	}
	stop = QuotaStopPool(stop, "devin-swe2")
	if stop.Pool != "devin" || BandKey(stop.Pool) != devinPaidKey {
		t.Fatalf("free-rung weekly paid screen stop = %+v, band key = %q, want devin/%q", stop, BandKey(stop.Pool), devinPaidKey)
	}

	home := t.TempDir()
	if err := RecordFreeLimit(devin.Config{Home: home, Now: func() time.Time { return now }}, "job-weekly", stop); err != nil {
		t.Fatal(err)
	}
	freeLimit := filepath.Join(home, ".cache", "panewire", "devin-free-limit.json")
	if _, err := os.Stat(freeLimit); !os.IsNotExist(err) {
		t.Fatalf("paid weekly stop created free-limit record: stat err = %v", err)
	}
}
