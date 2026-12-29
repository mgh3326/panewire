package panewire

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 11787: the node tells the owner lane after a TTL pass that ran, holding
// none of the pass's locks, also in an hour that writes no kept listing.

// toldNodeRunner answers herdr as ttlNodeHerdr does and records each emit.
type toldNodeRunner struct{ emit func() fleet.Result }

func (r toldNodeRunner) Run(ctx context.Context, c fleet.Command) fleet.Result {
	if c.Name == "panewire" {
		return r.emit()
	}
	return ttlNodeHerdr{}.Run(ctx, c)
}

func TestNodeJobDirToldAfterThePassInAnyHour(t *testing.T) {
	app, dir, _ := ttlNodeApp(t)
	app.Config.Reap = map[string]any{"job_dir_ttl": "72h"}
	clock := &listingClock{now: ttlNodeClock()}
	app.Now = clock.Now
	model := filepath.Join(dir, "model.zip")
	if err := os.WriteFile(model, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, path := range []string{model, dir} {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	client := newTaskPaneSweepClient(t, time.Minute)
	client.now = clock.Now
	writes, sends := 0, 0
	client.jobDirListing.put = func(context.Context, string, string, string, string) error { writes++; return nil }
	app.Runner = toldNodeRunner{emit: func() fleet.Result {
		sends++
		if client.nodeCommandMu.TryLock() {
			client.nodeCommandMu.Unlock()
		} else {
			t.Error("the node's one-acting-command lock is held while the notice is sent")
		}
		if unlock, err := fleet.TryLockJobOperation(dir); err != nil {
			t.Errorf("the job's operation lock is not free while the notice is sent: %v", err)
		} else {
			unlock()
		}
		if sends == 1 {
			return fleet.Result{Code: 1, Err: "no inbox"}
		}
		return fleet.Result{}
	}}
	expiry := &fleet.JobDirTTL{}
	record := filepath.Join(filepath.Dir(app.Jobs), "job-dir-told", "j1.json")
	for hour := range 3 {
		clock.now = ttlNodeClock().Add(time.Duration(hour) * time.Hour)
		listing := client.expireJobDirs(context.Background(), app, expiry)
		if listing == nil {
			t.Fatalf("hour %d: no listing", hour)
		}
		client.reportJobDirPass(context.Background(), app, expiry, *listing)
		if _, err := os.Stat(record); (err == nil) != (hour > 0) {
			t.Fatalf("hour %d: record %v", hour, err)
		}
	}
	if writes != 1 || sends != 2 {
		t.Fatalf("listing writes %d, sends %d; want 1 and 2", writes, sends)
	}
}
