package panewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 10937: the node writes the job dir listing to ops/job-dirs/<machine> once
// per 24 h on its own clock, after the TTL pass has returned, holding none of
// the pass's locks; a failed write changes nothing the pass did. The jobs root
// is under t.TempDir() (ttlNodeApp), and no test writes to the real hk: every
// test replaces the listing writer.

// ttlNodeClock is the instant ttlNodeApp's pass runs at: its job dir is 73 h
// old then, so the first pass deletes it.
func ttlNodeClock() time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(73 * time.Hour)
}

// listingClock is the injected clock of one test; the client and the pass's
// app read it.
type listingClock struct{ now time.Time }

func (c *listingClock) Now() time.Time { return c.now }

// captureListingLogs routes the default slog logger to a buffer for one test.
func captureListingLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestNodeJobDirListingWritesOncePerDayOnItsClock(t *testing.T) {
	app, _, _ := ttlNodeApp(t)
	app.Config.Reap = map[string]any{"job_dir_ttl": "72h"}
	clock := &listingClock{now: ttlNodeClock()}
	base := clock.now
	app.Now = clock.Now
	client := newTaskPaneSweepClient(t, time.Minute)
	client.now = clock.Now
	var writes []time.Time
	client.jobDirListing.put = func(_ context.Context, key, kind, job, body string) error {
		if key != "ops/job-dirs/node-a" || kind != "note" || job != "" || !strings.HasPrefix(body, `{"v":1,`) {
			t.Errorf("write key=%q kind=%q job=%q body=%.40q", key, kind, job, body)
		}
		writes = append(writes, clock.now)
		return nil
	}
	for hour := 0; hour <= 48; hour++ {
		clock.now = base.Add(time.Duration(hour) * time.Hour)
		before := len(writes)
		listing := client.expireJobDirs(context.Background(), app, &fleet.JobDirTTL{})
		if listing == nil {
			t.Fatalf("hour %d: the pass ran but gave no listing", hour)
		}
		if len(writes) != before {
			t.Fatalf("hour %d: the pass itself wrote a listing", hour)
		}
		client.writeJobDirListing(context.Background(), *listing)
	}
	if want := []time.Time{base, base.Add(24 * time.Hour), base.Add(48 * time.Hour)}; fmt.Sprint(writes) != fmt.Sprint(want) {
		t.Fatalf("writes at %v, want %v: the first pass, then every 24 h", writes, want)
	}
}

func TestNodeJobDirListingFailedWriteWarnsOncePerStreakAndRetries(t *testing.T) {
	logs := captureListingLogs(t)
	app, _, state := ttlNodeApp(t)
	app.Config.Reap = map[string]any{"job_dir_ttl": "72h"}
	clock := &listingClock{now: ttlNodeClock()}
	base := clock.now
	app.Now = clock.Now
	client := newTaskPaneSweepClient(t, time.Minute)
	client.now = clock.Now
	// Attempts at hours 0, 1, 2 (ok), 26 and 27 (ok): two failure streaks.
	fail := map[int]bool{0: true, 1: true, 26: true}
	var attempts []int
	client.jobDirListing.put = func(context.Context, string, string, string, string) error {
		hour := int(clock.now.Sub(base) / time.Hour)
		attempts = append(attempts, hour)
		if fail[hour] {
			return errors.New("hk refused the write")
		}
		return nil
	}
	for hour := 0; hour <= 27; hour++ {
		clock.now = base.Add(time.Duration(hour) * time.Hour)
		listing := client.expireJobDirs(context.Background(), app, &fleet.JobDirTTL{})
		if listing == nil {
			t.Fatalf("hour %d: a failed write stopped the pass from giving its listing", hour)
		}
		client.writeJobDirListing(context.Background(), *listing)
	}
	if fmt.Sprint(attempts) != "[0 1 2 26 27]" {
		t.Fatalf("write attempts at hours %v, want [0 1 2 26 27]: a failed write is tried again after the next pass", attempts)
	}
	if n := strings.Count(logs.String(), "job dir listing write failed"); n != 2 {
		t.Fatalf("WARN lines = %d, want one per failure streak (2):\n%s", n, logs)
	}
	if !strings.Contains(logs.String(), "reason=") || strings.Contains(logs.String(), "hk refused") {
		t.Fatalf("the WARN names its reason kind only, never the error text: %s", logs)
	}
	// The pass itself is what it was without a listing: the first pass deletes
	// j1 and records one expiry.
	if events := fleetEvents(t, state); len(events) != 1 || events[0].Kind != "job_dir_expired" {
		t.Fatalf("fleet events = %+v, want the one expiry of the first pass", events)
	}
}

func TestNodeJobDirListingWriteHoldsNoLock(t *testing.T) {
	app, _, _ := ttlNodeApp(t)
	app.Config.Reap = map[string]any{"job_dir_ttl": "72h"}
	client := newTaskPaneSweepClient(t, time.Minute)
	checked := false
	client.jobDirListing.put = func(context.Context, string, string, string, string) error {
		checked = true
		if client.nodeCommandMu.TryLock() {
			client.nodeCommandMu.Unlock()
		} else {
			t.Error("the node's one-acting-command lock is held while the listing is written")
		}
		// The job's own dir is gone after its pass, so a free lock reads as an
		// error other than busy; a held one is ErrJobOperationBusy.
		if unlock, err := fleet.TryLockJobOperation(filepath.Join(app.Jobs, "j1")); errors.Is(err, fleet.ErrJobOperationBusy) {
			t.Error("the job's operation lock is held while the listing is written")
		} else if unlock != nil {
			unlock()
		}
		return nil
	}
	listing := client.expireJobDirs(context.Background(), app, &fleet.JobDirTTL{})
	if listing == nil || len(listing.Rows) != 0 || listing.Deleted != 1 {
		t.Fatalf("listing = %+v, want the first pass's one delete and no kept rows", listing)
	}
	client.writeJobDirListing(context.Background(), *listing)
	if !checked {
		t.Fatal("the listing was never written")
	}
}
