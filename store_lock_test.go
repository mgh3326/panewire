package panewire

import (
	"context"
	"log/slog"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type storeLockLogCapture struct {
	mu      sync.Mutex
	records []slog.Record
}

func (capture *storeLockLogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (capture *storeLockLogCapture) Handle(_ context.Context, record slog.Record) error {
	capture.mu.Lock()
	capture.records = append(capture.records, record.Clone())
	capture.mu.Unlock()
	return nil
}

func (capture *storeLockLogCapture) WithAttrs([]slog.Attr) slog.Handler { return capture }
func (capture *storeLockLogCapture) WithGroup(string) slog.Handler      { return capture }

func (capture *storeLockLogCapture) snapshot() []slog.Record {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return append([]slog.Record(nil), capture.records...)
}

// countStoreLockRecords counts captured records with message at level.
func countStoreLockRecords(capture *storeLockLogCapture, message string, level slog.Level) int {
	count := 0
	for _, record := range capture.snapshot() {
		if record.Message == message && record.Level == level {
			count++
		}
	}
	return count
}

func lockStoreForHeldTest(mu *storeMutex)    { mu.Lock() }
func holdStoreForMonitorTest(mu *storeMutex) { mu.Lock() }

func TestStoreMutexHeldReportsHolder(t *testing.T) {
	var mu storeMutex
	if _, ok := mu.Held(); ok {
		t.Fatal("free mutex Held() reported a holder")
	}

	before := time.Now()
	lockStoreForHeldTest(&mu)
	hold, ok := mu.Held()
	if !ok {
		t.Fatal("Held() reported a locked mutex as free")
	}
	if !strings.Contains(hold.Holder, "lockStoreForHeldTest") {
		t.Errorf("holder = %q, want function containing lockStoreForHeldTest", hold.Holder)
	}
	if hold.Seq == 0 {
		t.Error("Seq = 0, want the acquisition's nonzero sequence number")
	}
	if delta := time.Since(hold.Since); hold.Since.Before(before) || delta > time.Second {
		t.Errorf("since = %v, outside one second of now (age %v)", hold.Since, delta)
	}
	mu.Unlock()
	if _, ok := mu.Held(); ok {
		t.Fatal("unlocked mutex Held() reported a holder")
	}
}

func TestStoreMutexSeqIncreasesAcrossAcquisitions(t *testing.T) {
	var mu storeMutex
	lockStoreForHeldTest(&mu)
	first, _ := mu.Held()
	mu.Unlock()
	lockStoreForHeldTest(&mu)
	second, _ := mu.Held()
	mu.Unlock()
	if second.Seq <= first.Seq {
		t.Fatalf("second acquisition Seq = %d, want greater than first Seq %d", second.Seq, first.Seq)
	}
}

func TestStoreMutexHoldUsesMonotonicClock(t *testing.T) {
	var mu storeMutex
	mu.SetLongHold(10 * time.Millisecond)
	lockStoreForHeldTest(&mu)
	hold, _ := mu.Held()
	if hold.Since.Round(0) == hold.Since {
		t.Fatalf("Since = %v carries no monotonic clock reading", hold.Since)
	}

	lockedAt := time.Now()
	// Simulated latency: the hold must outlast the 10 ms long-hold threshold.
	time.Sleep(30 * time.Millisecond)
	observed := time.Since(lockedAt)
	mu.Unlock()

	release, ok := mu.LastLongRelease()
	if !ok {
		t.Fatal("hold past the long-hold threshold left no release record")
	}
	if release.Seq != hold.Seq {
		t.Errorf("release Seq = %d, want %d", release.Seq, hold.Seq)
	}
	if release.HeldFor < observed || release.HeldFor-observed > 100*time.Millisecond {
		t.Errorf("HeldFor = %v, want at least observed %v and within 100 ms of it", release.HeldFor, observed)
	}
}

func TestStoreLockMonitorWarnsOnceThenRewarnsAndReleases(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	capture := &storeLockLogCapture{}
	daemon := NewDaemon(Config{Store: store, Logger: slog.New(capture)})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		// The 300 ms rewarn gives the test ample room to unlock before a third warning.
		daemon.runStoreLockMonitor(ctx, 10*time.Millisecond, 50*time.Millisecond, 300*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()

	holdStoreForMonitorTest(&store.mu)
	lockedAt := time.Now()
	// Hold until the second warning is captured, so the hold spans a rewarn.
	eventually(t, 2*time.Second, "second store lock held warning", func() bool {
		return countStoreLockRecords(capture, "store lock held", slog.LevelWarn) >= 2
	})
	observed := time.Since(lockedAt)
	store.mu.Unlock()

	eventually(t, 2*time.Second, "store lock release log", func() bool {
		return countStoreLockRecords(capture, "store lock released", slog.LevelInfo) >= 1
	})

	if warnings := countStoreLockRecords(capture, "store lock held", slog.LevelWarn); warnings != 2 {
		t.Errorf("store lock held warnings = %d, want 2", warnings)
	}
	if releases := countStoreLockRecords(capture, "store lock released", slog.LevelInfo); releases != 1 {
		t.Errorf("store lock released records = %d, want 1", releases)
	}
	for _, record := range capture.snapshot() {
		if record.Message != "store lock held" && record.Message != "store lock released" {
			continue
		}
		var holder string
		heldFor, hasHeldFor := 0.0, false
		record.Attrs(func(attr slog.Attr) bool {
			switch attr.Key {
			case "holder":
				holder = attr.Value.String()
			case "held_for":
				heldFor, hasHeldFor = attr.Value.Float64(), true
			}
			return true
		})
		if !strings.Contains(holder, "holdStoreForMonitorTest") {
			t.Errorf("%s holder = %q", record.Message, holder)
		}
		if !hasHeldFor {
			t.Errorf("%s is missing held_for", record.Message)
		}
		if record.Message == "store lock released" && heldFor < math.Round(observed.Seconds()) {
			t.Errorf("release held_for = %v, want at least the observed hold %v", heldFor, observed)
		}
	}
	release, ok := store.mu.LastLongRelease()
	if !ok || release.HeldFor < observed {
		t.Errorf("release record HeldFor = %v (recorded %v), want at least observed hold %v", release.HeldFor, ok, observed)
	}
}

func TestStoreLockMonitorReportsHoldReleasedBetweenPolls(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	capture := &storeLockLogCapture{}
	daemon := NewDaemon(Config{Store: store, Logger: slog.New(capture)})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		daemon.runStoreLockMonitor(ctx, 200*time.Millisecond, 30*time.Millisecond, time.Minute)
	}()
	defer func() {
		cancel()
		<-done
	}()

	if !waitUntil(time.Second, func() bool { return store.mu.longHold.Load() > 0 }) {
		t.Fatal("monitor did not set the long-hold threshold")
	}
	// Fixture pacing: this 250 ms wait lets the 200 ms poll pass before the hold
	// begins, so the 80 ms hold below starts and ends between the 200 ms and
	// 400 ms polls.
	time.Sleep(250 * time.Millisecond)
	holdStoreForMonitorTest(&store.mu)
	// Simulated latency: the hold lasts 80 ms, past the 30 ms warn threshold.
	time.Sleep(80 * time.Millisecond)
	store.mu.Unlock()

	eventually(t, 2*time.Second, "store lock release log", func() bool {
		return countStoreLockRecords(capture, "store lock released", slog.LevelInfo) >= 1
	})

	if warnings := countStoreLockRecords(capture, "store lock held", slog.LevelWarn); warnings != 1 {
		t.Errorf("store lock held warnings = %d, want 1", warnings)
	}
	if releases := countStoreLockRecords(capture, "store lock released", slog.LevelInfo); releases != 1 {
		t.Errorf("store lock released records = %d, want 1", releases)
	}
	release, ok := store.mu.LastLongRelease()
	if !ok {
		t.Fatal("release record missing")
	}
	wantHeldFor := math.Round(release.HeldFor.Seconds())
	for _, record := range capture.snapshot() {
		if record.Message != "store lock held" && record.Message != "store lock released" {
			continue
		}
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "held_for" && attr.Value.Float64() != wantHeldFor {
				t.Errorf("%s held_for = %v, want %v from the release record", record.Message, attr.Value.Float64(), wantHeldFor)
			}
			return true
		})
	}
}

// TestStoreLockMonitorReleaseReadWithHoldReportsOnce sets up the interleaving
// where the monitor first reads a hold as active at the same moment its release
// record is stored (in-package state set directly, since the race cannot be
// paused from outside). The release must be reported once, and the hold must
// not be warned or released again after the mutex is freed.
func TestStoreLockMonitorReleaseReadWithHoldReportsOnce(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	const holder = "holdStoreForMonitorTest"
	store.mu.hold.Store(&storeLockHold{Holder: holder, Since: time.Now().Add(-100 * time.Millisecond), Seq: 1})
	store.mu.lastLong.Store(&storeLockRelease{Holder: holder, Seq: 1, HeldFor: 100 * time.Millisecond})

	capture := &storeLockLogCapture{}
	daemon := NewDaemon(Config{Store: store, Logger: slog.New(capture)})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		daemon.runStoreLockMonitor(ctx, 5*time.Millisecond, 50*time.Millisecond, time.Minute)
	}()
	defer func() {
		cancel()
		<-done
	}()

	eventually(t, 2*time.Second, "store lock release log", func() bool {
		return countStoreLockRecords(capture, "store lock released", slog.LevelInfo) >= 1
	})
	// The mutex is now free, as Unlock leaves it.
	store.mu.hold.Store(nil)
	// Quiet window: proves nothing more is logged once the hold is gone (several polls).
	quietSince := time.Now()
	if !waitUntil(time.Second, func() bool { return time.Since(quietSince) >= 60*time.Millisecond }) {
		t.Fatal("timed out waiting for quiet window")
	}

	if warnings := countStoreLockRecords(capture, "store lock held", slog.LevelWarn); warnings != 1 {
		t.Errorf("store lock held warnings = %d, want 1", warnings)
	}
	if releases := countStoreLockRecords(capture, "store lock released", slog.LevelInfo); releases != 1 {
		t.Errorf("store lock released records = %d, want 1", releases)
	}
}

func TestStoreLockMonitorSilentOnShortHolds(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	capture := &storeLockLogCapture{}
	daemon := NewDaemon(Config{Store: store, Logger: slog.New(capture)})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		daemon.runStoreLockMonitor(ctx, 5*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// Each 5 ms hold is simulated fixture latency and stays below warnAfter.
	for range 20 {
		store.mu.Lock()
		time.Sleep(5 * time.Millisecond)
		store.mu.Unlock()
	}
	quietSince := time.Now()
	if !waitUntil(time.Second, func() bool { return time.Since(quietSince) >= 80*time.Millisecond }) {
		t.Fatal("timed out waiting for short-hold observation window")
	}
	if records := capture.snapshot(); len(records) != 0 {
		t.Fatalf("monitor emitted %d records for short holds", len(records))
	}
}
