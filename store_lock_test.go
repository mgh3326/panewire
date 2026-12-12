package panewire

import (
	"context"
	"log/slog"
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

func lockStoreForHeldTest(mu *storeMutex)    { mu.Lock() }
func holdStoreForMonitorTest(mu *storeMutex) { mu.Lock() }

func TestStoreMutexHeldReportsHolder(t *testing.T) {
	var mu storeMutex
	if holder, since, ok := mu.Held(); ok || holder != "" || !since.IsZero() {
		t.Fatalf("free mutex Held() = (%q, %v, %v), want empty", holder, since, ok)
	}

	before := time.Now()
	lockStoreForHeldTest(&mu)
	holder, since, ok := mu.Held()
	if !ok {
		t.Fatal("Held() reported a locked mutex as free")
	}
	if !strings.Contains(holder, "lockStoreForHeldTest") {
		t.Errorf("holder = %q, want function containing lockStoreForHeldTest", holder)
	}
	if delta := time.Since(since); since.Before(before) || delta > time.Second {
		t.Errorf("since = %v, outside one second of now (age %v)", since, delta)
	}
	mu.Unlock()
	if holder, since, ok := mu.Held(); ok || holder != "" || !since.IsZero() {
		t.Fatalf("unlocked mutex Held() = (%q, %v, %v), want empty", holder, since, ok)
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
		daemon.runStoreLockMonitor(ctx, 10*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()

	holdStoreForMonitorTest(&store.mu)
	// This 300 ms wait paces the fixture so both the first warning and the
	// 200 ms re-warning occur before the lock is released.
	timer := time.NewTimer(300 * time.Millisecond)
	<-timer.C
	store.mu.Unlock()

	eventually(t, time.Second, "store lock release log", func() bool {
		for _, record := range capture.snapshot() {
			if record.Message == "store lock released" {
				return true
			}
		}
		return false
	})

	var warnings, releases int
	for _, record := range capture.snapshot() {
		switch record.Message {
		case "store lock held":
			warnings++
			if record.Level != slog.LevelWarn {
				t.Errorf("warning level = %v, want WARN", record.Level)
			}
			var holder string
			heldFor := false
			record.Attrs(func(attr slog.Attr) bool {
				switch attr.Key {
				case "holder":
					holder = attr.Value.String()
				case "held_for":
					heldFor = true
				}
				return true
			})
			if !strings.Contains(holder, "holdStoreForMonitorTest") {
				t.Errorf("warning holder = %q", holder)
			}
			if !heldFor {
				t.Error("warning is missing held_for")
			}
		case "store lock released":
			releases++
			if record.Level != slog.LevelInfo {
				t.Errorf("release level = %v, want INFO", record.Level)
			}
			heldFor := false
			record.Attrs(func(attr slog.Attr) bool {
				if attr.Key == "held_for" {
					heldFor = true
				}
				return true
			})
			if !heldFor {
				t.Error("release is missing held_for")
			}
		}
	}
	if warnings != 2 {
		t.Errorf("store lock held warnings = %d, want 2", warnings)
	}
	if releases != 1 {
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
