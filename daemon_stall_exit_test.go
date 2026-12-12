package panewire

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newStoreStallExitTestDaemon(t *testing.T, logger *slog.Logger) *Daemon {
	t.Helper()
	db := filepath.Join(t.TempDir(), "store.sqlite3")
	store, err := OpenStore(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return NewDaemon(Config{DBPath: db, Store: store, Logger: logger})
}

func startStoreStallExitTestWatchdog(t *testing.T, d *Daemon, exit func(int)) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.runStoreStallExit(ctx, 10*time.Millisecond, 50*time.Millisecond, exit)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func holdStoreForStallExitTest(mu *storeMutex, locked, release, done chan struct{}) {
	defer close(done)
	mu.Lock()
	defer mu.Unlock()
	close(locked)
	<-release
}

func TestStoreStallExitDumpsThenExitsOnce(t *testing.T) {
	capture := &storeLockLogCapture{}
	d := newStoreStallExitTestDaemon(t, slog.New(capture))
	locked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go holdStoreForStallExitTest(&d.store.mu, locked, release, done)
	<-locked
	t.Cleanup(func() {
		close(release)
		<-done
	})

	type exitObservation struct {
		code    int
		entries []os.DirEntry
		err     error
	}
	var firstExit atomic.Pointer[exitObservation]
	var calls atomic.Int32
	dumpDir := filepath.Join(filepath.Dir(d.cfg.DBPath), "goroutine-dumps")
	startStoreStallExitTestWatchdog(t, d, func(code int) {
		entries, err := os.ReadDir(dumpDir)
		if calls.Add(1) == 1 {
			firstExit.Store(&exitObservation{code, entries, err})
		}
	})
	eventually(t, 2*time.Second, "stall exit function called", func() bool {
		return firstExit.Load() != nil
	})
	got := firstExit.Load()
	if got.code != 70 {
		t.Errorf("exit code = %d, want 70", got.code)
	}
	if got.err != nil || len(got.entries) != 1 || got.entries[0].IsDir() ||
		!strings.HasPrefix(got.entries[0].Name(), "goroutines-") || !strings.HasSuffix(got.entries[0].Name(), ".txt") {
		t.Errorf("dump directory at exit = %v, %v, want one goroutines-*.txt file", got.entries, got.err)
	}

	const message = "node daemon stalled: store lock held past limit; exiting for restart"
	if count := countStoreLockRecords(capture, message, slog.LevelError); count != 1 {
		t.Errorf("stall ERROR records = %d, want 1", count)
	}
	for _, record := range capture.snapshot() {
		if record.Level != slog.LevelError || record.Message != message {
			continue
		}
		var holder string
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "holder" {
				holder = attr.Value.String()
			}
			return true
		})
		if !strings.Contains(holder, "holdStoreForStallExitTest") {
			t.Errorf("stall ERROR holder = %q, want holdStoreForStallExitTest", holder)
		}
	}

	// Keep the lock held for at least five more polls to prove no further exit happens.
	time.Sleep(60 * time.Millisecond)
	if count := calls.Load(); count != 1 {
		t.Errorf("exit function called %d times, want 1", count)
	}
}

func TestStoreStallExitIgnoresShortHolds(t *testing.T) {
	d := newStoreStallExitTestDaemon(t, nil)
	var calls atomic.Int32
	startStoreStallExitTestWatchdog(t, d, func(int) { calls.Add(1) })
	for range 30 {
		d.store.mu.Lock()
		// Simulate a series of short Store operations.
		time.Sleep(5 * time.Millisecond)
		d.store.mu.Unlock()
	}
	if count := calls.Load(); count != 0 {
		t.Errorf("exit function called %d times during short holds, want 0", count)
	}
}

func TestDaemonStallExitFlag(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	args := []string{"--socket", filepath.Join(root, "s.sock"), "--db", filepath.Join(dbRoot, "store.sqlite3")}
	deps := daemonCLIDeps{SchemaCommand: []string{"false"}}
	for _, tc := range []struct {
		name, value string
		want        time.Duration
	}{
		{name: "default", want: 10 * time.Minute},
		{name: "disabled", value: "0", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := args
			if tc.value != "" {
				flags = append(args, "--stall-exit-after", tc.value)
			}
			d, code, err := newDaemonForCLI(flags, deps)
			if code != ExitOK || err != nil {
				t.Fatalf("newDaemonForCLI = (%d, %v), want success", code, err)
			}
			if got := d.cfg.StoreStallExitAfter; got != tc.want {
				t.Fatalf("StoreStallExitAfter = %s, want %s", got, tc.want)
			}
			if tc.want != 0 {
				return
			}
			exits := make(chan int, 1)
			d.stallExit = func(code int) { exits <- code }
			if err := d.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := d.Stop(); err != nil {
					t.Error(err)
				}
			})
			d.store.mu.Lock()
			defer d.store.mu.Unlock()
			// Hold across the first watchdog poll to prove no exit happens while disabled.
			select {
			case code := <-exits:
				t.Errorf("disabled watchdog called exit(%d)", code)
			case <-time.After(storeLockMonitorPoll + 200*time.Millisecond):
			}
		})
	}
	if _, code, err := newDaemonForCLI(append(args, "--stall-exit-after", "-1s"), deps); code != ExitConditionInvalid || err == nil || !strings.Contains(err.Error(), "--stall-exit-after") {
		t.Errorf("--stall-exit-after -1s = (%d, %v), want invalid condition naming flag", code, err)
	}
}
