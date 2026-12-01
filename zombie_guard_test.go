package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type zombieLogRecord struct {
	Level     string `json:"level"`
	Msg       string `json:"msg"`
	Count     int    `json:"count"`
	Threshold int    `json:"threshold"`
}

func zombieLogRecords(t *testing.T, logs *lockedLogBuffer) []zombieLogRecord {
	t.Helper()
	var records []zombieLogRecord
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var record zombieLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func testZombieGuard(count func() (int, error), clock *time.Time) (*zombieGuard, *lockedLogBuffer) {
	logs := &lockedLogBuffer{}
	guard := newZombieGuard(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	guard.count = count
	guard.now = func() time.Time { return *clock }
	return guard, logs
}

// TestZombieGuardWarnsOncePerIntervalWithTheCount: above the threshold the
// guard logs the count, then stays quiet until the interval has passed (hk 7992).
func TestZombieGuardWarnsOncePerIntervalWithTheCount(t *testing.T) {
	clock := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	count := zombieWarnThreshold + 1
	guard, logs := testZombieGuard(func() (int, error) { return count, nil }, &clock)

	guard.check()
	records := zombieLogRecords(t, logs)
	if len(records) != 1 || records[0].Level != "WARN" || records[0].Count != zombieWarnThreshold+1 || records[0].Threshold != zombieWarnThreshold {
		t.Fatalf("first check logged %+v, want one warning with count %d", records, zombieWarnThreshold+1)
	}

	count = 4779
	clock = clock.Add(zombieWarnInterval - time.Second)
	guard.check()
	if got := len(zombieLogRecords(t, logs)); got != 1 {
		t.Fatalf("a check inside the interval logged again: %d records", got)
	}

	clock = clock.Add(time.Second)
	guard.check()
	records = zombieLogRecords(t, logs)
	if len(records) != 2 || records[1].Count != 4779 {
		t.Fatalf("a check after the interval logged %+v, want a second warning with count 4779", records)
	}
}

// TestZombieGuardIsSilentAtOrBelowTheThreshold: a count at the threshold, a
// count error and a zero count log no warning at all.
func TestZombieGuardIsSilentAtOrBelowTheThreshold(t *testing.T) {
	clock := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	for name, count := range map[string]func() (int, error){
		"zero":         func() (int, error) { return 0, nil },
		"at threshold": func() (int, error) { return zombieWarnThreshold, nil },
		"count error":  func() (int, error) { return 0, errors.New("ps unavailable") },
	} {
		t.Run(name, func(t *testing.T) {
			guard, logs := testZombieGuard(count, &clock)
			for range 3 {
				guard.check()
				clock = clock.Add(zombieWarnInterval)
			}
			for _, record := range zombieLogRecords(t, logs) {
				if record.Level == "WARN" || record.Level == "ERROR" {
					t.Fatalf("logged %+v, want no warning", record)
				}
			}
		})
	}
}

// TestDaemonRunsTheZombieGuard: a started daemon checks on its own, and its
// warning carries the count only.
func TestDaemonRunsTheZombieGuard(t *testing.T) {
	logs := &lockedLogBuffer{}
	d := NewDaemon(Config{
		Store:         NewMemoryStore(t),
		SocketPath:    filepath.Join(r20SocketRoot(t), "d.sock"),
		SchemaCommand: []string{"false"},
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
	})
	d.zombies.count = func() (int, error) { return 77, nil }
	d.zombies.every = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Stop() })
	eventually(t, 10*time.Second, "the daemon's zombie warning", func() bool {
		for _, record := range zombieLogRecords(t, logs) {
			if record.Msg == "daemon has unreaped defunct children" && record.Count == 77 {
				return true
			}
		}
		return false
	})
}
