package panewire

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// hk 10682: a node whose spawn journal fails to open at start retries the open
// until it succeeds, and dials only after it has. Every other start refusal
// still ends Run after one check. Contract: docs/runbooks/node-restart.md,
// "What a start does".

// t10682BlockedJournal returns a journal root that cannot be created while
// blocker is a regular file: the open fails until the test removes blocker.
func t10682BlockedJournal(t *testing.T) (root, blocker string) {
	t.Helper()
	blocker = filepath.Join(t.TempDir(), "state-is-a-file")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(blocker, "spawn"), blocker
}

// t10682NodeClient builds a node client for Run with fake dial, wait and warn
// seams, so the test sees every dial and every wait.
func t10682NodeClient(t *testing.T, config, root string, dial HubDial, wait HubWait, warn func(string)) *HubClient {
	t.Helper()
	client, err := NewHubClient(HubClientConfig{URL: "ws://127.0.0.1:1", MachineID: "machine-a", Token: "node-token", AllowInsecureForTests: true, PingInterval: time.Hour,
		Dial: dial, Wait: wait, Warn: warn, SpawnConfigPath: config, SpawnJournalDir: root, JobsInboxRoot: t.TempDir(),
		sessionCollector:    func(context.Context) ([]HerdrAgentState, error) { return nil, nil },
		hostLoadCollector:   func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, nil },
		hostMemoryCollector: func(context.Context) (*HubHostMemory, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// t10682Run runs Run in its own goroutine and fails the test if it does not
// return. The bound is a failure timeout, not a condition the test waits for.
func t10682Run(t *testing.T, ctx context.Context, client *HubClient) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); client.Run(ctx) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return")
	}
	// A started node's background loops stop on ctx, but one may still reopen
	// the journal after Run returns. Wait until none holds it, so the journal
	// directory's TempDir cleanup does not race a create.
	t.Cleanup(func() {
		eventually(t, 10*time.Second, "node released its spawn journal", func() bool {
			client.spawnJournalMu.Lock()
			defer client.spawnJournalMu.Unlock()
			return client.spawnJournalUsers == 0
		})
	})
}

func TestSpawnJournalStartRetriesOpenUntilItOpensThenDials(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, blocker := t10682BlockedJournal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	var warnings []string
	waits, dials, waitsAtDial := 0, 0, -1
	journalAtDial := false
	wait := func(ctx context.Context, _ time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		waits++
		if waits == 2 {
			// Two tries have failed to open. Unblock the directory now, so the
			// third try opens the journal.
			if err := os.Remove(blocker); err != nil {
				t.Errorf("unblock journal: %v", err)
			}
		}
		return ctx.Err()
	}
	dial := func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		dials++
		waitsAtDial = waits
		_, statErr := os.Stat(filepath.Join(root, "spawn-inbox.sqlite3"))
		journalAtDial = statErr == nil
		cancel()
		return nil, nil, errors.New("test hub is down")
	}
	warn := func(message string) {
		mu.Lock()
		defer mu.Unlock()
		warnings = append(warnings, message)
	}
	client := t10682NodeClient(t, config, root, dial, wait, warn)
	t10682Run(t, ctx, client)

	mu.Lock()
	defer mu.Unlock()
	if dials != 1 {
		t.Fatalf("dials = %d, want one dial after the journal opened", dials)
	}
	if waitsAtDial != 2 || !journalAtDial {
		t.Fatalf("dialled after %d waits with journal present=%v; want the journal opened after the second wait", waitsAtDial, journalAtDial)
	}
	// Run's own goroutines may warn about other things; only the start refusal counts.
	var refusals []string
	for _, message := range warnings {
		if strings.HasPrefix(message, "node startup refused") {
			refusals = append(refusals, message)
		}
	}
	if len(refusals) != 1 || !strings.HasPrefix(refusals[0], "node startup refused: spawn journal unavailable: ") || !strings.HasSuffix(refusals[0], "; retrying") {
		t.Fatalf("startup WARNs = %q, want one first-failure WARN ending in ; retrying", refusals)
	}
}

// A journal that never opens returns when its context is canceled, and the
// node has not dialled.
func TestSpawnJournalStartNeverOpensReturnsOnCancelWithoutDial(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, _ := t10682BlockedJournal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits, dials := 0, 0
	wait := func(ctx context.Context, _ time.Duration) error {
		waits++
		if waits == 3 {
			cancel()
		}
		return ctx.Err()
	}
	dial := func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
		dials++
		return nil, nil, errors.New("must not dial")
	}
	client := t10682NodeClient(t, config, root, dial, wait, func(string) {})
	t10682Run(t, ctx, client)
	if dials != 0 || waits != 3 {
		t.Fatalf("dials=%d waits=%d; want no dial and Run stopped after the third wait", dials, waits)
	}
}

// The checks that need a person end startup after one check, with today's
// text: no wait, no dial, and no "; retrying".
func TestSpawnJournalStartFinalRefusalsEndAfterOneCheck(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T) (config, root string)
		want  string
	}{
		{
			name: "retired-runtug-path",
			setup: func(t *testing.T) (string, string) {
				path := filepath.Join(t.TempDir(), "spawn.json")
				if err := os.WriteFile(path, []byte(`{"runtug_path":"/opt/bin/runtug"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				return path, filepath.Join(t.TempDir(), "spawn")
			},
			want: "remove retired runtug_path",
		},
		{
			name: "missing-state-directory",
			setup: func(t *testing.T) (string, string) {
				config := t14SpawnConfig(t, t.TempDir())
				t.Setenv("XDG_STATE_HOME", "relative-state")
				t.Setenv("HOME", "")
				return config, ""
			},
			want: "configure an absolute writable XDG_STATE_HOME for the spawn journal",
		},
		{
			name: "legacy-journal-beside-spawn-json",
			setup: func(t *testing.T) (string, string) {
				config := t14SpawnConfig(t, t.TempDir())
				old, err := openNodeSpawnJournal(filepath.Dir(config))
				if err != nil {
					t.Fatal(err)
				}
				old.db.Close()
				return config, filepath.Join(t.TempDir(), "spawn")
			},
			want: "SQLite backup",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config, root := tc.setup(t)
			waits, dials := 0, 0
			var warnings []string
			client := t10682NodeClient(t, config, root,
				func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
					dials++
					return nil, nil, errors.New("must not dial")
				},
				func(context.Context, time.Duration) error { waits++; return errors.New("must not wait") },
				func(message string) { warnings = append(warnings, message) })
			client.Run(t.Context())
			if waits != 0 || dials != 0 {
				t.Fatalf("waits=%d dials=%d; a refusal that needs a person must end Run at once", waits, dials)
			}
			if len(warnings) != 1 || !strings.HasPrefix(warnings[0], "node startup refused") || !strings.Contains(warnings[0], tc.want) || strings.Contains(warnings[0], "retrying") {
				t.Fatalf("warnings = %q, want one final refusal containing %q", warnings, tc.want)
			}
		})
	}
}

// The waits are 5, 10, 20, 40, then 60 s; the WARN is the first failure, then
// at most one every 10 minutes on the node clock.
func TestSpawnJournalStartBackoffAndWarnThrottle(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, _ := t10682BlockedJournal(t)
	start := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	clock := start
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var delays []time.Duration
	var warnedAt []time.Duration
	client := &HubClient{spawnConfigPath: config, spawnJournalDir: root,
		now: func() time.Time { return clock },
		wait: func(ctx context.Context, d time.Duration) error {
			delays = append(delays, d)
			// Stop at the first wait at or past 20 minutes; the try that reached
			// that point has already run and made its WARN decision.
			if clock.Sub(start) >= 20*time.Minute {
				cancel()
				return ctx.Err()
			}
			clock = clock.Add(d)
			return nil
		},
		warn: func(string) { warnedAt = append(warnedAt, clock.Sub(start)) },
	}
	if client.awaitSpawnJournalAtStart(ctx) {
		t.Fatal("the gate passed with a journal that never opens")
	}
	wantPrefix := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second}
	if len(delays) < len(wantPrefix)+2 || !equalDurations(delays[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("waits = %v, want prefix %v", delays, wantPrefix)
	}
	for _, d := range delays[len(wantPrefix):] {
		if d != time.Minute {
			t.Fatalf("waits after 40 s = %v, want every wait 60 s", delays)
		}
	}
	// Tries land at 0, 5, 15, 35, 75, 135 s, then every minute: the first
	// WARN is at 0, then at 615 s and 1215 s, each at least 10 minutes after
	// the last.
	wantWarn := []time.Duration{0, 615 * time.Second, 1215 * time.Second}
	if !equalDurations(warnedAt, wantWarn) {
		t.Fatalf("WARN at %v, want %v", warnedAt, wantWarn)
	}
}

// A success after failed tries logs one INFO with the tries and the elapsed
// time; a first-try success logs none.
func TestSpawnJournalStartLogsOneInfoAfterRetry(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	start := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	clock := start
	config := t14SpawnConfig(t, t.TempDir())
	root, blocker := t10682BlockedJournal(t)
	tries := 0
	client := &HubClient{spawnConfigPath: config, spawnJournalDir: root,
		now: func() time.Time { return clock },
		wait: func(_ context.Context, d time.Duration) error {
			clock = clock.Add(d)
			if tries++; tries == 2 {
				if err := os.Remove(blocker); err != nil {
					t.Errorf("unblock journal: %v", err)
				}
			}
			return nil
		},
		warn: func(string) {},
	}
	if !client.awaitSpawnJournalAtStart(t.Context()) {
		t.Fatal("the gate did not pass once the journal opened")
	}
	info := logs.String()
	if strings.Count(info, "spawn journal opened after retry") != 1 || !strings.Contains(info, "tries=3") || !strings.Contains(info, "elapsed=15s") {
		t.Fatalf("log after retry = %q, want one INFO with tries=3 and elapsed=15s", info)
	}

	logs.Reset()
	firstTry := &HubClient{spawnConfigPath: config, spawnJournalDir: t.TempDir(), now: func() time.Time { return clock },
		wait: func(context.Context, time.Duration) error { t.Error("waited after a first-try success"); return nil },
		warn: func(string) {},
	}
	if !firstTry.awaitSpawnJournalAtStart(t.Context()) {
		t.Fatal("first-try start refused")
	}
	if strings.Contains(logs.String(), "spawn journal opened after retry") {
		t.Fatalf("first-try success logged a retry INFO: %q", logs.String())
	}
}

// Failed tries leave the journal user count balanced, so a later acquire and
// release open and close the journal as before.
func TestSpawnJournalStartKeepsJournalUsersBalanced(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, blocker := t10682BlockedJournal(t)
	tries := 0
	var client *HubClient
	client = &HubClient{spawnConfigPath: config, spawnJournalDir: root,
		now: time.Now,
		wait: func(context.Context, time.Duration) error {
			if client.spawnJournalUsers != 0 || client.spawnJournal != nil {
				t.Errorf("a failed try left users=%d journal=%v", client.spawnJournalUsers, client.spawnJournal != nil)
			}
			if tries++; tries == 2 {
				if err := os.Remove(blocker); err != nil {
					t.Errorf("unblock journal: %v", err)
				}
			}
			return nil
		},
		warn: func(string) {},
	}
	if !client.awaitSpawnJournalAtStart(t.Context()) {
		t.Fatal("the gate did not pass once the journal opened")
	}
	if client.spawnJournalUsers != 0 || client.spawnJournal != nil {
		t.Fatalf("after the gate users=%d journal=%v; want none held", client.spawnJournalUsers, client.spawnJournal != nil)
	}
	journal, err := client.acquireSpawnJournal()
	if err != nil {
		t.Fatal(err)
	}
	if journal == nil || client.spawnJournalUsers != 1 {
		t.Fatalf("acquire after the gate: users=%d", client.spawnJournalUsers)
	}
	client.releaseSpawnJournal()
	if client.spawnJournalUsers != 0 || client.spawnJournal != nil {
		t.Fatalf("release after the gate left users=%d journal=%v", client.spawnJournalUsers, client.spawnJournal != nil)
	}
}

// After an open has failed, an unreadable spawn.json must not pass the gate:
// spawnStartupError skips the journal when the config does not resolve, so
// only a successful open proves the journal (hk 10682 review).
func TestSpawnJournalStartConfigBreakAfterOpenFailureDoesNotPass(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, _ := t10682BlockedJournal(t)
	waits := 0
	client := &HubClient{spawnConfigPath: config, spawnJournalDir: root,
		now: time.Now,
		wait: func(context.Context, time.Duration) error {
			waits++
			if waits == 1 {
				// The config stops resolving while the journal still cannot open.
				if err := os.WriteFile(config, []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if waits == 4 {
				return errors.New("stop after four tries")
			}
			return nil
		},
		warn: func(string) {},
	}
	if client.awaitSpawnJournalAtStart(t.Context()) {
		t.Fatal("the gate passed with the journal never opened")
	}
	if waits != 4 {
		t.Fatalf("waits = %d, want the gate to keep retrying until the stop", waits)
	}
}

// The same config break is fine once the journal opens: the gate passes with
// the journal present and no user held.
func TestSpawnJournalStartConfigBreakThenJournalOpensPasses(t *testing.T) {
	config := t14SpawnConfig(t, t.TempDir())
	root, blocker := t10682BlockedJournal(t)
	waits := 0
	client := &HubClient{spawnConfigPath: config, spawnJournalDir: root,
		now: time.Now,
		wait: func(context.Context, time.Duration) error {
			waits++
			switch waits {
			case 1:
				if err := os.WriteFile(config, []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			case 2:
				if err := os.Remove(blocker); err != nil {
					t.Errorf("unblock journal: %v", err)
				}
			}
			return nil
		},
		warn: func(string) {},
	}
	if !client.awaitSpawnJournalAtStart(t.Context()) {
		t.Fatal("the gate did not pass once the journal opened")
	}
	if _, err := os.Stat(filepath.Join(root, "spawn-inbox.sqlite3")); err != nil {
		t.Fatalf("the gate passed without the journal file: %v", err)
	}
	if client.spawnJournalUsers != 0 || client.spawnJournal != nil {
		t.Fatalf("after the gate users=%d journal=%v; want none held", client.spawnJournalUsers, client.spawnJournal != nil)
	}
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
