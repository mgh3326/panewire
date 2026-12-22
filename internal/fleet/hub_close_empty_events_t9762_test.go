package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// The tests of hk 9762: an events directory listed empty holds no hub close,
// unless the job's close-op journal says otherwise. One test per row of the
// table in docs/node-commands.md, "Hub close protocol".

const (
	t9762Claim  = `{"kind":"job.claim","created_at":"2026-12-01T00:00:00Z","payload":{"owner_lane":"owner"}}`
	t9762Spawn  = `{"kind":"job.spawned","created_at":"2026-12-01T00:00:01Z","payload":{"pane_id":"w1:p1","label":"job-a","herdr_session":"fleet"}}`
	t9762Intent = `{"kind":"job.hub_close_intent","created_at":"2026-12-01T00:00:02Z","payload":{"request_id":"close-1","attempt":"00002-job.spawned.json","pane_id":"w1:p1","label":"job-a","end_reason":"quota_stop pool=devin-free"}}`
)

func t9762Mkdir(t *testing.T, path ...string) string {
	t.Helper()
	dir := filepath.Join(path...)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func t9762Write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func t9762Symlink(t *testing.T, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
}

// t9762Pending asks PendingHubCloseJobs and two passes of one
// HubCloseScanner about a root holding only job "j". All three must agree; it
// returns that answer and the second pass's work.
func t9762Pending(t *testing.T, root string) (bool, HubCloseScanStats) {
	t.Helper()
	full, err := PendingHubCloseJobs(root)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewHubCloseScanner(root)
	var stats HubCloseScanStats
	for pass := 1; pass <= 2; pass++ {
		got, st, err := sc.Pending()
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, full) {
			t.Fatalf("pass %d: scanner pending %v, PendingHubCloseJobs %v", pass, got, full)
		}
		stats = st
	}
	if len(full) != 0 && !slices.Equal(full, []string{"j"}) {
		t.Fatalf("pending %v, want only j", full)
	}
	return len(full) == 1, stats
}

// Row 1: no events directory.
func TestHubCloseNoEventsDirIsNotPending_t9762(t *testing.T) {
	root := t.TempDir()
	t9762Mkdir(t, root, "j")
	pending, st := t9762Pending(t, root)
	if pending || st.Read != 1 || st.Skipped != 0 {
		t.Fatalf("pending=%v stats=%+v; want neither pending nor clean", pending, st)
	}
}

// Row 2: an events directory with no entry, and no close-op entry.
func TestHubCloseEmptyEventsDirIsNeitherPendingNorClean_t9762(t *testing.T) {
	for name, journal := range map[string]func(t *testing.T, job string){
		"no close-ops":    func(*testing.T, string) {},
		"empty close-ops": func(t *testing.T, job string) { t9762Mkdir(t, job, CloseOpDir) },
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			job := filepath.Join(root, "j")
			t9762Mkdir(t, job, "events")
			t9762Write(t, filepath.Join(job, "report.md"), "report")
			t9762Write(t, filepath.Join(job, ".panewire-end.lock"), "")
			journal(t, job)
			pending, st := t9762Pending(t, root)
			if pending {
				t.Fatal("an empty events directory is pending")
			}
			if st.Read != 1 || st.Skipped != 0 {
				t.Fatalf("second pass %+v; want the directory read again", st)
			}
			acks, err := PendingHubCloseAckJobs(root)
			if err != nil || len(acks) != 0 {
				t.Fatalf("PendingHubCloseAckJobs = %v, %v; want none", acks, err)
			}
		})
	}
}

// Row 3: empty events, but the close-op journal holds an entry or cannot be
// listed.
func TestHubCloseEmptyEventsDirWithCloseOpsIsPending_t9762(t *testing.T) {
	for name, journal := range map[string]func(t *testing.T, job string){
		"operation": func(t *testing.T, job string) {
			t9762Write(t, filepath.Join(t9762Mkdir(t, job, CloseOpDir), "close-1.json"), "{}")
		},
		"temporary write": func(t *testing.T, job string) {
			t9762Write(t, filepath.Join(t9762Mkdir(t, job, CloseOpDir), ".tmp-1"), "")
		},
		"not a directory": func(t *testing.T, job string) {
			t9762Write(t, filepath.Join(job, CloseOpDir), "")
		},
		"symlink to an empty directory": func(t *testing.T, job string) {
			t9762Symlink(t, t.TempDir(), filepath.Join(job, CloseOpDir))
		},
		"dangling symlink": func(t *testing.T, job string) {
			t9762Symlink(t, filepath.Join(job, "nowhere"), filepath.Join(job, CloseOpDir))
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			job := filepath.Join(root, "j")
			t9762Mkdir(t, job, "events")
			journal(t, job)
			if pending, _ := t9762Pending(t, root); !pending {
				t.Fatal("not pending")
			}
			acks, err := PendingHubCloseAckJobs(root)
			if err != nil || !slices.Equal(acks, []string{"j"}) {
				t.Fatalf("PendingHubCloseAckJobs = %v, %v; want [j]", acks, err)
			}
		})
	}
}

// Row 4: events holds an entry but yields no event, or cannot be listed.
func TestHubCloseEventsWithoutAReadableEventIsPending_t9762(t *testing.T) {
	entry := func(name, body string) func(*testing.T, string) {
		return func(t *testing.T, job string) {
			t9762Write(t, filepath.Join(t9762Mkdir(t, job, "events"), name), body)
		}
	}
	for name, seed := range map[string]func(t *testing.T, job string){
		"temporary write": entry(".tmp-1.json", t9762Claim),
		"not an event":    entry("note.txt", "note"),
		"malformed event": entry("00001-job.claim.json", "{"),
		"subdirectory":    func(t *testing.T, job string) { t9762Mkdir(t, job, "events", "old") },
		"symlink entry": func(t *testing.T, job string) {
			dir := t9762Mkdir(t, job, "events")
			t9762Symlink(t, filepath.Join(job, "nowhere"), filepath.Join(dir, "00001-job.claim.json"))
		},
		"events is a file": func(t *testing.T, job string) {
			t9762Mkdir(t, job)
			t9762Write(t, filepath.Join(job, "events"), "")
		},
		"events is a symlink": func(t *testing.T, job string) {
			t9762Mkdir(t, job)
			t9762Symlink(t, t.TempDir(), filepath.Join(job, "events"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			seed(t, filepath.Join(root, "j"))
			if pending, _ := t9762Pending(t, root); !pending {
				t.Fatal("not pending")
			}
		})
	}
}

// Row 5: a ledger with events answers from its events, journal or not.
func TestHubCloseLedgerWithEventsIsUnchanged_t9762(t *testing.T) {
	for name, tc := range map[string]struct {
		events  []string
		journal bool
		pending bool
	}{
		"clean":                    {events: []string{t9762Claim, t9762Spawn}},
		"clean with close-op file": {events: []string{t9762Claim, t9762Spawn}, journal: true},
		"open intent":              {events: []string{t9762Claim, t9762Spawn, t9762Intent}, pending: true},
		"placement only":           {events: []string{`{"kind":"job.placement","payload":{}}`}},
		"no claim or receipt":      {events: []string{`{"kind":"job.report","payload":{}}`}, pending: true},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			dir := t9762Mkdir(t, root, "j", "events")
			names := []string{"00001-job.claim.json", "00002-job.spawned.json", "00003-job.hub_close_intent.json"}
			for i, body := range tc.events {
				t9762Write(t, filepath.Join(dir, names[i]), body)
			}
			if tc.journal {
				t9762Write(t, filepath.Join(t9762Mkdir(t, root, "j", CloseOpDir), "close-1.json"), "{}")
			}
			if pending, _ := t9762Pending(t, root); pending != tc.pending {
				t.Fatalf("pending=%v, want %v", pending, tc.pending)
			}
		})
	}
}

// A directory seen empty is not remembered: the close it later receives is
// pending at the next scan.
func TestHubCloseEmptyEventsDirLaterReceivesAnIntent_t9762(t *testing.T) {
	root := t.TempDir()
	dir := t9762Mkdir(t, root, "j", "events")
	sc := NewHubCloseScanner(root)
	if got, _, err := sc.Pending(); err != nil || len(got) != 0 {
		t.Fatalf("empty: pending %v, %v", got, err)
	}
	t9762Write(t, filepath.Join(dir, "00001-job.claim.json"), t9762Claim)
	t9762Write(t, filepath.Join(dir, "00002-job.spawned.json"), t9762Spawn)
	t9762Write(t, filepath.Join(dir, "00003-job.hub_close_intent.json"), t9762Intent)
	got, _, err := sc.Pending()
	if err != nil || !slices.Equal(got, []string{"j"}) {
		t.Fatalf("after the intent: scanner pending %v, %v; want [j]", got, err)
	}
	full, err := PendingHubCloseJobs(root)
	if err != nil || !slices.Equal(full, []string{"j"}) {
		t.Fatalf("after the intent: PendingHubCloseJobs = %v, %v; want [j]", full, err)
	}
}

// An empty-events directory does not fail the recovery of the legacy close
// beside it.
func TestRecoverLegacyCloseOpsPastAnEmptyEventsDir_t9762(t *testing.T) {
	a, _ := hubCloseFixture(t)
	t9762Mkdir(t, a.Jobs, "empty", "events")
	in := liveIntent(t, a)
	recordHubClose(t, a, in)
	writeJobCloseOp(t, a, CloseOp{RequestID: in.RequestID, Attempt: in.Attempt, State: CloseOpRegistered})
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if err := RecoverLegacyCloseOps(context.Background(), a.Jobs, now); err != nil {
		t.Fatal(err)
	}
	op, found, err := a.readJobCloseOp("j", in.RequestID)
	if err != nil || !found || op.State != CloseOpCancelled || op.Released == nil || !op.Released.Equal(now) {
		t.Fatalf("legacy operation %+v found=%v err=%v; want cancelled and released", op, found, err)
	}
}

// A recovery that fails carries the job it failed on, the first of them when
// several do.
func TestRecoverLegacyCloseOpsNamesTheFirstFailingJob_t9762(t *testing.T) {
	root := t.TempDir()
	for _, id := range []string{"bad-a", "bad-b"} {
		t9762Write(t, filepath.Join(t9762Mkdir(t, root, id, "events"), "00001-job.claim.json"), "{")
	}
	err := RecoverLegacyCloseOps(context.Background(), root, time.Now())
	var failed *CloseRecoveryJobError
	if !errors.As(err, &failed) || failed.Job != "bad-a" {
		t.Fatalf("recovery error %v: named %+v, want bad-a", err, failed)
	}
}

// The end of a job whose events directory is empty still fails closed.
func TestEndOfAJobWithAnEmptyEventsDirFailsClosed_t9762(t *testing.T) {
	a := &App{Jobs: t.TempDir()}
	t9762Mkdir(t, a.Jobs, "j", "events")
	if open, readable := hubCloseOpenRead(a, "j"); open || readable {
		t.Fatalf("hubCloseOpenRead = %v,%v; want an unreadable ledger", open, readable)
	}
	if !hubCloseOpenNow(a, "j") {
		t.Fatal("hubCloseOpenNow = false")
	}
	if owned, unlock := a.lockUnlessHubCloseOwnsEnd(context.Background(), "j"); !owned {
		unlock()
		t.Fatal("a generic end took a job with an empty events directory")
	}
}
