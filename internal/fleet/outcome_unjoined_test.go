package fleet

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSweepOutcomeWithoutJoinedPR(t *testing.T) {
	for _, finalPR := range []string{"merged", "closed", ""} {
		name := finalPR
		if name == "" {
			name = "no PR"
		}
		t.Run(name, func(t *testing.T) {
			fake := &hkBenchFake{}
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)
			f := newPaneSweepFixture(t)
			f.a.BenchStore = &BenchStore{hk: &hkQuota{base: srv.URL, token: "test-token", now: f.a.Now}, now: f.a.Now}
			f.job("j", "implementer", "42")
			putEvent(t, f.a, "j", "job.revoked", map[string]any{})
			f.tasks["42"] = "in_progress"
			if finalPR != "" {
				f.prChanges["42"] = []PRChange{{Number: 9, State: "open", Head: "head-9"}}
			}

			f.at(0)
			f.at(11)
			if len(f.closed()) != 1 || f.reaped("j") == nil {
				t.Fatalf("job was not swept: %v", f.info)
			}
			if finalPR != "" {
				if len(fake.reps) != 0 || !strings.Contains(strings.Join(f.info, "\n"), "failure rep deferred") {
					t.Fatalf("open task PR should visibly defer the failure: rows=%v, log=%v", fake.reps, f.info)
				}
				f.prChanges["42"][0].State = finalPR
				f.at(12)
				if finalPR == "merged" {
					if len(fake.reps) != 0 || !f.sweeper.settledFailures["j"] {
						t.Fatalf("merged task PR should settle without a panewire row: %v", fake.reps)
					}
					return
				}
			}
			f.at(13)
			if len(fake.reps) != 1 || fake.reps[0]["completed"] != float64(0) ||
				!strings.Contains(fake.reps[0]["notes"].(string), `"ended":"reaped"`) {
				t.Fatalf("want exactly one reaped row, got %v", fake.reps)
			}
		})
	}
}

func TestDeferredFailureUsesLateJoinedPR(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	putEvent(t, f.a, "j", "job.escalate", map[string]any{})
	f.at(0)
	if len(fake.reps) != 0 {
		t.Fatalf("open task PR wrote a failure: %v", fake.reps)
	}

	putEvent(t, f.a, "j", "job.joined", map[string]any{"pr": "https://github.com/mgh3326/panewire/pull/10"})
	f.prChanges["42"] = []PRChange{{Number: 9, State: "merged"}, {Number: 10, State: "closed"}}
	f.at(1)
	if len(fake.reps) != 1 || !strings.Contains(fake.reps[0]["notes"].(string), `"ended":"escalated"`) {
		t.Fatalf("late joined PR closed unmerged, want one escalated row: %v", fake.reps)
	}
}

func TestDeferredFailureSurvivesRestartWithoutJobDir(t *testing.T) {
	for _, state := range []string{"closed", "merged"} {
		t.Run(state, func(t *testing.T) {
			f, fake := deferredFailureFixture(t)
			putEvent(t, f.a, "j", "job.revoked", map[string]any{})
			f.at(0)
			f.at(11)
			if f.reaped("j") == nil || len(fake.reps) != 0 {
				t.Fatalf("job should be reaped with an open PR and no failure row: %v", fake.reps)
			}
			if err := os.RemoveAll(filepath.Join(f.a.Jobs, "j")); err != nil {
				t.Fatal(err)
			}

			f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
			f.at(12)
			if len(fake.reps) != 0 {
				t.Fatalf("restart wrote a failure while the PR was open: %v", fake.reps)
			}
			f.prChanges["42"][0].State = state
			f.at(13)
			// Replaying from disk twice must neither duplicate the reaped rep nor
			// turn a merged PR into a failure.
			f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
			f.at(14)
			f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
			f.at(15)
			if state == "merged" {
				if len(fake.repBodies) != 0 || len(fake.reps) != 0 {
					t.Fatalf("merged PR should resolve without a failure rep: %v", fake.repBodies)
				}
				return
			}
			if len(fake.repBodies) != 1 || len(fake.reps) != 1 || !strings.Contains(fake.reps[0]["notes"].(string), `"ended":"reaped"`) {
				t.Fatalf("closed PR after restart should have one reaped write: %v", fake.repBodies)
			}
		})
	}
}

func TestDeferredFailureUnreadablePRFallsBackAfterBound(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	f.sweeper.PR = func(context.Context, string) ([]PRChange, error) {
		return nil, errors.New("PR state unavailable")
	}
	putEvent(t, f.a, "j", "job.revoked", map[string]any{})
	f.at(0)
	f.at(11)
	if len(fake.reps) != 0 {
		t.Fatalf("unreadable PR should initially defer the failure: %v", fake.reps)
	}
	f.now = f.now.Add(pendingFailureUnknownAge)
	f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
	if err := f.sweeper.Pass(t.Context(), f.a); err != nil {
		t.Fatal(err)
	}
	if len(fake.reps) != 1 || !strings.Contains(fake.reps[0]["notes"].(string), `"ended":"reaped"`) {
		t.Fatalf("unreadable PR past the bound should write one reaped rep: %v", fake.reps)
	}
}

func deferredFailureFixture(t *testing.T) (*paneSweepFixture, *hkBenchFake) {
	t.Helper()
	fake := &hkBenchFake{}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	f := newPaneSweepFixture(t)
	f.a.BenchStore = &BenchStore{hk: &hkQuota{base: srv.URL, token: "test-token", now: f.a.Now}, now: f.a.Now}
	f.job("j", "implementer", "42")
	f.tasks["42"] = "in_progress"
	f.prChanges["42"] = []PRChange{{Number: 9, State: "open"}}
	return f, fake
}
