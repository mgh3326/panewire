package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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

func TestDeferredFailureUnreadableBoundStartsAfterLegacySnapshotMigration(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	job, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	d := newDeferredFailure(job, "42", "reaped")
	if err := saveDeferredFailure(f.a.Jobs, d); err != nil {
		t.Fatal(err)
	}
	f.now = f.now.Add(pendingFailureUnknownAge)
	f.sweeper.PR = func(context.Context, string) ([]PRChange, error) {
		return nil, errors.New("PR state unavailable")
	}
	f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
	if err := f.sweeper.Pass(t.Context(), f.a); err != nil {
		t.Fatal(err)
	}
	if len(fake.reps) != 0 {
		t.Fatalf("legacy snapshot must get a fresh bounded wait: %v", fake.reps)
	}
	var migrated deferredFailure
	body, err := os.ReadFile(filepath.Join(f.a.Jobs, pendingFailurePrefix+"j"))
	if err != nil || json.Unmarshal(body, &migrated) != nil || migrated.DeferredAt.IsZero() || migrated.UnreadableSince.IsZero() {
		t.Fatalf("legacy snapshot was not migrated with persisted age anchors: %s, err=%v", body, err)
	}
}

func TestDeferredFailureBoundResetsAfterReadablePRState(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	putEvent(t, f.a, "j", "job.escalate", map[string]any{})
	f.at(0)
	f.prErr = errors.New("temporary outage")
	f.at(1)
	f.prErr = nil
	f.at(2) // the open result clears the continuous unreadable interval
	f.prErr = errors.New("temporary outage")
	f.now = time.Date(2026, 4, 1, 12, 2, 0, 0, time.UTC)
	if err := f.sweeper.Pass(t.Context(), f.a); err != nil {
		t.Fatal(err)
	}
	if len(fake.reps) != 0 {
		t.Fatalf("a transient read error after a readable open result should not expire: %v", fake.reps)
	}
}

func TestDeferredFailureUsesOnePRClassification(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	job, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	reads := 0
	f.sweeper.PR = func(context.Context, string) ([]PRChange, error) {
		reads++
		if reads == 1 {
			return []PRChange{{Number: 9, State: "closed"}}, nil
		}
		return nil, errors.New("second read should not occur")
	}
	f.sweeper.attemptFailure(t.Context(), f.a, newDeferredFailure(job, "42", "reaped"))
	if reads != 1 || len(fake.repBodies) != 1 {
		t.Fatalf("reads=%d rep writes=%d, want one classification and one row", reads, len(fake.repBodies))
	}
}

func TestDeferredFailureDoesNotReplaySupersededOrCompletedAttempt(t *testing.T) {
	for _, event := range []string{"job.claim", "job.completed"} {
		t.Run(event, func(t *testing.T) {
			f, fake := deferredFailureFixture(t)
			putEvent(t, f.a, "j", "job.escalate", map[string]any{})
			f.at(0)
			if len(fake.reps) != 0 {
				t.Fatalf("open PR wrote a failure before the ledger changed: %v", fake.reps)
			}
			if event == "job.claim" {
				putEvent(t, f.a, "j", event, map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
			} else {
				putEvent(t, f.a, "j", event, map[string]any{})
			}
			f.prChanges["42"][0].State = "closed"
			f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
			f.at(1)
			if len(fake.reps) != 0 {
				t.Fatalf("stale or completed ledger wrote a failure: %v", fake.reps)
			}
			if _, err := os.Stat(filepath.Join(f.a.Jobs, pendingFailurePrefix+"j")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("stale pending failure remains: %v", err)
			}
		})
	}
}

func TestDeferredFailureRefreshSaveFailureKeepsLedgerFromTTL(t *testing.T) {
	f, _ := deferredFailureFixture(t)
	putEvent(t, f.a, "j", "job.escalate", map[string]any{})
	f.at(0)
	putEvent(t, f.a, "j", "job.joined", map[string]any{"pr": "https://github.com/mgh3326/panewire/pull/10"})
	f.sweeper.saveDeferredFailure = func(string, deferredFailure) error { return errors.New("injected pending write failure") }
	f.at(1)
	root, err := filepath.EvalSymlinks(f.a.Jobs)
	if err != nil {
		t.Fatal(err)
	}
	verdict := (&JobDirTTL{}).decide(t.Context(), f.a, root, "j", jobDirPanes{})
	if verdict.remove || verdict.reason != "failure-refresh-pending" || !f.sweeper.failureSaveBlocked["j"] {
		t.Fatalf("TTL verdict=%+v blocked=%v, want ledger retained for pending refresh", verdict, f.sweeper.failureSaveBlocked)
	}
}

func TestDeferredFailureVisibleRefreshStillKeepsLedgerUntilDurable(t *testing.T) {
	f, _ := deferredFailureFixture(t)
	putEvent(t, f.a, "j", "job.escalate", map[string]any{})
	f.at(0)
	putEvent(t, f.a, "j", "job.joined", map[string]any{"pr": "https://github.com/mgh3326/panewire/pull/10"})
	f.sweeper.saveDeferredFailure = func(jobs string, d deferredFailure) error {
		if err := saveDeferredFailure(jobs, d); err != nil {
			return err
		}
		return errors.New("injected directory sync failure after visible rename")
	}
	f.at(1)
	path := filepath.Join(f.a.Jobs, pendingFailurePrefix+"j")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var visible deferredFailure
	if err := json.Unmarshal(body, &visible); err != nil {
		t.Fatal(err)
	}
	if pr, _ := joinedPR(visible.Job); pr != "https://github.com/mgh3326/panewire/pull/10" {
		t.Fatalf("injected post-rename failure did not expose refreshed snapshot: PR=%q", pr)
	}
	if !pendingFailureRefreshHeld(f.a.Jobs, "j") || !pendingFailureNeedsLedger(f.a, mustLoadJob(t, f.a, "j")) {
		t.Fatal("visible but unsynced refresh must retain its hold and ledger")
	}

	// A fresh sweeper rewrites the snapshot durably before releasing the hold.
	f.sweeper = &TaskPaneSweeper{PR: f.sweeper.PR, TaskState: f.sweeper.TaskState}
	f.at(2)
	if pendingFailureRefreshHeld(f.a.Jobs, "j") {
		t.Fatal("durable retry left the refresh hold behind")
	}
}

func mustLoadJob(t *testing.T, a *App, id string) Job {
	t.Helper()
	j, err := a.job(id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestDeferredFailureSaveFailurePreservesSessionAndTaskEnd(t *testing.T) {
	f, fake := deferredFailureFixture(t)
	f.tasks["42"] = "done"
	latest, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	input := int64(71)
	session := jobSession{
		usage: TokenUsage{Input: &input, Source: "test", Model: "model"}, haveUsage: true,
		skills: SkillUsage{Supported: true, Known: true, Skills: []SkillUse{{Name: "test-skill", Source: "test", Calls: 2}}},
	}
	failSave := true
	f.sweeper.saveDeferredFailure = func(jobs string, d deferredFailure) error {
		if failSave {
			return errors.New("injected pending write failure")
		}
		return saveDeferredFailure(jobs, d)
	}
	// Exercise the retry path itself; the pane has already disappeared after
	// this call, while its captured session and task-derived end must survive.
	f.sweeper.reapSweptPaneHeld(t.Context(), f.a, latest, latest, "42", paneSweepEnd{state: "completed", reason: "task_done", taskState: "done", merged: true}, session, true, f.now)
	record := f.store.record(t, "j")
	usage, ok := record["usage"].(map[string]any)
	if !ok || usage["input_tokens"] != int64(71) || str(record, "state") != "spawned" {
		t.Fatalf("save failure lost session or made the job terminal early: record=%v", record)
	}
	if skills, ok := record["skills"].([]SkillUse); !ok || len(skills) != 1 || skills[0].Name != "test-skill" {
		t.Fatalf("save failure lost skills: %v", record["skills"])
	}
	if f.reaped("j") != nil || len(fake.reps) != 0 {
		t.Fatalf("failed save should leave job unreaped and failure deferred: reaped=%v reps=%v", f.reaped("j"), fake.reps)
	}
	current, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if intent, ok := paneSweepEndIntent(current); !ok || intent.state != "completed" || !intent.merged || intent.taskState != "done" {
		t.Fatalf("failed save lost the persisted task end intent: intent=%+v ok=%t", intent, ok)
	}
	root, err := filepath.EvalSymlinks(f.a.Jobs)
	if err != nil {
		t.Fatal(err)
	}
	if verdict := (&JobDirTTL{}).decide(t.Context(), f.a, root, "j", jobDirPanes{}); verdict.remove {
		t.Fatalf("TTL may delete the ledger while its outcome snapshot is unsaved: %+v", verdict)
	}

	failSave = false
	f.shut["p-j"] = true
	f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		return TaskStatus{}, errors.New("task state unavailable on pane-gone retry")
	}
	latest, err = f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	swept := SweptPane{Job: "j", Pane: "p-j", Reason: SweepPaneGone}
	f.sweeper.paneUnlistedHeld(t.Context(), f.a, latest, "42", swept, "pane_unlisted")
	if f.reaped("j") == nil || str(f.store.record(t, "j"), "state") != "completed" {
		t.Fatalf("retry should preserve the task-derived completed state: reaped=%v record=%v", f.reaped("j"), f.store.record(t, "j"))
	}
}

func TestPaneGoneReplacedJobDoesNotTakeSuccessorTaskEnd(t *testing.T) {
	f, _ := deferredFailureFixture(t)
	putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "successor"})
	f.tasks["42"] = "done"
	latest, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	f.shut["p-j"] = true
	taskReads := 0
	f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		taskReads++
		return TaskStatus{State: "done"}, nil
	}
	f.sweeper.paneUnlistedHeld(t.Context(), f.a, latest, "42", SweptPane{Job: "j", Pane: "p-j"}, "pane_unlisted")
	if taskReads != 0 {
		t.Fatalf("replaced predecessor read successor's task state %d times", taskReads)
	}
	if reaped := f.reaped("j"); reaped == nil || str(reaped, "reason") != "job_replaced" {
		t.Fatalf("reaped=%v, want job_replaced", reaped)
	}
	if state := str(f.store.record(t, "j"), "state"); state == "completed" {
		t.Fatalf("replaced predecessor took successor task end: state=%s", state)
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
