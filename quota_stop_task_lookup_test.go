package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestQuotaStopTaskLookupByIDIgnoresFullTaskList(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	// The list is deliberately beyond the old limit. The manager must use the
	// task id in the job receipt and never inspect this page.
	rows := make([]string, quotaStopTaskLimit+1)
	for i := range rows {
		rows[i] = `{"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}`
	}
	list := `{"tasks":[` + strings.Join(rows, ",") + `]}`
	lookedUp := ""
	rig.q.hk.task = func(_ context.Context, id string) ([]byte, error) {
		lookedUp = id
		return []byte(`{"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}`), nil
	}
	rig.q.hk.tasks = func(context.Context, int64) ([]byte, error) { return []byte(list), nil }
	rig.run()
	if lookedUp != "42" {
		t.Fatalf("task lookup id=%q, want 42", lookedUp)
	}
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected", decision, reason)
	}
}

func TestQuotaStopTaskLookupFindsTaskPastFirstPage(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	for _, name := range []string{"00001-job.claimed.json", "00002-job.spawned.json"} {
		path := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", name)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.ReplaceAll(string(b), `,"task_id":"42"`, "")
		if err := os.WriteFile(path, []byte(updated), 0600); err != nil {
			t.Fatal(err)
		}
	}

	rows := make([]string, quotaStopTaskLimit+1)
	for i := range rows {
		job := fmt.Sprintf("other-%d", i)
		if i == quotaStopTaskLimit {
			job = "job-active"
		}
		rows[i] = fmt.Sprintf(`{"id":%d,"priority":3,"expected":"4h","refs":{"job_id":%q}}`, i+1, job)
	}
	rig.q.hk.tasks = func(_ context.Context, afterID int64) ([]byte, error) {
		start := int(afterID)
		end := min(start+quotaStopTaskLimit, len(rows))
		return []byte(`{"tasks":[` + strings.Join(rows[start:end], ",") + `]}`), nil
	}

	rig.run()
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected for task after the first page", decision, reason)
	}
}

func TestQuotaStopTaskLookupDoesNotReusePageDecodeState(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rows := make([]string, quotaStopTaskLimit)
	for i := range rows {
		job := fmt.Sprintf("other-%d", i)
		if i == 0 {
			job = "job-active"
		}
		rows[i] = fmt.Sprintf(`{"id":%d,"priority":3,"expected":"4h","refs":{"job_id":%q}}`, i+1, job)
	}
	rig.q.hk.tasks = func(_ context.Context, afterID int64) ([]byte, error) {
		if afterID == 0 {
			return []byte(`{"tasks":[` + strings.Join(rows, ",") + `]}`), nil
		}
		return []byte(`{"tasks":[{"id":1001,"priority":3}]}`), nil
	}
	priority, expected, ok := rig.q.task(context.Background(), HubActiveJob{JobID: "job-active"}, "", "")
	if !ok || priority != 3 || expected != 4*time.Hour {
		t.Fatalf("task priority=%d expected=%v ok=%t, want the unique match from page one", priority, expected, ok)
	}
}

func TestQuotaStopTaskLookupCursorUsesExactTaskID(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rows := make([]string, quotaStopTaskLimit)
	for i := 0; i < quotaStopTaskLimit-1; i++ {
		rows[i] = fmt.Sprintf(`{"id":%d,"priority":3,"refs":{"job_id":"other"}}`, i+1)
	}
	rows[quotaStopTaskLimit-1] = `{"id":1000000,"priority":3,"refs":{"job_id":"other"}}`
	rig.q.hk.tasks = func(_ context.Context, afterID int64) ([]byte, error) {
		if afterID == 0 {
			return []byte(`{"tasks":[` + strings.Join(rows, ",") + `]}`), nil
		}
		return []byte(`{"tasks":[{"id":1000001,"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}]}`), nil
	}
	priority, expected, ok := rig.q.task(context.Background(), HubActiveJob{JobID: "job-active"}, "", "")
	if !ok || priority != 3 || expected != 4*time.Hour {
		t.Fatalf("task priority=%d expected=%v ok=%t, want the unique match after task id 1,000,000", priority, expected, ok)
	}
}

func TestQuotaStopTaskLookupMissingTaskHandsOver(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.hk.task = func(context.Context, string) ([]byte, error) { return nil, fmt.Errorf("not_found") }
	rig.run()
	if decision, reason := rig.decision(t); decision != "handover" || reason != "task_unavailable" {
		t.Fatalf("decision=%s reason=%s, want handover task_unavailable", decision, reason)
	}
}

func TestQuotaStopTaskLookupMissingMatchReportsReason(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	for _, name := range []string{"00001-job.claimed.json", "00002-job.spawned.json"} {
		path := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", name)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.ReplaceAll(string(b), `,"task_id":"42"`, "")
		if err := os.WriteFile(path, []byte(updated), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rig.q.hk.tasks = func(context.Context, int64) ([]byte, error) {
		return []byte(`{"tasks":[]}`), nil
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "handover" || reason != "task_unavailable" {
		t.Fatalf("decision=%s reason=%s, want handover task_unavailable", decision, reason)
	}
	if !strings.Contains(rig.logs.String(), "error=no_matching_task") {
		t.Fatalf("lookup warnings=%q, want the no_matching_task reason", rig.logs.String())
	}
}

func TestQuotaStopTaskLookupPreservesFoundTaskDecision(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.run()
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want base decision wait reset_within_expected", decision, reason)
	}
	if rig.sends != 1 || len(rig.announce) != 0 {
		t.Fatalf("sends=%d announced=%d, want one resume and no hand-over", rig.sends, len(rig.announce))
	}
}

func TestQuotaStopTaskLookupAcceptsStringPriority(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.hk.task = func(context.Context, string) ([]byte, error) {
		return []byte(`{"priority":"3","expected":"4h","refs":{"job_id":"job-active"}}`), nil
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected", decision, reason)
	}
}

func TestQuotaStopTaskLookupRejectsInvalidPriority(t *testing.T) {
	for name, answer := range map[string]string{
		"unparseable string": `{"priority":"urgent","expected":"4h","refs":{"job_id":"job-active"}}`,
		"non-integer number": `{"priority":1.5,"expected":"4h","refs":{"job_id":"job-active"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
			rig.q.hk.task = func(context.Context, string) ([]byte, error) { return []byte(answer), nil }
			rig.run()
			if decision, reason := rig.decision(t); decision != "handover" || reason != "task_unavailable" {
				t.Fatalf("decision=%s reason=%s, want handover task_unavailable", decision, reason)
			}
		})
	}
}

func TestQuotaStopTaskListAcceptsStringPriorityWithoutReceiptID(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":"3","expected":"4h","refs":{"job_id":"job-active"}}]}`)
	for _, name := range []string{"00001-job.claimed.json", "00002-job.spawned.json"} {
		path := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", name)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.ReplaceAll(string(b), `,"task_id":"42"`, "")
		if err := os.WriteFile(path, []byte(updated), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected", decision, reason)
	}
}

func TestQuotaStopTaskListIgnoresUnrelatedInvalidPriority(t *testing.T) {
	answer := `{"tasks":[{"priority":"urgent","refs":{"job_id":"other-job"}},{"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}]}`
	rig := newRoleStopRig(t, "implementer", time.Hour, answer)
	for _, name := range []string{"00001-job.claimed.json", "00002-job.spawned.json"} {
		path := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", name)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.ReplaceAll(string(b), `,"task_id":"42"`, "")
		if err := os.WriteFile(path, []byte(updated), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected", decision, reason)
	}
}

// A review of a pull request with no worker job has an hk task that names no
// job, and its claim inherited none (hk 11984). The manager judges it by the
// reviewer's rule; every other unbound task is still task_unavailable. Each row
// goes through the pane observation, so the role, the task id and the inherited
// job come from the job's own events.
func TestQuotaStopTaskLookupReviewerOfATaskWithoutAJob(t *testing.T) {
	const (
		unbound     = `{"tasks":[{"priority":3,"expected":"4h","refs":{}}]}`
		unavailable = "handover task_unavailable"
		passed      = "passed"
		later       = "testdata/quota-stop/devin-reset-2h.txt"
	)
	passedScreen := filepath.Join(t.TempDir(), "devin-reset-passed.txt")
	if err := os.WriteFile(passedScreen, []byte("Reached free model rate limit · reset in 0 seconds (at 00:00 UTC)\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		role, screen, task, inherited string
		taskErr                       error
		want                          string
	}{
		"reset passed":                 {role: "reviewer", screen: passed, task: unbound, want: "wait reset_passed"},
		"reset beyond reviewer_wait":   {role: "reviewer", screen: later, task: unbound, want: "handover reset_beyond_reviewer_wait"},
		"urgent beyond urgent_wait":    {role: "reviewer", screen: later, task: `{"tasks":[{"priority":1,"expected":"4h","refs":{}}]}`, want: "handover urgent"},
		"past the task's expected":     {role: "reviewer", screen: "testdata/quota-stop/devin-reset-2min.txt", task: `{"tasks":[{"priority":3,"expected":"30m","refs":{}}]}`, want: "handover reset_past_review_deadline"},
		"empty job_id":                 {role: "reviewer", screen: passed, task: `{"tasks":[{"priority":3,"refs":{"job_id":""}}]}`, want: "wait reset_passed"},
		"implementer":                  {role: "implementer", screen: passed, task: unbound, want: unavailable},
		"task names another job":       {role: "reviewer", screen: passed, task: `{"tasks":[{"priority":3,"refs":{"job_id":"job-other"}}]}`, want: unavailable},
		"inherited, task without job":  {role: "reviewer", screen: passed, task: unbound, inherited: "builder-job", want: unavailable},
		"inherited, task of other job": {role: "reviewer", screen: passed, task: `{"tasks":[{"priority":3,"refs":{"job_id":"job-other"}}]}`, inherited: "builder-job", want: unavailable},
		"task read fails":              {role: "reviewer", screen: passed, task: unbound, taskErr: errors.New("hk down"), want: unavailable},
		"task not readable":            {role: "reviewer", screen: passed, task: `{"tasks":["not a task"]}`, want: unavailable},
		"invalid priority":             {role: "reviewer", screen: passed, task: `{"tasks":[{"priority":"urgent","refs":{}}]}`, want: unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			screen := tc.screen
			if screen == passed {
				screen = passedScreen
			}
			rig := newRoleStopRigScreen(t, tc.role, time.Hour, tc.task, screen, "")
			rig.q.hk = quotaStopHKFixture(quotaPolicyAnswer(quotaMaxWaitDoc("urgent_wait: 2m")), tc.task, nil)
			if tc.taskErr != nil {
				rig.q.hk.task = func(context.Context, string) ([]byte, error) { return nil, tc.taskErr }
			}
			// Only the decision is under test: no watcher is started or answers.
			rig.q.wait = quotaWaitLink{
				request: func(context.Context, string, string, string, quotastop.Stop, time.Time) (bool, error) {
					return true, nil
				},
				adopted: func(string, string, time.Time) (time.Time, error) { return time.Time{}, errors.New("no ack") },
				live:    func(string) bool { return false },
				keep:    func(context.Context, string, string) error { return nil },
			}
			if tc.inherited != "" {
				claim := `{"kind":"job.claimed","type":"job.claimed","created_at":"` + rig.now.Add(-time.Hour).Format(time.RFC3339) + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","task_id":"42","task_inherited_from":"` + tc.inherited + `","epoch":1}`
				if err := os.WriteFile(filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", "00001-job.claimed.json"), []byte(claim), 0600); err != nil {
					t.Fatal(err)
				}
			}
			(&waitRig{roleStopRig: rig}).decide()
			if d, reason := rig.decision(t); d+" "+reason != tc.want {
				t.Fatalf("decision=%s reason=%s, want %s", d, reason, tc.want)
			}
		})
	}
}
