package fleet

import (
	"context"
	"strings"
	"testing"
)

func TestCleanedShellStartFaultWritesLostForEligibleSuccessor_hk7381(t *testing.T) {
	app, spawn, runner := unstartedRig(t, "")
	original := runner.Do
	runner.Do = func(command Command) Result {
		if strings.HasPrefix(strings.Join(command.Args, " "), "pane read") {
			return Result{Out: "$ \n" + ompUpdatePrompt + "\n"}
		}
		return original(command)
	}
	spawn.hubSuccessorEligible = true
	safe := false
	app.ObserveRetryable = func(proved bool) { safe = proved }
	err := app.Spawn(context.Background(), spawn)
	if err == nil || !strings.Contains(err.Error(), "SHELL_START_FAULT:") {
		t.Fatalf("spawn error = %v, want a cleaned shell-start fault", err)
	}
	if !app.hubSpawnLost {
		t.Fatalf("cleaned shell-start fault did not report the successor predecessor as lost (retryable cleanup=%v, events=%v, error=%v)", safe, eventKindsOf(t, app, spawn.Job), err)
	}
	record := app.JobStore.(*fakeJobStore).record(t, spawn.Job)
	if record["state"] != "lost" || record["end_reason"] != "launch_fault(shell_start_fault)" {
		t.Fatalf("hk job record = %#v, want lost launch_fault(shell_start_fault)", record)
	}
	for _, event := range eventKindsOf(t, app, spawn.Job) {
		if event == "job.spawn_retryable" {
			t.Fatal("terminal launch fault also recorded a retryable claim")
		}
	}
}

func TestParentJobReviewerSuccessorAcceptsAuthorMetadata_hk7381(t *testing.T) {
	a, s, _, _ := cmdFixture(t)
	putEvent(t, a, "review-parent", "job.claim", map[string]any{"owner_lane": "parent", "task_id": "42", "t_level": "T1", "role": "reviewer", "profile": "cmd-dsflash41"})
	s.Job, s.Label = "review-successor", "review-successor"
	s.Role, s.Task, s.ParentJob = "reviewer", "", "review-parent"
	s.AuthorFamily, s.BuilderJob = "anthropic", "builder-42"
	s.ReportRelative = "review-successor/report.md"
	s.DryRun = true
	if err := a.Spawn(t.Context(), s); err != nil {
		t.Fatalf("parent-job reviewer successor: %v", err)
	}
}
