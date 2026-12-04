package panewire

import (
	"path/filepath"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// An author spawned with a report under its own parent's directory hands its
// ladder successor a report the node refuses: the successor's --parent-job is
// the author, so only the successor's or the author's directory is allowed
// (internal/fleet safeReport). The successor must name a report under its own
// job instead (hk 8449).
func TestEscalateAuthorSuccessorReportUnderGrandparentIsReplaced(t *testing.T) {
	const grandparent, job, successor = "pw-task-1", "pw-task-56", "pw-task-56-l1"
	request := hubEscalateAuthorRequest{Task: "42", Job: job, PR: "o/r#1", Round: 5, Findings: "[]", Grade: "A", FromProfile: "auto", Profile: "sonnet", Effort: "xhigh", Step: "same_model_next_effort"}
	cases := []struct {
		name         string
		authorReport []string
	}{
		{name: "report under the parent's job", authorReport: []string{"--report-relative", grandparent + "/x.md"}},
		{name: "inline report under the parent's job", authorReport: []string{"--report-relative=" + grandparent + "/x.md"}},
		// A sibling whose name starts with the author's job is not under it.
		{name: "report under a sibling job", authorReport: []string{"--report-relative", job + "-sibling/x.md"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := escalateHolderRequest(job)
			old.Args = append(withoutEscalateAuthorFlags(old.Args, "report", "report-relative", "parent-job"), "--parent-job", grandparent)
			old.Args = append(old.Args, tc.authorReport...)
			next, err := escalateAuthorSubmission(old, request, successor)
			if err != nil {
				t.Fatal(err)
			}
			spawn, err := fleet.ValidateSubmission(next)
			if err != nil {
				t.Fatalf("the claim would refuse the successor: %v", err)
			}
			if spawn.ParentJob != job {
				t.Fatalf("successor parent %q, want %q", spawn.ParentJob, job)
			}
			jobs := t.TempDir()
			if err := fleet.ReportAllowed(jobs, successor, job, filepath.Join(jobs, spawn.ReportRelative)); err != nil {
				t.Fatalf("the node would refuse the successor's report: %v", err)
			}
			if want := successor + "/report.md"; spawn.ReportRelative != want {
				t.Fatalf("successor report-relative %q, want %q", spawn.ReportRelative, want)
			}
		})
	}
}

// A quota replacement keeps the stopped job's --parent-job, so its report under
// that parent stays under the successor's parent: the node accepts it, and
// hub_quota_replace.go needs no rewrite for this shape (hk 8449).
func TestQuotaReplacementGrandparentReportStaysAllowed(t *testing.T) {
	const grandparent, job, successor = "pw-task-1", "pw-task-56", "pw-task-56-q1"
	old := escalateHolderRequest(job)
	// A --parent-job spawn names no --task (the claim refuses both).
	old.Args = append(withoutEscalateAuthorFlags(old.Args, "report-relative", "parent-job", "task"), "--parent-job", grandparent, "--report-relative", grandparent+"/x.md")
	next, err := quotaReplacementRequest(old, job, successor, "claude", "claude", "implementer")
	if err != nil {
		t.Fatal(err)
	}
	spawn, err := fleet.ValidateSubmission(next)
	if err != nil {
		t.Fatalf("the claim would refuse the quota successor: %v", err)
	}
	jobs := t.TempDir()
	if err := fleet.ReportAllowed(jobs, successor, spawn.ParentJob, filepath.Join(jobs, spawn.ReportRelative)); err != nil {
		t.Fatalf("the node would refuse the quota successor's report %q: %v", spawn.ReportRelative, err)
	}
}

// The node's refusal this fix prevents: the grandparent's report named by the
// successor is outside both its job and its parent's directory.
func TestEscalateAuthorGrandparentReportIsRefusedAtTheNode(t *testing.T) {
	const grandparent, job, successor = "pw-task-1", "pw-task-56", "pw-task-56-l1"
	jobs := t.TempDir()
	if err := fleet.ReportAllowed(jobs, successor, job, filepath.Join(jobs, grandparent, "x.md")); err == nil {
		t.Fatal("a report under the grandparent's directory is allowed; the successor check no longer protects this case")
	}
}
