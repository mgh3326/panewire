package panewire

import (
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A ladder successor carries --parent-job, and a --parent-job spawn is refused
// without a report (internal/fleet Spawn: "--parent-job requires --report").
// Each author report shape must give a successor that names one (hk 8305).
func TestEscalateAuthorSuccessorNamesItsReport(t *testing.T) {
	const job, successor = "pw-task-56", "pw-task-56-l1"
	request := hubEscalateAuthorRequest{Task: "42", Job: job, PR: "o/r#1", Round: 5, Findings: "[]", Grade: "A", FromProfile: "auto", Profile: "sonnet", Effort: "xhigh", Step: "same_model_next_effort"}
	cases := []struct {
		name         string
		authorReport []string
		wantReport   string
		wantRelative string
	}{
		// No report flag: the successor defaults to its own job directory.
		{name: "no report flag", wantRelative: successor + "/report.md"},
		// The author's <job>/report.md is rewritten under the successor's job.
		{name: "report under the author's job", authorReport: []string{"--report-relative", job + "/report.md"}, wantRelative: successor + "/report.md"},
		// An explicit --report stays as it is; no relative report is added.
		{name: "explicit report", authorReport: []string{"--report", "/work/reports/author.md"}, wantReport: "/work/reports/author.md"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := escalateHolderRequest(job)
			old.Args = append(withoutEscalateAuthorFlags(old.Args, "report", "report-relative"), tc.authorReport...)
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
			if spawn.Report != tc.wantReport || spawn.ReportRelative != tc.wantRelative {
				t.Fatalf("successor report %q / relative %q, want %q / %q", spawn.Report, spawn.ReportRelative, tc.wantReport, tc.wantRelative)
			}
		})
	}
}
