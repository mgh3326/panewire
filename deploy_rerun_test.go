package panewire

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// Tests for the automatic rerun of a lost, stalled, or flaky Deploy run (hk 11415):
// .github/workflows/deploy-rerun.yml, scripts/deploy-rerun-decide.sh, and the
// run-name of deploy.yml that carries the candidate sha.

// deployRerunRepo is the repository the fixtures name.
const deployRerunRepo = "owner/repo"

// deployRerunSHA is main's head and the candidate in the fixtures.
const deployRerunSHA = "1111111111111111111111111111111111111111"

// deployRerunOlderSHA is the run's own head_sha in the fixtures: the default
// branch head when the Deploy run was created, which need not be the candidate.
const deployRerunOlderSHA = "3333333333333333333333333333333333333333"

// rerunEvidence is the set of API answers that deploy-rerun.yml saves for
// scripts/deploy-rerun-decide.sh. A nil run, a nil jobs list, an empty
// mainHead, or a missing log or annotation key is an unreadable answer.
type rerunEvidence struct {
	run         map[string]any
	jobs        []map[string]any
	totalCount  int
	mainHead    string
	logs        map[int]string
	annotations map[int]string
	// rawJobs replaces jobs.json with text that is not the job list, when set.
	rawJobs string
}

// rerunJob is one job of the Deploy run as the jobs API lists it.
func rerunJob(id int, name, conclusion string) map[string]any {
	return map[string]any{
		"id":            id,
		"name":          name,
		"conclusion":    conclusion,
		"check_run_url": fmt.Sprintf("https://api.github.com/repos/%s/check-runs/%d", deployRerunRepo, 100+id),
	}
}

// timeLimitAnnotation is the annotation GitHub puts on a job that ran past its
// timeout-minutes (seen on runs 51922944070 and 51941641240).
const timeLimitAnnotation = `[{"message":"The job has exceeded the maximum execution time of 40m0s"}]`

// goodRerunEvidence is a failed run the rerun must act on: the 3/7 shard
// reached its 15 minute go test timeout with no --- FAIL line.
func goodRerunEvidence() rerunEvidence {
	jobs := []map[string]any{
		rerunJob(1, "candidate", "success"),
		rerunJob(2, "race", "success"),
		rerunJob(3, "macos", "success"),
		rerunJob(4, "macos-shard (0/7)", "success"),
		rerunJob(5, "macos-shard (3/7)", "failure"),
		rerunJob(6, "post deploy-ok", "success"),
	}
	return rerunEvidence{
		run: map[string]any{
			"id":              9,
			"run_attempt":     1,
			"conclusion":      "failure",
			"head_branch":     "main",
			"head_sha":        deployRerunOlderSHA,
			"display_title":   "Deploy " + deployRerunSHA,
			"head_repository": map[string]any{"full_name": deployRerunRepo},
		},
		jobs:       jobs,
		totalCount: len(jobs),
		mainHead:   deployRerunSHA,
		logs: map[int]string{
			5: "2026-12-26T10:00:00Z running tests\n2026-12-26T10:15:00Z panic: test timed out after 15m0s\n2026-12-26T10:15:00Z running tests:\n\tTestSlowRelay (14m0s)\n",
		},
	}
}

// setRerunJob sets the conclusion of the job with the given id.
func setRerunJob(t *testing.T, ev *rerunEvidence, id int, conclusion string) {
	t.Helper()
	for _, job := range ev.jobs {
		if job["id"] == id {
			job["conclusion"] = conclusion
			return
		}
	}
	t.Fatalf("fixture has no job %d", id)
}

// write saves the evidence as deploy-rerun.yml does: run.json, jobs.json,
// main_head, logs/<id>.txt and annotations/<id>.json, each only when present.
func (ev rerunEvidence) write(t *testing.T, dir string) {
	t.Helper()
	if ev.run != nil {
		writeRerunJSON(t, filepath.Join(dir, "run.json"), ev.run)
	}
	switch {
	case ev.rawJobs != "":
		if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(ev.rawJobs), 0o600); err != nil {
			t.Fatal(err)
		}
	case ev.jobs != nil:
		writeRerunJSON(t, filepath.Join(dir, "jobs.json"), map[string]any{"total_count": ev.totalCount, "jobs": ev.jobs})
	}
	if ev.mainHead != "" {
		if err := os.WriteFile(filepath.Join(dir, "main_head"), []byte(ev.mainHead+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, sub := range []string{"logs", "annotations"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for id, text := range ev.logs {
		if err := os.WriteFile(filepath.Join(dir, "logs", fmt.Sprintf("%d.txt", id)), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for id, text := range ev.annotations {
		if err := os.WriteFile(filepath.Join(dir, "annotations", fmt.Sprintf("%d.json", id)), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func writeRerunJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// runRerunDecision runs scripts/deploy-rerun-decide.sh over the evidence and
// returns its rerun=yes|no answer and reason.
func runRerunDecision(t *testing.T, ev rerunEvidence) (bool, string) {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed: scripts/deploy-rerun-decide.sh reads its JSON with jq")
	}
	dir := t.TempDir()
	ev.write(t, dir)
	cmd := exec.Command("bash", "scripts/deploy-rerun-decide.sh", dir)
	cmd.Env = append(os.Environ(), "REPO="+deployRerunRepo)
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("decision script failed: %v\n%s", err, exit.Stderr)
		}
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 3 {
		t.Fatalf("decision printed %d lines, want rerun=, reason= and failed_tests=: %q", len(lines), out)
	}
	reason, ok := strings.CutPrefix(lines[1], "reason=")
	if !ok {
		t.Fatalf("second line is not a reason: %q", lines[1])
	}
	if _, ok := strings.CutPrefix(lines[2], "failed_tests="); !ok {
		t.Fatalf("third line is not failed_tests=: %q", lines[2])
	}
	switch decided, _ := strings.CutPrefix(lines[0], "rerun="); decided {
	case "yes":
		return true, reason
	case "no":
		return false, reason
	default:
		t.Fatalf("first line is not rerun=yes or rerun=no: %q", lines[0])
		return false, ""
	}
}

// TestDeployRerunDecision is the table test of rerun decisions for test flakes,
// stalls, plain failures, manual cancels, superseded runs and unreadable data.
func TestDeployRerunDecision(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutate    func(*testing.T, *rerunEvidence)
		rerun     bool
		reason    string // a substring the reason must contain
		reasonNot string
	}{
		{
			name:   "15 minute panic with no --- FAIL reruns",
			mutate: func(*testing.T, *rerunEvidence) {},
			rerun:  true,
			reason: "lost or stalled",
		},
		{
			name: "stalled shard cancelled with no log reruns in a failed run",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 5, "cancelled")
				delete(ev.logs, 5)
			},
			rerun:  true,
			reason: "lost or stalled",
		},
		{
			name: "runner lost, failed with a lost-runner annotation, reruns",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				delete(ev.logs, 5)
				ev.annotations = map[int]string{5: `[{"message":"We have lost communication with the runner."}]`}
			},
			rerun:  true,
			reason: "lost or stalled",
		},
		{
			name: "step timeout message reruns",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-26T10:20:00Z ##[error]The step has timed out after 20 minutes\n"
			},
			rerun:  true,
			reason: "lost or stalled",
		},
		{
			name: "readable log with no stall evidence is refused",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-26T10:00:00Z the runner stopped\n"
			},
			rerun:  false,
			reason: "no positive stall evidence",
		},
		{
			name: "plain Process completed with exit code 1 is refused",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-26T10:00:00Z Process completed with exit code 1.\n"
			},
			rerun:  false,
			reason: "no positive stall evidence",
		},
		{
			name: "one failed top-level test reruns",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck (0.01s)\n"
			},
			rerun:  true,
			reason: "TestRelayAck",
		},
		{
			name: "one test failure beside a lost runner reruns",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 4, "failure")
				ev.logs[4] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck (0.01s)\n"
				setRerunJob(t, ev, 5, "cancelled")
				delete(ev.logs, 5)
				ev.annotations = map[int]string{5: timeLimitAnnotation}
			},
			rerun:  true,
			reason: "TestRelayAck",
		},
		{
			name: "subtests count as their top-level test",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck/subtestOne (0.01s)\n2026-12-28T02:05:00.9235421Z --- FAIL: TestRelayAck/subtestTwo (0.01s)\n"
			},
			rerun:  true,
			reason: "TestRelayAck",
		},
		{
			name: "three distinct tests across jobs rerun",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 4, "failure")
				setRerunJob(t, ev, 5, "failure")
				ev.logs[4] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestCharlie (0.01s)\n2026-12-28T02:05:01.0000000Z --- FAIL: TestAlpha (0.01s)\n"
				ev.logs[5] = "2026-12-28T02:05:02.0000000Z --- FAIL: TestBravo (0.01s)\n"
			},
			rerun:  true,
			reason: "TestAlpha,TestBravo,TestCharlie",
		},
		{
			name: "four distinct failed tests refuse with count",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 4, "failure")
				setRerunJob(t, ev, 5, "failure")
				ev.logs[4] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestAlpha (0.01s)\n2026-12-28T02:05:01.0000000Z --- FAIL: TestBravo (0.01s)\n"
				ev.logs[5] = "2026-12-28T02:05:02.0000000Z --- FAIL: TestCharlie (0.01s)\n2026-12-28T02:05:03.0000000Z --- FAIL: TestDelta (0.01s)\n"
			},
			rerun:  false,
			reason: "4 distinct top-level tests",
		},
		{
			name: "four test failures refuse even beside timeout evidence",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 4, "failure")
				setRerunJob(t, ev, 5, "failure")
				ev.logs[4] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestAlpha (0.01s)\n2026-12-28T02:05:01Z --- FAIL: TestBravo (0.01s)\n"
				ev.logs[5] = "2026-12-28T02:05:02Z --- FAIL: TestCharlie (0.01s)\n2026-12-28T02:05:03Z --- FAIL: TestDelta (0.01s)\npanic: test timed out after 15m0s\n"
			},
			rerun:  false,
			reason: "4 distinct top-level tests",
		},
		{
			name: "DATA RACE refuses despite a test failure",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck (0.01s)\n2026-12-28T02:05:00.9300000Z WARNING: DATA RACE\n"
			},
			rerun:  false,
			reason: "DATA RACE",
		},
		{
			name: "unparseable shell characters refuse despite a lost runner",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck;touch_bad (0.01s)\n"
				ev.annotations = map[int]string{5: timeLimitAnnotation}
			},
			rerun:     false,
			reason:    "unparseable --- FAIL",
			reasonNot: "touch_bad",
		},
		{
			name: "timestamped BOM-prefixed test failure reruns",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.logs[5] = "\uFEFF2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck (0.01s)\n"
			},
			rerun:  true,
			reason: "TestRelayAck",
		},
		{
			name: "failed Linux job beside a stalled shard",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.jobs = append(ev.jobs, rerunJob(7, "compat", "failure"))
				ev.totalCount++
			},
			rerun:  false,
			reason: "not a macOS job",
		},
		{
			name: "failed candidate job",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 1, "failure")
			},
			rerun:  false,
			reason: "not a macOS job",
		},
		{
			name: "run attempt 2 is never rerun again",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["run_attempt"] = 2
			},
			rerun:  false,
			reason: "not 1",
		},
		{
			name: "successful run is never rerun",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "success"
			},
			rerun:  false,
			reason: "not failure or cancelled",
		},
		{
			name: "cancelled run whose annotated shard reached the time limit reruns",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "cancelled"
				setRerunJob(t, ev, 5, "cancelled")
				delete(ev.logs, 5)
				ev.annotations = map[int]string{5: timeLimitAnnotation}
			},
			rerun:  true,
			reason: "run cancelled, job annotated",
		},
		{
			name: "cancelled run with a failed test and lost annotation refuses",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "cancelled"
				setRerunJob(t, ev, 5, "cancelled")
				ev.logs[5] = "2026-12-28T02:05:00.9235420Z --- FAIL: TestRelayAck (0.01s)\n"
				ev.annotations = map[int]string{5: timeLimitAnnotation}
			},
			rerun:  false,
			reason: "failed a test",
		},
		{
			name: "cancelled run and cancelled job without an annotation (manual cancel) is refused",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "cancelled"
				setRerunJob(t, ev, 5, "cancelled")
				delete(ev.logs, 5)
			},
			rerun:  false,
			reason: "manual cancel",
		},
		{
			name: "cancelled run whose job panicked but has no annotation is refused",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "cancelled"
				setRerunJob(t, ev, 5, "cancelled")
			},
			rerun:  false,
			reason: "manual cancel",
		},
		{
			name: "cancelled run superseded before any job started is refused",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["conclusion"] = "cancelled"
				ev.jobs = []map[string]any{}
				ev.totalCount = 0
			},
			rerun:  false,
			reason: "nothing to rerun",
		},
		{
			name: "candidate named in the run name is not main's head",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["display_title"] = "Deploy 2222222222222222222222222222222222222222"
			},
			rerun:  false,
			reason: "no longer main's head",
		},
		{
			name: "run name carries no candidate sha",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["display_title"] = "Deploy"
			},
			rerun:  false,
			reason: "candidate sha is unreadable",
		},
		{
			name: "the run's own head_sha does not decide: the run name's candidate is main's head",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["head_sha"] = "4444444444444444444444444444444444444444"
			},
			rerun:  true,
			reason: "lost or stalled",
		},
		{
			name: "run from another branch",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["head_branch"] = "feature/x"
			},
			rerun:  false,
			reason: "not main",
		},
		{
			name: "run from another repository",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run["head_repository"] = map[string]any{"full_name": "other/repo"}
			},
			rerun:  false,
			reason: "is from 'other/repo'",
		},
		{
			name: "job list that is not JSON",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.rawJobs = "{ not json"
			},
			rerun:  false,
			reason: "job list is unreadable",
		},
		{
			name: "job list absent",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.jobs = nil
			},
			rerun:  false,
			reason: "job list is unreadable",
		},
		{
			name: "job list shorter than its total_count",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.totalCount = len(ev.jobs) + 1
			},
			rerun:  false,
			reason: "incomplete",
		},
		{
			name: "main's head unreadable",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.mainHead = ""
			},
			rerun:  false,
			reason: "main's head sha is unreadable",
		},
		{
			name: "run object unreadable",
			mutate: func(_ *testing.T, ev *rerunEvidence) {
				ev.run = nil
			},
			rerun:  false,
			reason: "run object is unreadable",
		},
		{
			name: "failed macOS job with an unreadable log and no runner-lost annotation",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 3, "failure")
			},
			rerun:  false,
			reason: "log is unreadable",
		},
		{
			name: "only the deploy-ok job failed",
			mutate: func(t *testing.T, ev *rerunEvidence) {
				setRerunJob(t, ev, 5, "success")
				setRerunJob(t, ev, 6, "failure")
			},
			rerun:  false,
			reason: "nothing to rerun",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := goodRerunEvidence()
			tc.mutate(t, &ev)
			rerun, reason := runRerunDecision(t, ev)
			if rerun != tc.rerun {
				t.Fatalf("rerun = %t, want %t (reason %q)", rerun, tc.rerun, reason)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Errorf("reason %q does not say %q", reason, tc.reason)
			}
			if tc.reasonNot != "" && strings.Contains(reason, tc.reasonNot) {
				t.Errorf("reason %q unexpectedly contains %q", reason, tc.reasonNot)
			}
		})
	}
}

// TestDeployRerunDecisionScriptSyntax pins that the decision script parses.
func TestDeployRerunDecisionScriptSyntax(t *testing.T) {
	if out, err := exec.Command("bash", "-n", "scripts/deploy-rerun-decide.sh").CombinedOutput(); err != nil {
		t.Fatalf("bash -n: %v\n%s", err, out)
	}
}

// deployRerunIf is the rerun job's condition: a failed or a cancelled Deploy
// run (hk 11415). A cancelled run is admitted because a job time limit cancels
// the whole run; the decision script still refuses a manual cancel.
const deployRerunIf = "${{ github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'cancelled' }}"

// rerunWorkflow is the part of deploy-rerun.yml this file pins.
type rerunWorkflow struct {
	On struct {
		WorkflowRun struct {
			Workflows []string `yaml:"workflows"`
			Types     []string `yaml:"types"`
		} `yaml:"workflow_run"`
	} `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Jobs        map[string]struct {
		If    string `yaml:"if"`
		Steps []struct {
			Name string            `yaml:"name"`
			Uses string            `yaml:"uses"`
			Run  string            `yaml:"run"`
			If   string            `yaml:"if"`
			With map[string]any    `yaml:"with"`
			Env  map[string]string `yaml:"env"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// checkDeployRerunWorkflow pins the trigger, permissions and conditions of
// deploy-rerun.yml (hk 11017): it runs only after a Deploy run, with exactly
// actions: write, contents: read and checks: read; it runs for a failed or
// cancelled Deploy run; it checks out the default branch's own script; no run
// line takes a value from the event; and the rerun is gh run rerun --failed,
// guarded by the decision script's yes.
func checkDeployRerunWorkflow(raw []byte) error {
	var w rerunWorkflow
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	if !slices.Equal(w.On.WorkflowRun.Workflows, []string{"Deploy"}) || !slices.Equal(w.On.WorkflowRun.Types, []string{"completed"}) {
		return errors.New("deploy-rerun must trigger on completed Deploy runs only")
	}
	// Key presence, not value: a bare `pull_request:` key is a trigger too.
	var keys struct {
		On map[string]any `yaml:"on"`
	}
	if err := yaml.Unmarshal(raw, &keys); err != nil {
		return err
	}
	if len(keys.On) != 1 {
		return fmt.Errorf("deploy-rerun must have exactly one trigger, workflow_run, got %d", len(keys.On))
	}
	want := map[string]string{"actions": "write", "contents": "read", "checks": "read"}
	if !maps.Equal(w.Permissions, want) {
		return fmt.Errorf("deploy-rerun permissions must be exactly actions: write, contents: read, checks: read, got %v", w.Permissions)
	}
	rerun, ok := w.Jobs["rerun"]
	if !ok {
		return errors.New("deploy-rerun has no rerun job")
	}
	if rerun.If != deployRerunIf {
		return fmt.Errorf("deploy-rerun must rerun only a failed or cancelled Deploy run, got %q", rerun.If)
	}
	var checkout, decide, rerunStep, logCapture bool
	for _, step := range rerun.Steps {
		if strings.Contains(step.Run, "${{") {
			return fmt.Errorf("a run line takes a value from the event or context: %q", step.Run)
		}
		if strings.HasPrefix(step.Uses, "actions/checkout@") {
			checkout = true
			if step.With["ref"] != "${{ github.event.repository.default_branch }}" || fmt.Sprint(step.With["persist-credentials"]) != "false" {
				return errors.New("deploy-rerun must check out only the default branch, without credentials")
			}
		}
		if strings.Contains(step.Run, "scripts/deploy-rerun-decide.sh") {
			decide = true
		}
		if strings.Contains(step.Run, `actions/jobs/$job_id/logs`) {
			logCapture = true
			if !strings.Contains(step.Run, "--allow-escape-sequences") {
				return errors.New("deploy-rerun must allow escaped bytes while saving job logs")
			}
		}
		if strings.Contains(step.Run, "gh run rerun") {
			rerunStep = true
			if !strings.Contains(step.Run, "--failed") {
				return errors.New("deploy-rerun must rerun with --failed")
			}
			if !strings.Contains(step.If, "steps.decide.outputs.rerun == 'yes'") {
				return errors.New("deploy-rerun must rerun only when the decision says yes")
			}
		}
	}
	if !checkout || !decide || !rerunStep || !logCapture {
		return errors.New("deploy-rerun must check out, save logs, decide, then rerun")
	}
	var warning bool
	for _, step := range rerun.Steps {
		if step.Name != "Warn about failed tests before rerun" {
			continue
		}
		warning = true
		if step.If != "${{ steps.decide.outputs.rerun == 'yes' && steps.decide.outputs.failed_tests != '' }}" {
			return errors.New("test warning must run only for a rerun with failed tests")
		}
		if step.Env["FAILED_TESTS"] != "${{ steps.decide.outputs.failed_tests }}" {
			return errors.New("test warning must pass test names through FAILED_TESTS env")
		}
		if !strings.Contains(step.Run, "$FAILED_TESTS") || strings.Contains(step.Run, "${{") {
			return errors.New("test warning must use the FAILED_TESTS env without an event expression")
		}
	}
	if !warning {
		return errors.New("deploy-rerun has no failed-test warning step")
	}
	return nil
}

// TestDeployRerunWorkflowShape pins deploy-rerun.yml's trigger, permissions and
// guards.
func TestDeployRerunWorkflowShape(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy-rerun.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployRerunWorkflow(raw); err != nil {
		t.Fatal(err)
	}
}

// TestDeployRerunWorkflowMutantsFail proves each guard of deploy-rerun.yml is
// load bearing: loosening any of them turns the shape check RED.
func TestDeployRerunWorkflowMutantsFail(t *testing.T) {
	rawBytes, err := os.ReadFile(".github/workflows/deploy-rerun.yml")
	if err != nil {
		t.Fatal(err)
	}
	raw := string(rawBytes)
	if err := checkDeployRerunWorkflow(rawBytes); err != nil {
		t.Fatalf("unmutated deploy-rerun.yml is invalid: %v", err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"statuses write added", "  checks: read\n", "  checks: read\n  statuses: write\n"},
		{"contents write", "  contents: read\n", "  contents: write\n"},
		{"pull_request trigger", "    types: [completed]\n", "    types: [completed]\n  pull_request:\n"},
		{"checks out the candidate", "ref: ${{ github.event.repository.default_branch }}", "ref: ${{ github.event.workflow_run.head_sha }}"},
		{"rerun without --failed", "--repo \"$REPO\" --failed", "--repo \"$REPO\""},
		{"event value in a run line", `gh run rerun "$RUN_ID"`, `gh run rerun "${{ github.event.workflow_run.id }}"`},
		{"cancelled run dropped", " || github.event.workflow_run.conclusion == 'cancelled'", ""},
		{"any conclusion admitted", "github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'cancelled'", "github.event.workflow_run.conclusion != 'skipped'"},
		{"rerun without the decision", "steps.decide.outputs.rerun == 'yes'", "always()"},
		{"log capture rejects escaped bytes", "--allow-escape-sequences", ""},
	} {
		mutant := strings.Replace(raw, tc.old, tc.new, 1)
		if mutant == raw {
			t.Fatalf("%s: mutant did not apply", tc.name)
		}
		if err := checkDeployRerunWorkflow([]byte(mutant)); err == nil {
			t.Errorf("%s went undetected", tc.name)
		}
	}
}

// checkDeployRunName pins the run-name of deploy.yml: the Deploy run's
// display_title carries the candidate sha that the rerun decision reads (hk 11017).
func checkDeployRunName(raw []byte) error {
	var w struct {
		RunName string `yaml:"run-name"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	if w.RunName != "Deploy ${{ github.event.workflow_run.head_sha }}" {
		return fmt.Errorf("deploy.yml run-name must carry the candidate sha, got %q", w.RunName)
	}
	return nil
}

// TestDeployRunNameCarriesTheCandidateSha pins deploy.yml's run-name, and that
// dropping it turns the check RED.
func TestDeployRunNameCarriesTheCandidateSha(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployRunName(raw); err != nil {
		t.Fatal(err)
	}
	mutant := strings.Replace(string(raw), "run-name: Deploy ${{ github.event.workflow_run.head_sha }}", "run-name: Deploy", 1)
	if mutant == string(raw) {
		t.Fatal("mutant did not apply")
	}
	if err := checkDeployRunName([]byte(mutant)); err == nil {
		t.Error("a run-name without the candidate sha went undetected")
	}
}
