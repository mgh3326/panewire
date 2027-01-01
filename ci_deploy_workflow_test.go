package panewire

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// needsList accepts both `needs: job` and `needs: [job, ...]`.
type needsList []string

func (n *needsList) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		*n = []string{value.Value}
	case yaml.SequenceNode:
		var out []string
		if err := value.Decode(&out); err != nil {
			return err
		}
		*n = out
	}
	return nil
}

// deployWorkflow is the part of .github/workflows/deploy.yml this file pins:
// its triggers, its never-cancel concurrency rule, and the commit status it
// posts for the candidate sha.
type deployWorkflow struct {
	On struct {
		WorkflowRun struct {
			Workflows []string `yaml:"workflows"`
			Types     []string `yaml:"types"`
			Branches  []string `yaml:"branches"`
		} `yaml:"workflow_run"`
		WorkflowCall struct {
			Inputs map[string]struct {
				Required bool   `yaml:"required"`
				Default  string `yaml:"default"`
				Type     string `yaml:"type"`
			} `yaml:"inputs"`
		} `yaml:"workflow_call"`
		Push             any `yaml:"push"`
		PullRequest      any `yaml:"pull_request"`
		WorkflowDispatch any `yaml:"workflow_dispatch"`
	} `yaml:"on"`
	Permissions struct {
		Contents string `yaml:"contents"`
		Statuses string `yaml:"statuses"`
	} `yaml:"permissions"`
	Concurrency struct {
		Group  string `yaml:"group"`
		Cancel *bool  `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Jobs map[string]struct {
		If     string    `yaml:"if"`
		Needs  needsList `yaml:"needs"`
		RunsOn string    `yaml:"runs-on"`
		Uses   string    `yaml:"uses"`
		Steps  []struct {
			Name string            `yaml:"name"`
			Run  string            `yaml:"run"`
			Env  map[string]string `yaml:"env"`
			With map[string]string `yaml:"with"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// deployShape is the shape the deploy stage must keep. It is a plain function
// so the mutation test below can feed it an edited copy of the file and see
// the same assertion go RED.
func deployShape(raw []byte) error {
	var w deployWorkflow
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	text := string(raw)

	// Triggers: only a completed CI run on main, plus the any-ref call.
	if !slices.Equal(w.On.WorkflowRun.Workflows, []string{"CI"}) {
		return errors.New("deploy must trigger on the CI workflow")
	}
	if !slices.Equal(w.On.WorkflowRun.Types, []string{"completed"}) {
		return errors.New("deploy must trigger on workflow_run completion")
	}
	if !slices.Equal(w.On.WorkflowRun.Branches, []string{"main"}) {
		return errors.New("deploy must trigger on main only")
	}
	for name, trigger := range map[string]any{
		"push": w.On.Push, "pull_request": w.On.PullRequest, "workflow_dispatch": w.On.WorkflowDispatch,
	} {
		if trigger != nil {
			return errors.New("deploy has an extra trigger: " + name)
		}
	}
	if _, ok := w.On.WorkflowCall.Inputs["ref"]; !ok {
		return errors.New("deploy must accept the resolved sha from an any-ref call")
	}

	// Same sha: the candidate comes from the triggering run's head, and every
	// checkout and the status use that resolved sha, never the deploy run's
	// own github.sha (which is the default branch).
	candidate, ok := w.Jobs["candidate"]
	if !ok {
		return errors.New("deploy has no candidate job")
	}
	if !strings.Contains(candidate.If, "github.event.workflow_run.conclusion == 'success'") ||
		!strings.Contains(candidate.If, "github.event.workflow_run.head_branch == 'main'") {
		return errors.New("candidate must run only on a successful main-stage run")
	}
	// A branches filter matches the head branch, so a fork pull request from a
	// source branch named main must not reach the privileged deploy stage.
	if !strings.Contains(candidate.If, "github.event.workflow_run.event == 'push'") {
		return errors.New("candidate must require the triggering run to be a push")
	}
	if !strings.Contains(candidate.If, "github.event.workflow_run.head_repository.full_name == github.repository") {
		return errors.New("candidate must require the triggering run to be from this repository")
	}
	if !strings.Contains(text, "TRIGGER_EVENT: ${{ github.event.workflow_run.event }}") ||
		!strings.Contains(text, "HEAD_REPO: ${{ github.event.workflow_run.head_repository.full_name }}") ||
		!strings.Contains(text, `[ "$TRIGGER_EVENT" = push ]`) ||
		!strings.Contains(text, `[ "$HEAD_REPO" = "$GITHUB_REPOSITORY" ]`) {
		return errors.New("candidate must also refuse a non-push or foreign run before accepting the sha")
	}
	if !strings.Contains(candidate.If, "inputs.ref != ''") {
		return errors.New("candidate must recognise the any-ref call by its sha input")
	}
	if !strings.Contains(text, "RUN_SHA: ${{ github.event.workflow_run.head_sha }}") {
		return errors.New("candidate must take the triggering run's head_sha")
	}
	if strings.Contains(text, "github.sha") {
		return errors.New("deploy must never derive the candidate from github.sha")
	}
	checkouts := 0
	for name, job := range w.Jobs {
		for _, step := range job.Steps {
			if step.With["ref"] == "${{ needs.candidate.outputs.sha }}" {
				checkouts++
			}
		}
		if name == "candidate" {
			continue
		}
		if !slices.Contains(job.Needs, "candidate") {
			return errors.New("deploy job " + name + " does not need candidate")
		}
	}
	if checkouts == 0 {
		return errors.New("no checkout pins the candidate sha")
	}

	// The three race pins plus the full -race suite where it is green. The
	// root package's full -race run is excluded by hk 1243, so the race job
	// must keep the pins and run the other packages in full.
	var raceRuns string
	for _, step := range w.Jobs["race"].Steps {
		raceRuns += step.Run + "\n"
	}
	for _, want := range []string{"-race -count=3", "TestQuiet", "TestAsyncSpawn", `go list ./... | grep -v -x "$(go list -m)" | xargs go test -race`} {
		if !strings.Contains(raceRuns, want) {
			return errors.New("race job is missing " + want)
		}
	}
	for _, job := range []string{"race", "macos", "macos-shard", "release", "compat", "deploy-ok"} {
		if _, ok := w.Jobs[job]; !ok {
			return errors.New("deploy job missing: " + job)
		}
	}
	if strings.Count(text, "runs-on: macos-") != 2 {
		return errors.New("deploy must have exactly two macOS jobs")
	}
	for _, job := range []string{"macos", "macos-shard"} {
		if w.Jobs[job].RunsOn != "macos-26-intel" {
			return errors.New("deploy job " + job + " must run on macos-26-intel")
		}
	}
	if !strings.Contains(text, "gitleaks") {
		return errors.New("deploy must run the deploy target platform (macOS) with gitleaks")
	}
	if !strings.Contains(text, "scripts/build-release.sh") {
		return errors.New("deploy must build the release artifacts")
	}
	for _, target := range []string{"darwin_amd64", "darwin_arm64", "linux_amd64", "linux_arm64"} {
		if !strings.Contains(text, target) {
			return errors.New("release build is missing " + target)
		}
	}
	if !strings.Contains(text, "TestTask268AC5HubFirstRolloutAndLegacyNodeCompatibility") {
		return errors.New("deploy must run mixed hub/node version compatibility")
	}
	// The hub deploys before the nodes: the compat job must also drive a node
	// client from the previous release against the candidate hub.
	var compatRuns string
	for _, step := range w.Jobs["compat"].Steps {
		compatRuns += step.Run + "\n"
	}
	for _, want := range []string{"releases/latest", "gh release download", "check-hub-old-client.sh", "./cmd/panewire"} {
		if !strings.Contains(compatRuns, want) {
			return errors.New("the compat job never runs the previous-release client check: " + want)
		}
	}

	// Never cancelled: concurrency must say so explicitly, and the group must
	// be one per repository so a newer head replaces only a pending entry.
	if w.Concurrency.Cancel == nil || *w.Concurrency.Cancel {
		return errors.New("deploy concurrency must set cancel-in-progress: false")
	}
	if !strings.Contains(w.Concurrency.Group, "github.repository") {
		return errors.New("deploy concurrency group must be per repository")
	}

	if w.Permissions.Contents != "read" || w.Permissions.Statuses != "write" {
		return errors.New("deploy needs contents: read and statuses: write")
	}

	// Posts deploy-ok with the candidate evidence.
	status := w.Jobs["deploy-ok"]
	if status.If != "${{ always() && needs.candidate.result == 'success' }}" {
		return errors.New("deploy-ok must post even when a check fails, once a sha is resolved")
	}
	var statusRun string
	var statusEnv map[string]string
	for _, step := range status.Steps {
		if strings.Contains(step.Run, "context=deploy-ok") {
			statusRun, statusEnv = step.Run, step.Env
		}
	}
	if statusRun == "" {
		return errors.New("no step posts the deploy-ok commit status")
	}
	if !strings.Contains(statusRun, "statuses/${TARGET_SHA}") {
		return errors.New("deploy-ok must post on the candidate sha")
	}
	for _, field := range []string{"REPO", "TARGET_SHA", "POLICY_REVISION", "RUN_ID", "ARTIFACT_DIGEST"} {
		if _, ok := statusEnv[field]; !ok {
			return errors.New("deploy-ok evidence is missing " + field)
		}
	}
	for _, field := range []string{"repo", "sha", "policy_revision", "suite", "environment", "run_id", "result", "digest"} {
		if !strings.Contains(strings.ToLower(statusRun), field) {
			return errors.New("deploy-ok evidence never names " + field)
		}
	}
	return nil
}

func readDeployWorkflow(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestDeployWorkflowShape pins the deploy stage: it runs only from a
// successful main-stage run for the same sha, it never cancels, and it posts
// deploy-ok with the candidate evidence.
func TestDeployWorkflowShape(t *testing.T) {
	raw := readDeployWorkflow(t)
	if err := deployShape(raw); err != nil {
		t.Fatal(err)
	}
	// The one excluded flaky group is named with its hk id (r2 §1).
	if !strings.Contains(string(raw), "hk 1243") {
		t.Error("deploy.yml must name the excluded flaky test's hk id")
	}
}

// TestDeployWorkflowCancelMutantFails is the acceptance mutant: set
// cancel-in-progress true on deploy.yml and the shape check is RED.
func TestDeployWorkflowCancelMutantFails(t *testing.T) {
	raw := string(readDeployWorkflow(t))
	if err := deployShape([]byte(raw)); err != nil {
		t.Fatalf("unmutated deploy.yml is already invalid: %v", err)
	}
	mutant := strings.Replace(raw, "cancel-in-progress: false", "cancel-in-progress: true", 1)
	if mutant == raw {
		t.Fatal("mutant did not apply: deploy.yml has no cancel-in-progress: false")
	}
	if err := deployShape([]byte(mutant)); err == nil {
		t.Fatal("cancel-in-progress: true went undetected")
	}
}

// TestDeployWorkflowBranchMutantFails proves the main-only trigger is load
// bearing too: drop it and the shape check is RED.
func TestDeployWorkflowBranchMutantFails(t *testing.T) {
	raw := string(readDeployWorkflow(t))
	mutant := strings.Replace(raw, "    branches: [main]\n", "", 1)
	if mutant == raw {
		t.Fatal("mutant did not apply: deploy.yml has no main branch filter")
	}
	if err := deployShape([]byte(mutant)); err == nil {
		t.Fatal("a deploy without the main-only branch filter went undetected")
	}
}

// TestDeployWorkflowForkPullRequestMutantFails proves the push/repository
// guard is load bearing: without it a fork PR whose source branch is named
// main would pass the branches filter and reach the privileged stage.
func TestDeployWorkflowForkPullRequestMutantFails(t *testing.T) {
	raw := string(readDeployWorkflow(t))
	mutant := strings.Replace(raw, "github.event.workflow_run.event == 'push' && ", "", 1)
	if mutant == raw {
		t.Fatal("mutant did not apply: deploy.yml has no push-event guard")
	}
	if err := deployShape([]byte(mutant)); err == nil {
		t.Fatal("a deploy that accepts a pull_request-triggered run went undetected")
	}
}

// TestDeployOkIsNotSuccessWhenAMacOSJobEndsCancelledOrFailed proves that the
// deploy-ok status is not success when a macOS job ends by its time limit,
// which GitHub reports as cancelled or failure (hk 10056). It reads the
// result wiring from deploy.yml, then runs the post step with a stub gh that
// records the posted state.
func TestDeployOkIsNotSuccessWhenAMacOSJobEndsCancelledOrFailed(t *testing.T) {
	var w deployWorkflow
	if err := yaml.Unmarshal(readDeployWorkflow(t), &w); err != nil {
		t.Fatal(err)
	}
	deployOk := w.Jobs["deploy-ok"]
	for _, job := range []string{"macos", "macos-shard"} {
		if !slices.Contains(deployOk.Needs, job) {
			t.Fatalf("deploy-ok does not wait for %s", job)
		}
	}
	var post string
	for _, step := range deployOk.Steps {
		if strings.Contains(step.Run, "context=deploy-ok") {
			post = step.Run
			if step.Env["MACOS_RESULT"] != "${{ needs.macos.result }}" || step.Env["MACOS_SHARD_RESULT"] != "${{ needs.macos-shard.result }}" {
				t.Fatalf("deploy-ok post step does not read the macOS job results: %v", step.Env)
			}
		}
	}
	if post == "" {
		t.Fatal("no step posts the deploy-ok commit status")
	}

	for _, tc := range []struct {
		name, macos, shard string
		wantSuccess        bool
	}{
		{"all green", "success", "success", true},
		{"macos cancelled", "cancelled", "success", false},
		{"macos-shard cancelled", "success", "cancelled", false},
		{"macos failed", "failure", "success", false},
		{"macos-shard failed", "success", "failure", false},
	} {
		state := postedDeployOkState(t, post, map[string]string{"MACOS_RESULT": tc.macos, "MACOS_SHARD_RESULT": tc.shard})
		t.Logf("%s: posted state %q", tc.name, state)
		if (state == "success") != tc.wantSuccess {
			t.Errorf("%s: posted state %q, want success=%t", tc.name, state, tc.wantSuccess)
		}
	}
}

// deploy-ok waits for every job of the deploy stage, reads its result and is
// not success when that job failed, was cancelled or was skipped.
func TestDeployOkIsNotSuccessWhenAGateJobDoesNotSucceed(t *testing.T) {
	var w deployWorkflow
	if err := yaml.Unmarshal(readDeployWorkflow(t), &w); err != nil {
		t.Fatal(err)
	}
	gate := map[string]string{
		"race": "RACE_RESULT", "macos": "MACOS_RESULT", "macos-shard": "MACOS_SHARD_RESULT",
		"release": "RELEASE_RESULT", "compat": "COMPAT_RESULT",
	}
	deployOk := w.Jobs["deploy-ok"]
	for name := range w.Jobs {
		if _, ok := gate[name]; !ok && name != "candidate" && name != "deploy-ok" {
			t.Errorf("deploy job %s is not listed as a gate job", name)
		}
	}
	var post string
	var env map[string]string
	for _, step := range deployOk.Steps {
		if strings.Contains(step.Run, "context=deploy-ok") {
			post, env = step.Run, step.Env
		}
	}
	if post == "" {
		t.Fatal("no step posts the deploy-ok commit status")
	}
	for job, variable := range gate {
		if !slices.Contains(deployOk.Needs, job) {
			t.Errorf("deploy-ok does not wait for %s", job)
		}
		if got, want := env[variable], "${{ needs."+job+".result }}"; got != want {
			t.Errorf("deploy-ok %s = %q, want %q", variable, got, want)
		}
		for _, result := range []string{"failure", "cancelled", "skipped"} {
			if state := postedDeployOkState(t, post, map[string]string{variable: result}); state == "success" {
				t.Errorf("%s %s: deploy-ok posted success", job, result)
			}
		}
	}
}

// postedDeployOkState runs the deploy-ok post step with a stub gh and returns
// the state it posts. A gate job not named in results succeeded.
func postedDeployOkState(t *testing.T, post string, results map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "gh-args")
	stub := filepath.Join(dir, "gh")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > '"+argsFile+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-e", "-c", post)
	cmd.Env = []string{
		"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"GITHUB_STEP_SUMMARY=" + filepath.Join(dir, "summary"),
		"GH_TOKEN=test", "REPO=owner/repo", "TARGET_SHA=" + strings.Repeat("a", 40),
		"POLICY_REVISION=test", "ARTIFACT_DIGEST=test", "RUN_ID=1", "RUN_URL=https://example.invalid/run/1",
		"RACE_RESULT=success", "MACOS_RESULT=success", "MACOS_SHARD_RESULT=success", "RELEASE_RESULT=success", "COMPAT_RESULT=success",
	}
	// Of two entries for one name, exec keeps the last.
	for name, result := range results {
		cmd.Env = append(cmd.Env, name+"="+result)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("post step: %v\n%s", err, out)
	}
	args, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, arg := range strings.Split(strings.TrimSpace(string(args)), "\n") {
		if state, ok := strings.CutPrefix(arg, "state="); ok {
			return state
		}
	}
	return ""
}

func TestDeployStageLeavesTheMergeGateAlone(t *testing.T) {
	raw, err := os.ReadFile(".mergewake/policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		RequiredChecks []string `yaml:"required_checks"`
		WatchChecks    []string `yaml:"watch_checks"`
	}
	if err := yaml.Unmarshal(raw, &policy); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(policy.RequiredChecks, []string{"test (ubuntu-latest)"}) {
		t.Errorf("required_checks changed: %v", policy.RequiredChecks)
	}
	if !slices.Equal(policy.WatchChecks, []string{"ci-ok"}) {
		t.Errorf("watch_checks must stay ci-ok: %v", policy.WatchChecks)
	}
}

// checkReleaseGate verifies that release.yml configures the main-stage gate:
// it runs on all non-PR events, requires checks, statuses, and actions read permissions,
// default context ci-ok switchable via PANEWIRE_RELEASE_GATE_CONTEXT, waits for check-runs
// and commit status, and fails early only when CONTEXT=ci-ok, the main CI push run is
// completed cancelled, and a definite zero of unfinished CI (any ref) dispatches created
// since then is probed by workflow (not head_sha). It rejects an empty probe read as zero,
// and requires a final verdict re-read before exiting 1.
func checkReleaseGate(raw []byte) error {
	var wf struct {
		Permissions struct {
			Contents string `yaml:"contents"`
			Checks   string `yaml:"checks"`
			Statuses string `yaml:"statuses"`
			Actions  string `yaml:"actions"`
		} `yaml:"permissions"`
		Jobs map[string]struct {
			If      string            `yaml:"if"`
			Needs   needsList         `yaml:"needs"`
			Outputs map[string]string `yaml:"outputs"`
			Steps   []struct {
				Env map[string]string `yaml:"env"`
				Run string            `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		return err
	}
	gate, ok := wf.Jobs["gate"]
	if !ok {
		return errors.New("release.yml has no gate job")
	}
	if gate.If != "github.event_name != 'pull_request'" {
		return fmt.Errorf("the release gate must run for every non-PR event: %q", gate.If)
	}
	if wf.Permissions.Checks != "read" || wf.Permissions.Statuses != "read" || wf.Permissions.Actions != "read" {
		return fmt.Errorf("the release gate needs checks: read, statuses: read, and actions: read: %+v", wf.Permissions)
	}
	var gateRun string
	var gateEnv map[string]string
	for _, step := range gate.Steps {
		if step.Env["CONTEXT"] != "" {
			gateRun, gateEnv = step.Run, step.Env
		}
	}
	if gateEnv["CONTEXT"] != "${{ vars.PANEWIRE_RELEASE_GATE_CONTEXT || 'ci-ok' }}" {
		return fmt.Errorf("the gate context must default to ci-ok and be switchable: %q", gateEnv["CONTEXT"])
	}
	if wf.Jobs["gate"].Outputs["reuse_ci_tests"] != "${{ steps.main-stage.outputs.reuse_ci_tests }}" {
		return errors.New("the gate must expose its verified main-CI test-reuse result")
	}
	for _, want := range []string{
		"gate_read() {",
		"check-runs?check_name=",
		"commits/${SHA}/status",
		"actions/runs?head_sha=${SHA}&event=push",
		`[ "$CONTEXT" = "ci-ok" ]`,
		`"completed cancelled "*)`,
		"actions/workflows/ci-any-ref.yml/runs?event=workflow_dispatch",
		`select(.status != "completed" and .created_at >= env.SINCE)`,
		`[ "$rescue_runs" = "0" ]`,
		"final=$(gate_read)",
		"reuse_ci_tests=false",
		"/actions/runs/([0-9]+)/job/",
		"actions/runs/${run_id}",
		`if [ "$CONTEXT" = "ci-ok" ] && [[ "$details" =~`,
		".github/workflows/ci.yml",
		`[ "$run_event" = "push" ]`,
		`[ "$run_branch" = "main" ]`,
		`[ "$run_sha" = "$SHA" ]`,
		`[ "$run_conclusion" = "success" ]`,
		`echo "success check run verified"; return 0`,
		`"success check run verified") reuse_ci_tests=true ;;`,
		"reuse_ci_tests=$reuse_ci_tests",
		"SECONDS",
		"sleep 30",
	} {
		if !strings.Contains(gateRun, want) {
			return fmt.Errorf("the release gate is missing required check or loop element %q", want)
		}
	}
	for _, want := range []string{
		`[ "$run_name" = "CI" ]`,
		`[ "$run_path" = ".github/workflows/ci.yml" ]`,
		`[ "$run_event" = "push" ]`,
		`[ "$run_branch" = "main" ]`,
		`[ "$run_sha" = "$SHA" ]`,
		`[ "$run_conclusion" = "success" ]`,
	} {
		if !strings.Contains(gateRun, want) {
			return fmt.Errorf("the test-reuse evidence check is missing %q", want)
		}
	}
	// An empty or failed probe read must never count as a definite zero.
	if strings.Contains(gateRun, `-z "$rescue_runs"`) {
		return errors.New("the release gate treats an empty rescue probe as zero; only a definite 0 may stop early")
	}
	for _, job := range []string{"build", "test", "publish"} {
		if !slices.Contains(wf.Jobs[job].Needs, "gate") {
			return fmt.Errorf("release job %s does not wait for the gate", job)
		}
	}
	if !strings.Contains(wf.Jobs["build"].If, "needs.gate.result == 'skipped'") {
		return errors.New("release job build must still run when the gate is skipped")
	}
	for _, job := range []string{"test", "test-shard"} {
		if !strings.Contains(wf.Jobs[job].If, "needs.gate.outputs.reuse_ci_tests != 'true'") {
			return fmt.Errorf("release job %s must run without verified main-CI evidence", job)
		}
	}
	publish := wf.Jobs["publish"]
	for _, job := range []string{"gate", "build", "test", "test-shard"} {
		if !slices.Contains(publish.Needs, job) {
			return fmt.Errorf("release publish must inspect %s", job)
		}
	}
	if !strings.Contains(publish.If, "!cancelled()") ||
		!strings.Contains(publish.If, "needs.gate.outputs.reuse_ci_tests == 'true'") ||
		!strings.Contains(publish.If, "needs.test.result == 'success'") ||
		!strings.Contains(publish.If, "needs.test-shard.result == 'success'") {
		return errors.New("release publish must stop on cancellation and reuse only verified main-CI evidence or require both fallback tests")
	}
	return nil
}

// TestReleaseWaitsForMainStage pins r2 §7: release.yml must not build or
// publish before the main-stage gate on the release commit is green. The gate
// is ci-ok today and deploy-ok after the switch, selected by a repository
// variable, so the switch is configuration rather than another code change.
func TestReleaseWaitsForMainStage(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkReleaseGate(raw); err != nil {
		t.Fatal(err)
	}
}

// TestReleaseGateCancelledMutantsFail proves through checkReleaseGate that
// each early-exit rule is load-bearing: dropping the cancelled early exit, the
// CONTEXT=ci-ok condition, the rescue-run zero check, probing by head_sha again,
// treating an empty probe as zero, counting only in_progress/queued, or dropping
// the final verdict re-read is rejected.
func TestReleaseGateCancelledMutantsFail(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkReleaseGate(raw); err != nil {
		t.Fatalf("unmutated release.yml is invalid: %v", err)
	}

	for _, tc := range []struct {
		name   string
		target string
		repl   string
	}{
		{
			name:   "drop cancelled early exit",
			target: `"completed cancelled "*)`,
			repl:   `"completed something_else "*)`,
		},
		{
			name:   "drop test-reuse CONTEXT=ci-ok condition",
			target: `if [ "$CONTEXT" = "ci-ok" ] && [[ "$details" =~`,
			repl:   `if true && [[ "$details" =~`,
		},
		{
			name:   "drop rescue-run zero check",
			target: `if [ "$rescue_runs" = "0" ]; then`,
			repl:   `if false; then`,
		},
		{
			name:   "probe by head_sha again",
			target: `actions/workflows/ci-any-ref.yml/runs?event=workflow_dispatch`,
			repl:   `actions/runs?head_sha=${SHA}&event=workflow_dispatch`,
		},
		{
			name:   "treat empty probe as zero",
			target: `[ "$rescue_runs" = "0" ]`,
			repl:   `[ -z "$rescue_runs" ] || [ "$rescue_runs" = "0" ]`,
		},
		{
			name:   "count only in_progress and queued",
			target: `select(.status != "completed" and .created_at >= env.SINCE)`,
			repl:   `select(.status == "in_progress" or .status == "queued")`,
		},
		{
			name:   "drop final verdict re-read",
			target: `final=$(gate_read)`,
			repl:   `final=pending`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := strings.Replace(string(raw), tc.target, tc.repl, 1)
			if mutant == string(raw) {
				t.Fatalf("mutant %q did not apply", tc.name)
			}
			if err := checkReleaseGate([]byte(mutant)); err == nil {
				t.Fatalf("mutant %q went undetected by checkReleaseGate", tc.name)
			}
		})
	}
}

// TestCIAnyRefDeploySuite proves suite=deploy reaches the deploy stage with
// the resolved sha, and that ci.yml is not asked for a suite it does not have.
func TestCIAnyRefDeploySuite(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/ci-any-ref.yml")
	if err != nil {
		t.Fatal(err)
	}
	var wf struct {
		On struct {
			WorkflowDispatch struct {
				Inputs map[string]struct {
					Options []string `yaml:"options"`
				} `yaml:"inputs"`
			} `yaml:"workflow_dispatch"`
		} `yaml:"on"`
		Jobs map[string]struct {
			If   string `yaml:"if"`
			Uses string `yaml:"uses"`
			With struct {
				Ref string `yaml:"ref"`
			} `yaml:"with"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(wf.On.WorkflowDispatch.Inputs["suite"].Options, "deploy") {
		t.Error("suite must offer deploy")
	}
	if wf.Jobs["ci"].If != "${{ inputs.suite != 'deploy' }}" {
		t.Errorf("the ci suite must not run for deploy: %s", wf.Jobs["ci"].If)
	}
	deploy := wf.Jobs["deploy"]
	if deploy.Uses != "./.github/workflows/deploy.yml" {
		t.Errorf("suite=deploy must call deploy.yml, got %q", deploy.Uses)
	}
	if deploy.With.Ref != "${{ needs.resolve.outputs.sha }}" {
		t.Errorf("suite=deploy must pass the resolved sha, got %q", deploy.With.Ref)
	}
	if !strings.Contains(wf.Jobs["status"].If, "inputs.suite != 'deploy'") {
		t.Error("the ci-ok status must not post for suite=deploy")
	}
}
