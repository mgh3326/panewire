package panewire

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type ciWorkflow struct {
	Concurrency struct {
		Group  string `yaml:"group"`
		Cancel bool   `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Jobs map[string]struct {
		If       string   `yaml:"if"`
		RunsOn   any      `yaml:"runs-on"`
		Strategy any      `yaml:"strategy"`
		Services any      `yaml:"services"`
		Needs    []string `yaml:"needs"`
		Uses     string   `yaml:"uses"`
		Continue bool     `yaml:"continue-on-error"`
		Steps    []struct {
			Name string `yaml:"name"`
			Run  string `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func readCI(t *testing.T, path string) ciWorkflow {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var w ciWorkflow
	if err := yaml.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	return w
}
func TestCITiers(t *testing.T) {
	w := readCI(t, ".github/workflows/ci.yml")
	// One group per ref (policy/fleet-ci-main-cancel, mergewake docs/ci-policy.md):
	// a constant group such as 'ci-main' is reported as not per ref.
	if !w.Concurrency.Cancel || !strings.Contains(w.Concurrency.Group, "format('ci-push-{0}', github.ref)") {
		t.Fatal("main concurrency must cancel older runs, grouped per ref")
	}
	if !strings.Contains(w.Concurrency.Group, "format('ci-pr-{0}', github.event.pull_request.number)") {
		t.Fatal("a pull request's new run must cancel its older run")
	}
	postOnly := map[string]string{
		"post-test":  `${{ !cancelled() && github.event_name != 'pull_request' && contains(fromJSON('["all","test"]'), inputs.suite || 'all') && !(needs.reuse.result == 'success' && needs.reuse.outputs.tests == 'true') }}`,
		"post-shard": `${{ !cancelled() && github.event_name != 'pull_request' && contains(fromJSON('["all","test"]'), inputs.suite || 'all') && !(needs.reuse.result == 'success' && needs.reuse.outputs.tests == 'true') }}`,
		// postgres also runs on a pull request that touches the inbox store
		// (store-paths), because the production hub keeps its inbox there.
		// Only an answer of 'false' skips it, so a failed store-paths runs it.
		"postgres": `${{ !cancelled() && ((github.event_name != 'pull_request' && contains(fromJSON('["all","postgres"]'), inputs.suite || 'all') && !(needs.reuse.result == 'success' && needs.reuse.outputs.db == 'true')) || (github.event_name == 'pull_request' && needs.store-paths.outputs.store != 'false')) }}`,
		// mysql is postgres's twin (hk 4898): the same store contract suite
		// on a MySQL service container, under the same gate.
		"mysql": `${{ !cancelled() && ((github.event_name != 'pull_request' && contains(fromJSON('["all","mysql"]'), inputs.suite || 'all') && !(needs.reuse.result == 'success' && needs.reuse.outputs.db == 'true')) || (github.event_name == 'pull_request' && needs.store-paths.outputs.store != 'false')) }}`,
	}
	for name, job := range w.Jobs {
		if condition, ok := postOnly[name]; ok && job.If == condition {
			continue
		}
		if name == "store-paths" && job.If != "${{ github.event_name == 'pull_request' }}" {
			t.Errorf("store-paths must run on pull requests only: %s", job.If)
		}
		runner, _ := yaml.Marshal([]any{job.RunsOn, job.Strategy})
		if strings.Contains(string(runner), "vars.") || strings.Contains(string(runner), "vars[") || strings.Contains(strings.ToLower(string(runner)), "self-hosted") || strings.Contains(strings.ToLower(string(runner)), "macos") {
			t.Errorf("PR-reachable job %s has unsafe runner: %s", name, runner)
		}
		services, _ := yaml.Marshal(job.Services)
		if strings.Contains(strings.ToLower(string(services)), "postgres") || strings.Contains(strings.ToLower(string(services)), "mysql") {
			t.Errorf("PR-reachable job %s has a database service", name)
		}
		for _, step := range job.Steps {
			if strings.Contains(step.Run, "-race") || strings.Contains(step.Run, "postgres:") || strings.Contains(step.Run, "mysql:") {
				t.Errorf("PR-reachable job %s runs heavy check", name)
			}
		}
	}
	for _, name := range []string{"postgres", "mysql"} {
		if !slices.Contains(w.Jobs[name].Needs, "store-paths") {
			t.Errorf("%s must need store-paths to decide pull request runs", name)
		}
	}
	for _, name := range []string{"post-test", "post-shard", "postgres", "mysql"} {
		job := w.Jobs[name]
		if job.If != postOnly[name] {
			t.Errorf("%s is not post-only (or, for postgres, not store-gated)", name)
		}
		runner, _ := yaml.Marshal(job.RunsOn)
		if !strings.Contains(string(runner), "vars.PANEWIRE_POST_") {
			t.Errorf("%s missing post runner", name)
		}
		// ci-any-ref runs any ref through workflow_call; only a reviewed
		// main push may reach a runner chosen by repository variable.
		if !strings.Contains(string(runner), "github.event_name == 'push' && github.ref == 'refs/heads/main' && vars.PANEWIRE_POST_") {
			t.Errorf("%s post runner is not limited to main pushes: %s", name, runner)
		}
	}
	post := w.Jobs["post-test"]
	var runs string
	for _, step := range post.Steps {
		runs += step.Run + "\n"
	}
	for _, want := range []string{"gofmt -l .", "go vet ./...", "go list ./... | grep -v -x", "xargs go test", "sh -n"} {
		if !strings.Contains(runs, want) {
			t.Errorf("post-test missing %s", want)
		}
	}
	// The root package runs in post-shard (hk 5492), never as one unsharded
	// `go test ./...` on a single runner.
	if strings.Contains(runs, "go test ./...") {
		t.Error("post-test runs the root package unsharded; the root package belongs to post-shard")
	}
	var shardRuns string
	for _, step := range w.Jobs["post-shard"].Steps {
		shardRuns += step.Run + "\n"
	}
	if !strings.Contains(shardRuns, "scripts/ci-test-shard.sh ${{ matrix.shard }}") {
		t.Error("post-shard does not run scripts/ci-test-shard.sh with its matrix value")
	}
	// The heavy checks moved to deploy.yml (r2 §1): the main stage keeps the
	// basic set and must not run a race pin or a macOS runner.
	if strings.Contains(runs, "-race") {
		t.Error("post-test still runs a race pin; race belongs to deploy.yml")
	}
	if _, ok := w.Jobs["test-macos"]; ok {
		t.Error("macOS belongs to deploy.yml, not the main stage")
	}
	pg := w.Jobs["postgres"]
	var pgRuns string
	for _, step := range pg.Steps {
		pgRuns += step.Name + "\n" + step.Run + "\n"
	}
	if !strings.Contains(pgRuns, "go test -count=1 -v") {
		t.Error("main stage must run the Postgres suite without -race")
	}
	if !strings.Contains(pgRuns, "migration and startup") {
		t.Error("main stage must run the migration and startup check")
	}
	// MySQL binds its published port to runner loopback in the shared launcher.
	if raw, err := os.ReadFile("scripts/ci-start-db.sh"); err != nil {
		t.Fatal(err)
	} else if !strings.Contains(string(raw), "127.0.0.1:53306:3306") {
		t.Error("the MySQL container must publish its port on 127.0.0.1 only")
	}
	var myRuns string
	for _, step := range w.Jobs["mysql"].Steps {
		myRuns += step.Name + "\n" + step.Run + "\n"
	}
	if !strings.Contains(myRuns, "go test -count=1 -v") || !strings.Contains(myRuns, "MySQL") {
		t.Error("main stage must run the MySQL suite without -race")
	}
	gate := w.Jobs["ci-ok"]
	if gate.If != "${{ always() && (contains(needs.*.result, 'failure') || !contains(needs.*.result, 'cancelled') || (!cancelled() && needs.test.result != 'cancelled' && needs.post-test.result != 'cancelled' && needs.post-shard.result != 'cancelled' && needs.postgres.result != 'cancelled' && needs.mysql.result != 'cancelled' && needs.auto-tag-test.result != 'cancelled')) }}" {
		t.Fatal("ci-ok cancellation rule changed")
	}
	for _, required := range []string{"test", "post-test", "post-shard", "postgres", "mysql", "auto-tag-test", "store-paths", "reuse"} {
		if !slices.Contains(gate.Needs, required) {
			t.Errorf("ci-ok must need %s", required)
		}
	}
	if slices.Contains(gate.Needs, "test-macos") {
		t.Fatal("macOS is not a main-stage job")
	}
	raw, err := os.ReadFile(".github/workflows/ci-any-ref.yml")
	if err != nil {
		t.Fatal(err)
	}
	var any struct {
		Jobs map[string]struct {
			Uses string            `yaml:"uses"`
			Env  map[string]string `yaml:"env"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &any); err != nil {
		t.Fatal(err)
	}
	if any.Jobs["ci"].Uses != "./.github/workflows/ci.yml" {
		t.Fatal("dispatch must call post suite")
	}
	if !strings.Contains(any.Jobs["status"].Env["RESULT"], "needs.ci.outputs.ok == 'true'") {
		t.Fatal("dispatch status must use the gate output")
	}
	raw, err = os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var trigger struct {
		On struct {
			WorkflowCall struct {
				Outputs map[string]struct {
					Value string `yaml:"value"`
				} `yaml:"outputs"`
			} `yaml:"workflow_call"`
		} `yaml:"on"`
	}
	if err := yaml.Unmarshal(raw, &trigger); err != nil {
		t.Fatal(err)
	}
	if trigger.On.WorkflowCall.Outputs["ok"].Value != "${{ jobs.ci-ok.outputs.ok }}" {
		t.Fatal("reusable workflow must expose the gate output")
	}
	raw, err = os.ReadFile(".mergewake/policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		RequiredChecks []string `yaml:"required_checks"`
	}
	if err := yaml.Unmarshal(raw, &policy); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(policy.RequiredChecks, "test (ubuntu-latest)") {
		t.Fatal("Linux check must remain required")
	}
	for _, check := range policy.RequiredChecks {
		if strings.Contains(strings.ToLower(check), "macos") {
			t.Fatal("macOS must remain advisory")
		}
	}
}
func TestCIGateResults(t *testing.T) {
	gate := readCI(t, ".github/workflows/ci.yml").Jobs["ci-ok"]
	// post is post-test (the non-root packages); shard is post-shard (the root
	// package's shards, hk 5492). Both follow the same suite rule.
	for _, tc := range []struct {
		event, suite, test, post, shard, pg, my, auto string
		ok                                            bool
	}{
		{"pull_request", "all", "success", "skipped", "skipped", "skipped", "skipped", "success", true},
		{"pull_request", "all", "failure", "skipped", "skipped", "skipped", "skipped", "success", false},
		{"push", "all", "skipped", "success", "success", "success", "success", "success", true},
		{"push", "all", "skipped", "success", "success", "failure", "success", "success", false},
		{"push", "all", "skipped", "success", "success", "success", "failure", "success", false},
		{"push", "all", "skipped", "success", "success", "success", "skipped", "success", false},
		// A failed or cancelled shard fails the gate even when post-test passed.
		{"push", "all", "skipped", "success", "failure", "success", "success", "success", false},
		{"push", "all", "skipped", "success", "cancelled", "success", "success", "success", false},
		{"workflow_dispatch", "test", "skipped", "success", "success", "skipped", "skipped", "success", true},
		{"workflow_dispatch", "test", "skipped", "success", "failure", "skipped", "skipped", "success", false},
		{"workflow_dispatch", "postgres", "skipped", "skipped", "skipped", "success", "skipped", "success", true},
		{"workflow_dispatch", "mysql", "skipped", "skipped", "skipped", "skipped", "success", "success", true},
		{"workflow_dispatch", "mysql", "skipped", "skipped", "skipped", "skipped", "failure", "success", false},
		{"workflow_dispatch", "mysql", "skipped", "skipped", "skipped", "success", "success", "success", false},
		{"push", "all", "skipped", "success", "success", "success", "success", "failure", false},
		{"push", "unknown", "skipped", "skipped", "skipped", "skipped", "skipped", "success", false},
	} {
		cmd := exec.Command("bash", "-e", "-c", gate.Steps[0].Run)
		cmd.Env = append(os.Environ(), "EVENT="+tc.event, "SUITE="+tc.suite, "TEST_RESULT="+tc.test, "POST_TEST_RESULT="+tc.post, "POST_SHARD_RESULT="+tc.shard, "POSTGRES_RESULT="+tc.pg, "MYSQL_RESULT="+tc.my, "AUTO_TAG_RESULT="+tc.auto)
		out, err := cmd.CombinedOutput()
		if (err == nil) != tc.ok {
			t.Errorf("%+v: %s %v", tc, out, err)
		}
	}
}
