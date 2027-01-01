package panewire

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// ciFakeGH answers `gh api <endpoint>` from a file named after the endpoint,
// fails like an API error when there is none, and hangs when "hang" exists.
const ciFakeGH = `#!/bin/sh
[ "$1" = api ] && [ "$#" = 2 ] || exit 2
[ ! -f "$FAKE_GH_DIR/hang" ] || exec sleep 30
file="$FAKE_GH_DIR/$(printf %s "$2" | tr '/?=&' '____')"
[ -f "$file" ] || { echo "gh: HTTP 502" >&2; exit 1; }
exec cat "$file"
`

// TestCIReuseTreeLookup runs scripts/ci-reuse-tree.py in a scratch repository
// against a fake gh. The artifact's file is the one ci-ok's record step of
// ci.yml writes there.
func TestCIReuseTreeLookup(t *testing.T) {
	script, err := filepath.Abs("scripts/ci-reuse-tree.py")
	if err != nil {
		t.Fatal(err)
	}
	repo := t.TempDir()
	writeScratchFile(t, repo, "file.txt", "content\n")
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{
			"-c", "user.name=test", "-c", "user.email=test@example.invalid",
			"-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null",
		}, args...)...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "-b", "main")
	git("add", "-A")
	git("commit", "-q", "-m", "base")
	base := git("rev-parse", "HEAD^{tree}")
	writeScratchFile(t, repo, "file.txt", "changed\n")
	git("commit", "-q", "-am", "change")
	tree := git("rev-parse", "HEAD^{tree}")

	var step string
	for _, candidate := range readCIReuseJobs(t)["ci-ok"].Steps {
		if candidate.ID == "tree" {
			step = candidate.Run
		}
	}
	record := func(store string) []byte {
		t.Helper()
		temp := t.TempDir()
		output := filepath.Join(temp, "output")
		cmd := exec.Command("bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(), "STORE="+store, "RUNNER_TEMP="+temp, "GITHUB_OUTPUT="+output)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("record step: %v\n%s", err, out)
		}
		if raw, err := os.ReadFile(output); err != nil || string(raw) != "tree="+tree+"\n" {
			t.Fatalf("record step output %q, want the tree %s: %v", raw, tree, err)
		}
		raw, err := os.ReadFile(filepath.Join(temp, "tested-tree.json"))
		if err != nil {
			t.Fatal(err)
		}
		var holds map[string]any
		if err := json.Unmarshal(raw, &holds); err != nil {
			t.Fatal(err)
		}
		if len(holds) != 3 || holds["tree"] != tree || holds["store"] != store || holds["base"] != base {
			t.Fatalf("record holds %v, want tree %s, store %q and base %s", holds, tree, store, base)
		}
		return raw
	}
	zipped := func(content []byte) []byte {
		t.Helper()
		var buffer bytes.Buffer
		archive := zip.NewWriter(&buffer)
		file, err := archive.Create("tested-tree.json")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write(content); err != nil {
			t.Fatal(err)
		}
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
		return buffer.Bytes()
	}
	encode := func(value any) []byte {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	// answers is what the fake API serves: one artifact of one run, and the
	// tree and CI push runs of the head main had before the push.
	before := strings.Repeat("b", 40)
	type answers struct {
		artifacts []map[string]any
		run       map[string]any
		file      []byte
		mainRuns  []map[string]any
		mainTree  string
	}
	passing := func() answers {
		return answers{
			artifacts: []map[string]any{{"id": 7, "name": "tested-tree-" + tree, "expired": false, "workflow_run": map[string]any{"id": 101}}},
			run: map[string]any{
				"path": ".github/workflows/ci.yml", "event": "pull_request", "status": "completed", "conclusion": "success",
				"head_repository": map[string]any{"full_name": ciReuseRepository},
			},
			file:     zipped(record("false")),
			mainTree: base,
			mainRuns: []map[string]any{{
				"path": ".github/workflows/ci.yml", "event": "push", "head_branch": "main", "head_sha": before,
				"status": "completed", "conclusion": "success",
				"head_repository": map[string]any{"full_name": ciReuseRepository},
			}},
		}
	}
	mainRunField := func(key string, value any) func(*answers) {
		return func(a *answers) { a.mainRuns[0][key] = value }
	}
	runField := func(key string, value any) func(*answers) {
		return func(a *answers) { a.run[key] = value }
	}
	const (
		list     = "repos_owner_repo_actions_artifacts_name_tested-tree-"
		run101   = "repos_owner_repo_actions_runs_101"
		file7    = "repos_owner_repo_actions_artifacts_7_zip"
		mainList = "repos_owner_repo_actions_workflows_ci.yml_runs_head_sha_"
		commit   = "repos_owner_repo_git_commits_"
		all      = "tests=true\ndb=true\n"
		testOnly = "tests=true\ndb=false\n"
		nothing  = "tests=false\ndb=false\n"
	)
	for _, tc := range []struct {
		name   string
		change func(*answers)
		// missing names an endpoint that answers with an API error.
		missing string
		hang    bool
		want    string
	}{
		{name: "a match", want: all},
		{name: "store true", change: func(a *answers) { a.file = zipped(record("true")) }, want: testOnly},
		{name: "store-paths gave no answer", change: func(a *answers) { a.file = zipped(record("")) }, want: testOnly},
		{name: "the main run before the push failed", change: mainRunField("conclusion", "failure"), want: testOnly},
		{name: "the main run before the push was cancelled", change: mainRunField("conclusion", "cancelled"), want: testOnly},
		{name: "the main run before the push is still running", change: func(a *answers) {
			a.mainRuns[0]["status"], a.mainRuns[0]["conclusion"] = "in_progress", nil
		}, want: testOnly},
		{name: "no main run before the push", change: func(a *answers) { a.mainRuns = []map[string]any{} }, want: testOnly},
		{name: "a green run of another commit", change: mainRunField("head_sha", strings.Repeat("c", 40)), want: testOnly},
		{name: "a green run that is not a push", change: mainRunField("event", "workflow_dispatch"), want: testOnly},
		{name: "API error on the main run", missing: mainList, want: nothing},
		// As when a direct push restores an earlier tree: the run judged
		// another change than the one pushed.
		{name: "the run merged into another tree than main had", change: func(a *answers) { a.mainTree = strings.Repeat("d", 40) }, want: testOnly},
		{name: "an artifact without a base", change: func(a *answers) {
			a.file = zipped(encode(map[string]any{"tree": tree, "store": "false"}))
		}, want: testOnly},
		{name: "API error on the commit before the push", missing: commit, want: nothing},
		{name: "no artifact", change: func(a *answers) { a.artifacts = []map[string]any{} }, want: nothing},
		{name: "expired", change: func(a *answers) { a.artifacts[0]["expired"] = true }, want: nothing},
		{name: "an artifact of another name", change: func(a *answers) { a.artifacts[0]["name"] = "tested-tree-0000" }, want: nothing},
		{name: "run of another workflow", change: runField("path", ".github/workflows/other.yml"), want: nothing},
		{name: "event push", change: runField("event", "push"), want: nothing},
		{name: "conclusion failure", change: runField("conclusion", "failure"), want: nothing},
		{name: "run still in progress", change: func(a *answers) {
			a.run["status"], a.run["conclusion"] = "in_progress", nil
		}, want: nothing},
		{name: "head repository of a fork", change: runField("head_repository", map[string]any{"full_name": "fork/repo"}), want: nothing},
		{name: "JSON with another tree", change: func(a *answers) {
			a.file = zipped(encode(map[string]any{"tree": strings.Repeat("0", 40), "store": "false"}))
		}, want: nothing},
		{name: "an unreadable archive", change: func(a *answers) { a.file = []byte("not a zip") }, want: nothing},
		{name: "unreadable JSON", change: func(a *answers) { a.file = zipped([]byte("{")) }, want: nothing},
		{name: "API error on the list", missing: list, want: nothing},
		{name: "API error on the run", missing: run101, want: nothing},
		{name: "API error on the download", missing: file7, want: nothing},
		{name: "no answer within the timeout", hang: true, want: nothing},
		{name: "a passing run behind one that does not count", change: func(a *answers) {
			a.artifacts = append([]map[string]any{{"id": 8, "name": "tested-tree-" + tree, "expired": true, "workflow_run": map[string]any{"id": 102}}}, a.artifacts...)
		}, want: all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := passing()
			if tc.change != nil {
				tc.change(&served)
			}
			fake := t.TempDir()
			for endpoint, body := range map[string][]byte{
				list + tree + "_per_page_100": encode(map[string]any{"total_count": len(served.artifacts), "artifacts": served.artifacts}),
				run101:                        encode(served.run),
				commit + before:               encode(map[string]any{"tree": map[string]any{"sha": served.mainTree}}),
				mainList + before + "_event_push_branch_main_per_page_100": encode(map[string]any{"workflow_runs": served.mainRuns}),
				file7: served.file,
			} {
				if tc.missing == "" || !strings.HasPrefix(endpoint, tc.missing) {
					writeScratchFile(t, fake, endpoint, string(body))
				}
			}
			env := []string{"FAKE_GH_DIR=" + fake, "GITHUB_REPOSITORY=" + ciReuseRepository, "BEFORE_SHA=" + before}
			if tc.hang {
				writeScratchFile(t, fake, "hang", "")
				env = append(env, "PANEWIRE_REUSE_TIMEOUT=1")
			}
			bin := t.TempDir()
			if err := os.WriteFile(filepath.Join(bin, "gh"), []byte(ciFakeGH), 0o700); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			cmd := exec.Command("python3", script)
			cmd.Dir = repo
			cmd.Env = append(append(os.Environ(), env...), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err != nil {
				t.Fatalf("the lookup must not fail: %v\n%s", err, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Errorf("answered %q, want %q\n%s", stdout.String(), tc.want, stderr.String())
			}
			if relied := strings.Contains(stderr.String(), "relied on run 101"); relied != (tc.want != nothing) {
				t.Errorf("the log must name the run it relied on, and only then:\n%s", stderr.String())
			}
			if tc.hang && !strings.Contains(stderr.String(), "TimeoutExpired") {
				t.Errorf("want a timeout:\n%s", stderr.String())
			}
		})
	}
}
