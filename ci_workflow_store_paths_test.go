package panewire

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestCIWorkflowStorePathsRunDatabaseJobs runs the store-paths step of ci.yml
// on a scratch repository, one commit per case.
func TestCIWorkflowStorePathsRunDatabaseJobs(t *testing.T) {
	var step string
	for _, candidate := range readCIPRJobs(t)["store-paths"].Steps {
		if strings.Contains(candidate.Run, "scripts/ci-store-paths.sh") {
			step = candidate.Run
		}
	}
	if step == "" {
		t.Fatal("store-paths does not run scripts/ci-store-paths.sh")
	}

	files := map[string]string{
		"rows.go":           "package panewire\nimport \"database/sql\"\nvar rows *sql.Rows\n",
		"rewrite.go":        "package panewire\nfunc (s *store) load() { s.db.Query(s.q(`SELECT ?`)) }\n",
		"plain.go":          "package panewire\nfunc plain() { req.URL.Query() }\n",
		"docs/notes.md":     "notes\n",
		"backend_test.go":   "package panewire\nimport \"testing\"\nfunc TestBackend(t *testing.T) { laneInboxBackends() }\n",
		"helpers_test.go":   "package panewire\nfunc laneInboxBackends() {}\n",
		"race_only_test.go": "//go:build race\n\npackage panewire\nimport \"testing\"\nfunc TestRace(t *testing.T) { laneInboxBackends() }\n",
		"plain_test.go":     "package panewire\nimport \"testing\"\nfunc TestPlain(t *testing.T) {}\n",
	}
	for _, path := range []string{"scripts/ci-store-paths.sh", "scripts/ci-db-tests.sh", "ci_db_tests_discovery_test.go"} {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		files[path] = string(source)
	}
	dir := t.TempDir()
	for path, source := range files {
		writeScratchFile(t, dir, path, source)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{
			"-c", "user.name=test", "-c", "user.email=test@example.invalid",
			"-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null",
		}, args...)...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "-b", "main")
	git("add", "-A")
	git("commit", "-q", "-m", "base")
	base := git("rev-parse", "HEAD")

	answer := func(t *testing.T, baseSHA string, env ...string) string {
		t.Helper()
		output := filepath.Join(t.TempDir(), "output")
		cmd := exec.Command("bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step)
		cmd.Dir = dir
		cmd.Env = append(append(os.Environ(), "BASE_SHA="+baseSHA, "GITHUB_OUTPUT="+output), env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("store-paths step: %v\n%s", err, out)
		}
		raw, err := os.ReadFile(output)
		if err != nil {
			t.Fatalf("no step output: %v\n%s", err, out)
		}
		return strings.TrimSpace(string(raw))
	}

	write := func(path, source string) func() {
		return func() { writeScratchFile(t, dir, path, source) }
	}
	edit := func(path string) func() { return write(path, files[path]+"\n// changed\n") }
	remove := func(path string) func() { return func() { git("rm", "-q", path) } }
	for _, tc := range []struct {
		name   string
		change func()
		run    bool
	}{
		{"a changed file that imports database/sql", edit("rows.go"), true},
		{"a changed file that calls q(", edit("rewrite.go"), true},
		{"a new SQL file", write("fresh.go", files["rows.go"]), true},
		{"a deleted SQL file", remove("rewrite.go"), true},
		{"a file that loses its SQL", write("rows.go", "package panewire\n"), true},
		{"a file that gains SQL", write("plain.go", files["rewrite.go"]), true},
		{"a renamed SQL file", func() { git("mv", "rows.go", "moved.go") }, true},
		{"a changed backend test file", edit("backend_test.go"), true},
		{"a changed race-only backend test file", edit("race_only_test.go"), true},
		{"a deleted backend test file", remove("backend_test.go"), true},
		{"a test file that loses its backend test", write("backend_test.go", "package panewire\n"), true},
		{"a new backend test file", write("fresh_test.go", "package panewire\nimport \"testing\"\nfunc TestFresh(t *testing.T) { laneInboxBackends() }\n"), true},
		{"a file with one of today's names", write("hub_postgres_migrations/0001_x.sql", "SELECT 1;\n"), true},
		{"a change to the results script", write("scripts/ci-db-results.sh", "#!/bin/sh\n"), true},
		// What the database jobs run on, each changed alone.
		{"a dependency change in go.mod", write("go.mod", "module example.invalid/m\n"), true},
		{"a change to go.sum", write("go.sum", "example.invalid/d v1.0.0 h1:x\n"), true},
		{"a change to the database launcher", write("scripts/ci-start-db.sh", "#!/bin/sh\n"), true},
		{"a change to the store copy probe", write("scripts/ci-store-copy-key-mutant.sh", "#!/bin/sh\n"), true},
		{"a change to the classifier", write("scripts/ci-store-paths.sh", files["scripts/ci-store-paths.sh"]+"\n# changed\n"), true},
		{"a change to the discovery source", edit("ci_db_tests_discovery_test.go"), true},
		{"a change to the workflow", write(".github/workflows/ci.yml", "name: CI\n"), true},
		{"a change to the toolchain setup", write(".github/actions/setup-go-cached/action.yml", "name: go\n"), true},
		{"a change to another workflow", write(".github/workflows/release.yml", "name: Release\n"), false},
		{"a change to docs", edit("docs/notes.md"), false},
		{"a root file without SQL", edit("plain.go"), false},
		{"a new root file without SQL", write("other.go", "package panewire\n"), false},
		{"a test file without backend tests", edit("plain_test.go"), false},
		{"a SQL file outside the root", write("internal/x/x.go", files["rows.go"]), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			git("checkout", "-q", "-B", "change", base)
			tc.change()
			git("add", "-A")
			git("commit", "-q", "-m", "change")
			if got, want := answer(t, base), "store="+map[bool]string{true: "true", false: "false"}[tc.run]; got != want {
				t.Errorf("%s, want %s", got, want)
			}
		})
	}

	// A command that fails says nothing about the change. Each case puts a
	// stand-in first in PATH that fails on one call and passes the rest on.
	for _, tc := range []struct{ name, tool, failOn, changed string }{
		{"a failing name match runs the jobs", "grep", "lane_inbox", "docs/notes.md"},
		{"a failing backend file match runs the jobs", "grep", "xF", "plain_test.go"},
		{"a failing backend file list runs the jobs", "awk", "NF == 2", "backend_test.go"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			git("checkout", "-q", "-B", "change", base)
			edit(tc.changed)()
			git("commit", "-q", "-am", "change")
			tool, err := exec.LookPath(tc.tool)
			if err != nil {
				t.Fatal(err)
			}
			bin := t.TempDir()
			standIn := "#!/bin/sh\nfor arg; do case \"$arg\" in *'" + tc.failOn + "'*) exit 2 ;; esac; done\nexec '" + tool + "' \"$@\"\n"
			if err := os.WriteFile(filepath.Join(bin, tc.tool), []byte(standIn), 0o700); err != nil {
				t.Fatal(err)
			}
			if got := answer(t, base, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")); got != "store=true" {
				t.Errorf("%s, want store=true", got)
			}
		})
	}

	// From here the branch changes docs alone, which answers false, so true
	// can only come from the failure.
	git("checkout", "-q", "-B", "change", base)
	edit("docs/notes.md")()
	git("commit", "-q", "-am", "docs")
	t.Run("an unknown base runs the jobs", func(t *testing.T) {
		if got := answer(t, strings.Repeat("0", 40)); got != "store=true" {
			t.Errorf("%s, want store=true", got)
		}
	})
	t.Run("a failing discovery runs the jobs", func(t *testing.T) {
		write("plain_test.go", "package panewire\nfunc broken( {\n")()
		git("commit", "-q", "-am", "broken test file")
		if got := answer(t, base); got != "store=true" {
			t.Errorf("%s, want store=true", got)
		}
	})
}
