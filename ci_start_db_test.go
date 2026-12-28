package panewire

import (
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestCIStartDBPullAndHealth(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pulls      string
		healthy    bool
		wantErr    bool
		wantPulls  int
		wantRun    string
		wantOutput string
	}{
		{name: "hub succeeds", pulls: "ok", healthy: true, wantPulls: 1, wantRun: "postgres:17", wantOutput: "Docker Hub"},
		{name: "mirror succeeds", pulls: "fail,ok", healthy: true, wantPulls: 2, wantRun: "public.ecr.aws/docker/library/postgres:17", wantOutput: "AWS public mirror"},
		{name: "second round hub succeeds", pulls: "fail,fail,ok", healthy: true, wantPulls: 3, wantRun: "postgres:17", wantOutput: "Docker Hub"},
		{name: "all pulls fail", pulls: "fail,fail,fail,fail,fail,fail", wantErr: true, wantPulls: 6, wantOutput: "postgres:17"},
		{name: "health timeout logs container", pulls: "ok", wantErr: true, wantPulls: 1, wantRun: "postgres:17", wantOutput: "last container logs:\ncontainer log tail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "docker.log")
			pullIndex := filepath.Join(dir, "pull-index")
			fakeDocker := filepath.Join(dir, "docker")
			writeCIDBFixture(t, fakeDocker, `#!/usr/bin/env bash
set -eu
printf '%s\n' "$*" >> "$FAKE_DOCKER_LOG"
case "$1" in
  rm) exit 0 ;;
  pull)
    n=0
    [ ! -f "$FAKE_PULL_INDEX" ] || n=$(cat "$FAKE_PULL_INDEX")
    n=$((n + 1))
    echo "$n" > "$FAKE_PULL_INDEX"
    IFS=, read -r -a outcomes <<< "$FAKE_PULLS"
    [ "${outcomes[$((n - 1))]}" = ok ]
    ;;
  run) exit 0 ;;
  inspect) [ "$FAKE_HEALTHY" = yes ] && echo healthy || echo starting ;;
  exec) echo "PostgreSQL 17.0" ;;
  logs) echo "container log tail" ;;
esac
`)
			sleepLog := filepath.Join(dir, "sleep.log")
			writeCIDBFixture(t, filepath.Join(dir, "fake-sleep"), "#!/usr/bin/env bash\nprintf '%s\\n' \"$1\" >> \"$FAKE_SLEEP_LOG\"\n")
			env := append(os.Environ(),
				"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"FAKE_DOCKER_LOG="+log,
				"FAKE_PULL_INDEX="+pullIndex,
				"FAKE_SLEEP_LOG="+sleepLog,
				"FAKE_PULLS="+tc.pulls,
				"FAKE_HEALTHY="+map[bool]string{true: "yes", false: "no"}[tc.healthy],
				"CI_DB_SLEEP="+filepath.Join(dir, "fake-sleep"),
			)
			cmd := exec.Command("scripts/ci-start-db.sh", "postgres")
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.wantErr {
				t.Fatalf("script error = %v, wantErr %t; output:\n%s", err, tc.wantErr, out)
			}
			if !strings.Contains(string(out), tc.wantOutput) {
				t.Errorf("output %q does not contain %q", out, tc.wantOutput)
			}
			if tc.name == "all pulls fail" && strings.Count(strings.TrimSpace(string(out)), "\n") != 0 {
				t.Errorf("failed pulls must print one line, got %q", out)
			}
			if tc.name == "all pulls fail" {
				delays, readErr := os.ReadFile(sleepLog)
				if readErr != nil || strings.TrimSpace(string(delays)) != "10\n30" {
					t.Errorf("retry delays = %q, read error %v; want 10 then 30 seconds", delays, readErr)
				}
			}
			calls, readErr := os.ReadFile(log)
			if readErr != nil {
				t.Fatal(readErr)
			}
			lines := strings.Split(strings.TrimSpace(string(calls)), "\n")
			pulls := 0
			runLine := ""
			for _, line := range lines {
				if strings.HasPrefix(line, "pull ") {
					pulls++
				}
				if strings.HasPrefix(line, "run ") {
					runLine = line
				}
			}
			if pulls != tc.wantPulls {
				t.Errorf("made %d pulls, want %d: %s", pulls, tc.wantPulls, calls)
			}
			if tc.wantRun == "" {
				if runLine != "" {
					t.Errorf("ran an image after all pulls failed: %s", runLine)
				}
			} else if !strings.Contains(runLine, tc.wantRun) {
				t.Errorf("run command %q does not use %q", runLine, tc.wantRun)
			}
			if !tc.wantErr || tc.wantRun != "" {
				if len(lines) == 0 || lines[0] != "rm -f panewire-ci-postgres" {
					t.Errorf("did not remove leftover container first: %s", calls)
				}
			}
		})
	}
}

func TestCIStartDBUsage(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "no arguments"},
		{name: "unknown", args: []string{"unknown"}},
		{name: "too many valid", args: []string{"postgres", "mysql"}},
		{name: "valid then unknown", args: []string{"mysql", "unknown"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "docker.log")
			writeCIDBFixture(t, filepath.Join(dir, "docker"), "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> \"$FAKE_DOCKER_LOG\"\n")
			cmd := exec.Command("scripts/ci-start-db.sh", tc.args...)
			cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "FAKE_DOCKER_LOG="+log)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "usage:") {
				t.Fatalf("error=%v output=%q; want usage error", err, out)
			}
			calls, readErr := os.ReadFile(log)
			if readErr == nil && len(calls) > 0 {
				t.Fatalf("usage error called docker: %q", calls)
			}
			if readErr != nil && !os.IsNotExist(readErr) {
				t.Fatalf("read docker log: %v", readErr)
			}
		})
	}
}

func TestCIWorkflowsStartAndRemoveDatabases(t *testing.T) {
	for _, path := range []string{".github/workflows/ci.yml", ".github/workflows/deploy.yml", ".github/workflows/schema-doc.yml"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "services:") {
			t.Errorf("%s still declares a services block", path)
		}
	}
	checks := []struct {
		path, job, database, url string
		workflowRevision         bool
	}{
		{".github/workflows/ci.yml", "postgres", "postgres", "postgres://postgres@localhost:55432/panewire?sslmode=disable", true},
		{".github/workflows/ci.yml", "mysql", "postgres", "postgres://postgres@localhost:55432/panewire?sslmode=disable", true},
		{".github/workflows/ci.yml", "mysql", "mysql", "mysql://root@127.0.0.1:53306/panewire", true},
		{".github/workflows/deploy.yml", "postgres", "postgres", "postgres://postgres@localhost:55432/panewire?sslmode=disable", true},
		{".github/workflows/schema-doc.yml", "schema-doc", "mysql", "mysql://root@127.0.0.1:53306/panewire", false},
	}
	for _, check := range checks {
		t.Run(check.path+"/"+check.job+"/"+check.database, func(t *testing.T) {
			job := readCIDBWorkflowJobs(t, check.path)[check.job]
			start, cleanup, firstTest := -1, -1, -1
			launcherCheckout := -1
			urlSeen := false
			for i, step := range job.Steps {
				launcherPath := "scripts/ci-start-db.sh " + check.database
				if check.workflowRevision {
					launcherPath = ".ci-launcher/" + launcherPath
				}
				if step.Run == launcherPath {
					start = i
				}
				if step.With["path"] == ".ci-launcher" {
					launcherCheckout = i
					if step.With["ref"] != "${{ job.workflow_sha }}" ||
						step.With["repository"] != "${{ job.workflow_repository }}" ||
						step.With["sparse-checkout"] != "scripts/ci-start-db.sh" ||
						step.With["sparse-checkout-cone-mode"] != "false" {
						t.Errorf("workflow launcher checkout is not pinned to its source workflow: %+v", step.With)
					}
					if !strings.Contains(step.Uses, "actions/checkout@") {
						t.Errorf("launcher source is not checked out with actions/checkout: %+v", step)
					}
				}
				if strings.Contains(step.Run, "docker rm -f panewire-ci-"+check.database) && step.If == "always()" {
					cleanup = i
				}
				if firstTest < 0 && strings.Contains(step.Run, "go test ") {
					firstTest = i
				}
				for _, value := range step.Env {
					if value == check.url {
						urlSeen = true
					}
				}
			}
			cleanupTail := cleanup >= 0
			for _, step := range job.Steps[cleanup+1:] {
				if !strings.Contains(step.Run, "docker rm -f panewire-ci-") || step.If != "always()" {
					cleanupTail = false
				}
			}
			if start < 0 || cleanup < 0 || firstTest < 0 || !(start < firstTest && cleanup > firstTest) || !cleanupTail ||
				(check.workflowRevision && (launcherCheckout < 0 || launcherCheckout >= start)) ||
				(!check.workflowRevision && launcherCheckout >= 0) {
				t.Errorf("database start/test/cleanup ordering is invalid: launcher checkout=%d start=%d test=%d cleanup=%d", launcherCheckout, start, firstTest, cleanup)
			}
			if !urlSeen {
				t.Errorf("job does not use expected URL %q", check.url)
			}
			parsedURL, err := url.Parse(check.url)
			if err != nil {
				t.Fatalf("parse database URL: %v", err)
			}
			wantPort := parsedURL.Port() + ":5432"
			if check.database == "mysql" {
				wantPort = parsedURL.Hostname() + ":" + parsedURL.Port() + ":3306"
			}
			if gotPort := runCIDBLauncherAndReadPort(t, check.database); gotPort != wantPort {
				t.Errorf("launcher publishes %q for %s, URL %q requires %q", gotPort, check.database, check.url, wantPort)
			}
		})
	}
}

func runCIDBLauncherAndReadPort(t *testing.T, database string) string {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "docker.log")
	writeCIDBFixture(t, filepath.Join(dir, "docker"), `#!/usr/bin/env bash
set -eu
printf '%s\n' "$*" >> "$FAKE_DOCKER_LOG"
case "$1" in
  pull|rm) exit 0 ;;
  inspect) echo healthy ;;
  exec) echo server-version ;;
esac
`)
	cmd := exec.Command("scripts/ci-start-db.sh", database)
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "FAKE_DOCKER_LOG="+log)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run launcher for %s: %v; output %q", database, err, out)
	}
	calls, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("read fake docker log: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(calls)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "run" {
			continue
		}
		for i := 0; i+1 < len(fields); i++ {
			if fields[i] == "-p" {
				return fields[i+1]
			}
		}
		t.Fatalf("docker run for %s has no -p argument: %q", database, line)
	}
	t.Fatalf("launcher for %s did not run a container: %q", database, calls)
	return ""
}

func readCIDBWorkflowJobs(t *testing.T, path string) map[string]struct {
	Steps []struct {
		Name string            `yaml:"name"`
		Uses string            `yaml:"uses"`
		If   string            `yaml:"if"`
		Env  map[string]string `yaml:"env"`
		Run  string            `yaml:"run"`
		With map[string]string `yaml:"with"`
	} `yaml:"steps"`
} {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string            `yaml:"name"`
				Uses string            `yaml:"uses"`
				If   string            `yaml:"if"`
				Env  map[string]string `yaml:"env"`
				Run  string            `yaml:"run"`
				With map[string]string `yaml:"with"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	return workflow.Jobs
}

func writeCIDBFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
}

func mustReadCIFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
