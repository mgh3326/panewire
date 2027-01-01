package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The node runs the long-run step after its own local pass, never in a
// hub-ordered pane.sweep, and reads spawn.json's long_run_notice on each pass
// (docs/pane-sweep.md, "Long runs with nothing pushed"). git runs against a
// bare origin under t.TempDir(); herdr and panewire are fixture scripts.
func TestNodeLongRunStepRunsAfterTheLocalPassOnly(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	root := t.TempDir()
	for _, name := range []string{"HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CONFIG_HOME"} {
		t.Setenv(name, filepath.Join(root, name))
	}
	t.Setenv("PANEWIRE_HK_ENV", filepath.Join(root, "absent-hk.env"))
	t.Setenv("PANEWIRE_POLICY", "")
	t.Setenv("ARBITER_INBOX_ROOT", "")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	emits := filepath.Join(root, "emits")
	script := func(name, body string) string {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0700); err != nil {
			t.Fatal(err)
		}
		return path
	}
	t.Setenv("HERDR_BIN", script("herdr", `case "$1 $2" in
"agent list") echo '{"result":{"agents":[{"pane_id":"p-j","name":"j","agent_status":"working"}]}}' ;;
"pane list") echo '{"result":{"panes":[{"pane_id":"p-j","label":"j","name":"j"}]}}' ;;
"workspace list") echo '{"result":{"workspaces":[]}}' ;;
esac
`))
	t.Setenv("PANEWIRE_BIN", script("panewire", `echo "$*" >> '`+emits+"'\n"))

	origin, clone := filepath.Join(root, "origin.git"), filepath.Join(root, "checkout")
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.test", "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main"}, args...)...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GIT_COMMITTER_DATE="+time.Now().Add(-48*time.Hour).Format(time.RFC3339))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q", "--bare", origin)
	git("init", "-q", clone)
	git("-C", clone, "remote", "add", "origin", origin)
	git("-C", clone, "commit", "-q", "--allow-empty", "-m", "base")
	git("-C", clone, "push", "-q", "origin", "HEAD:refs/heads/main")
	git("-C", clone, "checkout", "-q", "-b", "wk/job")

	client := newTaskPaneSweepClient(t, time.Minute)
	client.nodeJobs = &quotaJobs{records: map[string]map[string]any{}}
	client.nodeTaskState = func(context.Context, string) (fleet.TaskStatus, error) {
		return fleet.TaskStatus{State: "developing"}, nil
	}
	client.nodePR = func(context.Context, string) ([]fleet.PRChange, error) { return nil, nil }
	client.outbox = NewMemoryStore(t)
	client.stalePaneListing.put = func(context.Context, string, string, string, string) error { return nil }
	client.spawnConfigPath, client.spawnConfigDefault = filepath.Join(root, "spawn.json"), false

	events := filepath.Join(client.jobsInboxRoot, "jobs", "j", "events")
	if err := os.MkdirAll(events, 0700); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(-3 * time.Hour).Format(time.RFC3339Nano)
	for i, event := range []struct{ kind, payload string }{
		{"job.claim", `{"owner_lane":"owner","task_id":"7","role":"implementer"}`},
		{"job.spawned", fmt.Sprintf(`{"pane_id":"p-j","label":"j","role":"implementer","task_id":"7","tags":[],"cwd":%q}`, clone)},
	} {
		body := fmt.Sprintf(`{"job_id":"j","seq":%d,"kind":%q,"payload":%s,"created_at":%q}`, i+1, event.kind, event.payload, at)
		if err := os.WriteFile(filepath.Join(events, fmt.Sprintf("%05d-%s.json", i+1, event.kind)), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	untouched := func(step string) {
		t.Helper()
		if sent, err := os.ReadFile(emits); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: a notice was emitted: %q %v", step, sent, err)
		}
	}
	setting := func(body string) {
		t.Helper()
		if err := os.WriteFile(client.spawnConfigPath, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	local := func() { client.sweepTaskPanes(context.Background(), client.nodeTaskPaneSweeper()) }

	setting(`{}`)
	if _, code := client.nodePaneSweep(context.Background(), nodePaneSweepArgs{AgeS: 3600}); code != "" {
		t.Fatalf("hub sweep: %q", code)
	}
	untouched("hub sweep")
	// A file that refuses spawns still turns the notice off.
	setting(`{"enabled":false,"long_run_notice":{"off":true}}`)
	local()
	untouched("off")
	setting(`{"long_run_notice":{"bound_minutes":600}}`)
	local()
	untouched("a longer bound")
	setting(`{}`)
	local()
	local()
	sent, err := os.ReadFile(emits)
	if err != nil || strings.Count(string(sent), "\n") != 1 || !strings.Contains(string(sent), "--lane owner --type findings --event-id long-run-j ") ||
		!strings.Contains(string(sent), "long run with nothing pushed: job j, task 7, ") {
		t.Fatalf("emits = %q %v", sent, err)
	}
	if found, _ := filepath.Glob(filepath.Join(events, "*"+fleet.LongRunToldKind+".json")); len(found) != 1 {
		t.Fatalf("records = %v", found)
	}
}

// long_run_notice is a key spawn.json reads: any value of it leaves the file
// usable, and it is warned of as unread by no one.
func TestSpawnConfigTakesAnyLongRunNotice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spawn.json")
	for _, value := range []string{`{"off":true}`, `"off"`, `{"bound_minutes":"soon"}`, `7`} {
		body := `{"enabled":true,"workspace":"w","herdr_session":"s","long_run_notice":` + value + `}`
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		config, err := loadHubSpawnConfig(path)
		if err != nil || string(config.LongRunNotice) != value {
			t.Fatalf("%s: %v, read %q", value, err, config.LongRunNotice)
		}
		client := &HubClient{spawnConfigPath: path}
		if got := string(client.longRunNoticeSetting()); got != value {
			t.Fatalf("%s: the pass read %q", value, got)
		}
	}
}
