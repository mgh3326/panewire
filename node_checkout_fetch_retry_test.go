package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/ctxwait"
	"github.com/mgh3326/panewire/internal/fleet"
)

const lockRefStderr = "error: cannot lock ref 'refs/remotes/origin/main': is at 1111111111111111111111111111111111111111 but expected 2222222222222222222222222222222222222222\n"

// batchedRefStderr is the same lost race as git 2.51 to 2.53 print it.
const batchedRefStderr = "From https://example.invalid/owner/repo\n   2222222..1111111  main -> origin/main\nerror: fetching ref refs/remotes/origin/main failed: incorrect old value provided\n"

// fetchScript is a node git whose first fetches fail with the scripted stderr
// texts; every other command, and every later fetch, runs real git.
type fetchScript struct {
	stderr []string
	runs   [][]string
	waits  []time.Duration
}

func (script *fetchScript) install(client *HubClient) *HubClient {
	real := defaultNodeCommandRunner()
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if nodeGitSubcommand(args) == "fetch" {
			script.runs = append(script.runs, args)
			if n := len(script.runs); n <= len(script.stderr) {
				return nil, &fakeGitExitError{code: 1, stderr: []byte(script.stderr[n-1])}
			}
		}
		return real(ctx, args...)
	}
	client.nodeFetchWait = func(_ context.Context, d time.Duration) error {
		script.waits = append(script.waits, d)
		return nil
	}
	return client
}

// Each of the four prepare fetches runs again after a lost race for a ref.
func TestNodeCheckoutFetchRunsAgainAfterALostRefRace(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	commit, ref := fixture.pushSnapshotRef(t, "job-snap")
	for _, test := range []struct {
		name string
		args map[string]any
		// before is how many fetches of this prepare succeed ahead of the race.
		before int
		runs   int
	}{
		{"branch", fixture.prepareArgs("branch", "feat", fixture.feat, "", "repo.branch"), 0, 2},
		{"detached", fixture.prepareArgs("detached", "", fixture.feat, "pull/1/head", "repo.detached"), 0, 2},
		{"successor", fixture.prepareArgs(fleet.HubCheckoutSuccessor, "other", fixture.main, "", "repo.successor"), 0, 2},
		{"successor snapshot", fixture.prepareArgs(fleet.HubCheckoutSuccessor, "job-snap", commit, ref, "repo.snapshot"), 1, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			script := &fetchScript{stderr: []string{lockRefStderr}}
			client := script.install(fixture.client())
			if test.before > 0 {
				scripted, seen := client.nodeGit, 0
				client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
					if nodeGitSubcommand(args) == "fetch" {
						if seen++; seen <= test.before {
							return defaultNodeCommandRunner()(ctx, args...)
						}
					}
					return scripted(ctx, args...)
				}
			}
			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, test.args)
			if code != "" || result["outcome"] != nodePreparePrepared {
				t.Fatalf("prepare=%v code=%q", result, code)
			}
			if got := len(script.runs) + test.before; got != test.runs || !slices.Equal(script.runs[0], script.runs[1]) {
				t.Fatalf("fetch ran %d times, want %d: %v", got, test.runs, script.runs)
			}
			if !slices.Equal(script.waits, []time.Duration{time.Second}) {
				t.Fatalf("waits=%v", script.waits)
			}
		})
	}
}

func TestNodeCheckoutFetchRunCounts(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	for _, test := range []struct {
		name, stderr string
		runs         int
		waits        []time.Duration
	}{
		{"ref race every time", lockRefStderr, 3, []time.Duration{time.Second, 2 * time.Second}},
		{"ref race, batched update", batchedRefStderr, 3, []time.Duration{time.Second, 2 * time.Second}},
		{"ref created by the other fetch", "error: fetching ref refs/remotes/origin/new failed: reference already exists\n", 3, []time.Duration{time.Second, 2 * time.Second}},
		{"ref pruned by the other fetch", "error: fetching ref refs/remotes/origin/old failed: reference does not exist\n", 3, []time.Duration{time.Second, 2 * time.Second}},
		{"ref refused for its value", "error: fetching ref refs/remotes/origin/main failed: invalid new value provided\n", 1, nil},
		{"no such remote", "fatal: 'origin' does not appear to be a git repository\n", 1, nil},
		{"authentication", "fatal: Authentication failed for 'https://example.invalid/owner/repo.git/'\n", 1, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			script := &fetchScript{stderr: slices.Repeat([]string{test.stderr}, 5)}
			client := script.install(fixture.client())
			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, fixture.prepareArgs("branch", "feat", fixture.feat, "", "repo.job"))
			if code != "" || result["outcome"] != nodeOutcomeGitFailed {
				t.Fatalf("prepare=%v code=%q", result, code)
			}
			if len(script.runs) != test.runs || !slices.Equal(script.waits, test.waits) {
				t.Fatalf("runs=%d waits=%v, want %d %v", len(script.runs), script.waits, test.runs, test.waits)
			}
		})
	}
}

func TestNodeCheckoutFetchWaitEndsWithTheContext(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	script := &fetchScript{stderr: slices.Repeat([]string{lockRefStderr}, 5)}
	client := script.install(fixture.client())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client.nodeFetchWait = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctxwait.Sleep(ctx, time.Hour)
	}
	prepared, code := client.nodeWorktreePrepare(ctx, nodeWorktreePrepareArgs{Origin: fixture.origin, Mode: "branch", Branch: "feat", Sha: fixture.feat, Dir: "repo.job"})
	result, ok := prepared.(nodeWorktreePrepareResult)
	if code != "" || !ok || result.Outcome != nodeOutcomeCancelled || len(script.runs) != 1 {
		t.Fatalf("prepare=%+v code=%q runs=%d", prepared, code, len(script.runs))
	}
}

// A real race, made deterministic: git runs uploadpack.packObjectsHook after
// the fetch has read its refs and before it writes them. The hook runs a whole
// second fetch of the same clone there, once.
func TestNodeCheckoutSurvivesARealConcurrentFetch(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seed := filepath.Join(fixture.root, "seed")
	nodeGit(t, seed, "checkout", "-q", "feat")
	nodeGit(t, seed, "commit", "-q", "--allow-empty", "-m", "newer")
	nodeGit(t, seed, "push", "-q", "origin", "feat")
	tip := nodeGit(t, seed, "rev-parse", "feat")

	hook := writeMode0600(t, fixture.root, "pack-hook", fmt.Sprintf(`#!/bin/sh
if mkdir %q 2>/dev/null; then
	env -u GIT_DIR -u GIT_PROTOCOL git -C %q fetch -q --prune origin '+refs/heads/*:refs/remotes/origin/*' </dev/null >/dev/null 2>&1
fi
exec "$@"
`, filepath.Join(fixture.root, "raced"), fixture.clone))
	if err := os.Chmod(hook, 0700); err != nil {
		t.Fatal(err)
	}
	// Git reads this setting only from protected configuration.
	t.Setenv("GIT_CONFIG_GLOBAL", writeMode0600(t, fixture.root, "gitconfig", "[uploadpack]\n\tpackObjectsHook = "+hook+"\n"))

	client := fixture.client()
	var failures []string
	runs := 0
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		out, err := defaultNodeCommandRunner()(ctx, args...)
		if nodeGitSubcommand(args) == "fetch" {
			runs++
			if err != nil {
				_, stderr := extractGitExitAndStderr(err)
				failures = append(failures, stderr)
			}
		}
		return out, err
	}
	client.nodeFetchWait = func(context.Context, time.Duration) error { return nil }
	result, code := nodeRun(t, client, nodeCommandWorktreePrepare, fixture.prepareArgs("branch", "feat", tip, "", "repo.job"))
	// Git 2.51 to 2.53 word the same refusal differently.
	lost := len(failures) == 1 && (strings.Contains(failures[0], "cannot lock ref 'refs/remotes/origin/feat'") ||
		strings.Contains(failures[0], "fetching ref refs/remotes/origin/feat failed: incorrect old value provided"))
	if runs != 2 || !lost {
		t.Fatalf("the fetch did not lose the race once: runs=%d failures=%q result=%v code=%q", runs, failures, result, code)
	}
	t.Logf("git said: %s", failures[0])
	worktree, _ := result["worktree"].(map[string]any)
	if code != "" || result["outcome"] != nodePreparePrepared || worktree["head"] != tip {
		t.Fatalf("prepare=%v code=%q, want %s prepared", result, code, tip)
	}
}

// failCheckoutThroughHub runs one spawn on a node whose git answers fetch with
// stderr, sends the node's real answer to a hub, and returns the answer, the
// owner's notice and both forms of `spawn status`.
func failCheckoutThroughHub(t *testing.T, stderr string, edit func(map[string]any)) (answer hubSpawnResult, notice, status, statusJSON string) {
	t.Helper()
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	config := writeMode0600(t, fixture.root, "node.json", fmt.Sprintf(`{"work_root":%q,"cwd_map":{"project":%q},"workspace":"worker","herdr_session":"worker","enabled":true}`, fixture.workRoot, fixture.clone))
	client := (&fetchScript{stderr: slices.Repeat([]string{stderr}, 5)}).install(&HubClient{spawnConfigPath: config, fleetEvents: (&fleetEventRecorder{}).write})

	h, _, destination := spawnNotifyHub(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	node := t14Node(t, h, server, true)
	req := durableSpawnRequest()
	task, _, err := h.inbox.store.claimSpawn(t.Context(), req, "test-job", "parent", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dispatch := hubSpawnRequest{RequestID: t14RequestID(742), Machine: "machine-a", CWDKey: "project", Brief: hubSpawnBrief{Inline: "task"}, Args: []string{"--job", "test-job"}, WaitSeconds: 600, DeadlineMS: task.Deadline.UnixMilli()}
	if task, err = h.inbox.store.bindSpawn(t.Context(), req.RequestID, task.Attempt, dispatch, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	transport := directSpawnTransport{h: h, task: task}
	done := make(chan error, 1)
	go func() { _, err := transport.dispatch(t.Context(), dispatch); done <- err }()
	message := t14ReadNodeSpawn(t, node)
	message.Checkout = &hubSpawnCheckout{Origin: fixture.origin, Mode: "branch", Branch: "feat", Sha: fixture.feat, Dir: "repo.job"}
	answer = client.runHubSpawn(t.Context(), message)
	raw, err := json.Marshal(spawnResultWire(spawnResultForHub(answer, true, true, true), true))
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err = json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(wire)
	}
	if err = wsjson.Write(t.Context(), node, wire); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	h.flushSpawnNotifications(t.Context())
	injected := spawnFailedInjections(destination)
	if len(injected) != 1 {
		t.Fatalf("notices=%+v, want one", injected)
	}

	token := writeMode0600(t, fixture.root, "operator.env", "HUB_MACHINE_ID=operator\nHUB_TOKEN="+t14OperatorToken+"\n")
	read := func(extra ...string) string {
		var out, errout bytes.Buffer
		app := &fleet.App{Out: &out, Err: &errout, Home: fixture.root, Jobs: filepath.Join(fixture.root, "jobs"), Now: time.Now, Sleep: ctxwait.Sleep}
		app.Config.Hub = map[string]any{"hub_url": server.URL, "operator_token_env": token}
		if err := app.Run(t.Context(), append([]string{"spawn", "status", req.RequestID}, extra...)); fleet.ErrorCode(err) != 81 {
			t.Fatalf("spawn status: %v %s", err, errout.String())
		}
		return out.String()
	}
	return answer, injected[0].Text, read(), read("--json")
}

func TestSpawnStatusAndNoticeNameTheFailedGitCommand(t *testing.T) {
	capture := &nodeCheckoutLogCapture{}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(previous) })

	const said = "could not resolve host"
	stderr := strings.Repeat("From https://example.invalid/owner/repo\n", 60) +
		"fatal: unable to access 'https://user:hunter2@example.invalid/owner/repo.git/': " + said + "\n"
	answer, notice, status, statusJSON := failCheckoutThroughHub(t, stderr, nil)

	const code = "checkout_refused:git-failed"
	if answer.RC != 81 || answer.Error != code || answer.Stage != "checkout" || !answer.Retryable {
		t.Fatalf("the refusal itself changed: %+v", answer)
	}
	detail, _, _ := strings.Cut(answer.StdoutTail, "\n")
	if !strings.HasPrefix(detail, "git fetch exit 1: ") {
		t.Fatalf("node detail=%q", detail)
	}
	var record fleet.SpawnStatusRecord
	if err := json.Unmarshal([]byte(statusJSON), &record); err != nil {
		t.Fatal(err)
	}
	if record.State != "retryable" || !strings.HasPrefix(record.Reason, code+": git fetch exit 1: ") {
		t.Fatalf("record=%+v", record)
	}
	for name, text := range map[string]string{"node answer": answer.StdoutTail, "notice": notice, "status": status, "status json": statusJSON} {
		if !strings.Contains(text, "git fetch exit 1: ") || !strings.Contains(text, said) {
			t.Errorf("%s does not name the command and its text: %q", name, text)
		}
		if strings.Contains(text, "hunter2") {
			t.Errorf("%s kept a credential: %q", name, text)
		}
	}
	if !strings.Contains(notice, "reason="+code+": git fetch exit 1: ") || strings.Contains(notice, "\n") {
		t.Errorf("notice=%q", notice)
	}
	if strings.Count(status, "\n") != 1 {
		t.Errorf("status is not one line: %q", status)
	}
	warnings := capture.find(slog.LevelWarn, "node checkout git failed")
	if len(warnings) != 1 || recordAttrsMap(warnings[0])["dir"] != "repo.job" {
		t.Errorf("warnings=%+v, want one naming the checkout directory", warnings)
	}
}

// A node from before the detail sends the fix alone; the reason stays the code.
func TestSpawnStatusOfAnOlderNodesCheckoutRefusal(t *testing.T) {
	const fix = "stderr: Fix: repair the checkout"
	_, notice, status, statusJSON := failCheckoutThroughHub(t, "fatal: no\n", func(wire map[string]any) { wire["stdout_tail"] = fix })
	if !strings.Contains(notice, " reason=checkout_refused:git-failed fix=repair the checkout") {
		t.Errorf("notice=%q", notice)
	}
	if !strings.Contains(status, " reason=checkout_refused:git-failed expires_at=") {
		t.Errorf("status=%q", status)
	}
	var record fleet.SpawnStatusRecord
	if err := json.Unmarshal([]byte(statusJSON), &record); err != nil || record.Reason != "checkout_refused:git-failed" {
		t.Errorf("record=%+v err=%v", record, err)
	}
}

// The detail never pairs one command with another command's text.
func TestNodeCheckoutFailureDetailNamesItsOwnCommand(t *testing.T) {
	for _, test := range []struct {
		tracker nodeGitTracker
		want    string
	}{
		{nodeGitTracker{step: "fetch", subcmd: "fetch", exit: 128, stderr: "fatal: a\nfatal: b\n"}, "git fetch exit 128: fatal: a; fatal: b"},
		{nodeGitTracker{step: "fetch", subcmd: "fetch", exit: 1, stderr: "error: cannot lock ref 'a'\n" + strings.Repeat(" * [new branch] b -> origin/b\n", 200)}, "git fetch exit 1: error: cannot lock ref 'a'"},
		{nodeGitTracker{step: "lock", subcmd: "version", exit: 1, stderr: "open lock: permission denied"}, "lock: open lock: permission denied"},
		{nodeGitTracker{step: "status", subcmd: "status"}, "git status: the node could not use its answer"},
	} {
		if got := test.tracker.failureDetail(); got != test.want {
			t.Errorf("detail=%q, want %q", got, test.want)
		}
	}
	tracker := newNodeGitTracker(func(_ context.Context, args ...string) ([]byte, error) {
		if args[0] == "rev-parse" {
			return nil, &fakeGitExitError{code: 128, stderr: []byte("fatal: unknown revision")}
		}
		return nil, nil
	})
	_, _ = tracker.git(t.Context(), "rev-parse", "x")
	_, _ = tracker.git(t.Context(), "status")
	if got := tracker.failureDetail(); strings.Contains(got, "unknown revision") {
		t.Errorf("detail=%q blames status for rev-parse's text", got)
	}
}
