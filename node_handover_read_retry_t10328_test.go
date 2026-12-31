package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 10328: a git read of a hand-over check that failed, rather than answered,
// runs its half once more, and each failed read is logged.

// handoverReadRig is a guarded close, or a handover_check, over a real
// worktree. calls holds every git and herdr call of it in order, and a test
// replaces the call at a position of that list.
type handoverReadRig struct {
	client               *HubClient
	fake                 *nodeFakeHerdr
	work, origin, commit string
	args                 map[string]any
	calls                []string
	replace              map[int]func(context.Context) ([]byte, error)
	logs                 *bytes.Buffer
}

// newHandoverReadRig builds the close of a clean, pushed worktree, or with
// snapshot set the close bound to a snapshot of a dirty one.
func newHandoverReadRig(t *testing.T, snapshot bool) *handoverReadRig {
	t.Helper()
	work, origin, commit := handoverRepo(t)
	inbox := t.TempDir()
	fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "idle", work))}, read: nodeReapScreen("❯ ")}
	rig := &handoverReadRig{client: closeOpNode(t, inbox, fake), fake: fake, work: work, origin: origin, commit: commit,
		replace: map[int]func(context.Context) ([]byte, error){}}
	if snapshot {
		dirtySnapshotWorktree(t, work)
		rig.args, _ = snapshotBoundClose(t, rig.client, inbox, work, origin)
		fake.calls = nil
	} else {
		receipt, _ := json.Marshal(map[string]any{"kind": "job.spawned", "payload": map[string]any{"pane_id": "w1:p1", "label": "job-a", "role": "implementer", "herdr_session": "fleet", "cwd": work}})
		if err := os.WriteFile(filepath.Join(inbox, "jobs", closeOpJob, "events", closeOpAttempt), receipt, 0600); err != nil {
			t.Fatal(err)
		}
		rig.args = closeOpArgs("op-read-retry")
		rig.args["cwd"] = work
		rig.args["handover"] = map[string]any{"origin": origin, "branch": "wk/task", "commit": commit}
	}
	git := rig.client.nodeGitRunner()
	rig.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if replaced := rig.record("git " + nodeGitSubcommand(args)); replaced != nil {
			return replaced(ctx)
		}
		return git(ctx, args...)
	}
	rig.client.nodeHerdr = func(ctx context.Context, args ...string) ([]byte, error) {
		if replaced := rig.record("herdr " + strings.Join(args[:2], " ")); replaced != nil {
			if _, err := replaced(ctx); err != nil {
				return nil, err
			}
		}
		return fake.run(ctx, args...)
	}
	previous := slog.Default()
	rig.logs = &bytes.Buffer{}
	slog.SetDefault(slog.New(slog.NewJSONHandler(rig.logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return rig
}

func (rig *handoverReadRig) record(call string) func(context.Context) ([]byte, error) {
	rig.calls = append(rig.calls, call)
	return rig.replace[len(rig.calls)-1]
}

func (rig *handoverReadRig) close(t *testing.T) map[string]any {
	t.Helper()
	result, code := nodeRun(t, rig.client, nodeCommandPaneCloseOp, rig.args)
	if code != "" {
		t.Fatalf("close code=%q calls=%v", code, rig.calls)
	}
	return result
}

// warnings returns the failed-read WARN lines. A node in a fixture also warns
// about what the fixture does not configure.
func (rig *handoverReadRig) warnings(t *testing.T) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(rig.logs.String()), "\n") {
		if raw == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatal(err)
		}
		if line["level"] == "WARN" && line["msg"] == "hand-over git read failed" {
			lines = append(lines, line)
		}
	}
	return lines
}

// wantWarnings requires one line per try, in order, holding the fields the
// contract names and nothing else.
func (rig *handoverReadRig) wantWarnings(t *testing.T, half, git string, timeout bool, tries int) {
	t.Helper()
	lines := rig.warnings(t)
	if len(lines) != tries {
		t.Fatalf("warnings=%d want %d: %s", len(lines), tries, rig.logs)
	}
	for i, line := range lines {
		var keys []string
		for key := range line {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if want := []string{"elapsed_ms", "git", "half", "job", "level", "msg", "time", "timeout", "try"}; !slices.Equal(keys, want) {
			t.Fatalf("fields=%v want %v", keys, want)
		}
		elapsed, ok := line["elapsed_ms"].(float64)
		if line["job"] != closeOpJob || line["half"] != half || line["git"] != git || line["timeout"] != timeout || line["try"] != float64(i+1) || !ok || elapsed < 0 {
			t.Fatalf("line=%v want half=%s git=%s timeout=%v try=%d", line, half, git, timeout, i+1)
		}
		// A read the limit ended reports how long it ran: what the earlier
		// reads left of the two seconds.
		if timeout && elapsed < 1 {
			t.Fatalf("line=%v: want the read's running time", line)
		}
	}
}

// handoverGitHalves returns the [start, end) of each unbroken run of git calls:
// the prepare half, then the local half.
func handoverGitHalves(calls []string) (halves [][2]int) {
	for i, call := range calls {
		if !strings.HasPrefix(call, "git ") {
			continue
		}
		if n := len(halves); n > 0 && halves[n-1][1] == i {
			halves[n-1][1] = i + 1
			continue
		}
		halves = append(halves, [2]int{i, i + 1})
	}
	return halves
}

// position is where the nth (from 1) call named call of that half sits.
func position(t *testing.T, calls []string, half int, call string, nth int) (start, at int) {
	t.Helper()
	halves := handoverGitHalves(calls)
	if half >= len(halves) {
		t.Fatalf("no half %d in %v", half, calls)
	}
	for i := halves[half][0]; i < halves[half][1]; i++ {
		if calls[i] == call {
			if nth--; nth == 0 {
				return halves[half][0], i
			}
		}
	}
	t.Fatalf("no %q in half %d of %v", call, half, calls)
	return 0, 0
}

func gitCalls(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(call string) bool { return !strings.HasPrefix(call, "git ") })
}

// lookBeforeRetry is what a close reads again before it retries that half: the
// final pane look ahead of a local one, nothing ahead of a prepare half, which
// the final look follows anyway.
func lookBeforeRetry(half string) []string {
	if half != handoverHalfLocal {
		return nil
	}
	return []string{"herdr agent list", "herdr pane read"}
}

// cleanCloseCalls is the call list of a close no read of which failed.
func cleanCloseCalls(t *testing.T, snapshot bool) []string {
	t.Helper()
	rig := newHandoverReadRig(t, snapshot)
	if result := rig.close(t); result["outcome"] != fleet.CloseOpClosed {
		t.Fatalf("clean close=%v calls=%v", result, rig.calls)
	}
	if halves := handoverGitHalves(rig.calls); len(halves) != 2 {
		t.Fatalf("clean close has %d git halves: %v", len(halves), rig.calls)
	}
	return rig.calls
}

const handoverSecretError = "fatal: unable to access 'https://user:token@example.invalid/secret.git' at /secret/path"

func failRead(context.Context) ([]byte, error) {
	return []byte("secret git output"), errors.New(handoverSecretError)
}

func hangRead(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type handoverReadFaultCase struct {
	name      string
	snapshot  bool
	half      int
	git       string
	fault     func(context.Context) ([]byte, error)
	timeout   bool
	halfNamed string
}

func TestHandoverCloseRetriesOneFailedRead_t10328(t *testing.T) {
	for _, tc := range []handoverReadFaultCase{
		{"prepare ls-remote", false, 0, "ls-remote", failRead, false, "prepare"},
		{"local status", false, 1, "status", failRead, false, "local"},
		{"local status past the limit", false, 1, "status", hangRead, true, "local"},
		{"local symbolic-ref past the limit", false, 1, "symbolic-ref", hangRead, true, "local"},
		{"snapshot ls-remote", true, 0, "ls-remote", failRead, false, "prepare"},
		{"snapshot ls-remote timeout", true, 0, "ls-remote", hangRead, true, "prepare"},
		{"snapshot diff without an exit status", true, 1, "diff", failRead, false, "local"},
		{"snapshot diff past the limit", true, 1, "diff", hangRead, true, "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, tc.snapshot)
			rig := newHandoverReadRig(t, tc.snapshot)
			if tc.git == "ls-remote" && tc.timeout {
				// Shorten only the injected hang. The second probe reads the fixture repository.
				previous := handoverRemoteTimeout
				handoverRemoteTimeout = 15 * time.Millisecond
				t.Cleanup(func() { handoverRemoteTimeout = previous })
				tc.fault = func(ctx context.Context) ([]byte, error) {
					handoverRemoteTimeout = previous
					return hangRead(ctx)
				}
			}
			start, at := position(t, clean, tc.half, "git "+tc.git, 1)
			rig.replace[at] = tc.fault
			result := rig.close(t)
			if result["outcome"] != fleet.CloseOpClosed || result["reason"] != nil || rig.fake.called("pane", "close") != 1 {
				t.Fatalf("close=%v calls=%v", result, rig.calls)
			}
			// The whole half runs once more; ahead of a local one only the final
			// pane look is repeated.
			want := slices.Concat(clean[:at+1], lookBeforeRetry(tc.halfNamed), clean[start:])
			if !slices.Equal(rig.calls, want) {
				t.Fatalf("calls=%v\nwant %v", rig.calls, want)
			}
			status, code := nodeRun(t, rig.client, nodeCommandPaneCloseStatus, closeOpRef(rig.args["request_id"].(string)))
			if code != "" || status["state"] != fleet.CloseOpClosed {
				t.Fatalf("status=%v code=%q", status, code)
			}
			rig.wantWarnings(t, tc.halfNamed, tc.git, tc.timeout, 1)
		})
	}
}

func TestHandoverCloseRefusesAfterTwoFailedReads_t10328(t *testing.T) {
	for _, tc := range []handoverReadFaultCase{
		{"prepare ls-remote", false, 0, "ls-remote", failRead, false, "prepare"},
		{"local status", false, 1, "status", failRead, false, "local"},
		// symbolic-ref answers branch_mismatch for its own error, never for the limit.
		{"local symbolic-ref past both limits", false, 1, "symbolic-ref", hangRead, true, "local"},
		{"snapshot diff", true, 1, "diff", failRead, false, "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, tc.snapshot)
			rig := newHandoverReadRig(t, tc.snapshot)
			start, at := position(t, clean, tc.half, "git "+tc.git, 1)
			rig.replace[at], rig.replace[at+1+len(lookBeforeRetry(tc.halfNamed))+at-start] = tc.fault, tc.fault
			result := rig.close(t)
			if result["outcome"] != fleet.CloseOpRefused || result["reason"] != handoverGitFailed || rig.fake.called("pane", "close") != 0 {
				t.Fatalf("close=%v calls=%v", result, rig.calls)
			}
			want := slices.Concat(clean[:at+1], lookBeforeRetry(tc.halfNamed), clean[start:at+1])
			if !slices.Equal(rig.calls, want) {
				t.Fatalf("calls=%v\nwant %v", rig.calls, want)
			}
			rig.wantWarnings(t, tc.halfNamed, tc.git, tc.timeout, 2)
			for _, leak := range []string{rig.work, rig.origin, "secret", "example.invalid", "token"} {
				if strings.Contains(rig.logs.String(), leak) {
					t.Fatalf("log holds %q: %s", leak, rig.logs)
				}
			}
		})
	}
}

// A read that answered is refused as it is: one round of git calls, no warning.
func TestHandoverCloseRefusesAnAnswerOnTheFirstRead_t10328(t *testing.T) {
	setOrigin := func(t *testing.T, rig *handoverReadRig) {
		handoverGit(t, rig.work, "remote", "set-url", "origin", t.TempDir())
	}
	detach := func(t *testing.T, rig *handoverReadRig) { handoverGit(t, rig.work, "checkout", "--detach") }
	edit := func(t *testing.T, rig *handoverReadRig) {
		if err := os.WriteFile(filepath.Join(rig.work, "new.txt"), []byte("new work"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, rig *handoverReadRig) {
		handoverGit(t, rig.work, "commit", "--allow-empty", "-m", "local")
	}
	otherRoot := func(context.Context) ([]byte, error) { return []byte("/another/root\n"), nil }
	for _, tc := range []struct {
		name     string
		snapshot bool
		before   func(*testing.T, *handoverReadRig) // before the op
		during   func(*testing.T, *handoverReadRig) // during the final pane look
		answer   func(context.Context) ([]byte, error)
		half     int
		git      string // the refusing read, the last one made
		nth      int
		reason   string
	}{
		{name: "another origin", before: setOrigin, git: "remote", nth: 1, reason: handoverGitFailed},
		{name: "another origin at the last check", during: setOrigin, half: 1, git: "remote", nth: 1, reason: handoverGitFailed},
		{name: "another worktree root", answer: otherRoot, git: "rev-parse", nth: 2, reason: handoverGitFailed},
		{name: "another worktree root at the last check", answer: otherRoot, half: 1, git: "rev-parse", nth: 1, reason: handoverGitFailed},
		{name: "detached HEAD", before: detach, git: "symbolic-ref", nth: 1, reason: handoverBranchMismatch},
		{name: "detached HEAD at the last check", during: detach, half: 1, git: "symbolic-ref", nth: 1, reason: handoverBranchMismatch},
		{name: "dirty tree", before: edit, half: 1, git: "status", nth: 1, reason: handoverDirty},
		{name: "unpushed commit", before: commit, half: 1, git: "rev-parse", nth: 3, reason: handoverUnpushed},
		{name: "question open", before: func(t *testing.T, rig *handoverReadRig) {
			at := time.Now()
			writeLaneEventFile(t, rig.client.jobsInboxRoot, "0001.json", at, map[string]any{"kind": "lane.event", "pane_id": "w1:p1",
				"event_id": "q1", "notify_type": "decision", "text": "Which finding should I keep?"})
		}, git: "ls-remote", nth: 1, reason: handoverQuestionOpen},
		{name: "snapshot ref line missing", snapshot: true, before: func(t *testing.T, rig *handoverReadRig) {
			guard := rig.args["handover"].(map[string]any)
			handoverGit(t, rig.origin, "update-ref", "-d", handoverSnapshotRef(closeOpJob, guard["commit"].(string)))
		}, git: "ls-remote", nth: 1, reason: handoverGitFailed},
		{name: "snapshot tracked edit", snapshot: true, during: func(t *testing.T, rig *handoverReadRig) {
			if err := os.WriteFile(filepath.Join(rig.work, "a.txt"), []byte("after the snapshot"), 0600); err != nil {
				t.Fatal(err)
			}
		}, half: 1, git: "diff", nth: 1, reason: handoverDirty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, tc.snapshot)
			rig := newHandoverReadRig(t, tc.snapshot)
			_, at := position(t, clean, tc.half, "git "+tc.git, tc.nth)
			if tc.answer != nil {
				rig.replace[at] = tc.answer
			}
			if tc.before != nil {
				tc.before(t, rig)
			}
			if tc.during != nil {
				// The final pane look is the herdr read just before the local half.
				look := handoverGitHalves(clean)[1][0] - 2
				if clean[look] != "herdr agent list" {
					t.Fatalf("calls[%d]=%q in %v", look, clean[look], clean)
				}
				rig.replace[look] = func(context.Context) ([]byte, error) { tc.during(t, rig); return nil, nil }
			}
			result := rig.close(t)
			if result["outcome"] != fleet.CloseOpRefused || result["reason"] != tc.reason || rig.fake.called("pane", "close") != 0 {
				t.Fatalf("close=%v want reason=%s calls=%v", result, tc.reason, rig.calls)
			}
			if got, want := gitCalls(rig.calls), gitCalls(clean[:at+1]); !slices.Equal(got, want) {
				t.Fatalf("git calls=%v want %v", got, want)
			}
			if lines := rig.warnings(t); len(lines) != 0 {
				t.Fatalf("an answer was logged as a failed read: %v", lines)
			}
		})
	}
}

func TestHandoverDoesNotRetryOnceTheCommandContextEnded_t10328(t *testing.T) {
	for _, tc := range []struct {
		name, op  string
		half      int
		git, want string
	}{
		{"close prepare ls-remote", nodeCommandPaneCloseOp, 0, "ls-remote", "prepare"},
		{"close prepare symbolic-ref", nodeCommandPaneCloseOp, 0, "symbolic-ref", "prepare"},
		{"close local status", nodeCommandPaneCloseOp, 1, "status", "local"},
		{"close local symbolic-ref", nodeCommandPaneCloseOp, 1, "symbolic-ref", "local"},
		{"check prepare ls-remote", nodeCommandHandoverCheck, 0, "ls-remote", "prepare"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, false)
			rig := newHandoverReadRig(t, false)
			_, at := position(t, clean, tc.half, "git "+tc.git, 1)
			args := rig.args
			if tc.op == nodeCommandHandoverCheck {
				// The check makes no pane read, and its halves follow each other.
				args = map[string]any{"job": closeOpJob, "cwd": rig.work, "origin": rig.origin, "branch": "wk/task"}
				at -= handoverGitHalves(clean)[0][0]
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rig.replace[at] = func(context.Context) ([]byte, error) { cancel(); return nil, context.Canceled }
			raw, _ := json.Marshal(args)
			result, code := rig.client.runNodeCommand(ctx, tc.op, raw)
			encoded, _ := json.Marshal(result)
			var reply map[string]any
			if err := json.Unmarshal(encoded, &reply); err != nil || code != "" {
				t.Fatalf("reply=%s code=%q err=%v", encoded, code, err)
			}
			if tc.op == nodeCommandHandoverCheck {
				if reply["outcome"] != handoverGitFailed {
					t.Fatalf("reply=%v", reply)
				}
			} else if reply["outcome"] != fleet.CloseOpRefused || reply["reason"] != handoverGitFailed {
				t.Fatalf("reply=%v calls=%v", reply, rig.calls)
			}
			if len(rig.calls) != at+1 || rig.fake.called("pane", "close") != 0 {
				t.Fatalf("calls after the context ended: %v", rig.calls)
			}
			rig.wantWarnings(t, tc.want, tc.git, false, 1)
		})
	}
}

// worktree.handover_check shares the halves, the retry and the log.
func TestHandoverCheckRetriesAFailedRead_t10328(t *testing.T) {
	for _, tc := range []struct {
		name, git, half, outcome string
		failures                 int
	}{
		{"ls-remote once", "ls-remote", "prepare", handoverCheckOK, 1},
		{"status once", "status", "local", handoverCheckOK, 1},
		{"ls-remote twice", "ls-remote", "prepare", "git_unread", 2},
		{"status twice", "status", "local", "git_unread", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newHandoverReadRig(t, false)
			git, left := rig.client.nodeGit, tc.failures
			rig.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
				if left > 0 && nodeGitSubcommand(args) == tc.git {
					left--
					return failRead(ctx)
				}
				return git(ctx, args...)
			}
			result, code := nodeRun(t, rig.client, nodeCommandHandoverCheck, map[string]any{"job": closeOpJob, "cwd": rig.work, "origin": rig.origin, "branch": "wk/task"})
			if code != "" || result["outcome"] != tc.outcome || left != 0 {
				t.Fatalf("result=%v code=%q left=%d", result, code, left)
			}
			rig.wantWarnings(t, tc.half, tc.git, false, tc.failures)
		})
	}
}

// After a local half that passed on its retry only the close follows, or with a
// stop sequence the pane look that already follows the check, then the close.
func TestHandoverCloseReadsNothingMoreAfterARetriedCheck_t10328(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stopSeq bool
		after   []string
	}{
		{"no stop sequence", false, []string{"herdr pane close"}},
		{"stop sequence", true, []string{"herdr agent list", "herdr pane close"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, false)
			rig := newHandoverReadRig(t, false)
			_, at := position(t, clean, 1, "git status", 1)
			if tc.stopSeq {
				rig.fake.agents = []string{nodeAgentList(`{"pane_id":"w1:p1","name":"job-a","agent_status":"idle","agent":"claude","cwd":"` + rig.work + `","tab_id":"t1","state_change_seq":5}`)}
				rig.args["stop_seq"] = 5
			}
			rig.replace[at] = failRead
			if result := rig.close(t); result["outcome"] != fleet.CloseOpClosed {
				t.Fatalf("close=%v calls=%v", result, rig.calls)
			}
			halves := handoverGitHalves(rig.calls)
			if got := rig.calls[halves[len(halves)-1][1]:]; !slices.Equal(got, tc.after) {
				t.Fatalf("after the check: %v want %v (calls %v)", got, tc.after, rig.calls)
			}
		})
	}
}

// The retried local check is not judged against the look taken before its first
// try: what happened during the failed read still holds the close.
func TestHandoverCloseLooksAgainBeforeARetriedLocalCheck_t10328(t *testing.T) {
	ask := func(t *testing.T, rig *handoverReadRig) {
		writeLaneEventFile(t, rig.client.jobsInboxRoot, "0001.json", time.Now(), map[string]any{"kind": "lane.event", "pane_id": "w1:p1",
			"event_id": "q1", "notify_type": "decision", "text": "Which finding should I keep?"})
	}
	resume := func(_ *testing.T, rig *handoverReadRig) {
		rig.fake.agents = []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "working", rig.work))}
		rig.fake.agentRead = 0
	}
	leave := func(_ *testing.T, rig *handoverReadRig) {
		rig.fake.agents = []string{nodeAgentList()}
		rig.fake.agentRead = 0
		rig.fake.panes = `{"result":{"panes":[]}}`
	}
	draft := func(_ *testing.T, rig *handoverReadRig) { rig.fake.read = nodeReapScreen("❯ half a sentence") }
	for _, tc := range []struct {
		name           string
		snapshot       bool
		git            string
		fault          func(context.Context) ([]byte, error)
		during         func(*testing.T, *handoverReadRig) // during the failed read
		unreadable     int                                // the read of the repeated look that fails
		outcome        string
		reason         any
		timeoutWarning bool
	}{
		{name: "a question asked", git: "status", fault: failRead, during: ask, outcome: fleet.CloseOpRefused, reason: handoverQuestionOpen},
		{name: "a question asked during a read past the limit", git: "status", fault: hangRead, during: ask, outcome: fleet.CloseOpRefused, reason: handoverQuestionOpen, timeoutWarning: true},
		{name: "a question asked under a snapshot", snapshot: true, git: "diff", fault: failRead, during: ask, outcome: fleet.CloseOpRefused, reason: handoverQuestionOpen},
		{name: "a pane resumed", git: "status", fault: failRead, during: resume, outcome: fleet.CloseOpRefused, reason: handoverPaneChanged},
		{name: "a draft typed", git: "status", fault: failRead, during: draft, outcome: fleet.CloseOpRefused, reason: handoverPaneChanged},
		// gone would settle a hand-over whose worktree no read has proved.
		{name: "a pane gone", git: "status", fault: failRead, during: leave, outcome: fleet.CloseOpRefused, reason: handoverGitFailed},
		{name: "a pane gone under a snapshot", snapshot: true, git: "diff", fault: failRead, during: leave, outcome: fleet.CloseOpRefused, reason: handoverGitFailed},
		{name: "an agent list that cannot be read", git: "status", fault: failRead, unreadable: 1, outcome: fleet.CloseOpRefused, reason: handoverGitFailed},
		{name: "a composer that cannot be read", git: "status", fault: failRead, unreadable: 2, outcome: fleet.CloseOpRefused, reason: handoverGitFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := cleanCloseCalls(t, tc.snapshot)
			rig := newHandoverReadRig(t, tc.snapshot)
			_, at := position(t, clean, 1, "git "+tc.git, 1)
			rig.replace[at] = func(ctx context.Context) ([]byte, error) {
				if tc.during != nil {
					tc.during(t, rig)
				}
				return tc.fault(ctx)
			}
			if tc.unreadable > 0 {
				rig.replace[at+tc.unreadable] = failRead
			}
			result := rig.close(t)
			if result["outcome"] != tc.outcome || result["reason"] != tc.reason || rig.fake.called("pane", "close") != 0 {
				t.Fatalf("close=%v want %s/%v calls=%v", result, tc.outcome, tc.reason, rig.calls)
			}
			if got, want := gitCalls(rig.calls), gitCalls(clean[:at+1]); !slices.Equal(got, want) {
				t.Fatalf("git calls=%v want %v", got, want)
			}
			rig.wantWarnings(t, handoverHalfLocal, tc.git, tc.timeoutWarning, 1)
		})
	}
}

// The repeated look reads for itself: a command context that ends during it is
// not retried either, whatever the look then shows.
func TestHandoverDoesNotRetryOnceTheContextEndedDuringTheLook_t10328(t *testing.T) {
	for name, read := range map[string]int{"agent list": 1, "pane read": 2} {
		t.Run(name, func(t *testing.T) {
			clean := cleanCloseCalls(t, false)
			rig := newHandoverReadRig(t, false)
			_, at := position(t, clean, 1, "git status", 1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rig.replace[at] = failRead
			rig.replace[at+read] = func(context.Context) ([]byte, error) { cancel(); return nil, nil }
			raw, _ := json.Marshal(rig.args)
			result, code := rig.client.runNodeCommand(ctx, nodeCommandPaneCloseOp, raw)
			reply, ok := result.(nodePaneCloseOpResult)
			if code != "" || !ok || reply.Outcome != fleet.CloseOpRefused || reply.Reason != handoverGitFailed {
				t.Fatalf("result=%+v code=%q calls=%v", result, code, rig.calls)
			}
			if got, want := gitCalls(rig.calls), gitCalls(clean[:at+1]); !slices.Equal(got, want) {
				t.Fatalf("git calls=%v want %v", got, want)
			}
			rig.wantWarnings(t, handoverHalfLocal, "status", false, 1)
		})
	}
}

func TestHandoverCheckRemoteTimeout(t *testing.T) {
	old := handoverRemoteTimeout
	handoverRemoteTimeout = 15 * time.Millisecond
	t.Cleanup(func() { handoverRemoteTimeout = old })
	rig := newHandoverReadRig(t, false)
	git := rig.client.nodeGit
	reads := 0
	rig.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if nodeGitSubcommand(args) == "ls-remote" {
			reads++
			if reads == 1 {
				return hangRead(ctx)
			}
			return []byte(rig.commit + "\trefs/heads/wk/task\n"), nil
		}
		return git(ctx, args...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := rig.client.handoverCheck(ctx, nodeHandoverCheckArgs{Job: closeOpJob, Cwd: rig.work, Origin: rig.origin, Branch: "wk/task"})
	if result.Outcome != handoverCheckOK || reads != 2 {
		t.Fatalf("check=%+v reads=%d", result, reads)
	}
	rig.wantWarnings(t, handoverHalfPrepare, "ls-remote", true, 1)
}
