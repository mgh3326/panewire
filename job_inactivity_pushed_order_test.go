package panewire

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/quotastop"
)

// pushedOrderFixture is a completed job whose pane was idle after an order. The
// order is delivered ten minutes after the rig's start; tests add the commits
// and scan times they need.
type pushedOrderFixture struct {
	t     *testing.T
	rig   *roleStopRig
	m     *stallSafetyManager
	agent HerdrAgentState
	logs  *bytes.Buffer
	notes int
}

func newPushedOrderFixture(t *testing.T) *pushedOrderFixture {
	return newPushedOrderFixtureWithReady(t, true)
}

func newPushedOrderFixtureWithReady(t *testing.T, ready bool) *pushedOrderFixture {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	f := &pushedOrderFixture{t: t, rig: rig, logs: &bytes.Buffer{}}
	f.m = newStallReplayManager(t, rig)
	f.m.logger = slog.New(slog.NewTextHandler(f.logs, nil))
	f.m.record = func(context.Context, string, string, string) error {
		f.notes++
		return nil
	}
	f.m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"state": "completed", "task_id": nil}, nil
	}
	f.agent = HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := f.m.scan(ctx, []HerdrAgentState{f.agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if ready {
		if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: f.agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
	}
	writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
	f.order(1, "first-order", rig.now.Add(10*time.Minute))
	return f
}

// order records a new order first delivered to the pane at at.
func (f *pushedOrderFixture) order(eventID int64, payloadSHA string, at time.Time) {
	f.t.Helper()
	if err := f.rig.store.RecordRelayDelivered(context.Background(), "owner", 7425+eventID, f.agent.PaneID, payloadSHA, at); err != nil {
		f.t.Fatal(err)
	}
}

func (f *pushedOrderFixture) scan(at time.Time) {
	f.t.Helper()
	if err := f.m.scan(context.Background(), []HerdrAgentState{f.agent}, at); err != nil {
		f.t.Fatal(err)
	}
}

// blockedNotices counts the design lane's events: a stall that was examined
// raises one blocked event there.
func (f *pushedOrderFixture) blockedNotices() int {
	design, _, _ := stallNoticesByLane(f.rig.owner, "panewire-design", "owner")
	return len(design)
}

// examinations counts the examination rows the pane has recorded.
func (f *pushedOrderFixture) examinations() int {
	f.t.Helper()
	var n int
	if err := f.rig.store.db.QueryRow(`SELECT count(*) FROM stall_safety_examinations`).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f *pushedOrderFixture) pushedInfoLines() int {
	return strings.Count(f.logs.String(), "reason=pushed_since_order")
}

func (f *pushedOrderFixture) reactivateJob() {
	f.t.Helper()
	at := f.rig.now.Add(3 * time.Minute)
	body := fmt.Sprintf(`{"kind":"job.reprompted","type":"job.reprompted","job_id":"job-active","epoch":1,"seq":99999,"created_at":%q,"payload":{"reason":%q,"pane_id":%q}}`,
		at.UTC().Format(time.RFC3339Nano), fleet.CompletedPaneReviveReason, f.agent.PaneID)
	path := filepath.Join(f.rig.q.root, "jobs", "job-active", "events", "99999-job.reprompted.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		f.t.Fatal(err)
	}
}

// pushedOrderRepo makes a worktree for the pane. With upstream, it has a bare
// origin as its remote; without, it has no remote at all.
func pushedOrderRepo(t *testing.T, upstream bool) string {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "work")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	pushedOrderGit(t, dir, nil, "init", "-q", "-b", "main")
	if upstream {
		origin := filepath.Join(root, "origin.git")
		pushedOrderGit(t, dir, nil, "init", "-q", "--bare", origin)
		pushedOrderGit(t, dir, nil, "remote", "add", "origin", origin)
	}
	return dir
}

// pushedOrderCommit commits one file with committer and author time at, then
// pushes the branch when push is set; the first push sets the upstream.
func pushedOrderCommit(t *testing.T, dir string, at time.Time, push bool) {
	t.Helper()
	name := fmt.Sprintf("change-%d.txt", at.Unix())
	if err := os.WriteFile(filepath.Join(dir, name), []byte("change\n"), 0600); err != nil {
		t.Fatal(err)
	}
	when := fmt.Sprintf("@%d +0000", at.Unix())
	env := []string{"GIT_AUTHOR_DATE=" + when, "GIT_COMMITTER_DATE=" + when}
	pushedOrderGit(t, dir, env, "add", "-A")
	pushedOrderGit(t, dir, env, "commit", "-q", "-m", name)
	if push {
		pushedOrderGit(t, dir, nil, "push", "-q", "-u", "origin", "HEAD")
	}
}

// pushedOrderGit runs git in dir with the test identity and no user or system
// git configuration.
func pushedOrderGit(t *testing.T, dir string, env []string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "commit.gpgsign=false"}, args...)...)
	// An inherited repository-location variable would point the fixture's git
	// calls at a developer's repository, so it is dropped first.
	cmd.Env = append(withoutGitLocationEnv(os.Environ()), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=stall-test", "GIT_AUTHOR_EMAIL=stall-test@example.invalid",
		"GIT_COMMITTER_NAME=stall-test", "GIT_COMMITTER_EMAIL=stall-test@example.invalid")
	cmd.Env = append(cmd.Env, env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func TestStallPushedOrderSkipsUntilLimit(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.agent.CWD = dir

	// Thirty-one minutes idle after the order, with the push: no examination.
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.blockedNotices() != 0 || f.examinations() != 0 {
		t.Fatalf("pushed order examined at 31 minutes: blocked=%d examinations=%d", f.blockedNotices(), f.examinations())
	}
	// Later passes inside the limit stay quiet and log the skip once.
	for _, at := range []time.Duration{50 * time.Minute, 2 * time.Hour, 3*time.Hour + 59*time.Minute} {
		f.scan(f.rig.now.Add(at))
	}
	if f.blockedNotices() != 0 || f.examinations() != 0 {
		t.Fatalf("pushed order examined inside the limit: blocked=%d examinations=%d", f.blockedNotices(), f.examinations())
	}
	if got := f.pushedInfoLines(); got != 1 {
		t.Fatalf("pushed_since_order INFO lines = %d, want 1:\n%s", got, f.logs.String())
	}
	// Four hours after the order the pane is examined as before.
	f.scan(f.rig.now.Add(10*time.Minute + 4*time.Hour + time.Minute))
	if f.blockedNotices() != 1 || f.examinations() != 1 {
		t.Fatalf("after the limit: blocked=%d examinations=%d, want 1 and 1", f.blockedNotices(), f.examinations())
	}
}

func TestStallActiveCompletedJobHandledOrderSkip(t *testing.T) {
	for _, tc := range []struct {
		name         string
		setup        func(*pushedOrderFixture)
		at           time.Duration
		wantReason   string
		wantSkip     bool
		noCompletion bool
	}{
		{
			name: "pushed after order",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(20*time.Minute), true)
			},
			at: 41 * time.Minute, wantReason: "pushed_since_order", wantSkip: true,
		},
		{
			name: "blocked notice names older head",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(f.t, dir, "HEAD")
				pushedOrderCommit(f.t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(f.t, dir, a)), f.rig.now.Add(25*time.Minute))
			},
			at: 56 * time.Minute, wantReason: "blocked_notice_for_older_head", wantSkip: true,
		},
		{
			name: "commit older than order",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(5*time.Minute), true)
			},
			at: 41 * time.Minute, wantReason: "", wantSkip: false,
		},
		{
			name: "HEAD is not pushed",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(20*time.Minute), false)
			},
			at: 41 * time.Minute, wantReason: "", wantSkip: false,
		},
		{
			name: "four hour limit passed",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(20*time.Minute), true)
			},
			at: 4*time.Hour + 11*time.Minute, wantReason: "", wantSkip: false,
		},
		{
			name: "active job without completion pushed",
			setup: func(f *pushedOrderFixture) {
				dir := pushedOrderRepo(f.t, true)
				f.agent.CWD = dir
				pushedOrderCommit(f.t, dir, f.rig.now.Add(20*time.Minute), true)
			},
			at: 41 * time.Minute, wantReason: "", wantSkip: false, noCompletion: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPushedOrderFixture(t)
			if tc.noCompletion {
				f.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
					if pane != f.agent.PaneID {
						return HubActiveJob{}, false, nil
					}
					return HubActiveJob{JobID: "job-active", OwnerLane: "owner"}, true, nil
				}
			} else {
				f.reactivateJob()
			}
			tc.setup(f)
			if tc.noCompletion {
				f.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) { return time.Time{}, false, nil }
				f.m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
			}
			f.scan(f.rig.now.Add(tc.at))
			gotReason := ""
			for _, reason := range []string{"pushed_since_order", "blocked_notice_for_older_head"} {
				if strings.Contains(f.logs.String(), "reason="+reason) {
					gotReason = reason
				}
			}
			if tc.wantSkip {
				if f.examinations() != 0 || f.blockedNotices() != 0 || gotReason != tc.wantReason {
					t.Fatalf("active completed job skip: examinations=%d blocked=%d reason=%q logs:\n%s", f.examinations(), f.blockedNotices(), gotReason, f.logs.String())
				}
				if strings.Count(f.logs.String(), "reason="+tc.wantReason) != 1 {
					t.Fatalf("reason %q was not logged exactly once:\n%s", tc.wantReason, f.logs.String())
				}
				return
			}
			wantBlocked := 1
			if tc.noCompletion {
				wantBlocked = 0
			}
			if f.examinations() != 1 || f.blockedNotices() != wantBlocked || gotReason != "" {
				t.Fatalf("active job should be examined: examinations=%d blocked=%d want_blocked=%d reason=%q logs:\n%s", f.examinations(), f.blockedNotices(), wantBlocked, gotReason, f.logs.String())
			}
		})
	}
}

func TestStallPushedOrderSkipAfterCompletedPaneRevive(t *testing.T) {
	testPushedOrderAfterRevive(t, false)
}

func TestStallPushedOrderAfterQuotaStopResume(t *testing.T) {
	testPushedOrderAfterRevive(t, true)
}

func testPushedOrderAfterRevive(t *testing.T, quotaResume bool) {
	t.Helper()
	f := newPushedOrderFixtureWithReady(t, false)
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	events := filepath.Join(f.rig.q.root, "jobs", "job-active", "events")
	// Leave room after the fixture's completion for three ordered events.
	if err := os.Rename(filepath.Join(events, "99999-job.completed.json"), filepath.Join(events, "99996-job.completed.json")); err != nil {
		t.Fatal(err)
	}
	repromptedAt := f.rig.now.Add(12 * time.Minute)
	event := fmt.Sprintf(`{"kind":"job.reprompted","type":"job.reprompted","job_id":"job-active","epoch":1,"seq":99997,"created_at":%q,"payload":{"reason":%q,"pane_id":%q}}`,
		repromptedAt.UTC().Format(time.RFC3339Nano), fleet.CompletedPaneReviveReason, f.agent.PaneID)
	path := filepath.Join(events, "99997-job.reprompted.json")
	if err := os.WriteFile(path, []byte(event), 0600); err != nil {
		t.Fatal(err)
	}
	if quotaResume {
		writeRigEvent(t, events, "99998-job.lost.json", `{"kind":"job.lost","payload":{"reason":"quota_stop"}}`)
		writeRigEvent(t, events, "99999-job.reprompted.json", `{"kind":"job.reprompted","payload":{"reason":"quota_stop_resumed"}}`)
	}
	job, active, err := f.m.lookup(context.Background(), f.agent.PaneID)
	if err != nil || !active || job.JobID != "job-active" {
		t.Fatalf("completed-pane reprompt did not restore active job: job=%+v active=%t err=%v", job, active, err)
	}
	found, newOrder, orderAt, err := f.m.completedTurnOrder(context.Background(), job, f.agent.PaneID)
	if err != nil || found || newOrder || orderAt.IsZero() {
		t.Fatalf("completed turn order: found=%t newOrder=%t at=%v err=%v", found, newOrder, orderAt, err)
	}
	f.scan(f.rig.now.Add(13 * time.Minute))
	f.scan(f.rig.now.Add(44 * time.Minute))
	if f.examinations() != 0 || f.blockedNotices() != 0 || f.pushedInfoLines() != 1 {
		t.Fatalf("revived completed job handled order: examinations=%d blocked=%d pushed INFO=%d logs:\n%s", f.examinations(), f.blockedNotices(), f.pushedInfoLines(), f.logs.String())
	}
}

func TestStallActiveJobDoesNotInheritOlderPaneCompletion(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		if pane != f.agent.PaneID {
			return HubActiveJob{}, false, nil
		}
		return HubActiveJob{JobID: "job-next", OwnerLane: "owner", StartedAt: f.rig.now.Add(3 * time.Minute).UTC().Format(time.RFC3339)}, true, nil
	}
	f.m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return "", false, nil }
	f.m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
	f.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return f.rig.now.Add(time.Minute), true, nil
	}
	f.m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return f.rig.now.Add(10 * time.Minute), nil
	}
	f.m.limit = time.Minute
	detectCalls := 0
	f.m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		detectCalls++
		return quotastop.Stop{}, false
	}
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 1 || f.pushedInfoLines() != 0 {
		t.Fatalf("new active job inherited prior pane completion: examinations=%d pushed INFO=%d blocked=%d detect calls=%d logs:\n%s", f.examinations(), f.pushedInfoLines(), f.blockedNotices(), detectCalls, f.logs.String())
	}
}

func TestStallActiveCompletedJobHandledOrderQuotaTakesQuotaPath(t *testing.T) {
	f := newPushedOrderFixture(t)
	f.reactivateJob()
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{Pool: "codex", Reset: f.rig.now.Add(time.Hour)}, true
	}
	actualAct := f.m.act
	quotaAct := false
	f.m.act = func(ctx context.Context, examination stallSafetyExamination, detail stallSafetyDetails, key string, now time.Time) (string, error) {
		quotaAct = detail.Quota && detail.Stop.Pool == "codex"
		return actualAct(ctx, examination, detail, key, now)
	}
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 1 || f.pushedInfoLines() != 0 || !quotaAct || f.blockedNotices() != 0 {
		t.Fatalf("quota stop bypassed quota path: examinations=%d pushed INFO=%d quota action=%t blocked=%d logs:\n%s", f.examinations(), f.pushedInfoLines(), quotaAct, f.blockedNotices(), f.logs.String())
	}
}

func TestStallPushedOrderExaminedAtUsualLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, f *pushedOrderFixture)
	}{
		{
			name: "commit older than the order",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				f.agent.CWD = dir
			},
		},
		{
			name: "newer commit not pushed",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), false)
				f.agent.CWD = dir
			},
		},
		{
			name: "no upstream",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, false)
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), false)
				f.agent.CWD = dir
			},
		},
		{
			name: "cwd is no repository",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				f.agent.CWD = t.TempDir()
			},
		},
		{
			name: "git reads hang",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.agent.CWD = dir
				f.m.pushedGitTimeout = 20 * time.Millisecond
				// A read that never finishes: only the timeout ends it.
				f.m.gitRead = func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPushedOrderFixture(t)
			tc.setup(t, f)
			f.scan(f.rig.now.Add(41 * time.Minute))
			if f.blockedNotices() != 1 {
				t.Fatalf("blocked notices = %d, want the usual examination: %+v", f.blockedNotices(), f.rig.owner)
			}
			if f.pushedInfoLines() != 0 {
				t.Fatalf("pushed_since_order logged for an order that was not pushed:\n%s", f.logs.String())
			}
		})
	}
}

// TestStallPushedOrderIgnoresInheritedGitLocation: a GIT_DIR inherited from the
// environment names another, pushed repository. The pane's own directory is no
// repository, so the check must not read the other one and skip the pane.
func TestStallPushedOrderIgnoresInheritedGitLocation(t *testing.T) {
	f := newPushedOrderFixture(t)
	pushed := pushedOrderRepo(t, true)
	pushedOrderCommit(t, pushed, f.rig.now.Add(20*time.Minute), true)
	f.agent.CWD = t.TempDir()
	t.Setenv("GIT_DIR", filepath.Join(pushed, ".git"))
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 1 || f.pushedInfoLines() != 0 {
		t.Fatalf("pane skipped on another repository's push: examinations=%d pushed INFO=%d", f.examinations(), f.pushedInfoLines())
	}
}

// TestStallPushedOrderReadsTimeFromTheCheckedCommit: HEAD moves to an unpushed
// commit after the upstream comparison. The commit time must come from the
// commit that was compared (pushed, before the order), so the pane is examined.
func TestStallPushedOrderReadsTimeFromTheCheckedCommit(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
	f.agent.CWD = dir
	moved := false
	f.m.gitRead = func(ctx context.Context, d string, args ...string) ([]byte, error) {
		out, err := stallGitRead(ctx, d, args...)
		if !moved && args[len(args)-1] == "@{upstream}" {
			moved = true
			pushedOrderCommit(t, d, f.rig.now.Add(20*time.Minute), false)
		}
		return out, err
	}
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 1 || f.pushedInfoLines() != 0 {
		t.Fatalf("time read from a commit after the comparison: examinations=%d pushed INFO=%d", f.examinations(), f.pushedInfoLines())
	}
}

func TestStallPushedOrderQuotaStopTakesQuotaPath(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.agent.CWD = dir
	f.m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{Pool: "codex", Reset: f.rig.now.Add(35 * time.Minute)}, true
	}
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 1 {
		t.Fatalf("quota stop with a pushed commit examinations = %d, want 1 (not skipped)", f.examinations())
	}
	if f.pushedInfoLines() != 0 {
		t.Fatalf("quota stop logged the pushed-order skip:\n%s", f.logs.String())
	}
}

func TestStallPushedOrderSecondOrderWithoutCommitIsExamined(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.agent.CWD = dir
	f.scan(f.rig.now.Add(41 * time.Minute))
	if f.examinations() != 0 {
		t.Fatalf("first order examined after its push: %d", f.examinations())
	}
	// A second order after the push, with no new commit, is judged on its own.
	f.order(2, "second-order", f.rig.now.Add(60*time.Minute))
	f.scan(f.rig.now.Add(80 * time.Minute))
	if f.examinations() != 0 {
		t.Fatalf("second order examined before its usual limit: %d", f.examinations())
	}
	f.scan(f.rig.now.Add(91 * time.Minute))
	if f.blockedNotices() != 1 || f.examinations() != 1 {
		t.Fatalf("second order at its usual limit: blocked=%d examinations=%d, want 1 and 1", f.blockedNotices(), f.examinations())
	}
}

func TestStallPushedOrderInfoOncePerOrder(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.agent.CWD = dir
	// Many passes over the first order: one INFO line for it.
	f.scan(f.rig.now.Add(41 * time.Minute))
	f.scan(f.rig.now.Add(50 * time.Minute))
	f.scan(f.rig.now.Add(2 * time.Hour))
	if got := f.pushedInfoLines(); got != 1 {
		t.Fatalf("first order's INFO lines = %d, want 1:\n%s", got, f.logs.String())
	}
	// A newer order, pushed after its delivery, gets its own line.
	f.order(2, "second-order", f.rig.now.Add(2*time.Hour+5*time.Minute))
	pushedOrderCommit(t, dir, f.rig.now.Add(2*time.Hour+10*time.Minute), true)
	f.scan(f.rig.now.Add(2*time.Hour + 40*time.Minute))
	f.scan(f.rig.now.Add(3 * time.Hour))
	if got := f.pushedInfoLines(); got != 2 {
		t.Fatalf("after a second pushed order: INFO lines = %d, want 2:\n%s", got, f.logs.String())
	}
	if f.blockedNotices() != 0 || f.examinations() != 0 {
		t.Fatalf("pushed orders were examined: blocked=%d examinations=%d", f.blockedNotices(), f.examinations())
	}
}

func TestStallCompletedTaskReadWarnCarriesErrorKind(t *testing.T) {
	for _, tc := range []struct {
		name string
		hk   func(context.Context, string) (map[string]any, error)
		kind string
	}{
		{
			name: "404",
			hk: func(context.Context, string) (map[string]any, error) {
				return nil, &fleet.BackendError{Status: 404}
			},
			kind: "not_found",
		},
		{
			name: "timeout",
			hk: func(context.Context, string) (map[string]any, error) {
				return nil, context.DeadlineExceeded
			},
			kind: "timeout",
		},
		{
			name: "canceled",
			hk: func(context.Context, string) (map[string]any, error) {
				return nil, context.Canceled
			},
			kind: "canceled",
		},
		{
			name: "500",
			hk: func(context.Context, string) (map[string]any, error) {
				return nil, &fleet.BackendError{Status: 500}
			},
			kind: "http_500",
		},
		{
			name: "unreadable task id",
			hk: func(context.Context, string) (map[string]any, error) {
				return map[string]any{"state": "completed", "task_id": "not-a-task"}, nil
			},
			kind: "bad_record",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPushedOrderFixture(t)
			f.m.hkJob = tc.hk
			f.scan(f.rig.now.Add(41 * time.Minute))
			logs := f.logs.String()
			if !strings.Contains(logs, "stall safety completed task hk read failed") || !strings.Contains(logs, "error_kind="+tc.kind) {
				t.Fatalf("WARN without error_kind=%s:\n%s", tc.kind, logs)
			}
			for _, leak := range []string{"handoffkeep", "http://", "https://", "response withheld", "context deadline", "context canceled"} {
				if strings.Contains(logs, leak) {
					t.Fatalf("WARN carries error text %q:\n%s", leak, logs)
				}
			}
		})
	}
}
