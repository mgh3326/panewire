package panewire

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A working -> idle -> done continuation keeps the idle episode, so a route
// response that arrives after done still observes the post-READY stop once.
func TestQuotaStopPostReadyIdleDoneContinuity_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	rig.observe("working", 1, rig.now)
	rig.observe("idle", 11, rig.now.Add(time.Second))
	tickAt := rig.now.Add(3 * time.Second)
	rig.now = tickAt
	rig.manager.Tick(context.Background(), tickAt)
	if len(rig.requests) != 1 {
		t.Fatalf("settled candidates = %d, want 1", len(rig.requests))
	}
	request := rig.requests[0]
	// The pane moves idle -> done after the route request but before its route
	// response is applied.
	rig.observe("done", 12, tickAt.Add(500*time.Millisecond))
	rig.routeAssigned(request, tickAt.Add(time.Second))
	if rows := rig.decisionRows(t); rows != 1 {
		t.Fatalf("quota decisions = %d, want 1; blocked events=%d", rows, len(rig.blockedEvents()))
	}
	if blocked := rig.blockedEvents(); len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	if len(rig.emitted) != 1 || rig.emitted[0].NotifyType != "idle-wake" {
		t.Fatalf("assigned idle-wake was not published: %+v", rig.emitted)
	}
}

// A transient quota lookup failure withholds the quota notice, not the assigned
// idle-wake itself; the retry has its own backoff.
func TestQuotaStopPostReadyAssignedWakeNotHeldByQuotaRetry_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	original := rig.q.hk.task
	calls := 0
	rig.q.hk.task = func(ctx context.Context, id string) ([]byte, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("temporary hk task failure")
		}
		return original(ctx, id)
	}
	request := rig.settle("done")
	observeAt := rig.now
	rig.routeAssigned(request, observeAt.Add(time.Second))
	if len(rig.emitted) != 1 || rig.emitted[0].NotifyType != "idle-wake" {
		t.Fatalf("assigned idle-wake withheld by quota retry: %+v", rig.emitted)
	}
	if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("first failed lookup calls=%d decisions=%d blocked=%d, want 1, 0, 0", calls, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	rig.manager.Tick(context.Background(), observeAt.Add(2*time.Second))
	if calls != 1 {
		t.Fatalf("quota retry ran before its backoff due: calls=%d", calls)
	}
	rig.manager.Tick(context.Background(), observeAt.Add(time.Minute+2*time.Second))
	if calls != 2 || rig.decisionRows(t) != 1 || len(rig.blockedEvents()) != 1 {
		t.Fatalf("retry did not deliver one notice: calls=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
	}
}

// A jobs-index read error is retryable, not a definitive NoJob that consumes
// the wake.
func TestQuotaStopPostReadyJobIndexErrorRetries_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	request := rig.settle("done")
	observeAt := rig.now
	jobsDir := filepath.Join(rig.manager.inboxRoot, "jobs")
	hiddenDir := jobsDir + ".hidden"
	if err := os.Rename(jobsDir, hiddenDir); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		if err := os.Rename(hiddenDir, jobsDir); err != nil {
			t.Fatalf("restore jobs dir: %v", err)
		}
	}
	defer func() {
		if _, err := os.Stat(hiddenDir); err == nil {
			restore()
		}
	}()
	rig.routeSuppressed(request, observeAt.Add(time.Second))
	if rig.reads != 0 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("index error consumed wake: reads=%d decisions=%d blocked=%d", rig.reads, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	restore()
	rig.manager.Tick(context.Background(), observeAt.Add(time.Minute+2*time.Second))
	if rig.reads != 1 || rig.decisionRows(t) != 1 || len(rig.blockedEvents()) != 1 {
		t.Fatalf("restored index did not retry: reads=%d decisions=%d blocked=%d", rig.reads, rig.decisionRows(t), len(rig.blockedEvents()))
	}
}

// A newer job binding on the same pane rules out the older completed author as
// the fallback owner.
func TestQuotaStopPostReadyCompletedFallbackOwnsPane_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	events := filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events")
	oldAt := rig.now.Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	writeRigEvent(t, events, "00000-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+oldAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
	newAt := rig.now.Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	newEvents := filepath.Join(rig.manager.inboxRoot, "jobs", "job-new-owner", "events")
	if err := os.MkdirAll(newEvents, 0700); err != nil {
		t.Fatal(err)
	}
	writeRigEvent(t, newEvents, "00001-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+newAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rig.reads != 0 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("completed fallback ignored newer pane owner: reads=%d decisions=%d blocked=%d", rig.reads, rig.decisionRows(t), len(rig.blockedEvents()))
	}
}

func runQuotaTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// Two open PRs numbered 42 in different repositories must resolve to the exact
// matched PRChange, not the first row with that number, on both the head and
// ancestry paths.
func TestQuotaStopSelectJobPRChangeKeepsMatchedRepo_hk9397(t *testing.T) {
	repo := t.TempDir()
	runQuotaTestGit(t, repo, "init", "-q", "-b", "main")
	runQuotaTestGit(t, repo, "commit", "--allow-empty", "-q", "-m", "first")
	ancestor := runQuotaTestGit(t, repo, "rev-parse", "HEAD")
	runQuotaTestGit(t, repo, "commit", "--allow-empty", "-q", "-m", "second")
	head := runQuotaTestGit(t, repo, "rev-parse", "HEAD")

	headMatch := []fleet.PRChange{
		{Number: 42, State: "open", Repo: "other/repo", Head: ancestor},
		{Number: 42, State: "open", Repo: "owner/repo", Head: head},
	}
	got, ok, retry := fleet.SelectJobPRChangeRetry(context.Background(), "", repo, headMatch)
	if retry || !ok || got.Repo != "owner/repo" {
		t.Fatalf("head match = (%+v, ok=%v, retry=%v), want owner/repo", got, ok, retry)
	}

	ancestry := []fleet.PRChange{
		{Number: 42, State: "open", Repo: "other/repo", Head: "0000000000000000000000000000000000000000"},
		{Number: 42, State: "open", Repo: "owner/repo", Head: ancestor},
	}
	got, ok, retry = fleet.SelectJobPRChangeRetry(context.Background(), "", repo, ancestry)
	if retry || !ok || got.Repo != "owner/repo" {
		t.Fatalf("ancestry match = (%+v, ok=%v, retry=%v), want owner/repo", got, ok, retry)
	}
}
