package panewire

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// blockedNoticeLines counts the INFO lines of a skip for a blocked notice that
// names an older head.
func (f *pushedOrderFixture) blockedNoticeLines() int {
	return strings.Count(f.logs.String(), "reason=blocked_notice_for_older_head")
}

// notice records a relay delivery whose text is text, first delivered to the
// pane at at. text is the notice body; the record holds the typed line the relay
// sends for a lane.event, built by the same function the relay uses.
func (f *pushedOrderFixture) notice(eventID int64, text string, at time.Time) {
	f.t.Helper()
	typed := laneEventRelayText(hubJobEventPayload{OwnerLane: "owner", Text: text})
	if err := f.rig.store.RecordRelayDeliveredText(context.Background(), "owner", 7425+eventID, f.agent.PaneID, typed, "", at); err != nil {
		f.t.Fatal(err)
	}
}

// proven records a proven prompt submission to the pane at at.
func (f *pushedOrderFixture) proven(id string, at time.Time) {
	f.t.Helper()
	if _, err := f.rig.store.db.Exec(`INSERT INTO deliveries(delivery_id, completed_at_ms, resolved_pane_id, submission_result) VALUES(?,?,?,?)`,
		id, at.UnixMilli(), f.agent.PaneID, "proven"); err != nil {
		f.t.Fatal(err)
	}
}

// blockedNoticeText is the notice mergewake sends for a head.
func blockedNoticeText(head string) string {
	return fmt.Sprintf("[mergewake] BLOCKED owner/repo#12 head=%s | review stalled", head)
}

// pushedOrderRev resolves rev in the worktree at dir.
func pushedOrderRev(t *testing.T, dir, rev string) string {
	t.Helper()
	out, err := stallGitRead(context.Background(), dir, "rev-parse", rev)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

// TestStallBlockedNoticeForOlderHeadWaitsUntilLimit: the author pushed A, then B
// on top of it, and the BLOCKED notice naming A arrives after B. The pane is not
// examined for four hours after the notice; the skip logs once per order.
func TestStallBlockedNoticeForOlderHeadWaitsUntilLimit(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
	a := pushedOrderRev(t, dir, "HEAD")
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))

	// Thirty-one minutes idle after the notice, with B pushed: no examination.
	f.scan(f.rig.now.Add(56 * time.Minute))
	if f.blockedNotices() != 0 || f.examinations() != 0 {
		t.Fatalf("notice for an older head examined at 31 minutes: blocked=%d examinations=%d", f.blockedNotices(), f.examinations())
	}
	// Later passes inside the limit stay quiet and log the skip once.
	for _, at := range []time.Duration{90 * time.Minute, 2 * time.Hour, 3*time.Hour + 59*time.Minute} {
		f.scan(f.rig.now.Add(at))
	}
	if f.blockedNotices() != 0 || f.examinations() != 0 {
		t.Fatalf("notice for an older head examined inside the limit: blocked=%d examinations=%d", f.blockedNotices(), f.examinations())
	}
	if got := f.blockedNoticeLines(); got != 1 {
		t.Fatalf("blocked_notice_for_older_head INFO lines = %d, want 1:\n%s", got, f.logs.String())
	}
	// Four hours after the notice the pane is examined as before.
	f.scan(f.rig.now.Add(25*time.Minute + 4*time.Hour + time.Minute))
	if f.blockedNotices() != 1 || f.examinations() != 1 {
		t.Fatalf("after the limit: blocked=%d examinations=%d, want 1 and 1", f.blockedNotices(), f.examinations())
	}
}

// TestStallBlockedNoticeNewerOrderStartsAgain: a newer order is judged on its
// own. A second notice after the first starts the four hours again.
func TestStallBlockedNoticeNewerOrderStartsAgain(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
	a := pushedOrderRev(t, dir, "HEAD")
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
	f.scan(f.rig.now.Add(56 * time.Minute))
	if f.blockedNoticeLines() != 1 {
		t.Fatalf("first notice INFO lines = %d, want 1", f.blockedNoticeLines())
	}

	f.notice(4, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(2*time.Hour))
	f.scan(f.rig.now.Add(2*time.Hour + 31*time.Minute))
	if f.blockedNoticeLines() != 2 || f.examinations() != 0 {
		t.Fatalf("newer notice: INFO lines=%d examinations=%d, want 2 and 0", f.blockedNoticeLines(), f.examinations())
	}
	// Past four hours from the first notice but inside four hours of the newer one.
	f.scan(f.rig.now.Add(4*time.Hour + 30*time.Minute))
	if f.examinations() != 0 {
		t.Fatalf("newer notice examined before its own limit: %d", f.examinations())
	}
	f.scan(f.rig.now.Add(6*time.Hour + time.Minute))
	if f.blockedNotices() != 1 || f.examinations() != 1 {
		t.Fatalf("newer notice at its limit: blocked=%d examinations=%d, want 1 and 1", f.blockedNotices(), f.examinations())
	}
}

// TestStallBlockedNoticeExaminedAtUsualLimit: each condition of the rule that
// does not hold leaves the pane to the usual examination.
func TestStallBlockedNoticeExaminedAtUsualLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, f *pushedOrderFixture)
	}{
		{
			name: "notice names HEAD",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, "HEAD")), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "named head unknown locally",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText("fedcba9"), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "named head not an ancestor of HEAD",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				base := pushedOrderRev(t, dir, "HEAD")
				pushedOrderGit(t, dir, nil, "checkout", "-q", "-b", "side", base)
				pushedOrderCommit(t, dir, f.rig.now.Add(10*time.Minute), false)
				side := pushedOrderRev(t, dir, "HEAD")
				pushedOrderGit(t, dir, nil, "checkout", "-q", "main")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, side)), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "HEAD not pushed",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), false)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "no upstream",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, false)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), false)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), false)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "git reads hang",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
				f.m.pushedGitTimeout = 20 * time.Millisecond
				// A read that never finishes: only the timeout ends it.
				f.m.gitRead = func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
			},
		},
		{
			name: "last delivery is findings naming the older head",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(22*time.Minute))
				f.notice(4, "[mergewake] FINDINGS owner/repo#12 head="+pushedOrderShort(t, dir, a)+" | 2 findings", f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "last delivery is a batch with a blocked notice and another event",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a))+"\n[mergewake] FINDINGS owner/repo#12 head="+pushedOrderShort(t, dir, a)+" | 2 findings", f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "findings delivered after HEAD's commit and before the notice",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, "[mergewake] FINDINGS owner/repo#12 head="+pushedOrderShort(t, dir, a)+" | 2 findings", f.rig.now.Add(22*time.Minute))
				f.notice(4, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
			},
		},
		{
			name: "prompt to the pane newer than the notice",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
				f.proven("prompt-after-notice", f.rig.now.Add(26*time.Minute))
			},
		},
		{
			// The findings arrive half a second after HEAD's commit, in the same
			// whole second: the commit time is floored, so it cannot show that the
			// findings came after it.
			name: "findings in the commit's own second, after it",
			setup: func(t *testing.T, f *pushedOrderFixture) {
				dir := pushedOrderRepo(t, true)
				f.agent.CWD = dir
				pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
				a := pushedOrderRev(t, dir, "HEAD")
				pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
				f.notice(3, "[mergewake] FINDINGS owner/repo#12 head="+pushedOrderShort(t, dir, a)+" | 2 findings", f.rig.now.Add(20*time.Minute+500*time.Millisecond))
				f.notice(4, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPushedOrderFixture(t)
			tc.setup(t, f)
			f.scan(f.rig.now.Add(60 * time.Minute))
			if f.blockedNotices() != 1 || f.examinations() != 1 {
				t.Fatalf("blocked=%d examinations=%d, want the usual examination (1 and 1)", f.blockedNotices(), f.examinations())
			}
			if f.blockedNoticeLines() != 0 || f.pushedInfoLines() != 0 {
				t.Fatalf("a handled-order skip logged for a case the rule does not cover:\n%s", f.logs.String())
			}
		})
	}
}

// TestStallBlockedNoticeQuotaStopTakesQuotaPath: a recognised quota stop in the
// state of the rule goes the quota path, as a pushed order does.
func TestStallBlockedNoticeQuotaStopTakesQuotaPath(t *testing.T) {
	f := newPushedOrderFixture(t)
	dir := pushedOrderRepo(t, true)
	f.agent.CWD = dir
	pushedOrderCommit(t, dir, f.rig.now.Add(5*time.Minute), true)
	a := pushedOrderRev(t, dir, "HEAD")
	pushedOrderCommit(t, dir, f.rig.now.Add(20*time.Minute), true)
	f.notice(3, blockedNoticeText(pushedOrderShort(t, dir, a)), f.rig.now.Add(25*time.Minute))
	f.m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{Pool: "codex", Reset: f.rig.now.Add(50 * time.Minute)}, true
	}
	f.scan(f.rig.now.Add(56 * time.Minute))
	if f.examinations() != 1 {
		t.Fatalf("quota stop in the blocked-notice state: examinations = %d, want 1 (not skipped)", f.examinations())
	}
	if f.blockedNoticeLines() != 0 {
		t.Fatalf("quota stop logged the blocked-notice skip:\n%s", f.logs.String())
	}
}

// pushedOrderShort is the seven-character abbreviation git gives rev in dir.
func pushedOrderShort(t *testing.T, dir, rev string) string {
	t.Helper()
	out, err := stallGitRead(context.Background(), dir, "rev-parse", "--short=7", rev)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}
