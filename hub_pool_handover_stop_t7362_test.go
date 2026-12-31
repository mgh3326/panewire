package panewire

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 7362: one stop, one hand-over decision. A stop is its quota window, and an
// announced stop also carries the pane state it was seen in: two different
// sequences are two stops.

// seedFailedHandover stores a failed hand-over row for job, as a refused stop
// leaves it: durable, final, and with the owner already told once.
func seedFailedHandover(t *testing.T, f *quotaReplaceFixture, job string, exhaustion poolExhaustion, stopSeq *int64) {
	t.Helper()
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	row := poolAction{ID: id, Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionRefused, Data: poolActionData{
		Owner: "parent", Kind: poolActionKindHandover,
		Handover: &poolHandover{Pool: exhaustion.Pool, Cause: exhaustion.Cause, Account: exhaustion.Account, Reset: exhaustionResetUnix(exhaustion),
			StopSeq: stopSeq, Outcome: handoverFailed, Reason: handoverDirty},
	}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
}

func TestStopHandedOverFailedMatchesOnlyTheSameStop_t7362(t *testing.T) {
	seq := func(v int64) *int64 { return &v }
	window := window5h()
	nextWindow := window
	nextWindow.Reset = window.Reset.Add(time.Hour)
	for _, tc := range []struct {
		name      string
		stored    *int64
		queried   *int64
		exhaust   poolExhaustion
		wantMatch bool
	}{
		{"a sweep row, the same sweep", nil, nil, window, true},
		{"a sweep row, an announced stop in the window", nil, seq(5), window, true},
		{"an announced row, the same sequence", seq(5), seq(5), window, true},
		{"an announced row, the pane moved on", seq(5), seq(7), window, false},
		{"an announced row, a sweep in the window", seq(5), nil, window, true},
		{"the next quota window", nil, nil, nextWindow, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "one-stop-job"
			f := handoverFixture(t, job, 1, 0)
			seedFailedHandover(t, f, job, window, tc.stored)
			tc.exhaust.StopSeq = tc.queried
			got, err := f.hub.stopHandedOverFailed(t.Context(), job, tc.exhaust)
			if err != nil || got != tc.wantMatch {
				t.Fatalf("stopHandedOverFailed=%v err=%v, want %v", got, err, tc.wantMatch)
			}
		})
	}
}

// A pane-state refusal names its rule in the owner's notice, with what the hub
// will and will not do next.
func TestPoolHandoverPaneChangeRefusalNamesItsRule_t7362(t *testing.T) {
	const job = "pane-changed-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub),
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "idle"),
		idlePane(job, "/work/project.checkout", "idle"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpRefused, "replayed": false, "reason": handoverPaneChanged}},
	); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Data.Handover.Reason != handoverPaneChanged {
		t.Fatalf("rows=%+v, want the refusal's own reason kept", rows)
	}
	lines := ownerLines(t, f.hub, "pool-handover:")
	if len(lines) != 1 || !strings.Contains(lines[0], "("+handoverPaneChanged+")") || !strings.Contains(lines[0], "will not retry") {
		t.Fatalf("notice=%q, want the pane_changed reason and that the hub will not retry", lines)
	}
}

func TestHandoverGiveUpAcrossPaths(t *testing.T) {
	for _, announcedFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("announced-first-%t", announcedFirst), func(t *testing.T) {
			const job = "retry-window"
			start := time.Now().UTC().Truncate(time.Second)
			var minutes atomic.Int64
			now := func() time.Time { return start.Add(time.Duration(minutes.Load()) * time.Minute) }
			f := configureHandoverFixture(newQuotaReplaceFixtureConfigured(t, "implementer", job, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), now), job, 1, 0)
			f.hub.mu.Lock()
			f.hub.nodes[f.hub.jobs[job].Node].capabilities[hubCapabilityCloseOpStopSeq] = true
			f.hub.mu.Unlock()
			e := window5h()
			event := stopEvent(job, "stop-retry")
			event.Reason = fmt.Sprintf("quota_stop pool=%s reset_at=%s reset_observed=1 at=%d seq=7", e.Pool, e.Reset.Add(5*time.Minute).Format(time.RFC3339), start.Unix())
			unread := map[string]any{"outcome": handoverGitUnread}
			for _, minute := range []int64{0, 4, 8} {
				minutes.Store(minute)
				final := minute == 8
				if announcedFirst {
					settled, filed := deliver(t, f, event, func() { answerHandoverCheck(t, f, unread) })
					if (settled == 1) != final || filed != 0 {
						t.Fatalf("minute %d settled=%d filed=%d", minute, settled, filed)
					}
				} else {
					result := sweepHandover(t, f, e, unread)
					if result.acted() != final {
						t.Fatalf("minute %d: %+v", minute, result)
					}
				}
				if !final {
					if rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job); err != nil || len(rows) != 0 || len(ownerLines(t, f.hub, "")) != 0 {
						t.Fatalf("early outcome rows=%v err=%v", rows, err)
					}
				}
			}
			if announcedFirst {
				if got := sweepHandover(t, f, e, nil); got.why != handedOverStopWhy {
					t.Fatalf("sweep=%+v", got)
				}
				if settled, filed := deliver(t, f, event, nil); settled != 1 || filed != 0 {
					t.Fatalf("resend=%d/%d", settled, filed)
				}
			} else {
				settled, filed := deliver(t, f, event, func() {
					nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": announcedCloseStatus})
				})
				if settled != 1 || filed != 0 {
					t.Fatalf("announcement=%d/%d", settled, filed)
				}
				if got := sweepHandover(t, f, e, nil); got.why != handedOverStopWhy {
					t.Fatalf("sweep=%+v", got)
				}
			}
			rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
			if err != nil || len(rows) != 1 || rows[0].Data.Kind != poolActionKindRefusal || rows[0].Data.Handover.Reason != "gave_up_worktree_git_unread" {
				t.Fatalf("rows=%+v err=%v", rows, err)
			}
			items, err := f.hub.inbox.store.list(f.holder.Owner, false)
			if err != nil || len(items) != 1 || items[0].Event.NotifyType != "blocked" || !strings.Contains(items[0].Event.Text, "3 attempts over 8m0s") {
				t.Fatalf("events=%+v err=%v", items, err)
			}
		})
	}
}

func TestHandoverLegacyGitFailedIsFinal(t *testing.T) {
	f := announcedFixture(t, "legacy-git")
	event := stopEvent(f.job, "legacy-event")
	settled, filed := deliver(t, f, event, func() { answerHandoverCheck(t, f, map[string]any{"outcome": handoverGitFailed}) })
	if settled != 1 || filed != 0 {
		t.Fatalf("delivery=%d/%d", settled, filed)
	}
	deliver(t, f, event, nil)
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil || len(items) != 1 || items[0].Event.NotifyType != "blocked" || !strings.Contains(items[0].Event.Text, "worktree_git_failed") {
		t.Fatalf("events=%+v err=%v", items, err)
	}
}

func TestHandoverAnnouncementRetriesThenPlaces(t *testing.T) {
	f := announcedFixture(t, "retry-clean")
	event := stopEvent(f.job, "retry-event")
	settled, filed := deliver(t, f, event, func() { answerHandoverCheck(t, f, map[string]any{"outcome": handoverGitUnread}) })
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), f.job)
	if settled != 0 || filed != 0 || err != nil || len(rows) != 0 || len(ownerLines(t, f.hub, "")) != 0 {
		t.Fatalf("settled=%d filed=%d rows=%+v err=%v", settled, filed, rows, err)
	}
	settled, filed = deliver(t, f, event, func() { answerHandoverCheck(t, f, handoverReadReply(f.job)) })
	if settled != 1 || filed != 0 {
		t.Fatalf("retry=%d/%d", settled, filed)
	}
	closed := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	placeSuccessor(t, f, closed.Data.Handover.Job)
	finishSettled(t, f)
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil || len(items) != 1 || items[0].Event.NotifyType != "info" || !strings.Contains(items[0].Event.Text, closed.Data.Handover.Job) {
		t.Fatalf("events=%+v err=%v", items, err)
	}
}

func TestHandoverRefusalNoticeTypes(t *testing.T) {
	for want, reasons := range map[string][]string{
		"info":     {"task_rebound", ""},
		"decision": {quotaHandoverRevivedAuthorRefusal, quotaHandoverCapabilityRefusal + "missing"},
		"blocked": {"replacement_limit",
			"successor_name_collision",
			handoverSuccessorUnavailable,
			"not_replaceable",
			"pinned",
			"end_reason_too_long",
			"no_branch",
			"pane_unavailable",
			"worktree_unavailable",
			"worktree_git_unread",
			"worktree_git_failed",
			"worktree_mismatch",
			"worktree_" + handoverBranchMismatch,
			"worktree_" + nodeCaptureNotAJob,
			"branch_in_use",
			"invalid_successor",
			"invalid_label",
			handoverDirty,
			handoverUnpushed,
			"snapshot_failed",
			"snapshot_stop_seq_unsupported",
			"snapshot_origin_mismatch",
			"snapshot_push_failed",
			"snapshot_epoch_mismatch",
			"snapshot_pane_changed",
			"snapshot_branch_mismatch",
			"snapshot_git_failed",
			"snapshot_" + nodeCaptureNotAJob,
			"snapshot_refused_submodule_changes",
			"snapshot_refused_staged_gitlink",
			"snapshot_refused_skip_worktree_file",
			"snapshot_refused_unmerged_index",
			"snapshot_refused_changed_during_snapshot",
			"attempt_unavailable",
			"close_status_unavailable",
			"gave_up_worktree_git_unread",
			"gave_up_snapshot_failed"},
	} {
		for _, why := range reasons {
			if got := handoverRefusalType(why); got != want {
				t.Errorf("%q: %s, want %s", why, got, want)
			}
		}
	}
}

func TestHandoverBlockedNoticeOrderAndBudget(t *testing.T) {
	job := strings.Repeat("x", 32)
	e := window5h()
	p := handoverProgress{Attempts: 3, Elapsed: 8 * time.Minute, Cwd: "/work/project", Branch: "wk/task"}
	text := handoverBlockedText(job, e, "gave_up_worktree_git_unread", "node-a", p, "")
	if len(text) > laneEventTextLimit || !validLaneEventText(text) {
		t.Fatalf("notice length %d: %q", len(text), text)
	}
	tail := text
	for _, want := range []string{job, e.Pool, e.Reset.Format(time.RFC3339), "tried", "stopped", "3 attempts", "8m0s", "Git could not read", "(gave_up_worktree_git_unread)", "node-a", p.Cwd, p.Branch, "jobs/" + job + "/", "panewire job close", "rebind", "panewire spawn"} {
		_, rest, ok := strings.Cut(tail, want)
		if !ok {
			t.Fatalf("missing %q in order: %q", want, text)
		}
		tail = rest
	}
}

func TestHandoverSweepAndAnnouncementWindow(t *testing.T) {
	e := window5h()
	e.Pool = "devin"
	e.StopAttempt = "attempt-1"
	row := poolHandover{Pool: e.Pool + "-free", Reset: e.Reset.Add(5 * time.Minute).Unix(), Attempt: e.StopAttempt}
	for _, tc := range []struct {
		name   string
		change func(*poolHandover)
		want   bool
	}{
		{"five minutes", func(*poolHandover) {}, true},
		{"later window", func(r *poolHandover) { r.Reset++ }, false},
		{"earlier window", func(r *poolHandover) { r.Reset -= 601 }, false},
		{"unknown reset", func(r *poolHandover) { r.Reset = 0 }, true},
		{"other pool", func(r *poolHandover) { r.Pool = "another" }, false},
		{"other attempt", func(r *poolHandover) { r.Attempt = "attempt-2" }, false},
		{"unknown attempt", func(r *poolHandover) { r.Attempt = "" }, true},
	} {
		r := row
		tc.change(&r)
		if got := sameHandoverWindow(&r, e); got != tc.want {
			t.Errorf("%s: match=%t", tc.name, got)
		}
	}
}
