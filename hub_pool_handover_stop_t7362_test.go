package panewire

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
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
			StopSeq: stopSeq, Attempt: exhaustion.StopAttempt, StopEvent: exhaustion.StopEvent, Outcome: handoverFailed, Reason: handoverDirty},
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
	e.AnnouncedAt = time.Now().UTC()
	row := poolHandover{ObservedAt: e.AnnouncedAt, Pool: e.Pool + "-free", Reset: e.Reset.Add(5 * time.Minute).Unix(), Attempt: e.StopAttempt}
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

// An unanswered job.result is evidence of neither the original attempt
// nor a new one. Exercise both final row kinds across a restart.
func TestHandoverKnownAttemptSurvivesLedgerOutage(t *testing.T) {
	for _, kind := range []string{poolActionKindHandover, poolActionKindRefusal} {
		t.Run(kind, func(t *testing.T) {
			const job = "ledger-outage"
			f := handoverFixture(t, job, 1, 0)
			e := window5h()
			e.StopAttempt = "00002-job.spawned.json"
			if kind == poolActionKindHandover {
				seedFailedHandover(t, f, job, e, nil)
			} else {
				known := map[string]any{"found": true, "findings_error": "missing", "attempt": e.StopAttempt, "quota_resumes": 0}
				if result := sweepHandoverWithResumes(t, f, e, map[string]any{"outcome": handoverDirty}, known); result.action != poolJobNotified {
					t.Fatalf("first=%+v", result)
				}
			}
			before := len(ownerLines(t, f.hub, ""))
			restartPoolActionHub(t, f)
			for _, answer := range []map[string]any{
				{"error": "result_failed"},
				{"found": true, "findings_error": "missing", "attempt": e.StopAttempt, "quota_resumes": 0},
			} {
				result := sweepHandoverWithResumes(t, f, e, nil, answer)
				if result.why != handedOverStopWhy {
					t.Fatalf("answer=%v result=%+v", answer, result)
				}
			}
			if rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job); err != nil || len(rows) != 1 || len(ownerLines(t, f.hub, "")) != before {
				t.Fatalf("duplicate outcome: rows=%+v err=%v", rows, err)
			}
		})
	}
}

func TestHandoverUnknownAttemptDoesNotBlockNewPrompt(t *testing.T) {
	const job = "new-prompt"
	f := handoverFixture(t, job, 1, 0)
	e := window5h()
	result := sweepHandoverWithResumes(t, f, e, map[string]any{"outcome": handoverDirty}, map[string]any{"error": "result_failed"})
	if result.action != poolJobNotified {
		t.Fatalf("first=%+v", result)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || !rows[0].Data.Handover.AttemptUnavailable {
		t.Fatalf("unmarked unknown attempt: %+v err=%v", rows, err)
	}
	if got := sweepHandoverWithResumes(t, f, e, handoverReadReply(job), map[string]any{"found": true, "findings_error": "missing", "attempt": "00009-job.prompted.json", "quota_resumes": 0}); got.action != poolJobQueued {
		t.Fatalf("new attempt=%+v", got)
	}
}

func TestHandoverGiveUpPrecedesWaitAndReplaysNotice(t *testing.T) {
	const job = "wait-boundary"
	f := announcedFixture(t, job)
	e := window5h()
	now := f.hub.now().UTC().Truncate(time.Second)
	e.Reset = now.Add(59 * time.Minute)
	event := stopEvent(job, "old-stop")
	event.Reason = fmt.Sprintf("quota_stop pool=%s reset_at=%s reset_observed=1 at=%d seq=7", e.Pool, e.Reset.Format(time.RFC3339), now.Add(-8*time.Minute).Unix())
	store := f.hub.inbox.store
	settled, filed := deliver(t, f, event, func() { answerHandoverCheck(t, f, map[string]any{"outcome": handoverGitUnread}) })
	if settled != 1 || filed != 0 {
		t.Fatalf("announcement settled=%d filed=%d", settled, filed)
	}
	for range 2 {
		if result := sweepHandover(t, f, e, nil); result.why != handedOverStopWhy {
			t.Fatalf("sweep=%+v", result)
		}
	}
	items, err := store.list(f.holder.Owner, false)
	if err != nil || len(items) != 1 || items[0].Event.NotifyType != "blocked" || !strings.Contains(items[0].Event.Text, "gave_up_worktree_git_unread") {
		t.Fatalf("owner decisions=%+v err=%v", items, err)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || rows[0].Data.Kind != poolActionKindRefusal || len(ownerLines(t, f.hub, "")) != 1 {
		t.Fatalf("decision changed: rows=%v err=%v", rows, err)
	}
}

func TestHandoverUnknownResetHasALimitedLifetime(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	screen := poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop, StopEvent: "screen", AnnouncedAt: now}
	window := window5h()
	for _, tc := range []struct {
		name          string
		stored, query poolExhaustion
		when          time.Time
		want          bool
	}{
		{"same observation", screen, window, now, true},
		{"tomorrow", screen, window, now.Add(24 * time.Hour), false},
		{"retirement", screen, poolExhaustion{Pool: window.Pool, Cause: poolCauseRetired}, now, false},
		{"other credit stop", poolExhaustion{Pool: window.Pool, Cause: poolCauseCreditExhausted}, screen, now, false},
		{"later announcement", window, screen, now.Add(24 * time.Hour), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "resetless"
			f := handoverFixture(t, job, 1, 0)
			e := tc.stored
			e.Reset = time.Time{}
			e.Progress = handoverProgress{First: now}
			if got := f.hub.refuseAnnouncedHandover(t.Context(), e, f.holder, "implementer", handoverDirty); !got.acted() {
				t.Fatalf("seed=%+v", got)
			}
			query := tc.query
			query.AnnouncedAt = tc.when
			hit, err := f.hub.stopHandedOverFailed(t.Context(), job, query)
			if err != nil || hit != tc.want {
				t.Fatalf("hit=%v err=%v want %v", hit, err, tc.want)
			}
		})
	}
}

func TestHandoverPreUpgradeCloseMatchesObservedReset(t *testing.T) {
	const job = "old-close"
	f := handoverFixture(t, job, 1, 0)
	seq := int64(7)
	e := poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop, StopSeq: &seq, StopAttempt: "00002-job.spawned.json", StopEvent: "reannounced", Reset: window5h().Reset}
	stored := e
	stored.Reset = time.Time{}
	stored.StopEvent = "original"
	seedFailedHandover(t, f, job, stored, &seq)
	got, err := f.hub.stopHandedOverFailed(t.Context(), job, e)
	if err != nil || !got {
		t.Fatalf("reannouncement hit=%v err=%v", got, err)
	}
	next := seq + 1
	e.StopSeq = &next
	if hit, err := f.hub.stopHandedOverFailed(t.Context(), job, e); err != nil || hit {
		t.Fatalf("new sequence hit=%v err=%v", hit, err)
	}
	e.StopSeq = &seq
	e.StopAttempt = "00003-job.reprompted.json"
	if hit, err := f.hub.stopHandedOverFailed(t.Context(), job, e); err != nil || hit {
		t.Fatalf("new attempt hit=%v err=%v", hit, err)
	}
}

func TestHandoverWaitReplayFinishesStoredRefusal(t *testing.T) {
	const job = "wait-replay"
	f := handoverFixture(t, job, 3, 0)
	e := window5h()
	e.Reset = f.hub.now().Add(20 * time.Minute).UTC().Truncate(time.Second)
	// The announcement committed its refusal and the hub crashed before
	// posting it. An older wait also needs its receipt for this reset.
	for _, kind := range []string{poolActionKindWait, poolActionKindRefusal} {
		ho := &poolHandover{Pool: e.Pool, Cause: e.Cause, Reset: e.Reset.Unix()}
		if kind == poolActionKindRefusal {
			ho.Cause = poolCauseQuotaStop
			ho.StopEvent = "screen-report"
			ho.Reason = "gave_up_worktree_git_unread"
			ho.Outcome = handoverFailed
			ho.Progress = handoverProgress{First: f.hub.now(), Attempts: 2, Elapsed: 8 * time.Minute}
		}
		row := poolAction{ID: kind, Job: job, Node: f.holder.Outcome.Host, Epoch: 1, Phase: poolActionDone, Data: poolActionData{Owner: f.holder.Owner, Kind: kind, Handover: ho}}
		if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, f.hub.now()); err != nil {
			t.Fatal(err)
		}
	}
	restartPoolActionHub(t, f)
	for pass := 0; pass < 2; pass++ {
		if result := sweepReplay(t, f, e); result.why != handedOverStopWhy {
			t.Fatalf("sweep %d: %+v", pass, result)
		}
	}
	if lines := ownerLines(t, f.hub, ""); len(lines) != 1 || !strings.Contains(lines[0], "gave_up_worktree_git_unread") {
		t.Fatalf("notices=%q", lines)
	}
}

func TestHandoverSweepRefusalReplaysWithoutAnotherSweep(t *testing.T) {
	const job = "refusal-restart"
	f := handoverFixture(t, job, 1, 0)
	store := f.hub.inbox.store
	if _, err := store.db.ExecContext(t.Context(), `CREATE TRIGGER reject_refusal_notice BEFORE INSERT ON lane_inbox
 BEGIN SELECT RAISE(ABORT,'fixture inbox outage'); END`); err != nil {
		t.Fatal(err)
	}
	// Interrupts also have a durable relay fallback.
	f.relay.mu.Lock()
	f.relay.status = http.StatusServiceUnavailable
	f.relay.mu.Unlock()
	result := sweepHandover(t, f, window5h(), map[string]any{"outcome": handoverDirty})
	f.relay.mu.Lock()
	f.relay.status = http.StatusOK
	f.relay.mu.Unlock()
	rows, err := store.poolActionsOf(t.Context(), job)
	if result.acted() || err != nil || len(rows) != 1 || rows[0].Data.Kind != poolActionKindRefusal || rows[0].Phase != poolActionDone || rows[0].FinalMS >= 0 || len(ownerLines(t, f.hub, "")) != 0 {
		t.Fatalf("during outage: %+v rows=%+v err=%v", result, rows, err)
	}
	if _, err := store.db.ExecContext(t.Context(), `DROP TRIGGER reject_refusal_notice`); err != nil {
		t.Fatal(err)
	}
	restartPoolActionHub(t, f)
	// The job is gone. No new quota publish or job sweep can replay this notice.
	f.jobs.mu.Lock()
	delete(f.jobs.records, job)
	f.jobs.mu.Unlock()
	for range 2 {
		f.hub.reconcilePoolActions(t.Context())
	}
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil || len(items) != 1 || items[0].Event.NotifyType != "blocked" || !strings.Contains(items[0].Event.Text, handoverDirty) {
		t.Fatalf("recovered notices=%+v err=%v", items, err)
	}
	rows, err = f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || rows[0].Phase != poolActionDone || rows[0].FinalMS <= 0 || len(handoverRowsOf(t, f, job)) != 0 {
		t.Fatalf("after replay: rows=%v err=%v", rows, err)
	}
}

func TestHandoverRetryKeepsCheckoutUntilRecovery(t *testing.T) {
	const job = "retry-checkout"
	f := handoverFixture(t, job, 1, 0)
	e := poolExhaustion{Pool: "claude", Cause: poolCauseRetired}
	s := &f.hub.poolSweep
	s.seen(e.key(), e.Reset, f.hub.now())
	if got := sweepHandover(t, f, e, map[string]any{"outcome": handoverGitUnread}); got.acted() {
		t.Fatalf("first pass=%+v", got)
	}
	key := handoverRetryKey{Job: job, Stop: e.key()}
	next := s.handoverAttempt(key, f.hub.now())
	if next.Cwd != "/work/project.checkout" {
		t.Errorf("retry lost checkout: %+v", next)
	}
	s.forget(e.key())
	fresh := s.handoverAttempt(key, f.hub.now())
	if fresh.Attempts != 1 || fresh.Cwd != "" {
		t.Errorf("progress after recovery=%+v", fresh)
	}
}

func TestHandoverReannouncedResetDrift(t *testing.T) {
	seq := int64(7)
	e := poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop, StopSeq: &seq, StopAttempt: "attempt", StopEvent: "again", Reset: window5h().Reset}
	for _, kind := range []string{poolActionKindHandover, poolActionKindRefusal} {
		ho := &poolHandover{Pool: e.Pool, Cause: e.Cause, StopSeq: &seq, Attempt: e.StopAttempt, StopEvent: "original", Reset: e.Reset.Add(3 * time.Minute).Unix()}
		row := poolAction{Data: poolActionData{Kind: kind, Handover: ho}}
		if !sameHandoverSource(row, e) {
			t.Errorf("%s missed same pane and attempt", kind)
		}
		ho.Reset = e.Reset.Add(time.Hour).Unix()
		if sameHandoverSource(row, e) {
			t.Errorf("%s matched another window", kind)
		}
	}
}

func TestHandoverResetlessRefusalExpiresAfterRecovery(t *testing.T) {
	const job = "retired-again"
	f := handoverFixture(t, job, 1, 0)
	e := poolExhaustion{Pool: "claude", Cause: poolCauseRetired}
	start := f.hub.now()
	f.hub.poolSweep.seen(e.key(), e.Reset, start)
	if got := sweepHandover(t, f, e, map[string]any{"outcome": handoverDirty}); got.action != poolJobNotified {
		t.Fatalf("first refusal=%+v", got)
	}
	if hit, err := f.hub.stopHandedOverFailed(t.Context(), job, e); err != nil || !hit {
		t.Fatalf("same retirement=%v err=%v", hit, err)
	}
	f.hub.poolSweep.forget(e.key())
	f.hub.poolSweep.seen(e.key(), e.Reset, start.Add(time.Hour))
	if hit, err := f.hub.stopHandedOverFailed(t.Context(), job, e); err != nil || hit {
		t.Fatalf("new retirement=%v err=%v", hit, err)
	}
}

func TestHandoverPoolWideCreditBothOrders(t *testing.T) {
	now := time.Now().UTC()
	for _, pool := range []string{"anthropic-api", "openai-api", "commandcode"} {
		for _, screenFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s-announced-first-%t", pool, screenFirst), func(t *testing.T) {
				const job = "credit-both"
				f := handoverFixture(t, job, 1, 0)
				screen := poolExhaustion{Pool: pool, Cause: poolCauseQuotaStop, StopEvent: "screen", AnnouncedAt: now}
				sweep := poolExhaustion{Pool: pool, Cause: poolCauseCreditExhausted}
				if pool == accountCreditMarkPool {
					screen.Account = ccMarkAccountA
					sweep.Account = ccMarkAccountA
				}
				first, second := screen, sweep
				if !screenFirst {
					first, second = second, first
				}
				if result := f.hub.refuseAnnouncedHandover(t.Context(), first, f.holder, "implementer", handoverDirty); !result.acted() {
					t.Fatalf("first decision=%+v", result)
				}
				if result := f.hub.refuseAnnouncedHandover(t.Context(), second, f.holder, "implementer", handoverDirty); result.why != handedOverStopWhy {
					t.Fatalf("second decision=%+v", result)
				}
				rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
				if err != nil || len(rows) != 1 || len(ownerLines(t, f.hub, "")) != 1 {
					t.Fatalf("rows=%v err=%v", rows, err)
				}
				if pool == accountCreditMarkPool {
					second.Account = ccMarkAccountB
					if hit, err := f.hub.stopHandedOverFailed(t.Context(), job, second); err != nil || hit {
						t.Fatalf("other account matched=%v err=%v", hit, err)
					}
				}
			})
		}
	}
}

func TestHandoverSweepMatchSurvivesGraceAndRestart(t *testing.T) {
	const job = "repeat-window"
	f := handoverFixture(t, job, 1, 0)
	start := f.hub.now().Truncate(time.Second)
	query := window5h()
	query.StopAttempt = "attempt"
	screen := poolExhaustion{Pool: query.Pool, Cause: poolCauseQuotaStop, StopEvent: "original", StopAttempt: query.StopAttempt, AnnouncedAt: start}
	if got := f.hub.refuseAnnouncedHandover(t.Context(), screen, f.holder, "implementer", handoverDirty); !got.acted() {
		t.Fatalf("seed=%+v", got)
	}
	check := func(minute int, want bool) {
		t.Helper()
		query.AnnouncedAt = start.Add(time.Duration(minute) * time.Minute)
		hit, err := f.hub.stopHandedOverFailed(t.Context(), job, query)
		if err != nil || hit != want {
			t.Errorf("minute %d hit=%v err=%v want %v", minute, hit, err, want)
		}
	}
	check(9, true)
	check(11, true)
	restartPoolActionHub(t, f)
	check(12, true)
	query.StopAttempt = "new-attempt"
	check(13, false)
	query.StopAttempt = screen.StopAttempt
	query.Reset = query.Reset.Add(time.Hour)
	check(14, false)
}

func TestHandoverCreditTriggerStartsFreshRetryAfterBalance(t *testing.T) {
	f := newSweepFixture(t)
	job := f.addNamedJob(t, "cmd-dsflash41", "reviewer", accountCreditMarkPool, ccMarkAccountA, "idle", "episode-job", 1)
	f.setScreen(t, job, commandcodeCreditScreen(t))
	f.hub.checkPoolTriggers(t.Context())
	eventually(t, 5*time.Second, "initial credit sweep", func() bool { return f.sweeps() >= 1 })
	marks, err := f.hub.snapshotAccountCreditMarks(f.hub.now())
	at, ok := marks[ccMarkAccountA]
	if err != nil || !ok {
		t.Fatalf("mark=%v err=%v", marks, err)
	}
	stop := poolExhaustion{Pool: accountCreditMarkPool, Account: ccMarkAccountA, Cause: poolCauseCreditExhausted}
	key := handoverRetryKey{Job: job, Stop: stop.key()}
	f.hub.poolSweep.handoverAttempt(key, at.Add(-10*time.Minute))
	balance := float64(2)
	measured := at.Add(time.Millisecond)
	f.hub.stateStore().publish(FleetStateMessage{Host: "test-machine", Kind: fleetStateKindQuota, Key: ccMarkAccountA, MeasuredAt: measured, ReceivedAt: measured, Quota: &FleetStateQuota{AccountKey: ccMarkAccountA, Pool: accountCreditMarkPool, Balance: &balance}}, 0)
	if marks, err := f.hub.snapshotAccountCreditMarks(measured); err != nil || len(marks) != 0 {
		t.Fatalf("lifted marks=%v err=%v", marks, err)
	}
	f.hub.checkPoolTriggers(t.Context())
	eventually(t, 5*time.Second, "next credit sweep", func() bool { return f.sweeps() >= 2 })
	if next := f.hub.poolSweep.handoverAttempt(key, f.hub.now()); next.Attempts != 1 {
		t.Fatalf("new credit rejection inherited progress: %+v", next)
	}
}
