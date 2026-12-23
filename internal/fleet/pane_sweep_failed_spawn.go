package fleet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The node's end of a failed spawn (hk 10039). A spawn that fails after its
// pane opened writes a cleanup record and never job.spawned, so no other rule
// of the pass takes its job: the pane stays open, the hk record stays claimed
// and the quota lease is never released. docs/pane-sweep.md states the rule and
// its table.

// SweepFailedSpawn is the hk end_reason, and the final job.lost reason, of a
// failed spawn the node ends.
const SweepFailedSpawn = "failed_spawn"

// failedSpawnQuietAge is how old the job's newest event must be before the
// node judges it: before that the hub, a retry or a reconciliation may still
// own the job.
const failedSpawnQuietAge = 24 * time.Hour

// failedSpawn is a job whose newest claim ended in a failed spawn, as its
// ledger names it.
type failedSpawn struct {
	job Job
	// pane is the newest pane the cleanup records name, "" when none does.
	// label is their label, else the claim's.
	pane, label string
	// session is the herdr session the attempt's records name, "" when none
	// does: the node's own then.
	session string
	// lost: this rule's final job.lost is already written, and only the lease
	// release and the reap are owed.
	lost bool
}

// failedSpawnOf reads j's ledger in sequence order. The job is a failed spawn
// when its newest claim is followed by a cleanup record and by no job.spawned,
// no terminal event and no reap. This rule's own job.lost is no such end: the
// job stays one until job.reaped is written.
func failedSpawnOf(j Job) (failedSpawn, bool) {
	events := ledgerOrder(j.Events)
	claim := -1
	for i, ev := range events {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim":
			claim = i
		}
	}
	if claim < 0 {
		return failedSpawn{}, false
	}
	f := failedSpawn{job: j}
	cleanup := false
	for _, ev := range events[claim+1:] {
		if session := str(ev.Payload, "herdr_session"); session != "" {
			f.session = session
		}
		switch ev.Kind {
		case "job.cleanup_pending", "job.cleanup_refused":
			cleanup = true
			if pane := str(ev.Payload, "pane_id"); pane != "" {
				f.pane = pane
			}
			if label := str(ev.Payload, "label"); label != "" {
				f.label = label
			}
		case "job.lost":
			if str(ev.Payload, "reason") != SweepFailedSpawn || !payloadBool(ev.Payload, "final") {
				return failedSpawn{}, false
			}
			f.lost = true
		case "job.spawned", "job.reaped", "job.completed", "job.completion", "job.joined",
			"job.revoked", "job.handed_off", "job.escalate", eventRecordSettled:
			return failedSpawn{}, false
		}
	}
	if f.label == "" {
		f.label = str(events[claim].Payload, "agent_label")
	}
	return f, cleanup
}

// quiet reports that no event of any kind is younger than failedSpawnQuietAge.
func (f failedSpawn) quiet(now time.Time) bool {
	return !slices.ContainsFunc(f.job.Events, func(ev Event) bool { return now.Sub(ev.when) < failedSpawnQuietAge })
}

// failedSpawnVerdict is what the herdr lists say about a failed spawn.
type failedSpawnVerdict int

const (
	// failedSpawnKeep keeps the pane and the job.
	failedSpawnKeep failedSpawnVerdict = iota
	// failedSpawnClose closes the pane and ends the job.
	failedSpawnClose
	// failedSpawnNotOurs keeps a pane nothing proves is the job's, and ends
	// the job.
	failedSpawnNotOurs
	// failedSpawnNoPane ends a job that has no pane left.
	failedSpawnNoPane
)

// failedSpawnRead is one read's verdict. proof is what a close rests on, so two
// reads across the settle can be compared; it is empty for every other verdict.
type failedSpawnRead struct {
	verdict failedSpawnVerdict
	proof   string
}

// readFailedSpawn judges pane and label by the agent, pane and tab lists of a's
// herdr session. A list that cannot be read is an error.
func (a *App) readFailedSpawn(ctx context.Context, pane, label string) (failedSpawnRead, error) {
	agents, err := a.agents(ctx)
	if err != nil {
		return failedSpawnRead{}, err
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return failedSpawnRead{}, err
	}
	tabs, err := a.tabs(ctx)
	if err != nil {
		return failedSpawnRead{}, err
	}
	return judgeFailedSpawn(pane, label, agents, panes, tabs), nil
}

// judgeFailedSpawn is the table of docs/pane-sweep.md, "Failed spawns". No
// label proves anything: a row, a tab or a pane is the job's only by a label it
// recorded.
func judgeFailedSpawn(pane, label string, agents []Agent, panes []Pane, tabs []Tab) failedSpawnRead {
	var rows []string
	var listed []Pane
	named := true
	if pane != "" {
		for _, ag := range agents {
			if ag.Pane != pane {
				continue
			}
			rows = append(rows, fmt.Sprintf("%q|%q|%q|%s|%q", ag.Name, ag.Status, ag.Tab, seqText(ag.StateChangeSeq), ag.SessionID()))
			if label == "" || ag.Name != label {
				named = false
				continue
			}
			if !slices.Contains(paneSweepIdleStatus, ag.Status) {
				return failedSpawnRead{verdict: failedSpawnKeep}
			}
		}
		for _, row := range panes {
			if row.Pane == pane {
				listed = append(listed, row)
			}
		}
	}
	switch {
	case len(rows) > 0:
		if !named {
			return failedSpawnRead{verdict: failedSpawnNotOurs}
		}
		slices.Sort(rows)
		return failedSpawnRead{verdict: failedSpawnClose, proof: "agent " + strings.Join(rows, " ")}
	case len(listed) > 0:
		// A bare shell: herdr keeps the create's label on the tab, not on the
		// pane row (spawn_cleanup.go ownLaunchPane).
		tab := listed[0].Tab
		if len(listed) != 1 || tab == "" || label == "" {
			return failedSpawnRead{verdict: failedSpawnNotOurs}
		}
		held := 0
		for _, row := range panes {
			if row.Tab == tab {
				held++
			}
		}
		matched, labelled := 0, 0
		for _, t := range tabs {
			if t.ID == tab {
				matched++
				if t.Label == label {
					labelled++
				}
			}
		}
		if held != 1 || matched != 1 || labelled != 1 {
			return failedSpawnRead{verdict: failedSpawnNotOurs}
		}
		return failedSpawnRead{verdict: failedSpawnClose, proof: "shell " + tab}
	}
	// The pane is gone, or none was recorded. An agent or a tab that carries
	// the label may still be the job's.
	if label != "" && (slices.ContainsFunc(agents, func(ag Agent) bool { return ag.Name == label }) ||
		slices.ContainsFunc(tabs, func(t Tab) bool { return t.Label == label })) {
		return failedSpawnRead{verdict: failedSpawnKeep}
	}
	return failedSpawnRead{verdict: failedSpawnNoPane}
}

// endFailedSpawns ends the failed spawns of this pass whose job has been quiet
// long enough, and finishes those a former pass left unfinished. It returns the
// panes it closed.
func (s *TaskPaneSweeper) endFailedSpawns(ctx context.Context, a *App, failed []failedSpawn, now time.Time) []SweptPane {
	var swept []SweptPane
	for _, f := range failed {
		if !f.lost && !f.quiet(now) {
			continue
		}
		closed, kept := s.endFailedSpawn(ctx, a, f, now)
		if closed {
			swept = append(swept, SweptPane{Job: f.job.ID, Pane: f.pane, Role: paneSweepRole(f.job), Reason: SweepFailedSpawn})
		}
		if kept != "" {
			s.info("failed spawn kept", "job", f.job.ID, "pane", f.pane, "reason", kept)
		}
	}
	return swept
}

// failedSpawnEndRecorded reports that hk already holds this rule's end: an
// earlier pass's write landed and its job.lost may not have.
func failedSpawnEndRecorded(rec map[string]any) bool {
	return str(rec, "state") == "lost" && str(rec, "end_reason") == SweepFailedSpawn
}

// endFailedSpawn ends one failed spawn: the pane close when the lists prove the
// pane the job's own, then the hk record, the final job.lost, the lease release
// and the reap, hk first as endAbandonedJob does. It reports whether it closed
// the pane, and kept names why the job is left for a later pass ("" once it is
// reaped). An end hk already holds is the job's fate, so neither the pane nor a
// question is judged again for it.
func (s *TaskPaneSweeper) endFailedSpawn(ctx context.Context, a *App, f failedSpawn, now time.Time) (closed bool, kept string) {
	ctx = withJobEpoch(ctx, f.job)
	id := f.job.ID
	// The job as its cleanup records name the pane.
	target := f.job
	target.Pane, target.Label = f.pane, f.label
	herdr := *a
	herdr.HerdrSession = firstNonempty(f.session, a.HerdrSession)
	store, err := a.jobStore()
	if err != nil {
		return false, "hk_unreadable"
	}
	decided := f.lost
	if !decided {
		rec, err := store.Get(ctx, id)
		if err != nil && !errors.Is(err, errJobNotFound) {
			return false, "hk_unreadable"
		}
		decided = failedSpawnEndRecorded(rec)
	}
	// A job with no recorded pane has no pane to ask a question.
	asked := func() bool { return target.Pane != "" && !paneSweepNoOpenQuestion(a, target, now) }
	var first failedSpawnRead
	if !decided {
		if asked() {
			return false, "open_question"
		}
		if first, err = herdr.readFailedSpawn(ctx, f.pane, f.label); err != nil {
			return false, "herdr_unreadable"
		}
		switch first.verdict {
		case failedSpawnKeep:
			return false, "pane_in_use"
		case failedSpawnClose:
			// The screen is saved and the settle waited outside every lock.
			if _, err := herdr.savePaneScreen(ctx, target, target.Task); err != nil {
				return false, "screen_save_failed"
			}
			if err := a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
				return false, "interrupted"
			}
		}
	}
	// The order is closePane's and endAbandonedJob's: Exclusive, the end lock,
	// then the operation lock `panewire done` takes. Neither lock is waited
	// for while Exclusive is held.
	if s.Exclusive != nil {
		defer s.Exclusive()()
	}
	tryCtx, cancel := context.WithCancel(ctx)
	cancel()
	current, endUnlock, refusal := a.lockUnchangedEnd(tryCtx, f.job)
	if refusal != "" {
		return false, refusal
	}
	defer endUnlock()
	unlock, err := a.lockJobOperation(ctx, id, 0)
	if err != nil {
		return false, "job_busy"
	}
	defer unlock()
	latest, err := a.job(id)
	if err != nil || !sameJobLedger(current, latest) {
		return false, "job_changed"
	}
	if !f.lost {
		rec, err := store.Get(ctx, id)
		if err != nil && !errors.Is(err, errJobNotFound) {
			return false, "hk_unreadable"
		}
		// No record, or one already terminal, is left as it is.
		write := false
		if err == nil {
			switch str(rec, "state") {
			case "claimed", "spawned":
				write = true
			case "completed", "lost", "escalated":
			default:
				return false, "hk_state_unknown"
			}
		}
		if !failedSpawnEndRecorded(rec) {
			if asked() {
				return false, "open_question"
			}
			second, err := herdr.readFailedSpawn(ctx, f.pane, f.label)
			if err != nil {
				return false, "herdr_unreadable"
			}
			if second != first || second.verdict == failedSpawnKeep {
				return false, "pane_changed"
			}
			if second.verdict == failedSpawnClose {
				if !a.sameJobOwnerEpoch(latest) {
					return false, "job_changed"
				}
				if check(herdr.call(ctx, "herdr", "pane", "close", f.pane), "herdr") != nil {
					return false, "close_failed"
				}
				closed = true
				if s.failedSpawnClosed == nil {
					s.failedSpawnClosed = map[string]bool{}
				}
				// The end's log line says so even when a later pass writes it.
				s.failedSpawnClosed[id] = true
			}
		}
		if write {
			if a.hubReassigned(latest) {
				return closed, "hub_reassigned"
			}
			if err := a.putJobRecord(ctx, id, map[string]any{"state": "lost", "at": now.UTC(), "end_reason": SweepFailedSpawn}); err != nil {
				a.warn("job %s not ended (%s): %v", id, SweepFailedSpawn, err)
				return closed, "hk_write_failed"
			}
		}
		if err := a.event(ctx, id, "job.lost", map[string]any{"pane_id": f.pane, "reason": SweepFailedSpawn, "final": true}); err != nil {
			a.warn("job %s not ended (%s): %v", id, SweepFailedSpawn, err)
			return closed, "ledger_write_failed"
		}
		if latest, err = a.job(id); err != nil {
			return closed, "job_unreadable"
		}
	}
	// reapSweptPaneHeld only warns for a lease it cannot release and reaps the
	// job all the same, so the release is proved first: an unreleased lease
	// keeps the job for the next pass.
	if err := a.releaseQuota(ctx, latest); err != nil {
		a.warn("quota retained: %v", err)
		return closed, "quota_retained"
	}
	latest.Pane, latest.Label = f.pane, f.label
	end := paneSweepEnd{state: "lost", reason: SweepFailedSpawn, byJob: true, keepWorktree: true}
	s.reapSweptPaneHeld(ctx, a, latest, latest, "", end, jobSession{}, false, now)
	if reaped, err := a.job(id); err != nil || !reaped.Reaped {
		return closed, "reap_unfinished"
	}
	s.info("node ended a failed spawn", "job", id, "pane", f.pane, "closed", s.failedSpawnClosed[id], "reason", SweepFailedSpawn)
	delete(s.failedSpawnClosed, id)
	return closed, ""
}
