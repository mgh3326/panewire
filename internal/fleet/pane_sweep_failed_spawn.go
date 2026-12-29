package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/herdrpanes"
)

// The node's end of a failed spawn (hk 10039). A spawn that fails after its
// pane opened writes a cleanup record and never job.spawned, so no other rule
// of the pass takes its job: the pane stays open, the hk record stays claimed
// and the quota lease is never released. The same holds for a job revoked,
// handed off or lost before its job.spawned was written, with or without a
// cleanup record. docs/pane-sweep.md states the rule and its tables.

// SweepFailedSpawn is the hk end_reason, and the final job.lost reason, of a
// failed spawn the node ends.
const SweepFailedSpawn = "failed_spawn"

// failedSpawnQuietAge is how old the job's newest event must be before the
// node judges it: before that the hub, a retry or a reconciliation may still
// own the job.
const failedSpawnQuietAge = 24 * time.Hour

// failedSpawnClosedKind is written under the locks once herdr answered this
// rule's pane close. Once the pane is out of both lists, a later pass ends the
// job by it, whatever else still carries the label. A close that failed writes
// none: the pane may only have moved to another id.
const failedSpawnClosedKind = "job.failed_spawn_closed"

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
	// tab is the tab the attempt's records say pane was opened in, "" when none
	// does.
	tab string
	// claimed is when the attempt was claimed: no earlier question is its.
	claimed time.Time
	// hubLane and hubMachine are the lane the attempt registered, if it did.
	hubLane, hubMachine string
	// paneClosed: this rule recorded that it closed pane.
	paneClosed bool
	// lost: this rule's final job.lost is already written, and only the lease
	// release and the reap are owed.
	lost bool
	// ended: the ledger already holds the job's end (a revocation, a hand-off,
	// another loss or a completion), so this rule writes no second one.
	ended bool
	// completed: the worker ran, so its task decides whether the job is over
	// (failedSpawnTaskKeeps).
	completed bool
}

// failedSpawnOf reads j's ledger in sequence order. The job is a failed spawn
// when its newest claim is followed by no job.spawned and no reap, and by
// either a cleanup record or an end without a completion (revoked, handed off,
// lost): a claim with neither may still be starting. An end stands until a
// re-prompt revives the job. A join or an escalation, and a completion that is
// only half written, keep it unjudged until the job is revoked or handed off.
// This rule's own job.lost is no end: the job stays one until job.reaped is
// written.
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
	f := failedSpawn{claimed: events[claim].when}
	cleanup, closedPane, opened := false, "", map[string]string{}
	// The pane and label of the newest job.pane_opened or job.brief_submitting.
	openedPane, openedLabel := "", ""
	held, settling, revived := false, false, false
	for _, ev := range events[claim+1:] {
		if session := str(ev.Payload, "herdr_session"); session != "" {
			f.session = session
		}
		switch ev.Kind {
		case eventPaneOpened, eventBriefSubmitting:
			opened[str(ev.Payload, "pane_id")] = str(ev.Payload, "tab_id")
			if pane := str(ev.Payload, "pane_id"); pane != "" {
				openedPane, openedLabel = pane, str(ev.Payload, "label")
			}
		case "job.lane_registered":
			f.hubLane, f.hubMachine = str(ev.Payload, "hub_lane"), str(ev.Payload, "hub_lane_machine")
		case failedSpawnClosedKind:
			closedPane = str(ev.Payload, "pane_id")
		case "job.cleanup_pending", "job.cleanup_refused":
			cleanup = true
			if pane := str(ev.Payload, "pane_id"); pane != "" {
				f.pane = pane
			}
			if label := str(ev.Payload, "label"); label != "" {
				f.label = label
			}
		case "job.lost":
			if str(ev.Payload, "reason") == SweepFailedSpawn && payloadBool(ev.Payload, "final") {
				f.lost = true
				continue
			}
			f.ended, revived = true, false
		case "job.revoked", "job.handed_off":
			// The owner, or the hub, let the job go: nothing before holds it.
			f.ended, revived, held, settling, f.completed = true, false, false, false, false
		case "job.completed":
			f.ended, f.completed, revived = true, true, false
		case "job.completion", eventRecordSettled:
			settling = true
		case "job.joined", "job.escalate":
			held = true
		case "job.reprompted":
			revived = revived || f.ended
		case "job.spawned", "job.reaped":
			return failedSpawn{}, false
		}
	}
	if held || revived || (settling && !f.completed) {
		return failedSpawn{}, false
	}
	if !cleanup {
		f.pane, f.label = openedPane, openedLabel
	}
	if f.label == "" {
		f.label = str(events[claim].Payload, "agent_label")
	}
	f.tab, f.paneClosed = opened[f.pane], f.pane != "" && closedPane == f.pane
	f.job = f.ofAttempt(j)
	return f, cleanup || f.lost || (f.ended && !f.completed)
}

// reapEnd is the end the reap records: the one the ledger already holds, else
// this rule's own.
func (f failedSpawn) reapEnd() paneSweepEnd {
	end := paneSweepEnd{state: "lost", reason: SweepFailedSpawn, byJob: true}
	if f.ended && !f.lost {
		end = paneSweepJobEnd(f.job, "")
		end.endRecorded = true
	}
	end.keepWorktree = true
	return end
}

// repairFailedSpawnRecord brings an hk record still claimed or spawned to the
// end the ledger holds, with the ledger's own reason. hk completes only a
// spawned record, so a claimed one of a worker that completed is written
// spawned first.
func (a *App) repairFailedSpawnRecord(ctx context.Context, f failedSpawn, state string, now time.Time) error {
	end := f.reapEnd()
	fields := map[string]any{"state": end.state, "at": now.UTC()}
	switch {
	case end.state == "lost":
		fields["end_reason"] = end.reason
		if reason := paneSweepLostReason(f.job); f.job.Ended == "job.lost" && reason != "" {
			fields["end_reason"] = reason
		}
	case state == "claimed":
		spawned, _ := localSpawnRepair(map[string]any{"pane_id": f.pane, "label": f.label, "owner_lane": f.job.Owner, "parent_job": f.job.Inherited})
		if err := a.putJobRecord(ctx, f.job.ID, spawned); err != nil {
			return err
		}
	}
	return a.putJobRecord(ctx, f.job.ID, fields)
}

// paneSweepLostReason is the reason of the current attempt's newest job.lost,
// "" when that record names none or the attempt has none: an older loss's
// reason is not this one's.
func paneSweepLostReason(j Job) string {
	attempt := ledgerSeq(viewLedger(j.Events).Attempt)
	for _, ev := range slices.Backward(ledgerOrder(j.Events)) {
		if ev.Kind == "job.lost" && (attempt < 0 || ledgerSeq(ev.name) > attempt) {
			return str(ev.Payload, "reason")
		}
	}
	return ""
}

// failedSpawnTaskKeeps is why the task of a failed spawn whose worker ran keeps
// it, "" when the job is over: its task ended, another job that is not its
// ancestor holds it, or it has none. A task that cannot be read keeps it.
func (s *TaskPaneSweeper) failedSpawnTaskKeeps(ctx context.Context, a *App, j Job) string {
	task := j.Task
	if task == "" {
		var err error
		if task, err = s.inheritedTask(ctx, a, j, map[string]paneSweepInherited{}); err != nil {
			return "task_read_failed"
		}
	}
	if task == "" {
		return ""
	}
	read := s.readTask(ctx, task)
	if read.err != nil {
		return "task_read_failed"
	}
	if read.status.Ended() {
		return ""
	}
	if bound := read.status.JobID; bound != "" && bound != j.ID {
		ancestor, err := s.boundToAncestor(ctx, a, j, bound)
		if err != nil {
			return "pr_state_unknown"
		}
		if !ancestor {
			return ""
		}
	}
	return "task_bound"
}

// ofAttempt is j as the failed attempt's records name it. The fold keeps an
// earlier attempt's job.spawned fields through a reclaim, and none of them may
// steer this end.
func (f failedSpawn) ofAttempt(j Job) Job {
	j.Pane, j.Label = f.pane, f.label
	j.Receipt, j.Tab, j.Report = nil, "", ""
	j.SpawnRole, j.Family, j.Profile, j.Effort = "", "", "", ""
	j.HubLane, j.Machine = f.hubLane, f.hubMachine
	return j
}

// quiet reports that no event is younger than failedSpawnQuietAge. Neither
// the sweep's own records of a close or a reap nor a stale-pane notice is a
// sign that the job is in use.
func (f failedSpawn) quiet(now time.Time) bool {
	return !slices.ContainsFunc(f.job.Events, func(ev Event) bool {
		return ev.Kind != failedSpawnClosedKind && ev.Kind != paneSweepEndIntentKind && ev.Kind != StalePaneToldKind &&
			now.Sub(ev.when) < failedSpawnQuietAge
	})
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

// failedSpawnRead is one read's verdict. proof is what the lists showed of the
// recorded pane, so that two reads across the settle agree only when nothing of
// it changed, whatever the verdict.
type failedSpawnRead struct {
	verdict  failedSpawnVerdict
	proof    string
	hasAgent bool
}

// readFailedSpawn judges f by the agent, pane and tab lists of a's herdr
// session. A list that cannot be read is an error.
func (a *App) readFailedSpawn(ctx context.Context, f failedSpawn) (failedSpawnRead, error) {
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
	_, hasAgent := paneAgentRow(agents, f.pane)
	return failedSpawnRead{verdict: judgeFailedSpawn(f, agents, panes, tabs), proof: f.observed(agents, panes, tabs), hasAgent: hasAgent}, nil
}

// observed is every row of the recorded pane in the lists: its agent rows, its
// pane rows and their tabs' labels.
func (f failedSpawn) observed(agents []Agent, panes []Pane, tabs []Tab) string {
	if f.pane == "" {
		return ""
	}
	var rows []string
	for _, ag := range agents {
		if ag.Pane == f.pane {
			rows = append(rows, fmt.Sprintf("agent %q %q %q %s %q", ag.Name, ag.Status, ag.Tab, seqText(ag.StateChangeSeq), ag.SessionID()))
		}
	}
	for _, row := range panes {
		if row.Pane != f.pane {
			continue
		}
		rows = append(rows, fmt.Sprintf("pane %q %q", row.Tab, row.Label))
		for _, t := range tabs {
			if t.ID == row.Tab {
				rows = append(rows, fmt.Sprintf("tab %q %q", t.ID, t.Label))
			}
		}
	}
	slices.Sort(rows)
	return strings.Join(rows, "\n")
}

// ownTab is the tab of the one listed row of the pane, when it is the tab the
// job's pane was opened in and it carries the label.
func (f failedSpawn) ownTab(listed []Pane, tabs []Tab) (string, bool) {
	if len(listed) != 1 || listed[0].Tab == "" || f.label == "" || f.tab != "" && listed[0].Tab != f.tab {
		return "", false
	}
	matched, labelled := 0, 0
	for _, t := range tabs {
		if t.ID == listed[0].Tab {
			matched++
			if t.Label == f.label {
				labelled++
			}
		}
	}
	return listed[0].Tab, matched == 1 && labelled == 1
}

// judgeFailedSpawn is the table of docs/pane-sweep.md, "Failed spawns". No
// label proves anything: a row, a tab or a pane is the job's only by a label it
// recorded.
func judgeFailedSpawn(f failedSpawn, agents []Agent, panes []Pane, tabs []Tab) failedSpawnVerdict {
	pane, label := f.pane, f.label
	var listed []Pane
	named := true
	// The tabs the agent rows of the pane name.
	var agentTabs []string
	if pane != "" {
		for _, ag := range agents {
			if ag.Pane != pane {
				continue
			}
			agentTabs = append(agentTabs, ag.Tab)
			if label == "" || ag.Name != label {
				named = false
				continue
			}
			if !slices.Contains(paneSweepIdleStatus, ag.Status) {
				return failedSpawnKeep
			}
		}
		for _, row := range panes {
			if row.Pane == pane {
				listed = append(listed, row)
			}
		}
	}
	switch {
	case len(agentTabs) > 0:
		if !named {
			return failedSpawnNotOurs
		}
		// The two lists disagree, about the pane or its tab: judge again when
		// they do not.
		if len(listed) == 0 || slices.ContainsFunc(agentTabs, func(tab string) bool { return tab != listed[0].Tab }) {
			return failedSpawnKeep
		}
		if _, ok := f.ownTab(listed, tabs); !ok {
			return failedSpawnNotOurs
		}
		return failedSpawnClose
	case len(listed) > 0:
		// A bare shell: herdr keeps the create's label on the tab, not on the
		// pane row (spawn_cleanup.go ownLaunchPane).
		tab, ok := f.ownTab(listed, tabs)
		held := 0
		for _, row := range panes {
			if row.Tab == tab {
				held++
			}
		}
		if !ok || held != 1 {
			return failedSpawnNotOurs
		}
		return failedSpawnClose
	}
	// The close this rule recorded took the pane: what still carries the label
	// is not it.
	if f.paneClosed {
		return failedSpawnNoPane
	}
	// The pane is gone, or none was recorded. An agent or a tab that carries
	// the label may still be the job's.
	if label != "" && (slices.ContainsFunc(agents, func(ag Agent) bool { return ag.Name == label }) ||
		slices.ContainsFunc(tabs, func(t Tab) bool { return t.Label == label })) {
		return failedSpawnKeep
	}
	return failedSpawnNoPane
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
			swept = append(swept, SweptPane{Job: f.job.ID, Pane: f.pane, Role: paneSweepRole(f.job), Reason: f.reapEnd().reason})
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

// A shell left by a failed restore can still be listed without a screen.
// Only a failed read can take this exception, never a failed upload or write.
func (a *App) failedSpawnScreen(ctx context.Context, f failedSpawn, first failedSpawnRead) (missing bool, err error) {
	read := a.call(ctx, "herdr", "pane", "read", f.pane)
	if err := check(read, "pane screen"); err != nil {
		if first.hasAgent || (herdrpanes.ErrorCode([]byte(read.Out)) != "pane_not_found" && herdrpanes.ErrorCode([]byte(read.Err)) != "pane_not_found") {
			return false, err
		}
		get := a.call(ctx, "herdr", "pane", "get", f.pane)
		var answer struct {
			Result struct {
				Pane struct {
					ID           string `json:"pane_id"`
					RestoreError string `json:"restore_error"`
				} `json:"pane"`
			} `json:"result"`
		}
		if get.Code != 0 || json.Unmarshal([]byte(get.Out), &answer) != nil ||
			answer.Result.Pane.ID != f.pane || strings.TrimSpace(answer.Result.Pane.RestoreError) == "" {
			return false, err
		}
		return true, nil
	}
	_, err = a.storePaneScreen(ctx, f.job, f.job.Task, []byte(read.Out))
	return false, err
}

// endFailedSpawn ends one failed spawn: the pane close when the lists prove the
// pane the job's own, then the hk record, the final job.lost, the lease release
// and the reap, hk first as endAbandonedJob does. A job whose ledger already
// holds its end gets no second one: its hk record is brought to that end, then
// the lease release and the reap. It reports whether it closed
// the pane, and kept names why the job is left for a later pass ("" once it is
// reaped). An end hk already holds is the job's fate, so neither the pane nor a
// question is judged again for it.
func (s *TaskPaneSweeper) endFailedSpawn(ctx context.Context, a *App, f failedSpawn, now time.Time) (closed bool, kept string) {
	ctx = withJobEpoch(ctx, f.job)
	id := f.job.ID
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
	asked := func() bool { return f.pane != "" && !noOpenAttemptQuestion(a, id, f.pane, f.claimed, now) }
	var first failedSpawnRead
	var noScreen bool
	if !decided {
		if asked() {
			return false, "open_question"
		}
		if f.completed {
			if kept := s.failedSpawnTaskKeeps(ctx, a, f.job); kept != "" {
				return false, kept
			}
		}
		if first, err = herdr.readFailedSpawn(ctx, f); err != nil {
			return false, "herdr_unreadable"
		}
		switch first.verdict {
		case failedSpawnKeep:
			return false, "pane_in_use"
		case failedSpawnClose:
			// The screen is saved and the settle waited outside every lock.
			if noScreen, err = herdr.failedSpawnScreen(ctx, f, first); err != nil {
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
			// The task's binding lives in hk, where no ledger or listing shows
			// it move: it is asked again after the screen save and the settle.
			if f.completed {
				readCtx, cancel := context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
				kept := s.failedSpawnTaskKeeps(readCtx, a, f.job)
				cancel()
				if kept != "" {
					return false, kept
				}
			}
			second, err := herdr.readFailedSpawn(ctx, f)
			if err != nil {
				return false, "herdr_unreadable"
			}
			if second != first || second.verdict == failedSpawnKeep {
				return false, "pane_changed"
			}
			// After the last list read: a question sent while the lists were
			// read is open too.
			if asked() {
				return false, "open_question"
			}
			if second.verdict == failedSpawnClose {
				if !a.sameJobOwnerEpoch(latest) {
					return false, "job_changed"
				}
				if check(herdr.call(ctx, "herdr", "pane", "close", f.pane), "herdr") != nil {
					return false, "close_failed"
				}
				closed = true
				if noScreen {
					s.info("failed spawn closed", "job", id, "pane", f.pane, "screen", "unavailable", "reason", "restore_error")
				}
				if !f.paneClosed {
					// The close happened, so a canceled pass still records it. A
					// record that is not written only leaves a retry to the
					// pane and label rules.
					if err := a.event(context.WithoutCancel(ctx), id, failedSpawnClosedKind, map[string]any{"pane_id": f.pane}); err != nil {
						a.warn("failed spawn %s: pane close not recorded: %v", id, err)
					}
				}
			}
		}
		if f.ended {
			// The hub gave a reassigned job's record to another node.
			if write && !a.hubReassigned(latest) {
				if err := a.repairFailedSpawnRecord(ctx, f, str(rec, "state"), now); err != nil {
					a.warn("job %s hk record not repaired: %v", id, err)
					return closed, "hk_write_failed"
				}
			}
		} else {
			if write {
				if a.hubReassigned(latest) {
					return closed, "hub_reassigned"
				}
				if err := a.putJobRecord(ctx, id, map[string]any{"state": "lost", "at": now.UTC(), "end_reason": SweepFailedSpawn}); err != nil {
					a.warn("job %s not ended (%s): %v", id, SweepFailedSpawn, err)
					return closed, "hk_write_failed"
				}
			}
			lost := map[string]any{
				"pane_id": f.pane, "reason": SweepFailedSpawn, "final": true,
				"owner_epoch": latest.OwnerEpoch, "agent_label": f.label,
			}
			// The node relays a final loss to the hub only with its owner lane, and
			// takes an absent epoch for 1 (hub_jobs_client.go). As the shared path
			// (settlePaneSweepFinalLoss), no loss is announced for work hk holds
			// completed or for a job another took over; the record stays local, for
			// a later pass to finish the reap by.
			if str(rec, "state") != "completed" && !endReasonNamesSuccessor(rec) {
				lost["owner_lane"] = latest.Owner
			}
			if s.BeforeFailedSpawnLoss != nil {
				s.BeforeFailedSpawnLoss()
			}
			// A revocation and a successor are recorded without the job's end and
			// operation locks, so both are read under the events lock, as
			// recordPaneSweepFinalLoss does.
			if _, err := a.ledger().AppendEventIf(ctx, id, "job.lost", lost, nil, func() error {
				events, err := a.events(id)
				if err != nil {
					return err
				}
				if !a.sameJobOwnerEpoch(latest) || viewLedger(events).Attempt != viewLedger(latest.Events).Attempt {
					return errors.New("job ownership or attempt changed during its end")
				}
				if viewLedger(events).Reassigned || paneSweepReplacedBy(Job{Events: events}) != "" {
					delete(lost, "owner_lane")
				}
				return nil
			}); err != nil {
				a.warn("job %s not ended (%s): %v", id, SweepFailedSpawn, err)
				return closed, "ledger_write_failed"
			}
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
	latest = f.ofAttempt(latest)
	end := f.reapEnd()
	s.reapSweptPaneHeld(ctx, a, latest, latest, "", end, jobSession{}, false, now)
	if reaped, err := a.job(id); err != nil || !reaped.Reaped {
		return closed, "reap_unfinished"
	}
	s.info("node ended a failed spawn", "job", id, "pane", f.pane, "closed", closed || f.paneClosed, "reason", end.reason)
	return closed, ""
}
