package fleet

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// The node completes a consult that wrote its report and never ran `panewire
// done` (hk 10040). A consult's answer is report.md, and no other owner ends a
// live consult that stopped after writing it: the job and its quota lease
// would stay for good. The sweep runs the steps of `done` with that report, so
// the owner gets the answer. docs/pane-sweep.md states the rule and its five
// conditions; the numbers in this file are theirs.

// paneSweepConsultReportAge is how long report.md must have stayed unchanged
// (condition 2): the decision timeout.
const paneSweepConsultReportAge = DefaultDecisionTimeout

const (
	// consultReportCompletedBy and consultReportReason are the job.completed
	// fields that tell a completion by this rule from a pane's own `done`.
	consultReportCompletedBy = "node"
	consultReportReason      = "consult_report_idle"
	// consultReportIntentKind is written under the locks, before the first
	// step, so a later pass knows the unfinished completion is its own: after
	// the settle step the hk record no longer reads claimed or spawned.
	consultReportIntentKind = "job.consult_report_completing"
	consultReportFile       = "report.md"
)

// consultReportSweepGrace is how much longer than the report's age limit a
// running watcher leaves a quota-stopped consult to the node's sweep, which
// passes every five minutes by default.
const consultReportSweepGrace = time.Hour

// consultReportAwaited reports that j is a consult whose report the sweep can
// still complete it from, so its watcher's quota hand-off grace does not end it
// yet. The bound frees the lease on a node where no sweep completes it.
func (a *App) consultReportAwaited(j Job) bool {
	if paneSweepRole(j) != "consult" {
		return false
	}
	info, ok := consultReportStat(a, j.ID, readConsultReportState(j).started)
	return ok && a.Now().Sub(info.ModTime()) < paneSweepConsultReportAge+consultReportSweepGrace
}

// consultReportHoldsEnd reports that the watcher's quota hand-off end of j must
// wait for the node's sweep: hk holds the sweep's completion of it, or could
// not be read; or the listed pane's completion has started and its report is
// still those bytes; or the sweep may still start one (consultReportAwaited).
// The watcher's end releases the lease even when its own hk write fails, so an
// unfinished completion is not bounded by the report's age.
func (a *App) consultReportHoldsEnd(ctx context.Context, j Job, present bool) bool {
	if paneSweepRole(j) != "consult" {
		return false
	}
	if intent := readConsultReportState(j).intentSHA; intent != "" {
		committed, err := consultCommitted(ctx, a, j, intent)
		if committed || err != nil {
			return true
		}
		if _, ok := consultReportBytes(a, j.ID, intent); ok && present {
			switch record, _, _ := consultRecord(ctx, a, j.ID); record {
			case "lost", "escalated":
			default:
				return true
			}
		}
	}
	return present && a.consultReportAwaited(j)
}

// paneSweepConsultDecidedHook is a test seam: it runs between the decision and
// the locks, where a report, prompt, question or hub close can arrive.
var paneSweepConsultDecidedHook func(job string)

// consultReportState is how far this rule got in the job's current attempt.
type consultReportState struct {
	// started is the newest spawn, reclaim or reprompt.
	started time.Time
	// intentSHA names the report of an unfinished completion.
	intentSHA string
	// completedSHA is the report this rule announced in job.completed.
	completedSHA string
}

func readConsultReportState(j Job) consultReportState {
	var s consultReportState
	var adopted time.Time
	for _, ev := range ledgerOrder(j.Events) {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.reprompted":
			if ev.Kind == "job.reprompted" && str(ev.Payload, "reason") == QuotaStopResumeReason {
				continue
			}
			// An adopted spawn receipt is `done`'s late bookkeeping for the
			// attempt already running, not a new one (ledgerView).
			if str(ev.Payload, "adopted_from") != "" {
				adopted = ev.when
				continue
			}
			s = consultReportState{started: ev.when}
		case consultReportIntentKind:
			s.intentSHA = str(ev.Payload, "report_sha256")
		case "job.completed":
			s.intentSHA = ""
			// The flat record `emit` files beside this one carries neither
			// field, so it does not undo what the envelope said.
			if str(ev.Payload, "completed_by") == consultReportCompletedBy && str(ev.Payload, "reason") == consultReportReason {
				s.completedSHA = str(ev.Payload, "report_sha256")
			}
		}
	}
	if s.started.IsZero() {
		s.started = adopted
	}
	return s
}

// completeReportedConsults applies the rule to the consults of this pass,
// before any pane is judged. It returns the jobs whose pane this pass must not
// judge: the ones it completed, whose snapshots are stale, and the ones
// consultPaneHeld names.
func (s *TaskPaneSweeper) completeReportedConsults(ctx context.Context, a *App, jobs []Job, agents []Agent, now time.Time) map[string]bool {
	held := map[string]bool{}
	for _, j := range jobs {
		if paneSweepRole(j) != "consult" || j.Reaped || j.Pane == "" || j.Label == "" {
			continue
		}
		state := readConsultReportState(j)
		_, stopped := announcedQuotaStop(j)
		var done bool
		var err error
		if state.completedSHA != "" && (j.Ended == "job.completed" || j.Ended == "") {
			done, err = s.releaseConsultReport(ctx, a, j, state.completedSHA)
		} else {
			var committed bool
			committed, err = consultCommitted(ctx, a, j, state.intentSHA)
			switch {
			case committed:
				// hk holds this rule's completion already: nothing is left to
				// decide, only to finish.
				done, err = s.finishConsultReport(ctx, a, j, state.intentSHA)
			// An announced quota stop does not block the rule: the report is
			// the answer. It does end the job for the rest of the sweep, so it
			// is admitted here by name.
			case err == nil && (paneSweepAbandoned(j) || stopped):
				done, err = s.completeConsultReport(ctx, a, j, state, agents, now)
			}
		}
		if err != nil {
			a.warn("consult %s not completed from its report: %v", j.ID, err)
		}
		if done || (err != nil || stopped || state.intentSHA != "") && consultPaneHeld(ctx, a, j.ID, agents, now, err != nil) {
			held[j.ID] = true
		}
	}
	return held
}

// consultCommitted reports that hk already holds this rule's completion of the
// report digest: the settle step has its receipt, or the hk record is completed
// and names these bytes. A record completed with no report (the upload failed)
// and no receipt is this rule's only while report.md still holds them. An error
// means hk was not read, so nothing is known either way.
func consultCommitted(ctx context.Context, a *App, j Job, digest string) (bool, error) {
	if digest == "" {
		return false, nil
	}
	if settled := readDoneReceipts(j.Events).settled; len(settled) > 0 {
		return settled[0].sha == digest, nil
	}
	state, named, err := consultRecord(ctx, a, j.ID)
	if err != nil || state != "completed" {
		return false, err
	}
	if named != "" {
		return named == digest, nil
	}
	_, ok := consultReportBytes(a, j.ID, digest)
	return ok, nil
}

// consultPaneHeld reports that the pane judgment must leave this consult alone.
// An announced quota stop ends the job for that judgment, which would close and
// reap the pane, and nothing completes a reaped job. So the pane stays while
// this rule may still act: hk holds its completion and it is not finished; its
// completion has started; the report is not yet old enough (condition 2); or
// this pass could not decide (unproved: a read, a lock or a step failed). A
// report that is gone, an hk record another end took, or a pane that is gone
// ends the hold, except for a completion hk already holds.
func consultPaneHeld(ctx context.Context, a *App, id string, agents []Agent, now time.Time, unproved bool) bool {
	j, err := a.job(id)
	if err != nil {
		return unproved
	}
	if j.Ended == "job.completed" {
		return false
	}
	state := readConsultReportState(j)
	committed, err := consultCommitted(ctx, a, j, state.intentSHA)
	if committed || err != nil {
		return true
	}
	info, ok := consultReportStat(a, id, state.started)
	if !ok {
		return false
	}
	if state.intentSHA == "" {
		if _, stopped := announcedQuotaStop(j); !stopped || !unproved && now.Sub(info.ModTime()) >= paneSweepConsultReportAge {
			return false
		}
	}
	switch record, _, _ := consultRecord(ctx, a, id); record {
	case "completed", "lost", "escalated":
		return false
	}
	return paneOwnershipProof(j, agents) != "pane_unlisted"
}

// completeConsultReport judges one consult hk has not completed and, when
// every condition holds, completes it. It reports whether it did; an error is a
// condition it could not read or a step that failed.
func (s *TaskPaneSweeper) completeConsultReport(ctx context.Context, a *App, j Job, state consultReportState, agents []Agent, now time.Time) (bool, error) {
	ctx = withJobEpoch(ctx, j)
	info, ok := consultReportStat(a, j.ID, state.started) // condition 1
	if !ok {
		return false, nil
	}
	if now.Sub(info.ModTime()) < paneSweepConsultReportAge { // condition 2
		return false, nil
	}
	if !consultPaneIdle(j, agents) { // condition 3
		return false, nil
	}
	if ok, err := s.consultUndisturbed(ctx, a, j, info.ModTime(), now); !ok { // condition 4
		return false, err
	}
	if ok, err := consultEndOpen(ctx, a, j); !ok { // condition 5
		return false, err
	}
	if paneSweepConsultDecidedHook != nil {
		paneSweepConsultDecidedHook(j.ID)
	}
	// The locks and their order are endAbandonedJob's. `panewire done` takes
	// the operation lock, so it and this completion never interleave.
	current, endUnlock, refusal := a.lockUnchangedEnd(ctx, j)
	switch refusal {
	case "":
	case "hub_close_owns_end":
		return false, nil
	default:
		return false, errors.New(refusal)
	}
	defer endUnlock()
	unlock, err := a.lockJobOperation(ctx, j.ID, quotaRecordLockWait)
	if err != nil {
		return false, err
	}
	defer unlock()
	latest, err := a.job(j.ID)
	if err != nil || !sameJobLedger(current, latest) {
		return false, err
	}
	// The only read of the bytes: the completion carries exactly these.
	body, ok := readConsultReport(a, j.ID, info) // condition 1 again
	if !ok {
		return false, errors.New("report.md changed or could not be read")
	}
	digest := reportDigest(body)
	if ok, err := s.consultUndisturbed(ctx, a, latest, info.ModTime(), now); !ok { // condition 4 again
		return false, err
	}
	if ok, err := consultEndOpen(ctx, a, latest); !ok { // condition 5 again
		return false, err
	}
	// Condition 3 again: the pane can have been typed into since the snapshot,
	// which no ledger or journal records. An error keeps the pane of a stopped
	// consult, which the pass would otherwise judge by the old row.
	fresh, err := a.agents(ctx)
	if err != nil {
		return false, err
	}
	if !consultPaneIdle(latest, fresh) {
		return false, errors.New("pane no longer reads idle")
	}
	// Bytes already announced are `done`'s duplicate, which completes nothing.
	if readDoneReceipts(latest.Events).notified[digest+"\x00"] || a.hubReassigned(latest) {
		return false, nil
	}
	if state.intentSHA != digest {
		if err := a.event(ctx, j.ID, consultReportIntentKind, map[string]any{"report_sha256": digest}); err != nil {
			return false, err
		}
		if latest, err = a.job(j.ID); err != nil {
			return false, err
		}
	}
	if err := a.doneReport(ctx, latest, consultDoneInput(a, latest, digest, body)); err != nil {
		return false, err
	}
	s.info("node completed a consult from its report", "job", j.ID, "pane", j.Pane, "reason", consultReportReason)
	return true, nil
}

// consultDoneInput is this rule's `done` of the report digest. A nil body says
// report.md no longer holds those bytes: nothing is published for them again,
// and the receipts name what hk holds.
func consultDoneInput(a *App, j Job, digest string, body []byte) doneInput {
	return doneInput{
		report: filepath.Join(a.Jobs, j.ID, consultReportFile), body: body, digest: digest,
		recovered: body == nil, watcher: true, readyEvent: a.recordedReadyEvent(j, digest, ""),
		completedBy: consultReportCompletedBy, completedReason: consultReportReason,
	}
}

// finishConsultReport runs the steps still owed of a completion hk holds: the
// pin, the notice, the lease release. It needs neither the pane nor report.md,
// which may since be gone or hold other bytes.
func (s *TaskPaneSweeper) finishConsultReport(ctx context.Context, a *App, j Job, digest string) (bool, error) {
	ctx = withJobEpoch(ctx, j)
	current, endUnlock, refusal := a.lockUnchangedEnd(ctx, j)
	if refusal != "" {
		return false, nil
	}
	defer endUnlock()
	unlock, err := a.lockJobOperation(ctx, j.ID, quotaRecordLockWait)
	if err != nil {
		return false, err
	}
	defer unlock()
	latest, err := a.job(j.ID)
	if err != nil || !sameJobLedger(current, latest) {
		return false, err
	}
	// One read, checked against the digest: these bytes or none.
	body, _ := consultReportBytes(a, j.ID, digest)
	if err := a.doneReport(ctx, latest, consultDoneInput(a, latest, digest, body)); err != nil {
		return false, err
	}
	return true, nil
}

// releaseConsultReport runs what a completion by this rule left undone after
// job.completed: the lease release, and the delete of a pinned report. The
// receipts make every earlier step a no-op.
func (s *TaskPaneSweeper) releaseConsultReport(ctx context.Context, a *App, j Job, digest string) (bool, error) {
	pools, err := a.ledger().QuotaPools(ctx, j.ID)
	if err != nil {
		return false, ledgerFail(err, "status")
	}
	if len(pools) == 0 {
		if _, ok := consultReportBytes(a, j.ID, digest); !ok || !readDoneReceipts(j.Events).holds(digest) {
			return false, nil
		}
	}
	return s.finishConsultReport(ctx, a, j, digest)
}

// consultReportBytes is report.md's content when it is still the bytes of
// digest, read once through the job folder's root.
func consultReportBytes(a *App, id, digest string) ([]byte, bool) {
	info, err := os.Lstat(filepath.Join(a.Jobs, id, consultReportFile))
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxReportAttachmentBytes {
		return nil, false
	}
	body, ok := readConsultReport(a, id, info)
	if !ok || reportDigest(body) != digest {
		return nil, false
	}
	return body, true
}

// consultPaneIdle is condition 3: the pane's row proves this job and does not
// read working.
func consultPaneIdle(j Job, agents []Agent) bool {
	if paneOwnershipProof(j, agents) != "" {
		return false
	}
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			return ag.Status != "working"
		}
	}
	return false
}

// consultUndisturbed is condition 4: no open question, and nothing delivered
// to the job's pane after the report. The ledger holds re-prompts and answered
// decisions; the node's delivery reader holds prompts and relayed orders, those
// in flight included. An error means a source was not read, so nothing is
// proved.
func (s *TaskPaneSweeper) consultUndisturbed(ctx context.Context, a *App, j Job, since, now time.Time) (bool, error) {
	if s.PaneDelivered == nil {
		return false, nil
	}
	_, open, err := OpenLaneQuestion(filepath.Dir(a.Jobs), j.ID, j.Pane, now, DecisionTimeout())
	if err != nil || open {
		return false, err
	}
	at, ok, err := a.stallLastDelivery(j.ID, false)
	if err != nil || ok && at.After(since) {
		return false, err
	}
	at, ok, err = s.PaneDelivered(ctx, j.Pane)
	if err != nil || ok && at.After(since) {
		return false, err
	}
	return true, nil
}

// consultEndOpen is condition 5: no hub close is open on the job, and its hk
// record is claimed or spawned.
func consultEndOpen(ctx context.Context, a *App, j Job) (bool, error) {
	if _, open := pendingHubCloseIntent(j); open {
		return false, nil
	}
	state, _, err := consultRecord(ctx, a, j.ID)
	return state == "claimed" || state == "spawned", err
}

// consultRecord is the state of the job's hk record and the report it names,
// both "" when hk holds no record.
func consultRecord(ctx context.Context, a *App, id string) (state, named string, err error) {
	store, err := a.jobStore()
	if err != nil {
		return "", "", err
	}
	rec, err := store.Get(ctx, id)
	if errors.Is(err, errJobNotFound) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	return str(rec, "state"), str(rec, "report_sha256"), nil
}

// consultReportStat proves condition 1 without reading the bytes: report.md in
// the job's folder is a regular file, not a link, not empty, within the size
// `done` uploads, and written after the job's newest spawn, reclaim or
// reprompt.
func consultReportStat(a *App, id string, started time.Time) (fs.FileInfo, bool) {
	dir := filepath.Join(a.Jobs, id)
	if started.IsZero() || noSymlinks(filepath.Join(dir, consultReportFile)) != nil {
		return nil, false
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, false
	}
	defer root.Close()
	info, err := root.Lstat(consultReportFile)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxReportAttachmentBytes || !info.ModTime().After(started) {
		return nil, false
	}
	return info, true
}

// readConsultReport reads the file decided names, through the job folder's
// root. A file replaced or written since answers false. O_NONBLOCK keeps a
// name swapped for a FIFO from stalling the pass.
func readConsultReport(a *App, id string, decided fs.FileInfo) ([]byte, bool) {
	root, err := os.OpenRoot(filepath.Join(a.Jobs, id))
	if err != nil {
		return nil, false
	}
	defer root.Close()
	file, err := root.OpenFile(consultReportFile, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, false
	}
	defer file.Close()
	unchanged := func() bool {
		info, err := file.Stat()
		return err == nil && os.SameFile(decided, info) && info.Size() == decided.Size() && info.ModTime().Equal(decided.ModTime())
	}
	if !unchanged() {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(file, decided.Size()+1))
	if err != nil || int64(len(body)) != decided.Size() || !unchanged() {
		return nil, false
	}
	return body, true
}
