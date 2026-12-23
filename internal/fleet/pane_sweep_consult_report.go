package fleet

import (
	"context"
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

// paneSweepConsultDecidedHook is a test seam: it runs between the decision and
// the locks, where a report, prompt, question or hub close can arrive.
var paneSweepConsultDecidedHook func(job string)

// consultReportState is how far this rule got in the job's current attempt.
type consultReportState struct {
	// started is the newest spawn, reclaim or reprompt.
	started time.Time
	// intentSHA and intentMtime name the report of an unfinished completion.
	intentSHA   string
	intentMtime time.Time
	// completedSHA is the report this rule announced in job.completed.
	completedSHA string
}

func readConsultReportState(j Job) consultReportState {
	var s consultReportState
	var adopted time.Time
	for _, ev := range ledgerOrder(j.Events) {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.reprompted":
			// An adopted spawn receipt is `done`'s late bookkeeping for the
			// attempt already running, not a new one (ledgerView).
			if str(ev.Payload, "adopted_from") != "" {
				adopted = ev.when
				continue
			}
			s = consultReportState{started: ev.when}
		case consultReportIntentKind:
			s.intentSHA = str(ev.Payload, "report_sha256")
			s.intentMtime, _ = time.Parse(time.RFC3339Nano, str(ev.Payload, "report_mtime"))
		case "job.completed":
			s.intentSHA, s.intentMtime = "", time.Time{}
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
		if j.Ended == "job.completed" {
			if state.completedSHA != "" {
				done, err = s.finishConsultReport(ctx, a, j, state.completedSHA)
			}
		} else {
			// An announced quota stop does not block the rule: the report is
			// the answer. It does end the job for the rest of the sweep, so it
			// is admitted here by name. So is such a job once this rule's
			// settle has closed the announcement.
			if paneSweepAbandoned(j) || stopped || state.intentSHA != "" && j.Ended == "job.lost" {
				done, err = s.completeConsultReport(ctx, a, j, state, agents, now)
			}
		}
		if err != nil {
			a.warn("consult %s not completed from its report: %v", j.ID, err)
		}
		if done || (err != nil || stopped || state.intentSHA != "") && consultPaneHeld(ctx, a, j.ID, agents, now) {
			held[j.ID] = true
		}
	}
	return held
}

// consultPaneHeld reports that the pane judgment must leave this consult alone.
// An announced quota stop ends the job for that judgment, which would close and
// reap the pane, and nothing completes a reaped job. So the pane stays while
// this rule may still act: its completion has started and not finished, or the
// report is not yet old enough (condition 2). A report that is gone, an hk
// record another end took, or a pane that is gone before the settle step ends
// the hold.
func consultPaneHeld(ctx context.Context, a *App, id string, agents []Agent, now time.Time) bool {
	j, err := a.job(id)
	if err != nil || j.Ended == "job.completed" {
		return false
	}
	state := readConsultReportState(j)
	info, ok := consultReportStat(a, id, state.started)
	if !ok {
		return false
	}
	if state.intentSHA == "" {
		if _, stopped := announcedQuotaStop(j); !stopped || now.Sub(info.ModTime()) >= paneSweepConsultReportAge {
			return false
		}
	}
	switch consultRecordState(ctx, a, id) {
	case "lost", "escalated":
		return false
	case "completed":
		// Only this rule's own settle is finished without the pane.
		return state.intentSHA != ""
	}
	return paneOwnershipProof(j, agents) != "pane_unlisted"
}

// completeConsultReport judges one live consult and, when every condition
// holds, completes it. It reports whether it did.
func (s *TaskPaneSweeper) completeConsultReport(ctx context.Context, a *App, j Job, state consultReportState, agents []Agent, now time.Time) (bool, error) {
	ctx = withJobEpoch(ctx, j)
	info, ok := consultReportStat(a, j.ID, state.started) // condition 1
	if !ok {
		return false, nil
	}
	// A completion whose settle already landed is only finished: hk holds the
	// job completed with this report, so nothing is left to decide, and a
	// pane that has since moved or gone must not strand the notice and lease.
	resume := state.intentSHA != "" && info.ModTime().Equal(state.intentMtime) && consultRecordState(ctx, a, j.ID) == "completed"
	if !resume {
		if now.Sub(info.ModTime()) < paneSweepConsultReportAge { // condition 2
			return false, nil
		}
		if !consultPaneIdle(j, agents) { // condition 3
			return false, nil
		}
		if !s.consultUndisturbed(ctx, a, j, info.ModTime(), now) { // condition 4
			return false, nil
		}
		if !consultEndOpen(ctx, a, j, state) { // condition 5
			return false, nil
		}
	}
	if paneSweepConsultDecidedHook != nil {
		paneSweepConsultDecidedHook(j.ID)
	}
	// The locks and their order are endAbandonedJob's. `panewire done` takes
	// the operation lock, so it and this completion never interleave.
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
	// The only read of the bytes: the completion carries exactly these.
	body, ok := readConsultReport(a, j.ID, info) // condition 1 again
	if !ok {
		return false, nil
	}
	digest := reportDigest(body)
	switch {
	case resume:
		if digest != state.intentSHA || consultRecordState(ctx, a, j.ID) != "completed" {
			return false, nil
		}
	case !s.consultUndisturbed(ctx, a, latest, info.ModTime(), now), // condition 4 again
		!consultEndOpen(ctx, a, latest, state): // condition 5 again
		return false, nil
	}
	// Bytes already announced are `done`'s duplicate, which completes nothing.
	if readDoneReceipts(latest.Events).notified[digest+"\x00"] || a.hubReassigned(latest) {
		return false, nil
	}
	if state.intentSHA != digest || !state.intentMtime.Equal(info.ModTime()) {
		intent := map[string]any{"report_sha256": digest, "report_mtime": info.ModTime().UTC().Format(time.RFC3339Nano)}
		if err := a.event(ctx, j.ID, consultReportIntentKind, intent); err != nil {
			return false, err
		}
		if latest, err = a.job(j.ID); err != nil {
			return false, err
		}
	}
	err = a.doneReport(ctx, latest, doneInput{
		report: filepath.Join(a.Jobs, j.ID, consultReportFile), body: body, digest: digest,
		watcher: true, readyEvent: a.recordedReadyEvent(latest, digest, ""),
		completedBy: consultReportCompletedBy, completedReason: consultReportReason,
	})
	if err != nil {
		return false, err
	}
	s.info("node completed a consult from its report", "job", j.ID, "pane", j.Pane, "reason", consultReportReason)
	return true, nil
}

// finishConsultReport runs what a completion by this rule left undone after
// job.completed: the lease release, and the delete of a pinned report. The
// receipts make every earlier step a no-op.
func (s *TaskPaneSweeper) finishConsultReport(ctx context.Context, a *App, j Job, digest string) (bool, error) {
	path := filepath.Join(a.Jobs, j.ID, consultReportFile)
	pools, err := a.ledger().QuotaPools(ctx, j.ID)
	if err != nil {
		return false, ledgerFail(err, "status")
	}
	if len(pools) == 0 && !(readDoneReceipts(j.Events).holds(digest) && consultReportIs(a, j.ID, digest)) {
		return false, nil
	}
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
	in := doneInput{report: path, digest: digest, watcher: true, completedBy: consultReportCompletedBy, completedReason: consultReportReason}
	if consultReportIs(a, j.ID, digest) {
		if in.body, err = os.ReadFile(path); err != nil {
			return false, err
		}
	} else {
		// Deleted after the pin, or rewritten since: the announced bytes are
		// not here, and nothing is published for them again.
		in.recovered = true
	}
	if err := a.doneReport(ctx, latest, in); err != nil {
		return false, err
	}
	return true, nil
}

// consultReportIs reports that report.md still holds the bytes of digest.
func consultReportIs(a *App, id, digest string) bool {
	root, err := os.OpenRoot(filepath.Join(a.Jobs, id))
	if err != nil {
		return false
	}
	defer root.Close()
	info, err := root.Lstat(consultReportFile)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxReportAttachmentBytes {
		return false
	}
	body, err := root.ReadFile(consultReportFile)
	return err == nil && reportDigest(body) == digest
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
// decisions; the node's delivery journals hold prompts and relayed orders.
// Without the journals nothing is proved.
func (s *TaskPaneSweeper) consultUndisturbed(ctx context.Context, a *App, j Job, since, now time.Time) bool {
	if s.PaneDelivered == nil || !paneSweepNoOpenQuestion(a, j, now) {
		return false
	}
	at, ok, err := a.StallLastDelivery(j.ID)
	if err != nil || ok && at.After(since) {
		return false
	}
	at, ok, err = s.PaneDelivered(ctx, j.Pane)
	return err == nil && !(ok && at.After(since))
}

// consultEndOpen is condition 5: no hub close is open on the job, and its hk
// record is claimed or spawned. A completed record counts only while this
// rule's own completion is unfinished.
func consultEndOpen(ctx context.Context, a *App, j Job, state consultReportState) bool {
	if _, open := pendingHubCloseIntent(j); open {
		return false
	}
	switch consultRecordState(ctx, a, j.ID) {
	case "claimed", "spawned":
		return true
	case "completed":
		return state.intentSHA != ""
	}
	return false
}

// consultRecordState is the job's hk record state, "" when it cannot be read.
func consultRecordState(ctx context.Context, a *App, id string) string {
	store, err := a.jobStore()
	if err != nil {
		return ""
	}
	rec, err := store.Get(ctx, id)
	if err != nil {
		return ""
	}
	return str(rec, "state")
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
