package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

// recordFailedOutcome writes the job's failure rep when its outcome is final
// (docs/reps.md). While PR state is open or unknown, the sweep retries. A
// merged change suppresses the failure row.
func (a *App) recordFailedOutcome(ctx context.Context, j Job, task, ended string, prs PRReader) (bool, error) {
	if task == "" || outcomeExcluded(j) {
		return true, nil
	}
	state, err := jobPRState(ctx, j, task, prs)
	if err != nil {
		return false, err
	}
	switch state {
	case "merged":
		return true, nil
	case "open", "unknown":
		return false, nil
	}
	return a.writeFailedOutcome(ctx, j, task, ended)
}

// writeFailedOutcome writes a failure row without consulting the linked PR.
// It is reserved for the bounded fallback after PR state has remained
// unreadable.
func (a *App) writeFailedOutcome(ctx context.Context, j Job, task, ended string) (bool, error) {
	if task == "" || outcomeExcluded(j) {
		return true, nil
	}
	store, err := a.benchStore()
	if err != nil {
		return false, err
	}
	var rec map[string]any
	if jobStore, err := a.jobStore(); err == nil {
		rec, _ = jobStore.Get(ctx, j.ID)
	}
	receipt := j.Receipt
	profile := firstNonempty(j.Profile, str(receipt, "profile"))
	effort := firstNonempty(j.Effort, str(receipt, "effort"))
	model := firstNonempty(str(receipt, "model_id"), str(rec, "model"))
	harness := outcomeHarness(receipt, rec)
	var grade, tier string
	if status, err := a.TaskStatus(ctx, task); err == nil {
		grade, tier = outcomeGrade(status.Title)
	}
	if tier == "" {
		tier = firstNonempty(j.T, "T0")
	}
	rounds := outcomeRounds(j)
	notes, _ := json.Marshal(map[string]any{
		"source": "panewire", "schema": 1, "job": j.ID, "task": task,
		"profile": profile, "model": model, "effort": effort, "harness": harness,
		"grade": grade, "tier": tier, "rounds": rounds, "ended": ended,
	})
	completed := 0
	rep := Rep{
		OriginID: stableRepOriginID("panewire-outcome:" + j.ID),
		Profile:  profile, ModelID: model, TaskRef: "hk" + task, Tier: tier,
		Role: outcomeRole(j), Rounds: rounds,
		Completed: &completed, RecordedAt: a.Now().UTC().Format(time.RFC3339Nano),
		Effort: effort, Grade: grade, Notes: string(notes),
	}
	if catalog, err := a.benchCatalog(ctx); err == nil {
		rep.TableGrade = repTableGrade(catalog, profile, effort)
	}
	if _, _, err := store.AddOutcome(ctx, rep); err != nil {
		return false, err
	}
	return true, nil
}

// jobPRState checks the joined PR when one was recorded. Otherwise a linked
// task PR is enough to defer failure, but does not identify the author job.
func jobPRState(ctx context.Context, j Job, task string, prs PRReader) (string, error) {
	if prs == nil {
		return "unknown", nil
	}
	changes, err := prs(ctx, task)
	if err != nil {
		return "", err
	}
	pr, head := joinedPR(j)
	joined := pr != "" || head != ""
	state := "none"
	for _, change := range changes {
		if joined && !jobChangeMatches(change, pr, head) {
			continue
		}
		switch strings.ToLower(change.State) {
		case "merged":
			return "merged", nil
		case "open":
			state = "open"
		case "closed":
			if state == "none" {
				state = "closed"
			}
		default:
			if state != "open" {
				state = "unknown"
			}
		}
	}
	if joined && state == "none" {
		return "unknown", nil
	}
	return state, nil
}

// jobChangeMatches reports that a change is one the job itself joined, by head
// or PR number, whatever its state.
func jobChangeMatches(change PRChange, pr, head string) bool {
	if head != "" && change.Head != "" && strings.EqualFold(head, change.Head) {
		return true
	}
	n := prNumber(pr)
	return n > 0 && n == change.Number
}

// outcomeExcluded reports a job spawned to measure a catalog rung. Such a job
// writes no automatic rep, merged or failed.
func outcomeExcluded(j Job) bool {
	return strings.HasPrefix(strings.TrimSpace(str(j.Receipt, "override_reason")), "catalog experiment")
}

// jobCompleted reports that the job's own record completed it.
func jobCompleted(j Job) bool {
	return j.Ended == "job.completed" || j.Outcome == "completed"
}

// failedEndOf names the failure a live job has already ended with, or "" when
// it has none to record: an escalation, or a lost job that is not a quota-stop
// hand-off (that job goes to a successor, not a failure).
func failedEndOf(j Job) string {
	if j.Ended == "job.lost" {
		if _, quota := announcedQuotaStop(j); quota {
			return ""
		}
		return "lost"
	}
	// job.escalate leaves the projection's Terminal and Ended alone, so read the
	// events: the newest escalation counts unless a later spawn, claim, reprompt
	// or other end came after it.
	for i := len(j.Events) - 1; i >= 0; i-- {
		switch j.Events[i].Kind {
		case "job.escalate":
			return "escalated"
		case "job.claim", "job.spawned", "job.reprompted", "job.completed", "job.revoked", "job.lost", "job.handed_off":
			return ""
		}
	}
	return ""
}

// closedFailure settles or saves the failure obligation before job.reaped can
// make the job ineligible for a later pass.
func (s *TaskPaneSweeper) closedFailure(ctx context.Context, a *App, j Job, task string) bool {
	ended := "reaped"
	switch {
	case j.Outcome == "superseded":
		ended = "superseded"
	case jobCompleted(j) && !jobHasJoinedPR(j):
		return true
	}
	return s.attemptFailure(ctx, a, newDeferredFailure(j, task, ended))
}

// observeFailure takes a live job that already ended as escalated or lost, so
// the sweep owes its failure rep until it is final.
func (s *TaskPaneSweeper) observeFailure(ctx context.Context, a *App, j Job, task string) {
	ended := failedEndOf(j)
	if ended == "" || task == "" {
		return
	}
	if _, pending := s.failures[j.ID]; !pending {
		s.attemptFailure(ctx, a, newDeferredFailure(j, task, ended))
	}
}

// retryDeferredFailures runs independently of pane candidacy and falls back
// to the saved snapshot once the local ledger is gone.
func (s *TaskPaneSweeper) retryDeferredFailures(ctx context.Context, a *App, entries []os.DirEntry) {
	clear(s.failureSaveBlocked)
	s.loadDeferredFailures(a, entries)
	for id, d := range s.failures {
		if s.settledFailures[id] {
			s.finishFailure(a, d)
			continue
		}
		current, err := a.job(id)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			s.info("failure rep deferred", "job", id, "reason", "job_unreadable")
			continue
		}
		if err == nil {
			if current.OwnerEpoch != d.Job.OwnerEpoch || viewLedger(current.Events).Attempt != d.Attempt || jobCompleted(current) {
				s.finishFailure(a, d)
				continue
			}
			oldPR, oldHead := joinedPR(d.Job)
			pr, head := joinedPR(current)
			held := pendingFailureRefreshHeld(a.Jobs, id)
			if held || pr != oldPR || head != oldHead {
				updated := newDeferredFailure(current, d.Task, d.Ended)
				updated.DeferredAt = d.DeferredAt
				if held && pr == oldPR && head == oldHead {
					// A prior rename may have made this snapshot visible even though
					// syncing its directory failed. Rewrite it durably before dropping
					// the hold that protects the ledger.
					updated = d
				}
				if !held {
					if err := savePendingFailureRefreshHold(a.Jobs, id); err != nil {
						s.info("pending failure refresh hold not saved", "job", id, "reason", err.Error())
						s.blockFailureSave(id)
						continue
					}
				}
				if !s.persistFailure(a, updated) {
					continue
				}
				if !clearPendingFailureRefreshHold(a.Jobs, id) {
					s.info("pending failure refresh hold not removed", "job", id)
					s.blockFailureSave(id)
					continue
				}
				d = s.failures[id]
			}
		} else if pendingFailureRefreshHeld(a.Jobs, id) {
			// The ledger should normally survive while the marker exists. If it
			// has already disappeared, make the visible snapshot durable before
			// releasing the hold and replaying it.
			if !s.persistFailure(a, d) {
				continue
			}
			if !clearPendingFailureRefreshHold(a.Jobs, id) {
				s.info("pending failure refresh hold not removed", "job", id)
				s.blockFailureSave(id)
				continue
			}
			d = s.failures[id]
		}
		s.attemptFailure(ctx, a, d)
	}
}

func (s *TaskPaneSweeper) blockFailureSave(id string) {
	if s.failureSaveBlocked == nil {
		s.failureSaveBlocked = map[string]bool{}
	}
	s.failureSaveBlocked[id] = true
}

// attemptFailure returns true when the outcome is final or the obligation is
// durable, so the sweep can record job.reaped.
func (s *TaskPaneSweeper) attemptFailure(ctx context.Context, a *App, d deferredFailure) bool {
	id := d.Job.ID
	if s.settledFailures[id] || d.Task == "" || outcomeExcluded(d.Job) {
		return true
	}
	previous, pending := s.failures[id]
	state, readErr := jobPRState(ctx, d.Job, d.Task, s.PR)
	now := a.Now().UTC()
	var final bool
	var err error
	switch {
	case readErr != nil || state == "unknown":
		if d.UnreadableSince.IsZero() {
			d.UnreadableSince = now
			d.saved = false
			if !s.keepFailure(a, d) {
				return false
			}
			d = s.failures[id]
		}
		if d.saved && d.expiredUnreadableFailure(now) {
			final, err = a.writeFailedOutcome(ctx, d.Job, d.Task, d.Ended)
		} else {
			s.info("failure rep deferred", "job", id, "task", d.Task, "reason", "pr_state_unreadable")
			return s.keepFailure(a, d)
		}
	case state == "open":
		if !d.UnreadableSince.IsZero() {
			d.UnreadableSince = time.Time{}
			d.saved = false
		}
		if !pending {
			s.info("failure rep deferred", "job", id, "task", d.Task, "reason", "pr_open")
		}
		return s.keepFailure(a, d)
	case state == "merged":
		final = true
	default:
		final, err = a.writeFailedOutcome(ctx, d.Job, d.Task, d.Ended)
	}
	switch {
	case err != nil:
		s.info("failure rep not recorded", "job", id, "reason", err.Error())
	case final:
		if s.settledFailures == nil {
			s.settledFailures = map[string]bool{}
		}
		s.settledFailures[id] = true
		if pending {
			s.finishFailure(a, previous)
		}
		return true
	default:
		if !pending && state == "open" {
			s.info("failure rep deferred", "job", id, "task", d.Task, "reason", "pr_open_or_unknown")
		}
	}
	return s.keepFailure(a, d)
}

// recordLostFailure writes the failure rep for a job the watcher ended as lost
// (decision unanswered, or its pane gone) when its outcome is already final.
func (a *App) recordLostFailure(ctx context.Context, j Job) {
	if _, err := a.recordFailedOutcome(ctx, j, j.Task, "lost", a.PRs); err != nil {
		a.warn("failure rep not recorded: %v", err)
	}
}
