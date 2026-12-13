package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
)

// A pending file lives alongside the job directories, whose normal reap can
// delete the ledger before the PR closes (docs/reps.md).
const pendingFailurePrefix = ".pending-failure-"

// pendingFailureUnknownAge bounds how long an outcome waits when the linked
// PR state cannot be read. A month gives a transient handoffkeep outage time
// to recover while preventing an unreadable PR from holding a failure forever.
const pendingFailureUnknownAge = 30 * 24 * time.Hour

type deferredFailure struct {
	Job        Job       `json:"job"`
	Task       string    `json:"task"`
	Ended      string    `json:"ended"`
	Attempt    string    `json:"attempt"`
	DeferredAt time.Time `json:"deferred_at,omitempty"`
	saved      bool
}

func newDeferredFailure(j Job, task, ended string) deferredFailure {
	pr, head := joinedPR(j)
	// Keep just the outcome inputs. The retry may run after the ledger and
	// receipt are gone.
	snapshot := Job{
		ID: j.ID, Profile: j.Profile, Effort: j.Effort, Role: j.Role, SpawnRole: j.SpawnRole,
		T: j.T, OwnerEpoch: j.OwnerEpoch,
		Receipt: map[string]any{
			"profile": j.Receipt["profile"], "effort": j.Receipt["effort"],
			"model_id": j.Receipt["model_id"], "override_reason": j.Receipt["override_reason"],
			"harness_session": map[string]any{"kind": outcomeHarness(j.Receipt, nil)},
		},
	}
	if pr != "" || head != "" {
		snapshot.Events = append(snapshot.Events, Event{Kind: "job.joined", Payload: map[string]any{"pr": pr, "head": head}})
	}
	for _, ev := range j.Events {
		if ev.Kind == "job.completed" || ev.Kind == "job.escalate" {
			snapshot.Events = append(snapshot.Events, Event{Kind: ev.Kind})
		}
	}
	return deferredFailure{Job: snapshot, Task: task, Ended: ended, Attempt: viewLedger(j.Events).Attempt}
}

func (s *TaskPaneSweeper) loadDeferredFailures(a *App, entries []os.DirEntry) {
	for _, entry := range entries {
		id, ok := strings.CutPrefix(entry.Name(), pendingFailurePrefix)
		if !ok || !validID(id) || !entry.Type().IsRegular() {
			continue
		}
		if _, loaded := s.failures[id]; loaded {
			continue
		}
		body, err := os.ReadFile(filepath.Join(a.Jobs, entry.Name()))
		var d deferredFailure
		if err != nil || json.Unmarshal(body, &d) != nil || d.Job.ID != id || d.Task == "" || d.Ended == "" {
			s.info("pending failure rep unreadable", "job", id)
			continue
		}
		d.saved = true
		s.rememberFailure(d)
	}
}

func (s *TaskPaneSweeper) keepFailure(a *App, d deferredFailure) bool {
	if !d.saved {
		if d.DeferredAt.IsZero() {
			d.DeferredAt = a.Now().UTC()
		}
		if err := saveDeferredFailure(a.Jobs, d); err != nil {
			s.info("failure rep not saved", "job", d.Job.ID, "reason", err.Error())
		} else {
			d.saved = true
		}
	}
	s.rememberFailure(d)
	return d.saved
}

// expiredUnreadableFailure reports whether a deferred outcome has waited long
// enough that an unreadable PR state falls back to the failure path. A legacy
// snapshot without a timestamp is treated as already expired.
func (d deferredFailure) expiredUnreadableFailure(now time.Time) bool {
	return d.DeferredAt.IsZero() || !now.Before(d.DeferredAt.Add(pendingFailureUnknownAge))
}

// recordDeferredFailureFallback writes the failure when the PR state remains
// unreadable past the bounded wait. A readable open PR continues to defer.
func (s *TaskPaneSweeper) recordDeferredFailureFallback(ctx context.Context, a *App, d deferredFailure) (bool, error) {
	state, err := jobPRState(ctx, d.Job, d.Task, s.PR)
	if err != nil {
		return a.writeFailedOutcome(ctx, d.Job, d.Task, d.Ended)
	}
	if state == "unknown" && d.expiredUnreadableFailure(a.Now()) {
		return a.writeFailedOutcome(ctx, d.Job, d.Task, d.Ended)
	}
	return a.recordFailedOutcome(ctx, d.Job, d.Task, d.Ended, s.PR)
}

func (s *TaskPaneSweeper) rememberFailure(d deferredFailure) {
	if s.failures == nil {
		s.failures = map[string]deferredFailure{}
	}
	s.failures[d.Job.ID] = d
}

func saveDeferredFailure(jobs string, d deferredFailure) error {
	body, err := json.Marshal(d)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(jobs)
	if err != nil {
		return err
	}
	defer root.Close()
	return durable.ReplaceFileAtomicallyInRootSynced(root, pendingFailurePrefix+d.Job.ID, body, 0600)
}

func (s *TaskPaneSweeper) finishFailure(a *App, d deferredFailure) {
	// A crash during cleanup can replay this write. Handoffkeep deduplicates it
	// using the same stable job origin.
	err := os.Remove(filepath.Join(a.Jobs, pendingFailurePrefix+d.Job.ID))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		s.info("pending failure rep not removed", "job", d.Job.ID, "reason", err.Error())
		return
	}
	delete(s.failures, d.Job.ID)
}
