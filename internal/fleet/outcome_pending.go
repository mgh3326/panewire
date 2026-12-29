package fleet

import (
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
const pendingFailureRefreshPrefix = ".pending-failure-refresh-"

// pendingFailureUnknownAge bounds how long an outcome waits when the linked
// PR state cannot be read. A month gives a transient handoffkeep outage time
// to recover while preventing an unreadable PR from holding a failure forever.
const pendingFailureUnknownAge = 30 * 24 * time.Hour

type deferredFailure struct {
	Job             Job       `json:"job"`
	Task            string    `json:"task"`
	Ended           string    `json:"ended"`
	Attempt         string    `json:"attempt"`
	DeferredAt      time.Time `json:"deferred_at,omitempty"`
	UnreadableSince time.Time `json:"unreadable_since,omitempty"`
	saved           bool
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
	// Only the rounds are kept: a relay copy would count again on retry, since
	// the snapshot's events carry no payload to match it with (relayCopies).
	copies := relayCopies(j.Events)
	for i, ev := range j.Events {
		if (ev.Kind == "job.completed" || ev.Kind == "job.escalate") && !copies[i] {
			snapshot.Events = append(snapshot.Events, Event{Kind: ev.Kind})
		}
	}
	return deferredFailure{Job: snapshot, Task: task, Ended: ended, Attempt: viewLedger(j.Events).Attempt}
}

func (s *TaskPaneSweeper) loadDeferredFailures(a *App, entries []os.DirEntry) {
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), pendingFailureRefreshPrefix) {
			continue
		}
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
		if d.DeferredAt.IsZero() {
			// Snapshots from before hk 8958 have no age anchor. Start the
			// bounded wait on this first retry and persist it before use.
			d.DeferredAt = a.Now().UTC()
			d.saved = false
			if s.persistFailure(a, d) {
				d = s.failures[id]
			}
		}
		s.rememberFailure(d)
	}
}

func (s *TaskPaneSweeper) keepFailure(a *App, d deferredFailure) bool {
	if !d.saved {
		if d.DeferredAt.IsZero() {
			d.DeferredAt = a.Now().UTC()
		}
		if !s.persistFailure(a, d) {
			s.rememberFailure(d)
			return false
		}
		d = s.failures[d.Job.ID]
	}
	s.rememberFailure(d)
	return true
}

func (s *TaskPaneSweeper) persistFailure(a *App, d deferredFailure) bool {
	writer := s.saveDeferredFailure
	if writer == nil {
		writer = saveDeferredFailure
	}
	if err := writer(a.Jobs, d); err != nil {
		s.info("failure rep not saved", "job", d.Job.ID, "reason", err.Error())
		if s.failureSaveBlocked == nil {
			s.failureSaveBlocked = map[string]bool{}
		}
		s.failureSaveBlocked[d.Job.ID] = true
		return false
	}
	d.saved = true
	s.rememberFailure(d)
	delete(s.failureSaveBlocked, d.Job.ID)
	return true
}

// expiredUnreadableFailure reports whether PR state has been continuously
// unreadable for the bounded wait.
func (d deferredFailure) expiredUnreadableFailure(now time.Time) bool {
	return !d.UnreadableSince.IsZero() && !now.Before(d.UnreadableSince.Add(pendingFailureUnknownAge))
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

func savePendingFailureRefreshHold(jobs, id string) error {
	root, err := os.OpenRoot(jobs)
	if err != nil {
		return err
	}
	defer root.Close()
	return durable.ReplaceFileAtomicallyInRootSynced(root, pendingFailureRefreshPrefix+id, []byte(id+"\n"), 0600)
}

func pendingFailureRefreshHeld(jobs, id string) bool {
	_, err := os.Lstat(filepath.Join(jobs, pendingFailureRefreshPrefix+id))
	return err == nil || !errors.Is(err, os.ErrNotExist)
}

func clearPendingFailureRefreshHold(jobs, id string) bool {
	path := filepath.Join(jobs, pendingFailureRefreshPrefix+id)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false
	}
	durable.SyncDirectoryBestEffort(jobs)
	return true
}

// pendingFailureNeedsLedger reports whether the saved attempt predates a
// joined PR in the current ledger. TTL must keep that ledger until its newer
// PR identity is durable in the pending snapshot. A saved attempt the ledger
// has moved past is removed.
func pendingFailureNeedsLedger(a *App, current Job) bool {
	needed, stale := pendingFailureLedger(a, current)
	if stale {
		return !removeDeferredFailure(a, current.ID)
	}
	return needed
}

// pendingFailureLedger is pendingFailureNeedsLedger's read: needed keeps the
// ledger, stale is a saved attempt the ledger has moved past. It writes
// nothing.
func pendingFailureLedger(a *App, current Job) (needed, stale bool) {
	if pendingFailureRefreshHeld(a.Jobs, current.ID) {
		return true, false
	}
	path := filepath.Join(a.Jobs, pendingFailurePrefix+current.ID)
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, false
	}
	var d deferredFailure
	if err != nil || json.Unmarshal(body, &d) != nil || d.Job.ID != current.ID || d.Task == "" {
		return true, false
	}
	if jobCompleted(current) || current.OwnerEpoch != d.Job.OwnerEpoch || viewLedger(current.Events).Attempt != d.Attempt {
		return false, true
	}
	oldPR, oldHead := joinedPR(d.Job)
	pr, head := joinedPR(current)
	return oldPR != pr || oldHead != head, false
}

func removeDeferredFailure(a *App, id string) bool {
	path := filepath.Join(a.Jobs, pendingFailurePrefix+id)
	if err := os.Remove(path); err == nil || errors.Is(err, os.ErrNotExist) {
		return clearPendingFailureRefreshHold(a.Jobs, id)
	}
	return false
}

func (s *TaskPaneSweeper) finishFailure(a *App, d deferredFailure) {
	// A crash during cleanup can replay this write. Handoffkeep deduplicates it
	// using the same stable job origin.
	if !clearPendingFailureRefreshHold(a.Jobs, d.Job.ID) {
		s.info("pending failure refresh hold not removed", "job", d.Job.ID)
		return
	}
	path := filepath.Join(a.Jobs, pendingFailurePrefix+d.Job.ID)
	err := os.Remove(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		s.info("pending failure rep not removed", "job", d.Job.ID, "reason", err.Error())
		return
	}
	durable.SyncDirectoryBestEffort(a.Jobs)
	delete(s.failures, d.Job.ID)
	delete(s.failureSaveBlocked, d.Job.ID)
}
