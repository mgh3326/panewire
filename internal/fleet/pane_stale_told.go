package fleet

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Panes left without use (hk 11660, docs/pane-sweep.md "Panes left without
// use"). The sweep judges only the panes it may close, so a pane of another
// role, or of a job that stopped with no end event, is neither closed nor
// counted. This step of the node's own pass lists every job pane left without
// use for a day and tells the job's owner lane once. It closes nothing, ends
// nothing and types into no pane.

// StalePaneToldKind is the ledger record of one notice. It is the node's own
// note, never an end, a revival or activity: every reader that takes an
// unknown or newest event for a sign of life skips it.
const StalePaneToldKind = "job.stale_pane_told"

const (
	// stalePaneAge is how long a job must have had no activity for its pane
	// to count as left without use.
	stalePaneAge = 24 * time.Hour
	// stalePaneRetry spaces the tries of a job's notice that did not get
	// recorded.
	stalePaneRetry = time.Hour
	// stalePaneFallbackLane is told about a job that names no owner lane.
	stalePaneFallbackLane = "operator-desk"
)

// StalePane is one pane of a host's list.
type StalePane struct {
	Job          string    `json:"job"`
	Task         string    `json:"task"`
	Owner        string    `json:"owner_lane"`
	Role         string    `json:"role"`
	Pane         string    `json:"pane"`
	LastActivity time.Time `json:"last_activity"`
	LastKind     string    `json:"last_event_kind"`
	Reason       string    `json:"reason"`
	// ToldAt is when the notice for LastActivity was recorded, nil until then.
	ToldAt *time.Time `json:"told_at"`
}

// StalePaneListingKey is the hk document that holds machine's list.
func StalePaneListingKey(machine string) string { return "ops/stale-panes/" + machine }

// StalePaneListingBody is the list as the one JSON object of that document.
func StalePaneListingBody(panes []StalePane, machine string, at time.Time) ([]byte, error) {
	if panes == nil {
		panes = []StalePane{}
	}
	return json.Marshal(struct {
		V       int         `json:"v"`
		At      string      `json:"at"`
		Machine string      `json:"machine"`
		Count   int         `json:"count"`
		Panes   []StalePane `json:"panes"`
	}{1, at.UTC().Format(time.RFC3339), machine, len(panes), panes})
}

// TellStalePanes lists this host's panes left without use, by job id, and
// tells each one's owner lane once. The node runs it after its own local Pass,
// whose keep reasons it reports, and never after a hub-ordered one. It reads
// herdr's agent list itself, so a pane that pass closed is not listed. ok is
// false when the list could not be taken at all.
func (s *TaskPaneSweeper) TellStalePanes(ctx context.Context, a *App) (panes []StalePane, ok bool) {
	entries, err := os.ReadDir(a.Jobs)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, true
	}
	if err != nil {
		a.warn("stale panes not listed: jobs directory unreadable: %v", err)
		return nil, false
	}
	agents, err := a.agents(ctx)
	if err != nil {
		a.warn("stale panes not listed: herdr unreadable: %v", err)
		return nil, false
	}
	named := map[string][]Agent{}
	for _, ag := range agents {
		named[ag.Name] = append(named[ag.Name], ag)
	}
	// ReadDir is sorted by name, so the list is in job order.
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !validID(id) || len(named[id]) != 1 || !slices.Contains(paneSweepIdleStatus, named[id][0].Status) {
			continue
		}
		pane, events, listed := s.stalePane(ctx, a, id, named[id][0].Pane)
		if !listed {
			continue
		}
		if at, told := stalePaneToldAt(events, pane.LastActivity); told {
			pane.ToldAt = &at
		} else {
			s.tellStalePane(ctx, a, &pane)
		}
		panes = append(panes, pane)
	}
	return panes, true
}

// stalePane judges the job whose one idle agent sits in paneID. listed is
// false when the pane is not left without use, or when the ledger or the
// delivery journal cannot say: that job waits for the next pass.
func (s *TaskPaneSweeper) stalePane(ctx context.Context, a *App, id, paneID string) (StalePane, []Event, bool) {
	events, err := a.events(id)
	if err != nil {
		if !ledgerlessDir(a, id) {
			a.warn("stale pane of job %s not judged: %v", id, err)
		}
		return StalePane{}, nil, false
	}
	// The fold's one error is a ledger with no receipt and no task, which a
	// failed launch leaves. The job it returns is complete all the same.
	j, _ := foldJob(id, events)
	role := firstNonempty(j.SpawnRole, j.Role)
	if j.Reaped || role == "lead" {
		return StalePane{}, nil, false
	}
	recorded, spawned := stalePaneRecorded(events)
	if recorded == "" || recorded != paneID {
		return StalePane{}, nil, false
	}
	var last time.Time
	kind := ""
	for _, ev := range ledgerOrder(events) {
		if ev.Kind != StalePaneToldKind && !ev.when.Before(last) {
			last, kind = ev.when, ev.Kind
		}
	}
	if s.PaneDelivered != nil {
		at, delivered, err := s.PaneDelivered(ctx, paneID)
		if err != nil {
			a.warn("stale pane of job %s not judged: %v", id, err)
			return StalePane{}, nil, false
		}
		if delivered && at.After(last) {
			last = at
		}
	}
	now := a.Now()
	if now.Sub(last) < stalePaneAge {
		return StalePane{}, nil, false
	}
	// A job stopped on quota waits for its reset, and a day past it for the
	// resume.
	if stop, stopped := announcedQuotaStop(j); stopped && now.Sub(stop.Reset) < stalePaneAge {
		return StalePane{}, nil, false
	}
	return StalePane{
		Job: id, Task: j.Task, Owner: cmp.Or(j.Owner, stalePaneFallbackLane), Role: role, Pane: paneID,
		LastActivity: last.UTC(), LastKind: kind, Reason: stalePaneReason(j, role, spawned, s.paneKept[id]),
	}, events, true
}

// stalePaneRecorded is the pane the job's ledger records last: its
// job.spawned, else its job.pane_opened, else a failed launch's cleanup
// record. The newest claim's records come first; an earlier attempt's only
// when it wrote none. spawned reports that the pane comes from a job.spawned.
func stalePaneRecorded(events []Event) (pane string, spawned bool) {
	ordered := ledgerOrder(events)
	claim := 0
	for i, ev := range ordered {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim":
			claim = i
		}
	}
	for _, attempt := range [][]Event{ordered[claim:], ordered[:claim]} {
		var receipt, opened, cleanup string
		for _, ev := range attempt {
			id := str(ev.Payload, "pane_id")
			if id == "" {
				continue
			}
			switch ev.Kind {
			case "job.spawned":
				receipt = id
			case eventPaneOpened:
				opened = id
			case "job.cleanup_pending", "job.cleanup_refused":
				cleanup = id
			}
		}
		if pane = cmp.Or(receipt, opened, cleanup); pane != "" {
			return pane, receipt != ""
		}
	}
	return "", false
}

// stalePaneReason is why the sweep does not close the pane. kept is the reason
// this pass's sweep logged for keeping it, "" when the sweep never judged it.
func stalePaneReason(j Job, role string, spawned bool, kept string) string {
	switch {
	case kept == "" && !slices.Contains(spawnRoles, role):
		return "role not swept"
	case !spawned:
		return "failed spawn"
	case !paneSweepClosed(j) && !paneSweepReplaced(j):
		return "no end recorded"
	}
	return cmp.Or(kept, "not judged")
}

// stalePaneToldAt reports the record of a notice that already covers activity.
// A later activity time covers an earlier one: a delivery journal that pruned
// its newest row is not new idleness.
func stalePaneToldAt(events []Event, activity time.Time) (time.Time, bool) {
	for _, ev := range events {
		if ev.Kind != StalePaneToldKind {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, str(ev.Payload, "activity_at"))
		if err == nil && at.Unix() >= activity.Unix() {
			return ev.when.UTC(), true
		}
	}
	return time.Time{}, false
}

// tellStalePane sends the notice and records it, setting pane.ToldAt. An emit
// that fails, or a record that cannot be written, is tried again no sooner
// than an hour later; the event id makes a repeated emit a duplicate, which
// counts as sent.
func (s *TaskPaneSweeper) tellStalePane(ctx context.Context, a *App, pane *StalePane) {
	now := a.Now()
	if tried, ok := s.staleUntold[pane.Job]; ok && now.Sub(tried) < stalePaneRetry {
		return
	}
	if s.staleUntold == nil {
		s.staleUntold = map[string]time.Time{}
	}
	s.staleUntold[pane.Job] = now
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	task := "no task"
	if pane.Task != "" {
		task = "task " + pane.Task
	}
	text := fmt.Sprintf("[panewire] pane left without use: job %s, %s, role %s, host %s, pane %s, %d hours since the last activity, last event %s, not closed: %s. Finish the job with `panewire done`, or close it with `panewire jobs close --lane %s --job %s`",
		pane.Job, task, cmp.Or(pane.Role, "none"), host, pane.Pane, int(now.Sub(pane.LastActivity)/time.Hour), pane.LastKind, pane.Reason, pane.Owner, pane.Job)
	eventID := fmt.Sprintf("stale-pane-%s-%d", pane.Job, pane.LastActivity.Unix())
	r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", pane.Owner, "--type", "findings",
		"--event-id", eventID, "--inbox-root", filepath.Dir(a.Jobs), "--text", text)
	if err := check(r, "panewire emit"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
		a.warn("stale pane notice of job %s not sent: %v", pane.Job, err)
		return
	}
	if err := a.event(ctx, pane.Job, StalePaneToldKind, map[string]any{"activity_at": pane.LastActivity.Format(time.RFC3339Nano), "event_id": eventID}); err != nil {
		a.warn("stale pane notice of job %s not recorded: %v", pane.Job, err)
		return
	}
	delete(s.staleUntold, pane.Job)
	at := now.UTC()
	pane.ToldAt = &at
}
