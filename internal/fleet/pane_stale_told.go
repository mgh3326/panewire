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
	for _, job := range stalePaneJobs(a, entries, named) {
		pane, j, listed := s.stalePane(ctx, a, job, named)
		if !listed {
			continue
		}
		if at, told := stalePaneToldAt(j.Events, pane.LastActivity); !told {
			s.tellStalePane(ctx, a, &pane, j, false)
		} else {
			pane.ToldAt = &at
			// A notice that named no close time warned of none, so a job
			// the silent rule has come to cover is told once more.
			if _, _, warned := paneSweepWarning(j.Events, pane.LastActivity); !warned {
				s.tellStalePane(ctx, a, &pane, j, true)
			}
		}
		panes = append(panes, pane)
	}
	return panes, true
}

// stalePaneIdleRow is the one agent of name, when it is not working.
func stalePaneIdleRow(named map[string][]Agent, name string) (Agent, bool) {
	rows := named[name]
	if len(rows) != 1 || !slices.Contains(paneSweepIdleStatus, rows[0].Status) {
		return Agent{}, false
	}
	return rows[0], true
}

// staleJob is one job folder whose ledger names a pane.
type staleJob struct {
	id     string
	events []Event
	rec    staleRecord
}

// stalePaneJobs is the jobs that may hold their recorded pane, in job order
// (ReadDir is sorted by name). Labels and pane ids are used again, unlike job
// ids: of the jobs whose records name one agent in one pane, only the one with
// the newest record has it, whether or not it is listed itself.
func stalePaneJobs(a *App, entries []os.DirEntry, named map[string][]Agent) []staleJob {
	var jobs []staleJob
	newest := map[[2]string]time.Time{}
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !validID(id) {
			continue
		}
		events, err := a.events(id)
		if err != nil {
			// Only the ledger names the label, so the warning is for the job
			// whose id an idle agent carries.
			if _, idle := stalePaneIdleRow(named, id); idle && !ledgerlessDir(a, id) {
				a.warn("stale pane of job %s not judged: %v", id, err)
			}
			continue
		}
		rec := stalePaneRecorded(events)
		if rec.pane == "" {
			continue
		}
		rec.label = cmp.Or(rec.label, id)
		if key := [2]string{rec.pane, rec.label}; rec.at.After(newest[key]) {
			newest[key] = rec.at
		}
		jobs = append(jobs, staleJob{id, events, rec})
	}
	return slices.DeleteFunc(jobs, func(job staleJob) bool {
		return job.rec.at.Before(newest[[2]string{job.rec.pane, job.rec.label}])
	})
}

// stalePane judges one job against herdr's agents by name. listed is false when
// the pane is not left without use, or when the delivery journal cannot say:
// that job waits for the next pass.
func (s *TaskPaneSweeper) stalePane(ctx context.Context, a *App, job staleJob, named map[string][]Agent) (StalePane, Job, bool) {
	id, events, paneID := job.id, job.events, job.rec.pane
	// The fold's one error is a ledger with no claim, receipt or task. The job
	// it returns is complete all the same.
	j, _ := foldJob(id, events)
	role := firstNonempty(j.SpawnRole, j.Role)
	if j.Reaped || role == "lead" {
		return StalePane{}, Job{}, false
	}
	row, idle := stalePaneIdleRow(named, job.rec.label)
	// Another tab is another pane under a used id, as the sweep judges it
	// (paneSweepMatches).
	if !idle || row.Pane != paneID || job.rec.tab != "" && row.Tab != job.rec.tab {
		return StalePane{}, Job{}, false
	}
	last, kind := paneLedgerActivity(events)
	if s.PaneDelivered != nil {
		at, delivered, err := s.PaneDelivered(ctx, paneID)
		if err != nil {
			a.warn("stale pane of job %s not judged: %v", id, err)
			return StalePane{}, Job{}, false
		}
		if delivered && at.After(last) {
			last = at
		}
	}
	now := a.Now()
	if now.Sub(last) < stalePaneAge {
		return StalePane{}, Job{}, false
	}
	// A job stopped on quota waits for its reset, and a day past it for the
	// resume.
	if stop, stopped := announcedQuotaStop(j); stopped && now.Sub(stop.Reset) < stalePaneAge {
		return StalePane{}, Job{}, false
	}
	return StalePane{
		Job: id, Task: j.Task, Owner: cmp.Or(j.Owner, stalePaneFallbackLane), Role: role, Pane: paneID,
		LastActivity: last.UTC(), LastKind: kind, Reason: stalePaneReason(j, role, job.rec.spawned, s.paneKept[id], s.paneLost[id]),
	}, j, true
}

// paneLedgerActivity is the time and kind of the newest ledger event that shows
// the job in use: any but the node's own stale-pane notice and close intent.
func paneLedgerActivity(events []Event) (last time.Time, kind string) {
	for _, ev := range ledgerOrder(events) {
		if ev.Kind != StalePaneToldKind && ev.Kind != paneSweepEndIntentKind && !ev.when.Before(last) {
			last, kind = ev.when, ev.Kind
		}
	}
	return last, kind
}

// staleRecord is where a job's ledger puts its pane.
type staleRecord struct {
	// tab and label are "" when the records name none.
	pane, tab, label string
	// at is the time of the record that names the pane.
	at time.Time
	// spawned reports that the pane comes from a job.spawned.
	spawned bool
}

// stalePaneRecorded is the pane the job's ledger records last: its
// job.spawned, else its job.pane_opened, else a failed launch's cleanup
// record. The newest claim's records come first; an earlier attempt's only
// when it wrote none. The label is the name those records give the pane's
// agent, else that attempt's claim's.
func stalePaneRecorded(events []Event) staleRecord {
	ordered := ledgerOrder(events)
	claim := 0
	for i, ev := range ordered {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim":
			claim = i
		}
	}
	for _, attempt := range [][]Event{ordered[claim:], ordered[:claim]} {
		var receipt, opened, cleanup staleRecord
		claimed := ""
		for _, ev := range attempt {
			name := cmp.Or(str(ev.Payload, "label"), str(ev.Payload, "agent_label"))
			switch ev.Kind {
			case "job.claim", "job.claimed", "job.reclaim":
				claimed = name
			}
			id := str(ev.Payload, "pane_id")
			if id == "" {
				continue
			}
			rec := staleRecord{pane: id, tab: str(ev.Payload, "tab_id"), label: name, at: ev.when}
			switch ev.Kind {
			case "job.spawned":
				rec.spawned = true
				receipt = rec
			case eventPaneOpened:
				opened = rec
			case "job.cleanup_pending", "job.cleanup_refused":
				// A job.cleanup_pending names no label.
				rec.label = cmp.Or(name, cleanup.label)
				cleanup = rec
			}
		}
		for _, found := range []staleRecord{receipt, opened, cleanup} {
			if found.pane != "" {
				found.label = cmp.Or(found.label, claimed)
				return found
			}
		}
	}
	return staleRecord{}
}

// stalePaneReason is why the sweep does not close the pane. kept is the reason
// this pass's sweep logged for keeping it, "" when the sweep never judged it,
// and lost the reason of a job.lost its task still names the job after.
func stalePaneReason(j Job, role string, spawned bool, kept, lost string) string {
	if spawned {
		// A spawn record's older role name, such as worker, is the role the
		// sweep folds it to.
		role = paneSweepRole(j)
	}
	ended := paneSweepClosed(j) || paneSweepReplaced(j)
	switch {
	// Of another role the sweep takes only an ended job, and no --keep one.
	case kept == "" && !slices.Contains(spawnRoles, role) && (!ended || j.Keep):
		return "role not swept"
	case !spawned:
		return "failed spawn"
	case !ended && lost != "":
		return stalePaneLostPrefix + lost
	case !ended:
		return stalePaneNoEnd
	}
	return cmp.Or(kept, "not judged")
}

const (
	stalePaneNoEnd      = "no end recorded"
	stalePaneLostPrefix = "lost: "
)

// stalePaneAdvice is what the notice says to do. `jobs close` refuses a job
// that names no owner lane or is --keep, and a job with an end record is not
// finished again, except one whose job.lost left its task with it. For a job
// the sweep still closes once its task moves on, the notice says so.
func stalePaneAdvice(j Job, reason string) string {
	closing := fmt.Sprintf("it with `panewire jobs close --lane %s --job %s`", j.Owner, j.ID)
	refused := ""
	switch {
	case j.Owner == "":
		refused = "no owner lane"
	case j.Keep:
		refused = "--keep"
	}
	if refused != "" {
		closing = fmt.Sprintf("the pane by hand on that host, because `jobs close` refuses it: %s", refused)
	}
	switch {
	case reason == stalePaneNoEnd || strings.HasPrefix(reason, stalePaneLostPrefix):
		advice := "Finish it with `panewire done`, or "
		if refused != "" {
			advice += "close " + closing
		} else {
			advice += fmt.Sprintf("give it up with `panewire jobs close --lane %s --job %s`", j.Owner, j.ID)
		}
		// Only an implementer is closed for its task, and no --keep one for a
		// takeover (pane_sweep_taken_over.go).
		if paneSweepTaskRole(j) && !j.Keep && (j.Task != "" || j.Inherited != "") {
			advice += "; when its task ends or another job takes the task, the sweep closes the pane itself"
		}
		return advice
	case j.Terminal:
		return "Close " + closing
	}
	return "Finish the job with `panewire done`, or close " + closing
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
// counts as sent. A notice that names a silent close has its own id, so its
// record stands only for a message that named one. closeOnly sends nothing but
// such a notice, and only when hk showed that the rule covers the job.
func (s *TaskPaneSweeper) tellStalePane(ctx context.Context, a *App, pane *StalePane, j Job, closeOnly bool) {
	now := a.Now()
	if tried, ok := s.staleUntold[pane.Job]; ok && now.Sub(tried) < stalePaneRetry {
		return
	}
	warning, closeAt, unread := s.silentCloseWarning(ctx, a, pane.Job, pane.LastActivity, now)
	if closeOnly && (warning == "" || unread) {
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
	text := fmt.Sprintf("[panewire] pane left without use: job %s, %s, role %s, host %s, pane %s, %d hours since the last activity, last event %s, not closed: %s. %s",
		pane.Job, task, cmp.Or(pane.Role, "none"), host, pane.Pane, int(now.Sub(pane.LastActivity)/time.Hour), pane.LastKind, pane.Reason, stalePaneAdvice(j, pane.Reason)) + warning
	eventID := fmt.Sprintf("stale-pane-%s-%d", pane.Job, pane.LastActivity.Unix())
	record := map[string]any{"activity_at": pane.LastActivity.Format(time.RFC3339Nano)}
	if warning != "" {
		eventID += "-close"
		record[stalePaneCloseKey] = closeAt.Format(time.RFC3339)
	}
	record["event_id"] = eventID
	r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", pane.Owner, "--type", "findings",
		"--event-id", eventID, "--inbox-root", filepath.Dir(a.Jobs), "--text", text)
	if err := check(r, "panewire emit"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
		a.warn("stale pane notice of job %s not sent: %v", pane.Job, err)
		return
	}
	if err := a.event(ctx, pane.Job, StalePaneToldKind, record); err != nil {
		a.warn("stale pane notice of job %s not recorded: %v", pane.Job, err)
		return
	}
	delete(s.staleUntold, pane.Job)
	if pane.ToldAt == nil {
		at := now.UTC()
		pane.ToldAt = &at
	}
}
