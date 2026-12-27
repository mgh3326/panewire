package fleet

import (
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

// herdr advances the pane's sequence on every status change, even if work
// starts and finishes between passes. Pane ids and sequences are server-local.
type continuedRow struct {
	herdr, pane, name, tab, session string
	seq                             int64
}

type continuedIdle struct {
	row   continuedRow
	since time.Time
}

func continuedPaneRow(route string, j Job, ag Agent) (continuedRow, bool) {
	if ag.Pane != j.Pane || ag.Name != j.Label || j.Tab == "" || ag.Tab != j.Tab ||
		!slices.Contains(paneSweepIdleStatus, ag.Status) || ag.StateChangeSeq == nil || *ag.StateChangeSeq == 0 {
		return continuedRow{}, false
	}
	session := agentSessionID(ag)
	if strings.TrimSpace(session) == "" {
		return continuedRow{}, false
	}
	return continuedRow{herdr: route, pane: ag.Pane, name: ag.Name, tab: ag.Tab, session: session, seq: *ag.StateChangeSeq}, true
}

// Only the pass's own listing starts an hour. Rebuilding the map drops jobs
// that left the candidate set and rows that no longer qualify.
func (s *TaskPaneSweeper) observeContinuedIdle(route string, candidates []Job, agents []Agent, now time.Time) {
	next := make(map[string]continuedIdle, len(candidates))
	for _, j := range candidates {
		ag, ok := paneAgentRow(agents, j.Pane)
		if !ok {
			continue
		}
		row, ok := continuedPaneRow(route, j, ag)
		if !ok {
			continue
		}
		key := paneSweepKey(j)
		idle := s.continuedIdle[key]
		if idle.row != row {
			idle = continuedIdle{row: row, since: now}
		}
		next[key] = idle
	}
	s.continuedIdle = next
}

// A kept pane cannot earn any of its hour before its day deadline.
func (s *TaskPaneSweeper) continuedIdleHour(j Job, now time.Time) bool {
	idle, ok := s.continuedIdle[paneSweepKey(j)]
	if !ok {
		return false
	}
	since := idle.since
	if j.Keep {
		if due := s.paneSweepEndAt(j, now).Add(paneSweepKeepAge); due.After(since) {
			since = due
		}
	}
	return now.Sub(since) >= time.Hour
}

// Only closePane and its stale alarm accept a copied conversation. Other
// callers still require paneOwnershipProof. See docs/pane-sweep.md#ownership-proof.
func (s *TaskPaneSweeper) closeOwnershipProof(a *App, j Job, agents []Agent, now time.Time, requireContinued bool) string {
	reason := paneOwnershipProof(j, agents)
	// A close that borrowed the idle hour must prove that same copy on
	// both locked reads. Even the original session may now be working.
	if requireContinued && reason != "session_mismatch" {
		return "session_mismatch"
	}
	if reason != "session_mismatch" {
		return reason
	}
	route := a.herdrSession()
	if recorded := str(j.Receipt, "herdr_session"); recorded != "" && recorded != route {
		return reason
	}
	ag, _ := paneAgentRow(agents, j.Pane) // session_mismatch found this pane
	row, ok := continuedPaneRow(route, j, ag)
	idle := s.continuedIdle[paneSweepKey(j)]
	if !ok || row != idle.row {
		return reason
	}
	harness, _ := j.Receipt["harness_session"].(map[string]any)
	if !s.continuedIdleHour(j, now) || ag.CWD == "" || ag.CWD != str(j.Receipt, "cwd") ||
		ag.Kind == "" || ag.Kind != str(harness, "kind") || !a.continuedSessionFree(j, row) {
		return reason
	}
	return ""
}

// Read the newest receipts again on every proof, including under the end
// lock. A spawn may have taken the session while the screen was being saved.
func (a *App) continuedSessionFree(j Job, row continuedRow) bool {
	entries, err := os.ReadDir(a.Jobs)
	if err != nil {
		return false
	}
	spawned := continuedClaimTime(j)
	if spawned.IsZero() {
		return false
	}
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !validID(id) || id == j.ID {
			continue
		}
		// Placement-only and taskless ledgers can prove a claim even
		// when foldJob fails. Check ownership across the read as a.job does.
		before, err := jobowner.Epoch(a.Jobs, id)
		if err != nil {
			return false
		}
		events, readErr := a.events(id)
		if a.afterPaneClaimRead != nil {
			a.afterPaneClaimRead(id)
		}
		after, err := jobowner.Epoch(a.Jobs, id)
		if err != nil || before != after {
			return false
		}
		if readErr != nil {
			if os.IsNotExist(readErr) && ledgerlessDir(a, id) {
				continue
			}
			return false
		}
		if len(events) == 0 || competingPaneClaim(events, row, spawned) {
			return false
		}
	}
	return true
}

// Match foldJob in ledger order. A late done only publishes the earlier
// delivery. It cannot take the pane back from a job launched in between.
func continuedClaimTime(j Job) time.Time {
	events := sequenceGroups(j.Events)
	for i, ev := range slices.Backward(events) {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim", "job.duplicate_override", "job.placement",
			eventPaneOpened, eventBriefSubmitting, eventBriefSent:
			// A new attempt can own the pane before publishing its spawn.
			// Even verified cleanup cannot restore the previous receipt.
			return time.Time{}
		case "job.spawned":
			if str(ev.Payload, "adopted_from") == "" {
				return ev.when
			}
			sent, ended := pendingBriefSent(events[:i])
			if !ended || !reflect.DeepEqual(adoptedBriefPayload(sent.Payload), ev.Payload) {
				return time.Time{}
			}
			return eventTime(sent.CreatedAt, sent.TS)
		}
	}
	return time.Time{}
}

// Carry the time boundary forward in ledger order even across a clock
// rollback. Conversation ids are global. Pane ids are local to a herdr route.
func competingPaneClaim(events []Event, row continuedRow, spawned time.Time) bool {
	var receipt map[string]any
	var reached bool
	// A retry only releases its own attempt. It cannot clear a previous
	// cleanup_pending, even when both attempts opened this same pane.
	var prior, current bool
	for _, ev := range sequenceGroups(events) {
		reached = reached || !ev.when.Before(spawned)
		pane := str(ev.Payload, "pane_id")
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim", "job.duplicate_override", "job.placement":
			prior, current = prior || current, false
		case eventPaneOpened, eventBriefSubmitting, eventBriefSent, "job.spawned":
			if ev.Kind == "job.spawned" {
				receipt = ev.Payload
			}
			if pane != row.pane {
				if ev.Kind == "job.spawned" && pane != "" {
					prior, current = false, false
				}
				continue
			}
			if route := str(ev.Payload, "herdr_session"); route != "" && route != row.herdr {
				continue
			}
			if reached {
				return true
			}
			if label := str(ev.Payload, "label"); label == "" || label == row.name {
				current = true
			}
		case "job.spawn_retryable":
			// Written only after the cleanup proved this attempt's pane closed.
			current = false
		case "job.reaped":
			if pane == "" || pane == row.pane {
				prior, current = false, false
			}
		}
	}
	if prior || current || paneRecordedSession(Job{Receipt: receipt}) == row.session {
		return true
	}
	pending, _ := pendingBriefSent(events)
	return paneRecordedSession(Job{Receipt: pending.Payload}) == row.session
}
