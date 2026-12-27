package fleet

import (
	"os"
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

// Recheck the ledgers on every proof, including under the end lock.
// Another launch can claim the pane before its spawn receipt is published.
func (a *App) continuedSessionFree(j Job, row continuedRow) bool {
	if !continuedSpawnCurrent(j) {
		return false
	}
	entries, err := os.ReadDir(a.Jobs)
	if err != nil {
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
		if len(events) == 0 || competingPaneClaim(events, row) {
			return false
		}
	}
	return true
}

// A new attempt can own the pane before publishing a receipt. Cleanup
// cannot restore the previous receipt. Match foldJob in ledger order.
func continuedSpawnCurrent(j Job) bool {
	for _, ev := range slices.Backward(sequenceGroups(j.Events)) {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim", "job.duplicate_override", "job.placement",
			eventPaneOpened, eventBriefSubmitting, eventBriefSent:
			return false
		case "job.spawned":
			return true
		}
	}
	return false
}

// Pane ids are local to a herdr route. Conversation ids apply across routes.
// No later event proves that a previous launch gave up this pane or copy.
func competingPaneClaim(events []Event, row continuedRow) bool {
	for _, ev := range events {
		switch ev.Kind {
		case eventPaneOpened, eventBriefSubmitting, eventBriefSent, "job.spawned":
			if paneRecordedSession(Job{Receipt: ev.Payload}) == row.session {
				return true
			}
			// Flat launch records have no payload to rule out this pane.
			pane := str(ev.Payload, "pane_id")
			if pane == "" {
				return true
			}
			route := str(ev.Payload, "herdr_session")
			if pane == row.pane && (route == "" || route == row.herdr) {
				return true
			}
		}
	}
	return false
}
