package fleet

import (
	"context"
	"slices"
	"time"
)

// continuedIdle is one candidate's unbroken idle observation under its exact
// recorded name. Only a pass's own listing starts it; every agent listing the
// pass makes, for whatever reason, can break it.
type continuedIdle struct {
	pane, name, tab string
	since           time.Time
}

type agentListingWatchKey struct{}

// agentListingWatch hears every agent listing of one herdr session made under
// its context.
type agentListingWatch struct {
	session string
	observe func([]Agent, error)
}

func (s *TaskPaneSweeper) watchContinuedIdle(ctx context.Context, a *App) context.Context {
	// The node reuses this sweeper across apps. Pane ids are local to
	// a herdr session, so a different route needs its own observations.
	session := a.herdrSession()
	if s.continuedHerdr != session {
		clear(s.continuedIdle)
		s.continuedHerdr = session
	}
	watch := agentListingWatch{session: session, observe: s.interruptContinuedIdle}
	return context.WithValue(ctx, agentListingWatchKey{}, watch)
}

func (s *TaskPaneSweeper) interruptContinuedIdle(agents []Agent, err error) {
	if err != nil {
		clear(s.continuedIdle)
		return
	}
	for key, idle := range s.continuedIdle {
		if !idle.matches(agents) {
			delete(s.continuedIdle, key)
		}
	}
}

func (s *TaskPaneSweeper) startContinuedIdle(candidates []Job, agents []Agent, now time.Time) {
	next := make(map[string]continuedIdle, len(candidates))
	for _, j := range candidates {
		key := paneSweepKey(j)
		idle := continuedIdle{pane: j.Pane, name: j.Label, tab: j.Tab, since: now}
		if !idle.matches(agents) {
			continue
		}
		if prev, ok := s.continuedIdle[key]; ok && prev.name == j.Label && prev.tab == j.Tab {
			idle.since = prev.since
		}
		next[key] = idle
	}
	s.continuedIdle = next
}

func (idle continuedIdle) matches(agents []Agent) bool {
	ag, ok := paneAgentRow(agents, idle.pane)
	return ok && ag.Name == idle.name && ag.Tab == idle.tab && slices.Contains(paneSweepIdleStatus, ag.Status)
}

// continuedIdleHour reports a full unbroken hour. A kept pane's hour counts
// from its day deadline at the earliest.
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
