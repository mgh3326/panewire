package fleet

import (
	"context"
	"path/filepath"
	"time"
)

const FailedSpawnCloseSettle = 2 * time.Second

// FailedSpawnUnconfirmed is the closed phrase of the refusal a failed spawn's
// cleanup gives when the pane is not provably the one it launched. The hub
// matches it in a landing refusal to re-check the pane (hub_spawn_async.go).
const FailedSpawnUnconfirmed = "pane identity or status is unconfirmed"

// A deadline can expire after the harness starts working. Preserve an unknown
// or working pane and its leases; timeout alone never authorizes closing it.
func (a *App) closeFailedSpawn(ctx context.Context, s Spawn, pane, kind string) error {
	err := a.closeFailedSpawnPane(ctx, s, pane, kind)
	if err == nil && s.registeredLane != nil {
		// The pane is closed, so its lane row routes to nothing. A failure
		// leaves the row for the hub's release of rows whose panes are gone.
		if e := a.removeLane(ctx, *s.registeredLane); e != nil {
			a.warn("lane retained: %v", e)
		}
	}
	if err != nil {
		a.recordCleanupRefused(ctx, s, pane, kind, err)
	}
	return err
}

// recordCleanupRefused writes the receipt for a pane the cleanup kept open; the
// pane stays open and the receipt lets reap tools find it by id.
func (a *App) recordCleanupRefused(ctx context.Context, s Spawn, pane, kind string, err error) {
	if e := a.event(ctx, s.Job, "job.cleanup_refused", map[string]any{"pane_id": pane, "label": s.Label, "kind": kind, "reason": err.Error()}); e != nil {
		a.warn("cleanup receipt for pane %s failed: %v", pane, e)
	}
}

// createdTabID is the tab id in herdr's tab create answer, which nests the tab
// as result.tab.tab_id beside result.root_pane (the flat tab_id key is absent
// there, so reading it gave "" for every create). Empty when the answer has no
// tab object.
func createdTabID(created map[string]any) string {
	tab, _ := created["tab"].(map[string]any)
	return str(tab, "tab_id")
}

// closeUnstartedSpawn closes the tab a launch created before any harness
// started. Such a pane has no agent record, so closeFailedSpawn cannot prove it;
// the tab is closed by the id the create returned, and only after
// unstartedSpawnPane proves the pane is still the one that create made.
func (a *App) closeUnstartedSpawn(ctx context.Context, s Spawn, tab, pane, kind string) error {
	err := a.unstartedSpawnPane(ctx, s, tab, pane)
	if err == nil {
		err = a.closeCreatedWorkspace(ctx, &createdWorkspace{workspace: s.Workspace, tab: tab, rootPane: pane})
	}
	if err != nil {
		a.recordCleanupRefused(ctx, s, pane, kind, err)
	}
	return err
}

// unstartedSpawnPane proves a pane a failed launch created before its harness
// started is still that bare shell: exactly one pane carries the id, it is in
// the tab the create returned with the cwd the create gave it, that tab still
// carries the create's label, and no agent runs in the pane. The label is read
// from the tab because herdr leaves a bare shell's pane row unlabelled. Anything
// else may belong to someone else, so it is refused.
func (a *App) unstartedSpawnPane(ctx context.Context, s Spawn, tab, pane string) error {
	if tab == "" {
		return fail(exitStateConflict, "failed spawn names no tab; inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return err
	}
	for _, agent := range agents {
		if agent.Pane == pane {
			return fail(exitStateConflict, "failed spawn pane runs an agent; inspect panewire find %s on the executing host before cleanup", s.Label)
		}
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return err
	}
	matches := 0
	var matched Pane
	for _, p := range panes {
		if p.Pane == pane {
			matches++
			matched = p
		}
	}
	if matches != 1 || matched.Tab != tab || matched.CWD == "" || filepath.Clean(matched.CWD) != filepath.Clean(s.CWD) {
		return fail(exitStateConflict, "failed spawn pane is not provably the launch's own shell (tab or cwd changed); inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	// herdr puts the create's --label on the tab, not on a bare shell's pane
	// row (herdr 0.9.5: pane rows carry no label until an agent runs there).
	tabs, err := a.tabs(ctx)
	if err != nil {
		return err
	}
	labelled := 0
	for _, t := range tabs {
		if t.ID == tab {
			labelled++
			if t.Label != s.Label {
				return fail(exitStateConflict, "failed spawn tab changed label; inspect panewire find %s on the executing host before cleanup", s.Label)
			}
		}
	}
	if labelled != 1 {
		return fail(exitStateConflict, "failed spawn tab is not provably the launch's own; inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	return nil
}

func (a *App) closeFailedSpawnPane(ctx context.Context, s Spawn, pane, kind string) error {
	first, err := a.failedSpawnPane(ctx, s, pane, kind)
	if err != nil {
		return err
	}
	if err = a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
		return err
	}
	second, err := a.failedSpawnPane(ctx, s, pane, kind)
	if err != nil {
		return err
	}
	if *first.StateChangeSeq != *second.StateChangeSeq {
		return fail(exitStateConflict, "failed spawn pane changed during settle; inspect panewire find %s before cleanup", s.Label)
	}
	return a.must(ctx, "herdr", "pane", "close", pane)
}

func (a *App) failedSpawnPane(ctx context.Context, s Spawn, pane, kind string) (Agent, error) {
	agents, err := a.agents(ctx)
	if err != nil {
		return Agent{}, err
	}
	matches := 0
	var matched Agent
	for _, agent := range agents {
		if agent.Pane != pane {
			continue
		}
		matches++
		if agent.Name != s.Label || agent.Kind != kind || agent.CWD == "" || filepath.Clean(agent.CWD) != filepath.Clean(s.CWD) || agent.Focused || agent.StateChangeSeq == nil || (agent.Status != "idle" && agent.Status != "done") {
			return Agent{}, fail(exitStateConflict, "failed spawn %s; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
		}
		matched = agent
	}
	if matches == 0 {
		return Agent{}, fail(exitStateConflict, "failed spawn pane has no agent identity; inspect panewire find %s before cleanup", s.Label)
	}
	if matches != 1 {
		return Agent{}, fail(exitStateConflict, "duplicate pane identity; inspect the executing node before cleanup")
	}
	return matched, nil
}
