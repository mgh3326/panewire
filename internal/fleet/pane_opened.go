package fleet

import (
	"context"
)

// eventPaneOpened is the first local record of the pane a spawn opened:
// written right after tab create answers with the pane id, before anything
// runs in the pane. A node restarted between the create and job.spawned can
// then prove from its own records which pane the spawn opened, and close it
// when the brief was never typed (hk 9755).
const eventPaneOpened = "job.pane_opened"

// eventBriefSubmitting is written right before the first call that can type
// the brief. Present, it tells the restart settle the brief may be running,
// so the pane is never closed; absent while job.pane_opened names the pane,
// nothing was typed and the pane is the spawn's own idle shell or harness.
const eventBriefSubmitting = "job.brief_submitting"

// spawnPaneRecord is the shared payload of the two spawn-cutoff records: the
// pane and tab the create returned, the workspace, session, label, harness
// kind and cwd the restart settle's own-pane proof compares, and the hub
// request the execution answers (the value job.spawned carries, hk 5829), so
// a record of another attempt never counts.
func (a *App) spawnPaneRecord(ctx context.Context, s Spawn, seat Seat, pane, tab string) map[string]any {
	payload := map[string]any{
		"pane_id": pane, "tab_id": tab, "workspace": s.Workspace, "herdr_session": a.herdrSession(),
		"label": s.Label, "kind": seat.Kind, "cwd": s.CWD,
	}
	if id := spawnNodeRequestID(ctx); id != "" {
		payload["node_request_id"] = id
	}
	return payload
}

// recordPaneOpened writes the job.pane_opened record.
func (a *App) recordPaneOpened(ctx context.Context, s Spawn, seat Seat, pane, tab string) error {
	return a.event(ctx, s.Job, eventPaneOpened, a.spawnPaneRecord(ctx, s, seat, pane, tab))
}

// recordBriefSubmitting writes the job.brief_submitting record with the same
// request binding. It must be written before anything can be typed: a write
// that fails refuses the submission, so no pane is ever handed a brief its
// records cannot account for.
func (a *App) recordBriefSubmitting(ctx context.Context, s Spawn, seat Seat, pane, tab string) error {
	return a.event(ctx, s.Job, eventBriefSubmitting, a.spawnPaneRecord(ctx, s, seat, pane, tab))
}
