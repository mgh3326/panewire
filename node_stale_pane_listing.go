package panewire

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The node's list of panes left without use (hk 11660, docs/pane-sweep.md
// "Panes left without use"). After a local pane sweep pass that took the list,
// the node writes it to the hk document ops/stale-panes/<machine>, with none
// of the pass's locks held.

// stalePaneListingEvery is how long after its last successful write the node
// writes an unchanged list again, so a recent time says the step runs.
const stalePaneListingEvery = 24 * time.Hour

// stalePaneListingTimeout bounds one list write.
const stalePaneListingTimeout = 30 * time.Second

// stalePaneListingWriter is the node's list write state. Only the pane sweep
// loop touches it. put is nil in production, where fleet.PutHKDocument writes;
// a test sets it.
type stalePaneListingWriter struct {
	// last is the time of the last successful write, zero before the first;
	// written is the rows it held.
	last    time.Time
	written string
	// failing is whether the current failure streak has logged its WARN.
	failing bool
	put     func(ctx context.Context, key, kind, job, body string) error
}

// writeStalePaneListing writes the list when its rows differ from the last
// written ones, or 24 h have passed since that write, on the node's clock. A
// failed write logs one WARN per failure streak and moves nothing, so the next
// pass tries again.
func (client *HubClient) writeStalePaneListing(ctx context.Context, panes []fleet.StalePane) {
	w := &client.stalePaneListing
	machine := client.machineID
	if machine == "" {
		return
	}
	rows, err := json.Marshal(panes)
	if err != nil {
		slog.Warn("stale pane list not written", "reason", "encode-failed")
		return
	}
	now := client.nowUTC()
	if !w.last.IsZero() && string(rows) == w.written && now.Sub(w.last) < stalePaneListingEvery {
		return
	}
	body, err := fleet.StalePaneListingBody(panes, machine, now)
	if err != nil {
		slog.Warn("stale pane list not written", "reason", "encode-failed")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, stalePaneListingTimeout)
	defer cancel()
	put := w.put
	if put == nil {
		put = fleet.PutHKDocument
	}
	if err := put(ctx, fleet.StalePaneListingKey(machine), jobDirListingKind, "", string(body)); err != nil {
		if !w.failing {
			slog.Warn("stale pane list write failed", "reason", fleet.HKReadErrorKind(err))
		}
		w.failing = true
		return
	}
	w.last, w.written, w.failing = now, string(rows), false
}
