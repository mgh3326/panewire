package fleet

import (
	"context"
	"fmt"
	"io"
	"strings"
)

// ReconcileNodeLane uses the same registration and event ledger as landing.
func ReconcileNodeLane(ctx context.Context, jobsRoot, session, jobID, machine string) error {
	a, err := New(io.Discard, io.Discard)
	if err != nil {
		return err
	}
	a.Jobs, a.HerdrSession = jobsRoot, session
	return a.reconcileNodeLane(ctx, jobID, machine)
}

// NoticeNodeLaneUnregistered sends the job's LANE_UNREGISTERED lane event after
// the node's reconcile pass failed to register the job's lane in passes passes
// in a row. cause is the pass's last failure. A job that has ended or lost its
// pane gets no notice. A returned error means the notice was not delivered.
func NoticeNodeLaneUnregistered(ctx context.Context, jobsRoot, session, jobID, machine string, passes int, cause error) error {
	a, err := New(io.Discard, io.Discard)
	if err != nil {
		return err
	}
	a.Jobs, a.HerdrSession = jobsRoot, session
	return a.noticeNodeLaneUnregistered(ctx, jobID, machine, passes, cause)
}

func (a *App) noticeNodeLaneUnregistered(ctx context.Context, jobID, machine string, passes int, cause error) error {
	j, err := a.job(jobID)
	if err != nil {
		return err
	}
	if j.Terminal || j.Reaped || j.Pane == "" {
		return nil
	}
	reason := ""
	if cause != nil {
		reason = laneFailureReason(cause)
	}
	failure := fmt.Sprintf("hub lane registration failed on %d node passes in a row; this pane's findings are not routed", passes)
	text := laneUnregisteredText(jobID, j.Label, machine, j.Pane, j.Owner, failure, reason)
	if r := a.emitLaneUnregistered(ctx, jobID, j.Label, j.Owner, j.Pane, machine, text); r.Code != 0 {
		return fmt.Errorf("LANE_UNREGISTERED event to %s not delivered (rc=%d): %s", j.Owner, r.Code, strings.TrimSpace(r.Err))
	}
	return nil
}

func (a *App) reconcileNodeLane(ctx context.Context, jobID, machine string) error {
	j, err := a.job(jobID)
	if err != nil {
		return err
	}
	if j.Terminal || j.Reaped || j.Pane == "" || j.Receipt == nil {
		return nil
	}
	if session := str(j.Receipt, "herdr_session"); session != "" {
		a.HerdrSession = session
	}
	lane, parent := j.Label, j.Owner
	// A takeover may have moved a predecessor's row, so the lane this pane
	// holds is the one its registration recorded, not necessarily its label.
	if j.HubLane != "" {
		lane = j.HubLane
	}
	if j.Role == "builder" {
		lane, parent = j.Owner, j.Parent
	}
	if boolean(j.Receipt, "lane_deferred", false) {
		return nil
	}
	registration, err := a.registerLane(ctx, lanePutRequest{Lane: lane, Parent: parent, Pane: j.Pane, Job: jobID, Role: j.Role, Machine: machine})
	if err != nil {
		_ = a.event(ctx, jobID, "job.lane_registration_failed", map[string]any{"lane": lane, "lane_error": laneFailureReason(err)})
		return err
	}
	return a.event(ctx, jobID, "job.lane_registered", map[string]any{"hub_lane": registration.Lane, "hub_lane_machine": registration.Machine, "pane_id": j.Pane})
}
