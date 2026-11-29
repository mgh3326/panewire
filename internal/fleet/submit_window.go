package fleet

import (
	"context"
	"errors"
	"time"
)

// submitBudgetSource names what the node budget is on each path that carries
// one (docs/config.md, hub_wait): a submitted spawn's attempt deadline, or the
// hub_wait of a via = "hub" host. A direct local spawn runs on a context with
// no deadline, so the refusals that name the budget cannot fire there.
const submitBudgetSource = `the attempt deadline of a submitted spawn (deadline_seconds) or hub_wait on a via = "hub" host`

// submitFloor is the least time the node keeps for confirming a brief after
// sending it: one submit-key retry period (the host's brief_submit_retry_ms)
// plus one wait slice, so a pane that starts its turn late still gets the
// Return retry and a confirmation read, bounded by the host's own
// brief_submit_timeout_ms. The node's budget (submitBudgetSource) is split
// into the steps before the brief (fetch, checkout, launch), this window and
// the briefSubmitReserve for capture and cleanup. The steps before the brief
// may not take the window (hk 5174).
func (a *App) submitFloor() time.Duration {
	timeout, retry := a.briefSubmitWindow()
	return min(retry+briefSubmitWaitSlice, timeout)
}

// submitBudgetLeft is the time the node budget still allows for the submit
// window, after the reserve. bounded is false when ctx has no deadline.
func (a *App) submitBudgetLeft(ctx context.Context) (left time.Duration, bounded bool) {
	until, ok := ctx.Deadline()
	if !ok {
		return 0, false
	}
	return time.Until(until) - briefSubmitReserve, true
}

// requireSubmitWindow refuses, before the brief is sent, a node budget that can
// no longer hold the submit window. The refusal is exitConfig, not 76: nothing
// was submitted, so there is no unconfirmed brief to explain.
func (a *App) requireSubmitWindow(ctx context.Context) error {
	if left, bounded := a.submitBudgetLeft(ctx); bounded && left < a.submitFloor() {
		return fail(exitConfig, "SUBMIT_WINDOW_UNAVAILABLE: %ds of the node budget remain for the brief after the %ds reserve, below the %ds submit window; brief withheld; the node budget is "+submitBudgetSource, int(max(left, 0)/time.Second), int(briefSubmitReserve/time.Second), int(a.submitFloor()/time.Second))
	}
	return nil
}

// reserveSubmitWindow bounds the launch steps so they cannot spend the submit
// window. The returned context ends the launch where the window (and the
// reserve) begin; the caller keeps ctx for everything after. When the budget is
// already too short it refuses before any pane exists.
func (a *App) reserveSubmitWindow(ctx context.Context) (context.Context, context.CancelFunc, error) {
	until, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}, nil
	}
	launchBy := until.Add(-briefSubmitReserve - a.submitFloor())
	if time.Until(launchBy) <= 0 {
		return nil, nil, fail(exitConfig, "SUBMIT_WINDOW_UNAVAILABLE: the node budget has %ds left, less than the %ds reserve plus the %ds submit window; nothing launched; the node budget is "+submitBudgetSource, int(max(time.Until(until), 0)/time.Second), int(briefSubmitReserve/time.Second), int(a.submitFloor()/time.Second))
	}
	launch, cancel := context.WithDeadline(ctx, launchBy)
	return launch, cancel, nil
}

// launchBudgetSpent turns a launch failure into the refusal that names the
// cause when the reserved launch deadline, not the node budget, ended it.
func (a *App) launchBudgetSpent(launch, node context.Context, e error) error {
	// A shell that never proved ready keeps its own classification when the
	// reserved launch deadline ended the wait (hk 7307). When the node budget
	// ended it, the wait's own error is returned, as before the shell check.
	var fault *shellStartErr
	if errors.As(e, &fault) {
		if node.Err() != nil && fault.cause != nil {
			return fault.cause
		}
		return e
	}
	if e != nil && launch.Err() != nil && node.Err() == nil {
		return fail(exitConfig, "SUBMIT_WINDOW_UNAVAILABLE: launch used the node budget up to the %ds submit window and the %ds reserve; no brief was sent; the node budget is "+submitBudgetSource+" (launch error: %v)", int(a.submitFloor()/time.Second), int(briefSubmitReserve/time.Second), e)
	}
	return e
}

// launchCutoff refuses a launch step the reserved launch deadline has already
// passed, while the node budget is still live: the brief is unsent and the
// window is intact, so the spawn stops with the named refusal.
func (a *App) launchCutoff(launch, node context.Context, where string) error {
	if launch.Err() != nil && node.Err() == nil {
		return fail(exitConfig, "SUBMIT_WINDOW_UNAVAILABLE: the launch cutoff passed %s; no brief was sent; the node budget is "+submitBudgetSource, where)
	}
	return nil
}
