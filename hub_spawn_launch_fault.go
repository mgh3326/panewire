package panewire

import (
	"context"
	"fmt"
	"strings"
)

// spawnLaunchFaultReason returns the stable fault code for a launch-stage host
// fault. The screen detail stays in the event tail, not the episode key.
func spawnLaunchFaultReason(result hubSpawnResult) (string, bool) {
	if result.RC == 0 || result.Stage != "launch" {
		return "", false
	}
	reason := spawnResultReason(result)
	code, detail, _ := strings.Cut(reason, ":")
	if code == "spawn_failed" && detail != "" {
		code, _, _ = strings.Cut(strings.TrimSpace(detail), ":")
	}
	switch code {
	case "submit_window", "shell_start_fault", "cleanup_refused":
		return code, true
	}
	for _, marker := range []string{"pane cleanup failed", "quota cleanup failed", "claim cleanup failed"} {
		if strings.Contains(strings.ToLower(result.StdoutTail), marker) {
			return "cleanup_refused", true
		}
	}
	return "", false
}

func spawnLaunchFaultReplaceable(result hubSpawnResult) (string, bool) {
	reason, fault := spawnLaunchFaultReason(result)
	return reason, fault && result.Retryable
}

// emitLaunchFault sends one blocked event for the first request in each
// (machine, reason) episode. A successful launch clears that host's episodes.
func (h *HubServer) emitLaunchFault(_ context.Context, task hubSpawnTask, node hubSpawnRequest, result hubSpawnResult) {
	reason, ok := spawnLaunchFaultReason(result)
	if !ok || node.Machine == "" {
		return
	}
	lane := h.launchFaultLane
	if lane == "" {
		lane = defaultLaunchFaultLane
	}
	text := fmt.Sprintf("[panewire] HOST_LAUNCH_FAULT host=%s stage=launch reason=%s job=%s request=%s tail=%s",
		node.Machine, reason, task.Job, task.Request.RequestID, launchFaultScreenTail(fleetEventRedact(result.StdoutTail)))
	event, delivered, err := h.inbox.store.launchFaultEpisode(h.closeCtx, node.Machine, reason, func(eventID string) hubJobEventPayload {
		return hubJobEventPayload{
			EventID: eventID, JobID: laneEventTransportID(lane, eventID), OwnerLane: lane,
			NotifyType: "blocked", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1,
		}
	})
	if err != nil {
		h.logger.Warn("host launch fault episode not recorded", "host", node.Machine, "reason", reason, "request_id", task.Request.RequestID)
		return
	}
	if delivered {
		return
	}
	h.deliverLaunchFaultEvent(launchFaultOutboxItem{machine: node.Machine, reason: reason, event: event})
}
