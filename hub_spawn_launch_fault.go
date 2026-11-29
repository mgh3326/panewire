package panewire

import (
	"context"
	"fmt"
	"strings"
)

type launchFaultKey struct {
	machine string
	reason  string
}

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
func (h *HubServer) emitLaunchFault(ctx context.Context, task hubSpawnTask, node hubSpawnRequest, result hubSpawnResult) {
	reason, ok := spawnLaunchFaultReason(result)
	if !ok || node.Machine == "" {
		return
	}
	key := launchFaultKey{machine: node.Machine, reason: reason}
	h.mu.Lock()
	if h.launchFaultEpisodes == nil {
		h.launchFaultEpisodes = make(map[launchFaultKey]struct{})
	}
	if _, seen := h.launchFaultEpisodes[key]; seen {
		h.mu.Unlock()
		return
	}
	h.launchFaultEpisodes[key] = struct{}{}
	lane := h.launchFaultLane
	h.mu.Unlock()
	if lane == "" {
		lane = defaultLaunchFaultLane
	}
	eventID := "launch-fault-" + task.Request.RequestID + "-" + node.Machine
	text := fmt.Sprintf("[panewire] HOST_LAUNCH_FAULT host=%s stage=launch reason=%s job=%s request=%s tail=%s",
		node.Machine, reason, task.Job, task.Request.RequestID, launchFaultScreenTail(result.StdoutTail))
	if relayed := h.relayLaneEventContext(ctx, hubJobEventPayload{
		EventID: eventID, JobID: laneEventTransportID(lane, eventID), OwnerLane: lane,
		NotifyType: "blocked", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1,
	}, nil); relayed.ID == 0 {
		h.logger.Warn("host launch fault event not persisted", "host", node.Machine, "reason", reason, "request_id", task.Request.RequestID)
	}
}
