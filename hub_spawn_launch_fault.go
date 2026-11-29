package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/mgh3326/panewire/internal/fleet"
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

func spawnLaunchFaultRetryable(result hubSpawnResult) (string, bool) {
	reason, fault := spawnLaunchFaultReason(result)
	return reason, fault && result.Retryable
}

func launchFaultSuccessorEligible(task hubSpawnTask) bool {
	if launchFaultRequestPinned(task) {
		return false
	}
	if hubSpawnArg(task.Request.Args, "--author-family") != "" && firstNonEmptyString(hubSpawnArg(task.Request.Args, "--role"), "implementer") != "reviewer" {
		return false
	}
	_, _, ok := quotaReplacementJob(task.Job)
	return ok
}

func launchFaultRequestPinned(task hubSpawnTask) bool {
	return spawnPinnedHost(task) != "" || firstNonEmptyString(hubSpawnArg(task.Request.Args, "--host"), "auto") != "auto"
}

func launchFaultSuccessorRequest(task hubSpawnTask, host string) (fleet.Submission, string, error) {
	job, _, ok := quotaReplacementJob(task.Job)
	if !ok {
		return fleet.Submission{}, "", errors.New("launch fault successor limit reached")
	}
	next, err := quotaReplacementRequest(task.Request, task.Job, job, "", "", firstNonEmptyString(hubSpawnArg(task.Request.Args, "--role"), "implementer"))
	if err != nil {
		return fleet.Submission{}, "", err
	}
	next.RequestID = launchFaultSuccessorRequestID(task.Request.RequestID)
	// This attempt never started the requested work. Keep its original brief;
	// quotaReplacementRequest's continuation note is only valid after quota work.
	next.Brief = task.Request.Brief
	for _, flag := range []string{"--task", "--parent-job"} {
		for i := slices.Index(next.Args, flag); i >= 0 && i+1 < len(next.Args); i = slices.Index(next.Args, flag) {
			next.Args = slices.Delete(next.Args, i, i+2)
		}
	}
	next.Args = append(next.Args, "--parent-job", task.Job)
	if hubSpawnArg(next.Args, "--builder-job") != "" {
		for _, flag := range []string{"--report", "--report-relative"} {
			for i := slices.Index(next.Args, flag); i >= 0 && i+1 < len(next.Args); i = slices.Index(next.Args, flag) {
				next.Args = slices.Delete(next.Args, i, i+2)
			}
		}
		next.Args = append(next.Args, "--report-relative", job+"/report.md")
	}
	if hubSpawnArg(next.Args, "--report") == "" && hubSpawnArg(next.Args, "--report-relative") == "" {
		next.Args = append(next.Args, "--report-relative", job+"/report.md")
	}
	next.Args = excludeHostArg(next.Args, host)
	next.ParentJobExplicit = false
	if _, err := fleet.ValidateSubmission(next); err != nil {
		return fleet.Submission{}, "", err
	}
	return next, job, nil
}

func launchFaultSuccessorRequestID(parent string) string {
	sum := sha256.Sum256([]byte("launch-fault-successor:" + parent))
	sum[6] = sum[6]&0x0f | 0x40
	sum[8] = sum[8]&0x3f | 0x80
	raw := hex.EncodeToString(sum[:16])
	return raw[:8] + "-" + raw[8:12] + "-" + raw[12:16] + "-" + raw[16:20] + "-" + raw[20:]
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
