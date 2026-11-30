package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"
)

const (
	relayUndeliverableReason = "job_pane_closed"
)

type endedLaneJob struct {
	job    *hubJobRecord
	closed time.Time
	reason string
}

// undeliverableLaneJob returns a job only when every hub-known job for the
// destination lane is ended and each pane is explicitly gone or absent from a
// fresh, complete pane snapshot.
func (h *HubServer) undeliverableLaneJob(lane string, route reportRelayRoute) (endedLaneJob, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if route.Job != "" {
		bound := h.jobs[route.Job]
		if bound == nil || !bound.Completed || bound.Orphaned {
			// A live or not-yet-known bound job may own a pane after it returns.
			return endedLaneJob{}, false
		}
	}
	var found []*hubJobRecord
	for _, job := range h.jobs {
		if job.AgentLabel == lane {
			found = append(found, job)
		}
	}
	if len(found) == 0 {
		return endedLaneJob{}, false
	}
	var selected *hubJobRecord
	var selectedClosed time.Time
	var selectedReason string
	for _, job := range found {
		if !job.Completed || job.Orphaned {
			return endedLaneJob{}, false
		}
		jobRoute := reportRelayRoute{Machine: job.Node, Pane: job.Pane, Job: job.JobID}
		if route.Job == job.JobID {
			jobRoute = route
		}
		closed, closeReason, gone := job.PaneGoneAt, job.PaneGoneReason, job.PaneGone
		if !gone {
			closed, closeReason, gone = h.paneGoneEvidenceLocked(jobRoute, job.AgentLabel)
		}
		if !gone {
			return endedLaneJob{}, false
		}
		if selected == nil || job.LastEventAt > selected.LastEventAt {
			selected = job
			selectedClosed, selectedReason = closed, closeReason
		}
	}
	if selectedClosed.IsZero() {
		selectedClosed = h.now().UTC()
	}
	reason := selectedReason
	if reason == "" {
		switch selected.LastEventKind {
		case "job.completed":
			reason = "job_completed"
		case "job.lost":
			reason = "job_lost"
		case "job.revoked":
			reason = "job_revoked"
		default:
			reason = "job_ended"
		}
	}
	return endedLaneJob{job: selected, closed: selectedClosed.UTC(), reason: reason}, true
}

// paneGoneEvidenceLocked recognizes only a fresh complete snapshot. It returns
// the time the hub observed the missing/reused pane and the observed condition.
func (h *HubServer) paneGoneEvidenceLocked(route reportRelayRoute, label string) (time.Time, string, bool) {
	if route.Machine == "" || route.Pane == "" {
		return time.Time{}, "", false
	}
	snapshot := h.freshSessionSnapshotLocked(route.Machine)
	if snapshot == nil {
		return time.Time{}, "", false
	}
	for _, session := range snapshot.sessions {
		if session.PaneID == route.Pane {
			if session.Label == label || session.AgentName == label {
				return time.Time{}, "", false
			}
			return snapshot.receivedAt, "pane_reused", true
		}
	}
	return snapshot.receivedAt, "pane_absent", true
}

func (h *HubServer) laneEventSenderLane(machine, pane string) string {
	if machine == "" || pane == "" {
		return ""
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, job := range h.jobs {
		if job.Node == machine && job.Pane == pane && !job.Completed && !job.Orphaned {
			return job.AgentLabel
		}
	}
	return ""
}

func (h *HubServer) undeliverableSuccessor(ctx context.Context, ended *hubJobRecord, route reportRelayRoute) string {
	if route.Job != "" && route.Job != ended.JobID {
		h.mu.Lock()
		job := h.jobs[route.Job]
		live := job != nil && !job.Completed && !job.Orphaned
		h.mu.Unlock()
		if live {
			return route.Job
		}
	}
	taskID, _, err := h.jobTaskID(ctx, ended.JobID)
	if err != nil || taskID == "" || h.handoffkeep == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	status, raw, err := h.handoffkeep.do(ctx, http.MethodGet, h.handoffkeep.endpoint("/v1/tasks/"+taskID), nil)
	if err != nil || status != http.StatusOK {
		return ""
	}
	var task struct {
		Refs struct {
			JobID string `json:"job_id"`
		} `json:"refs"`
	}
	if json.Unmarshal(raw, &task) != nil || task.Refs.JobID == "" || task.Refs.JobID == ended.JobID {
		return ""
	}
	return task.Refs.JobID
}

func undeliverableNoticeID(lane, eventID string) string {
	digest := sha256.Sum256([]byte(lane + "\x00" + eventID))
	return "undeliverable:" + hex.EncodeToString(digest[:])
}

func (h *HubServer) notifyUndeliverableLaneEvent(ctx context.Context, event hubJobEventPayload, sender *hubAgent, route reportRelayRoute, ended endedLaneJob) {
	senderLane := h.laneEventSenderLane(hubAgentMachineID(sender), event.PaneID)
	ownerLane := ended.job.OwnerLane
	if senderLane == "" && ownerLane == "" {
		return
	}
	successor := h.undeliverableSuccessor(ctx, ended.job, route)
	if successor == "" {
		successor = "none"
	}
	text := "[panewire] undeliverable: " + event.EventID + " to " + event.OwnerLane + " — the job's pane closed at " + ended.closed.Format(time.RFC3339) + " (" + ended.reason + "); successor: " + successor
	lanes := []string{senderLane}
	if ownerLane != "" && ownerLane != senderLane {
		lanes = append(lanes, ownerLane)
	}
	for _, lane := range lanes {
		if lane == "" {
			continue
		}
		noticeID := undeliverableNoticeID(event.OwnerLane, event.EventID)
		notice := hubJobEventPayload{
			JobID:      laneEventTransportID(lane, noticeID),
			OwnerLane:  lane,
			EventID:    noticeID,
			NotifyType: "info",
			Text:       text,
			Host:       "hub",
			Epoch:      1,
			Notice:     ownerNoticeFor(ended.job.JobID, "undeliverable", false),
		}
		h.relayLaneEventContext(ctx, notice, nil)
	}
}

func (h *HubServer) markLaneEventUndeliverable(key string) {
	h.recordInboxStage(key, laneInboxStageUndeliverable, relayUndeliverableReason, "", "")
}
