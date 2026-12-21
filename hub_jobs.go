package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

var (
	hubJobIDPattern         = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	hubAgentLabelPattern    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	hubLastEventKindPattern = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,31}$`)
)

func validHubActiveJob(job HubActiveJob) bool {
	return hubJobIDPattern.MatchString(job.JobID) && hubAgentLabelPattern.MatchString(job.AgentLabel) && job.Epoch > 0
}

// normalizeHubActiveJobMetadata rejects invalid optional console metadata
// without discarding an otherwise valid active job heartbeat.
func normalizeHubActiveJobMetadata(job *HubActiveJob) {
	if !validLaneReference(job.OwnerLane) {
		job.OwnerLane = ""
	}
	if job.Pane == "" || len(job.Pane) > 128 {
		job.Pane = ""
	}
	if job.Tier != "T0" && job.Tier != "T1" && job.Tier != "T2" && job.Tier != "T3" {
		job.Tier = ""
	}
	if job.Role != "implementer" && job.Role != reviewerRole {
		job.Role = ""
	}
	if !fleetStateProfilePattern.MatchString(job.Profile) {
		job.Profile = ""
	}
	if job.StartedAt != "" {
		if _, err := time.Parse(time.RFC3339, job.StartedAt); err != nil {
			job.StartedAt = ""
		}
	}
	if !hubLastEventKindPattern.MatchString(job.LastEventKind) {
		job.LastEventKind = ""
	}
	if job.LastEventAt != "" {
		if _, err := time.Parse(time.RFC3339, job.LastEventAt); err != nil {
			job.LastEventAt = ""
		}
	}
}

func decodeHubJobCompletionPayloadDetailed(payload []byte) (hubJobEventPayload, []string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) < 2 || len(fields) > 20 {
		return hubJobEventPayload{}, nil, false
	}
	for name := range fields {
		if name != "job_id" && name != "epoch" && name != "agent_label" && name != "owner_lane" && name != "label" && name != "host" && name != "report_path" && name != "report_last_line" && name != "question" && name != "pr" && name != "head" && name != "pane_id" && name != "event_id" && name != "replay" && name != "delivery_class" && name != "notify_type" && name != "late" && name != "cause" && name != "final" && name != "result_id" {
			return hubJobEventPayload{}, nil, false
		}
	}
	var completion hubJobEventPayload
	if !decodeDeliveryClass(fields, &completion) || !decodeNotifyType(fields, &completion) {
		return hubJobEventPayload{}, nil, false
	}
	if json.Unmarshal(fields["job_id"], &completion.JobID) != nil || json.Unmarshal(fields["epoch"], &completion.Epoch) != nil || !hubJobIDPattern.MatchString(completion.JobID) || completion.Epoch == 0 {
		return hubJobEventPayload{}, nil, false
	}
	if raw, present := fields["late"]; present && json.Unmarshal(raw, &completion.Late) != nil {
		return hubJobEventPayload{}, nil, false
	}
	// final is set only by a node whose hk record for the job is already lost
	// (job.lost). Absent it is false, which keeps an older node's end unsettled.
	if raw, present := fields["final"]; present && json.Unmarshal(raw, &completion.Final) != nil {
		return hubJobEventPayload{}, nil, false
	}
	// agent_label is the claim metadata a node carries on the terminal record so
	// the hub can late-register a job it never saw active. It is descriptive
	// only; it never grants ownership on its own.
	if raw, present := fields["agent_label"]; present {
		if json.Unmarshal(raw, &completion.AgentLabel) != nil || !hubAgentLabelPattern.MatchString(completion.AgentLabel) {
			return hubJobEventPayload{}, nil, false
		}
	}
	// replay marks a record the node had already sent before it restarted. It
	// is log and event metadata only; routing never consults it.
	if raw, present := fields["replay"]; present {
		if json.Unmarshal(raw, &completion.Replay) != nil {
			return hubJobEventPayload{}, nil, false
		}
	}
	var truncated []string
	for key, destination := range map[string]*string{"owner_lane": &completion.OwnerLane, "label": &completion.Label, "host": &completion.Host, "report_path": &completion.ReportPath, "report_last_line": &completion.ReportLastLine, "question": &completion.Question, "pr": &completion.PR, "head": &completion.Head, "pane_id": &completion.PaneID, "event_id": &completion.EventID} {
		if raw, ok := fields[key]; ok {
			if json.Unmarshal(raw, destination) != nil || strings.Contains(*destination, "\x00") {
				return hubJobEventPayload{}, nil, false
			}
			if key != "question" && strings.ContainsAny(*destination, "\r\n") {
				return hubJobEventPayload{}, nil, false
			}
			var wasTruncated bool
			*destination, wasTruncated = truncateHubRelayPayloadText(*destination, key == "question")
			if wasTruncated {
				truncated = append(truncated, key)
			}
		}
	}
	// result_id names the READY a completion concludes. It is an identity, read
	// whole and never cut, since a cut id names another event. A value that is
	// no event id is dropped, not a refusal: refusing would hold back the
	// completion itself, and without the field it is delivered as before.
	if raw, ok := fields["result_id"]; ok {
		var id string
		if json.Unmarshal(raw, &id) == nil && validLaneEventID(id) {
			completion.ResultID = id
		}
	}
	// cause is a supersession key: it is validated whole and never truncated,
	// since a cut key names a different cause (#235 review).
	if raw, ok := fields["cause"]; ok {
		if json.Unmarshal(raw, &completion.Cause) != nil {
			return hubJobEventPayload{}, nil, false
		}
	}
	if !validInboxCause(completion.Cause) {
		return hubJobEventPayload{}, nil, false
	}
	return completion, truncated, true
}

func decodeHubJobCompletionPayload(payload []byte) (hubJobEventPayload, bool) {
	event, _, valid := decodeHubJobCompletionPayloadDetailed(payload)
	return event, valid
}

// decodeHubJobEscalationPayload is the flat record contract written by the retired spawner.
// It deliberately reuses completion metadata and adds a compact
// operator-readable reason; it is not a command channel.
func decodeHubJobEscalationPayloadDetailed(payload []byte) (hubJobEventPayload, []string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) < 3 || len(fields) > 20 {
		return hubJobEventPayload{}, nil, false
	}
	if _, hasReason := fields["reason"]; !hasReason {
		return hubJobEventPayload{}, nil, false
	}
	copyFields := make(map[string]json.RawMessage, len(fields)-1)
	for key, value := range fields {
		if key != "reason" {
			copyFields[key] = value
		}
	}
	base, _ := json.Marshal(copyFields)
	event, truncated, valid := decodeHubJobCompletionPayloadDetailed(base)
	if !valid || json.Unmarshal(fields["reason"], &event.Reason) != nil || event.Reason == "" || strings.ContainsAny(event.Reason, "\r\n\x00") {
		return hubJobEventPayload{}, nil, false
	}
	var wasTruncated bool
	event.Reason, wasTruncated = truncateHubRelayPayloadText(event.Reason, false)
	if wasTruncated {
		truncated = append(truncated, "reason")
	}
	return event, truncated, true
}

func decodeHubJobEscalationPayload(payload []byte) (hubJobEventPayload, bool) {
	event, _, valid := decodeHubJobEscalationPayloadDetailed(payload)
	return event, valid
}

// decodeHubLaneEventPayload is isolated from job decoders: a direct lane
// notification may use the relay transport but must never be treated as a
// heartbeat, completion, late registration, or orphan-sweep candidate.
func decodeHubLaneEventPayload(payload []byte) (hubJobEventPayload, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) < 3 || len(fields) > 14 {
		return hubJobEventPayload{}, false
	}
	for name := range fields {
		if name != "owner_lane" && name != "event_id" && name != "text" && name != "epoch" && name != "truncated" && name != "replay" && name != "delivery_class" && name != "notify_type" && name != "priority" && name != "cause" && name != "head" && name != "pr" && name != "pane_id" && name != "notice" {
			return hubJobEventPayload{}, false
		}
	}
	var event hubJobEventPayload
	if !decodeDeliveryClass(fields, &event) || !decodeNotifyType(fields, &event) || !decodePriority(fields, &event) {
		return hubJobEventPayload{}, false
	}
	if json.Unmarshal(fields["owner_lane"], &event.OwnerLane) != nil || json.Unmarshal(fields["event_id"], &event.EventID) != nil || json.Unmarshal(fields["text"], &event.Text) != nil || !validLaneReference(event.OwnerLane) || !validProducerLaneEventID(event.EventID) || !validLaneEventText(event.Text) {
		return hubJobEventPayload{}, false
	}
	if raw, present := fields["epoch"]; present && (json.Unmarshal(raw, &event.Epoch) != nil || event.Epoch == 0) {
		return hubJobEventPayload{}, false
	}
	for key, dst := range map[string]*string{"cause": &event.Cause, "head": &event.Head, "pr": &event.PR} {
		if raw, ok := fields[key]; ok && (json.Unmarshal(raw, dst) != nil || !validLaneEventRef(*dst)) {
			return hubJobEventPayload{}, false
		}
	}
	if !validInboxCause(event.Cause) {
		return hubJobEventPayload{}, false
	}
	if event.Epoch == 0 {
		event.Epoch = 1
	}
	if raw, present := fields["truncated"]; present && json.Unmarshal(raw, &event.Truncated) != nil {
		return hubJobEventPayload{}, false
	}
	if raw, present := fields["replay"]; present && json.Unmarshal(raw, &event.Replay) != nil {
		return hubJobEventPayload{}, false
	}
	// notice (hk 5454) names the job an info event is about. An invalid one is
	// dropped, not a refusal: the event then takes the ordinary path.
	if raw, present := fields["notice"]; present {
		var notice ownerInfoNotice
		if json.Unmarshal(raw, &notice) == nil && validOwnerInfoNotice(&notice) {
			event.Notice = &notice
		}
	}
	// pane_id is the emitting pane (lane_event_sender.go). It only ever quiets
	// a design lane, so a value the hub cannot use is no pane, not a refusal.
	if raw, present := fields["pane_id"]; present {
		var pane string
		if json.Unmarshal(raw, &pane) == nil {
			event.PaneID = boundLaneEventPaneID(pane)
		}
	}
	event.JobID = laneEventTransportID(event.OwnerLane, event.EventID)
	return event, true
}

func decodeRelayAckPayload(payload []byte) (relayAckPayload, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) < 2 || len(fields) > 6 {
		return relayAckPayload{}, false
	}
	for name := range fields {
		if name != "job_id" && name != "pane" && name != "reason" && name != "final_text" && name != "edited" && name != "original_event_id" {
			return relayAckPayload{}, false
		}
	}
	var ack relayAckPayload
	if json.Unmarshal(fields["job_id"], &ack.JobID) != nil || json.Unmarshal(fields["pane"], &ack.Pane) != nil || !hubJobIDPattern.MatchString(ack.JobID) || ack.Pane == "" || len(ack.Pane) > 128 {
		return relayAckPayload{}, false
	}
	if raw, ok := fields["reason"]; ok && (json.Unmarshal(raw, &ack.Reason) != nil || len(ack.Reason) > 240 || strings.ContainsAny(ack.Reason, "\r\n\x00")) {
		return relayAckPayload{}, false
	}
	if raw, ok := fields["final_text"]; ok && (json.Unmarshal(raw, &ack.FinalText) != nil || !validRelayFinalText(ack.FinalText)) {
		return relayAckPayload{}, false
	}
	if raw, ok := fields["edited"]; ok && json.Unmarshal(raw, &ack.Edited) != nil {
		return relayAckPayload{}, false
	}
	if raw, ok := fields["original_event_id"]; ok && (json.Unmarshal(raw, &ack.OriginalEventID) != nil || ack.OriginalEventID < 1) {
		return relayAckPayload{}, false
	}
	return ack, true
}

func validRelayFinalText(value string) bool {
	return value != "" && len(value) <= relaySingleItemMax && !strings.ContainsAny(value, "\r\n\x00")
}

func (h *HubServer) observeActiveJobs(machineID string, active []HubActiveJob, received time.Time) {
	h.observeActiveJobsContext(h.closeCtx, machineID, active, received)
}

func (h *HubServer) observeActiveJobsContext(parent context.Context, machineID string, active []HubActiveJob, received time.Time) {
	// Resolve unknown grants outside mu: a restarted hub must not let an old
	// epoch-1 heartbeat claim a job whose hk owner is already elsewhere.
	h.mu.Lock()
	unknown := make([]HubActiveJob, 0)
	for _, job := range active {
		if h.jobs[job.JobID] == nil {
			unknown = append(unknown, job)
		}
	}
	h.mu.Unlock()
	ctx, cancel := context.WithTimeout(parent, nodeLoopHKTimeout)
	for i, job := range unknown {
		deadline, _ := ctx.Deadline()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		lookup, stop := context.WithTimeout(ctx, remaining/time.Duration(len(unknown)-i))
		unlock, lockErr := h.poolActionLocks.lock(lookup, job.JobID)
		if lockErr != nil {
			stop()
			continue
		}
		assignment, held, err := h.ownerAssignment(job.JobID)
		if err != nil || held && assignment.Ended && assignment.Node == machineID && assignment.Epoch == job.Epoch {
			unlock()
			stop()
			continue
		}
		if h.firstSeenJobOwned(lookup, job.JobID, machineID, job.Epoch, false) && ctx.Err() == nil {
			h.mu.Lock()
			if h.nodes[machineID] != nil && h.jobs[job.JobID] == nil {
				h.jobs[job.JobID] = &hubJobRecord{HubActiveJob: job, Node: machineID, LastSeen: received, FencedNodes: make(map[string]uint64)}
			}
			h.mu.Unlock()
		}
		unlock()
		stop()
	}
	cancel()
	seen := make(map[string]struct{}, len(active))
	var claimed []claimedPlacement
	h.mu.Lock()
	record := h.nodes[machineID]
	if record == nil {
		h.mu.Unlock()
		return
	}
	previous := record.activeJobs
	record.activeJobs = make(map[string]HubActiveJob, len(active))
	record.activeReported = true
	for _, job := range active {
		seen[job.JobID] = struct{}{}
		record.activeJobs[job.JobID] = job
		// The claim confirms the placement count; it does not add to it. Only
		// the decided host's claim does: a presence-only report from another
		// node must not un-weigh the host the job is bound for.
		if held, counted := h.placementCounts[job.JobID]; counted && held.machine == machineID {
			delete(h.placementCounts, job.JobID)
			claimed = append(claimed, claimedPlacement{job: job.JobID, held: held})
		}
		current := h.jobs[job.JobID]
		if current == nil {
			continue
		}
		if current.Completed || current.Reassigning || current.Node != machineID || current.Epoch != job.Epoch {
			// A stale or self-promoted heartbeat is presence-only. It must not
			// modify ownership, epoch, fencing, or liveness of the true owner.
			continue
		}
		// A returned current owner can prove it is still working. This is distinct
		// from a local terminal-file observation below: clear sticky orphan state
		// and make it unavailable for redispatch again.
		if current.Orphaned {
			current.Orphaned = false
			h.queueJobEventLocked("job.recovered", hubJobEventPayload{JobID: job.JobID, Node: machineID, Epoch: job.Epoch, LastSeen: received})
		}
		// Same owner and hub-issued epoch: only local metadata/liveness advances.
		current.HubActiveJob, current.LastSeen = job, received
	}
	// The active-job set feeds placement admission (active_jobs, task slots);
	// a changed set must not let the 30s cache keep answering on stale counts.
	if !maps.Equal(previous, record.activeJobs) {
		h.placementCache = placementCache{}
	}
	// A job that left the set freed a pool slot and a host slot.
	slotFreed := false
	for id := range previous {
		if _, still := record.activeJobs[id]; !still {
			slotFreed = true
			break
		}
	}
	// A job absent after the node has reconnected is a local terminal-file
	// observation. Inspect the durable-in-process job view rather than just the
	// replaced websocket record, because connect deliberately starts a fresh
	// presence record. It is never a remote command.
	for id, current := range h.jobs {
		if _, stillActive := seen[id]; stillActive {
			continue
		}
		if current.Node == machineID && current.Orphaned && !current.Reassigning {
			current.Orphaned, current.Completed, current.EndInferred = false, true, true
			h.queueJobEventLocked("job.recovered", hubJobEventPayload{JobID: id, Node: machineID, Epoch: current.Epoch, LastSeen: received})
		}
	}
	h.mu.Unlock()
	if slotFreed {
		h.noteSpawnWake(spawnParkPoolCap, spawnParkHostFull)
	}
	h.markPlacementClaims(claimed, h.now().UTC())
	h.tryPendingRevocations(machineID)
}

// tryPendingRevocations deliberately retains every event until the node
// acknowledges its local marker write. A missing agent or full channel is a
// retry condition, never a delivery acknowledgement.
func (h *HubServer) tryPendingRevocations(machineID string) {
	h.mu.Lock()
	record := h.nodes[machineID]
	pending := h.pendingRevocations[machineID]
	events := make([]hubJobRevokedEvent, 0, len(pending))
	for _, event := range pending {
		events = append(events, event)
	}
	var agent *hubAgent
	if record != nil {
		agent = record.agent
	}
	h.mu.Unlock()
	if agent == nil {
		return
	}
	for _, event := range events {
		agent.queueRevocation(event)
	}
}

func (agent *hubAgent) queueRevocation(event hubJobRevokedEvent) bool {
	if agent == nil || agent.revocations == nil {
		return false
	}
	select {
	case agent.revocations <- event:
		return true
	default:
		return false
	}
}

func (h *HubServer) acknowledgeRevocation(machineID string, ack hubJobEventPayload) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	pending := h.pendingRevocations[machineID]
	event, exists := pending[ack.JobID]
	if !exists || event.Epoch != ack.Epoch {
		return false
	}
	delete(pending, ack.JobID)
	if len(pending) == 0 {
		delete(h.pendingRevocations, machineID)
	}
	return true
}

// lockEndingAssignment serializes a terminal event with reassignment and
// persists its end before the in-memory record can be lost on restart.
func (h *HubServer) lockEndingAssignment(machineID string, event hubJobEventPayload) (func(), bool) {
	return h.lockEndingAssignmentAs(machineID, event, false)
}

// lockEndingAssignmentAs is lockEndingAssignment for a final job.lost (lost).
func (h *HubServer) lockEndingAssignmentAs(machineID string, event hubJobEventPayload, lost bool) (func(), bool) {
	h.mu.Lock()
	job := h.jobs[event.JobID]
	valid := job != nil && !job.Reassigning && job.Epoch == event.Epoch && job.Node == machineID
	h.mu.Unlock()
	if !valid {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(h.closeCtx, nodeLoopHKTimeout)
	unlock, err := h.poolActionLocks.lock(ctx, event.JobID)
	if err != nil {
		cancel()
		return nil, false
	}
	release := func() { unlock(); cancel() }
	h.mu.Lock()
	job = h.jobs[event.JobID]
	valid = job != nil && !job.Reassigning && job.Epoch == event.Epoch && job.Node == machineID
	h.mu.Unlock()
	if !valid {
		release()
		return nil, false
	}
	if err := h.endOwnerAssignmentAs(event.JobID, machineID, event.Epoch, lost); err != nil {
		h.logger.Warn("job assignment end unavailable", "job", event.JobID)
		release()
		return nil, false
	}
	return release, true
}

func (h *HubServer) observeJobCompletion(machineID string, completion hubJobEventPayload, received time.Time) bool {
	unlock, ok := h.lockEndingAssignment(machineID, completion)
	if !ok {
		return false
	}
	defer unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	job := h.jobs[completion.JobID]
	if job == nil || job.Reassigning || job.Epoch != completion.Epoch || job.Node != machineID {
		return false // epoch fencing: stale completion is deliberately invisible.
	}
	wasOrphaned := job.Orphaned
	job.Completed, job.EndInferred, job.Orphaned, job.LastSeen = true, false, false, received
	if wasOrphaned {
		h.queueJobEventLocked("job.recovered", hubJobEventPayload{JobID: job.JobID, Node: machineID, Epoch: job.Epoch, LastSeen: received})
	}
	return true
}

// observeJobRevocation is the revocation analogue of observeJobCompletion: a
// node-reported job.revoked is terminal for the job record under the same
// epoch fencing. A cancelled job did not come back, so no job.recovered event
// is queued — the console feed records a revoked entry on the first close.
func (h *HubServer) observeJobRevocation(machineID string, event hubJobEventPayload, received time.Time) bool {
	unlock, ok := h.lockEndingAssignment(machineID, event)
	if !ok {
		return false
	}
	defer unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	job := h.jobs[event.JobID]
	if job == nil || job.Reassigning || job.Epoch != event.Epoch || job.Node != machineID {
		return false
	}
	alreadyClosed := job.Completed
	job.Completed, job.EndInferred, job.Orphaned, job.LastSeen = true, false, false, received
	if !alreadyClosed {
		// handleAgentMessage already broadcasts the raw node event, so only
		// the console feed entry is recorded here — and only on the first
		// close, since a resend reaches this before relay dedupe drops it.
		h.recordUIEventWithJobLocked("job", "revoked", machineID, event.JobID, received)
	}
	return true
}

// finalLossOutcome is what observeJobLost did with a node's final job.lost.
type finalLossOutcome int

const (
	// finalLossStale: there is nothing to end for this node and epoch (no job,
	// another node or epoch, already ended).
	finalLossStale finalLossOutcome = iota
	// finalLossSettled: the job is ended.
	finalLossSettled
	// finalLossRetry: the job could not be ended now (a reassignment still open
	// included), or with no job record the hub could not tell whether there is
	// one to end. The hub neither
	// relays nor acknowledges the loss, so the node's outbox sends it again
	// (hk 9243).
	finalLossRetry
)

// unsettledFinalLoss classifies a final job.lost the hub did not settle just
// now against the job record it holds; noRecord answers when it holds none.
func (h *HubServer) unsettledFinalLoss(machineID string, event hubJobEventPayload, noRecord finalLossOutcome) finalLossOutcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	job := h.jobs[event.JobID]
	if job == nil {
		return noRecord
	}
	ended := job.LostSettled || job.Completed && !job.EndInferred
	// An open reassignment has not moved the job yet and may fail: once it has,
	// the node or epoch differs.
	if ended || job.Epoch != event.Epoch || job.Node != machineID {
		return finalLossStale
	}
	return finalLossRetry
}

// observeJobLost settles a job from its node's final job.lost (hk 5351): the
// node confirmed the shared record is lost. It runs
// under the same owner and epoch fence as a revocation (lockEndingAssignment:
// the current node and epoch only, the owner assignment ended on disk), and
// then releases the holder's task role unless a pool action still owns the
// job (I1/I2, #669). A pool action that owns the job keeps the role until
// admission finds the settle (releaseSettledSpawnRole).
func (h *HubServer) observeJobLost(machineID string, event hubJobEventPayload, received time.Time) finalLossOutcome {
	unlock, ok := h.lockEndingAssignmentAs(machineID, event, true)
	if !ok {
		// With no record the late registration decides.
		return h.unsettledFinalLoss(machineID, event, finalLossStale)
	}
	defer unlock()
	h.mu.Lock()
	job := h.jobs[event.JobID]
	if job == nil || job.Reassigning || job.Epoch != event.Epoch || job.Node != machineID {
		h.mu.Unlock()
		return finalLossStale
	}
	h.markJobLostSettledLocked(job, received)
	h.mu.Unlock()
	h.releaseEndedJobRole(h.closeCtx, event.JobID)
	return finalLossSettled
}

// markJobLostSettledLocked ends job's record as a settled final loss does: the
// state, the gone pane and one console entry. The caller holds h.mu and has
// ended the owner assignment on disk.
func (h *HubServer) markJobLostSettledLocked(job *hubJobRecord, received time.Time) {
	alreadyClosed := job.Completed
	job.Completed, job.LostSettled, job.Orphaned, job.LastSeen = true, true, false, received
	markHubJobPaneGone(job, received, "job_lost")
	if !alreadyClosed {
		h.recordUIEventWithJobLocked("job", "lost", job.Node, job.JobID, received)
	}
}

// jobEpochOn is the epoch of job's record on node, 0 when the hub holds none
// there. A replacement reads it before its close, under the job's pool-action
// lock, and ends the record only at that epoch.
func (h *HubServer) jobEpochOn(jobID, node string) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if job := h.jobs[jobID]; job != nil && job.Node == node {
		return job.Epoch
	}
	return 0
}

// hubClosedAssignment is the assignment a hub close ran against.
type hubClosedAssignment struct {
	job, node string
	epoch     uint64
}

// settleClosedPredecessor ends a replaced job once hk holds it lost. Quota
// replacement retries a failed end in memory. The caller holds the job's
// pool-action lock.
func (h *HubServer) settleClosedPredecessor(jobID, node string, epoch uint64) {
	closed := hubClosedAssignment{job: jobID, node: node, epoch: epoch}
	if _, err := h.settlePredecessor(h.closeCtx, closed, nil, nil); err != nil {
		h.logger.Warn("job assignment end unavailable", "job", jobID)
		h.keepUnendedPredecessor(closed, "")
		return
	}
	h.mu.Lock()
	delete(h.unendedPredecessors, closed)
	h.mu.Unlock()
}

// settlePredecessor records the hub's end for a close already settled lost
// in hk. A pool hand-over supplies its durable action data to restore a
// missing hub record. Its caller keeps the action active on error. Moved
// assignments are left alone. The caller holds the job's pool-action lock,
// which also fences changes to its owner assignment.
func (h *HubServer) settlePredecessor(ctx context.Context, closed hubClosedAssignment, data *poolActionData, record map[string]any) (moved bool, err error) {
	h.mu.Lock()
	job := h.jobs[closed.job]
	moved = job != nil && (job.Node != closed.node || job.Epoch != closed.epoch)
	reassigning := job != nil && job.Reassigning
	skip := data == nil && (job == nil || job.LostSettled)
	h.mu.Unlock()
	if moved || skip {
		return moved, nil
	}
	if reassigning {
		return false, errOwnerTransferPending
	}
	if data != nil || h.ownerTransferDir != "" {
		assignment, found, err := h.ownerAssignment(closed.job)
		if err != nil {
			return false, err
		}
		// endOwnerAssignmentAs also fences this write, but returns nil on
		// mismatch. Do not take that as permission to end the hub record.
		if found && (assignment.Node != closed.node || assignment.Epoch != closed.epoch) {
			return true, nil
		}
	}
	var transfers []hubOwnerTransfer
	var ownerLane string
	if data != nil {
		var misplacedIntent bool
		if err := h.walkJobOwnerTransfers(closed.job, func(intent hubOwnerTransfer, path string) bool {
			expected, err := h.ownerTransferPath(intent)
			misplacedIntent = err != nil || expected != path
			transfers = append(transfers, intent)
			return !misplacedIntent
		}); err != nil {
			return false, err
		}
		if misplacedIntent {
			return false, errOwnerTransferPending
		}
		if len(transfers) != 0 {
			if record == nil {
				// A replayed withdrawal already holds the close proof, but
				// only a current HK grant can disprove an outstanding CAS.
				readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				fresh, exists, err := h.readJobRecord(readCtx, closed.job)
				cancel()
				if err != nil || !exists {
					return false, errOwnerTransferPending
				}
				record = fresh
			}
			owner, _, err := fleet.JobOwnerFromRecord(record)
			if err != nil {
				return false, err
			}
			grant := fleet.JobOwner{Node: closed.node, Epoch: closed.epoch}
			if owner.Node != "" && owner != grant {
				return true, nil
			}
			if owner != grant || record["state"] != "lost" || record["end_reason"] != data.EndReason {
				return false, errOwnerTransferPending
			}
			for _, intent := range transfers {
				if intent.Epoch > grant.Epoch || intent.Epoch == grant.Epoch && intent.From != grant.Node {
					return false, errOwnerTransferPending
				}
			}
		}
		if job == nil {
			var err error
			ownerLane, err = h.poolPredecessorOwnerLane(ctx, closed.job, data.SpawnRequest, record)
			if err != nil {
				return false, err
			}
		}
	}
	if err := h.endOwnerAssignmentAs(closed.job, closed.node, closed.epoch, true); err != nil {
		return false, err
	}
	// A terminal grant rules out these transfers. Retire the assignment
	// before removing their journals so a restart cannot revive it.
	for _, intent := range transfers {
		if err := h.removeOwnerTransfer(intent); err != nil {
			return false, err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	job = h.jobs[closed.job]
	if job == nil && data != nil {
		job = &hubJobRecord{
			HubActiveJob: HubActiveJob{JobID: closed.job, AgentLabel: data.Label, Epoch: closed.epoch, OwnerLane: ownerLane},
			Node:         closed.node,
			FencedNodes:  make(map[string]uint64),
		}
		h.jobs[closed.job] = job
	}
	if job != nil && !job.LostSettled {
		h.markJobLostSettledLocked(job, h.now())
	}
	return false, nil
}

// keepUnendedPredecessor keeps closed for a retry. successor names the pointer
// hk has yet to show, "" once it is known to hold the end, which a later
// attempt that could not read hk does not undo.
func (h *HubServer) keepUnendedPredecessor(closed hubClosedAssignment, successor string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unendedPredecessors == nil {
		h.unendedPredecessors = make(map[hubClosedAssignment]string)
	}
	if prior, kept := h.unendedPredecessors[closed]; kept && prior == "" {
		return
	}
	h.unendedPredecessors[closed] = successor
}

// retryClosedPredecessors retries the ends the hub could not finish. An entry
// whose pointer is unconfirmed needs app to read hk; without one it waits for
// the quota pass. A job whose lock is held waits for the next pass, as do the
// unconfirmed entries left once the pass has used its time for hk reads.
func (h *HubServer) retryClosedPredecessors(ctx context.Context, app *fleet.App) {
	h.mu.Lock()
	unended := maps.Clone(h.unendedPredecessors)
	h.mu.Unlock()
	budget := h.quotaRetryBudget
	if budget == 0 {
		budget = quotaRetryBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	// Map order is random, so later passes reach what this one leaves.
	for closed, successor := range unended {
		if successor != "" && (app == nil || ctx.Err() != nil) {
			continue
		}
		unlock, ok := h.poolActionLocks.tryLock(closed.job)
		if !ok {
			continue
		}
		if successor == "" {
			h.settleClosedPredecessor(closed.job, closed.node, closed.epoch)
		} else {
			h.settleOnPointer(ctx, app, closed, successor)
		}
		unlock()
	}
}

// releaseEndedJobRole frees the task role of a job the node settled lost. It
// is called under the job's pool-action lock, so it checks the pool-action
// fence directly rather than through lockWithoutPoolAction (which would take
// that lock again). A holder whose spawn has not finished keeps its role: the
// store releases only a succeeded or failed holder.
func (h *HubServer) releaseEndedJobRole(ctx context.Context, job string) {
	if h.inbox == nil {
		return
	}
	store := h.inbox.store
	if id, err := store.poolActionOwns(ctx, job); err != nil || id != "" {
		return
	}
	holder, err := store.latestSpawnForJob(ctx, job)
	if err != nil {
		return
	}
	submission, err := fleet.ValidateSubmission(holder.Request)
	if err != nil || !submission.HoldsTaskRole() {
		return
	}
	_ = store.releaseCompletedSpawnRole(ctx, holder.Request.RequestID, submission.RoleKey())
}

// lateRegisterJobCompletion admits a terminal record for a job that never
// reached h.jobs, so the operator job view is not silently missing work that
// finished before a heartbeat could carry it. The record is created with
// Completed set, which keeps it out of the orphan sweep and out of
// reassignJob: it is a receipt, never a redispatch candidate.
//
// A later epoch is accepted only when hk confirms the node's grant; an old hk
// or a missing record retains the original epoch-1 rule.
func (h *HubServer) lateRegisterJobCompletion(machineID string, completion hubJobEventPayload, received time.Time) bool {
	return h.lateRegisterJobEnd(machineID, completion, received, false) == finalLossSettled
}

// lateRegisterJobEnd is lateRegisterJobCompletion for a final job.lost (lost):
// the registered record is settled lost, and its role is released unless a
// pool action owns the job (observeJobLost, hk 5351). A hub that restarted
// before the first heartbeat takes the final loss through here, so the loss is
// not discarded. A final loss it could not settle now is finalLossRetry
// (hk 9243).
func (h *HubServer) lateRegisterJobEnd(machineID string, completion hubJobEventPayload, received time.Time, lost bool) finalLossOutcome {
	if !hubAgentLabelPattern.MatchString(completion.AgentLabel) {
		return finalLossStale
	}
	ctx, cancel := context.WithTimeout(h.closeCtx, nodeLoopHKTimeout)
	defer cancel()
	unlock, err := h.poolActionLocks.lock(ctx, completion.JobID)
	if err != nil {
		return h.unsettledFinalLoss(machineID, completion, finalLossRetry)
	}
	defer unlock()
	owned, err := h.firstSeenJobOwnership(ctx, completion.JobID, machineID, completion.Epoch, true)
	if lost && errors.Is(err, errOwnerTransferVoid) {
		// The transfer cannot commit, so the saved grant the loss matches stands.
		owned, err = true, nil
	}
	if err != nil {
		return h.unsettledFinalLoss(machineID, completion, finalLossRetry)
	}
	if !owned {
		return finalLossStale
	}
	h.mu.Lock()
	if h.jobs[completion.JobID] != nil {
		h.mu.Unlock()
		return h.unsettledFinalLoss(machineID, completion, finalLossRetry)
	}
	h.mu.Unlock()
	if err := h.endOwnerAssignmentAs(completion.JobID, machineID, completion.Epoch, lost); err != nil {
		return h.unsettledFinalLoss(machineID, completion, finalLossRetry)
	}
	h.mu.Lock()
	if h.jobs[completion.JobID] != nil {
		h.mu.Unlock()
		return h.unsettledFinalLoss(machineID, completion, finalLossRetry)
	}
	ownerLane := completion.OwnerLane
	if !validLaneReference(ownerLane) {
		ownerLane = ""
	}
	job := &hubJobRecord{
		HubActiveJob: HubActiveJob{JobID: completion.JobID, AgentLabel: completion.AgentLabel, Epoch: completion.Epoch, OwnerLane: ownerLane},
		Node:         machineID,
		LastSeen:     received,
		Completed:    true,
		LostSettled:  lost,
		FencedNodes:  make(map[string]uint64),
	}
	if lost {
		markHubJobPaneGone(job, received, "job_lost")
	}
	h.jobs[completion.JobID] = job
	h.mu.Unlock()
	if lost {
		h.releaseEndedJobRole(ctx, completion.JobID)
	}
	return finalLossSettled
}

func (h *HubServer) sweepOrphanedJobs(now time.Time) {
	h.mu.Lock()
	for _, node := range h.nodes {
		if node.state == "connected" || node.stateSince.IsZero() || now.Sub(node.stateSince) < h.orphanGrace {
			continue
		}
		for id, active := range node.activeJobs {
			job := h.jobs[id]
			if job == nil || job.Completed || job.Orphaned || job.Node != node.machineID || job.Epoch != active.Epoch {
				continue
			}
			job.Orphaned = true
			h.queueJobEventLocked("job.orphaned", hubJobEventPayload{JobID: job.JobID, Node: node.machineID, Epoch: job.Epoch, LastSeen: job.LastSeen, ResumeHint: "local events retained"})
		}
	}
	h.mu.Unlock()
}

func (h *HubServer) orphanedJobs() []hubJobEventPayload {
	h.mu.Lock()
	defer h.mu.Unlock()
	jobs := make([]hubJobEventPayload, 0)
	for _, job := range h.activeJobRecordsLocked() {
		if job.Orphaned {
			jobs = append(jobs, hubJobEventPayload{JobID: job.JobID, Node: job.Node, Epoch: job.Epoch, LastSeen: job.LastSeen, ResumeHint: "local events retained"})
		}
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].JobID < jobs[j].JobID })
	return jobs
}

// activeJobRecordsLocked is the single active-definition source shared by the
// operator registry and the orphan view. The caller must hold h.mu.
func (h *HubServer) activeJobRecordsLocked() []*hubJobRecord {
	active := make([]*hubJobRecord, 0, len(h.jobs))
	now := h.now()
	for _, job := range h.jobs {
		if job.Completed || h.jobRecordStaleLocked(job, now) {
			continue
		}
		active = append(active, job)
	}
	return active
}

// jobRecordStaleLocked reports whether a never-ended job has gone stale
// (#770): its node stopped heartbeating it — a pane-dead job leaves the
// node's local scan — and the last hub-side observation is older than
// hubJobStaleAge. Orphaned jobs are never stale: a lost node is a distinct,
// visible state the operator must still see and reassign. The record is
// retained; it is only omitted from the active set.
func (h *HubServer) jobRecordStaleLocked(job *hubJobRecord, now time.Time) bool {
	if job.Completed || job.Orphaned || job.LastSeen.IsZero() {
		return false
	}
	return now.Sub(job.LastSeen) >= hubJobStaleAge()
}

type hubConsoleJob struct {
	Machine       string `json:"machine"`
	State         string `json:"state"`
	JobID         string `json:"job_id"`
	OwnerLane     string `json:"owner_lane,omitempty"`
	Pane          string `json:"pane,omitempty"`
	Tier          string `json:"tier,omitempty"`
	Role          string `json:"role,omitempty"`
	StartedAt     string `json:"started_at,omitempty"`
	LastEventKind string `json:"last_event_kind,omitempty"`
	LastEventAt   string `json:"last_event_at,omitempty"`
}

func (h *HubServer) activeConsoleJobs(machine string) []hubConsoleJob {
	return h.consoleJobs(machine, "", false)
}

// hubJobState is the closed state vocabulary of the operator console and the
// lane's own listing.
func hubJobState(job *hubJobRecord) string {
	switch {
	case job.Completed:
		return "completed"
	case job.Orphaned:
		return "orphaned"
	}
	return "active"
}

func (h *HubServer) consoleJobs(machine, lane string, includeCompleted bool) []hubConsoleJob {
	h.mu.Lock()
	defer h.mu.Unlock()
	jobs := make([]hubConsoleJob, 0)
	now := h.now()
	for _, job := range h.jobs {
		if (!includeCompleted && job.Completed) || h.jobRecordStaleLocked(job, now) || (machine != "" && job.Node != machine) || (lane != "" && job.OwnerLane != lane) {
			continue
		}
		jobs = append(jobs, hubConsoleJob{Machine: job.Node, State: hubJobState(job), JobID: job.JobID, OwnerLane: job.OwnerLane, Pane: job.Pane, Tier: job.Tier, Role: job.Role, StartedAt: job.StartedAt, LastEventKind: job.LastEventKind, LastEventAt: job.LastEventAt})
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].JobID < jobs[j].JobID })
	return jobs
}

func (h *HubServer) reassignJob(jobID, to string) (hubJobEventPayload, error) {
	if !hubJobIDPattern.MatchString(jobID) || !machineIDPattern.MatchString(to) || to == hubOperatorMachineID {
		return hubJobEventPayload{}, errors.New("job reassignment rejected")
	}
	ctx, cancel := context.WithTimeout(h.closeCtx, laneInboxOpTimeout)
	defer cancel()
	unlock, err := h.poolActionLocks.lock(ctx, jobID)
	if err != nil {
		return hubJobEventPayload{}, fmt.Errorf("job %s cannot be reassigned: close action store unavailable", jobID)
	}
	defer unlock()
	h.mu.Lock()
	job := h.jobs[jobID]
	if job == nil || !job.Orphaned || job.Completed || job.Node == to {
		h.mu.Unlock()
		return hubJobEventPayload{}, errors.New("job reassignment rejected")
	}
	if _, knownNode := h.auth.Load().tokens[to]; !knownNode {
		h.mu.Unlock()
		return hubJobEventPayload{}, errors.New("job reassignment rejected")
	}
	h.mu.Unlock()
	// Intent creation and reassignment share the per-job lock. The database
	// check must not hold mu while it waits for a connection or query.
	// Fail closed on a configured store error: a restart must not erase the
	// fence. An inbox-less hub cannot create actions and warns once instead.
	if h.inbox == nil {
		h.poolStoreWarningOnce.Do(func() { h.logger.Warn("close action finality unchecked without inbox store") })
	} else {
		id, err := h.inbox.store.poolActionOwns(ctx, jobID)
		if err != nil {
			return hubJobEventPayload{}, fmt.Errorf("job %s cannot be reassigned: close action store unavailable", jobID)
		}
		if id != "" {
			return hubJobEventPayload{}, fmt.Errorf("job %s cannot be reassigned: close action %s is pending or awaiting terminal job state, pane release or its hand-over successor", jobID, id)
		}
		// The committed ladder binding is the durable interlock: while a bound
		// close can still act, the ownership transfer waits (hk 7934). The
		// lookup fails closed on an unreadable staged row.
		if _, bound, err := h.inbox.store.boundLadderStageForParent(ctx, jobID); err != nil {
			return hubJobEventPayload{}, fmt.Errorf("job %s cannot be reassigned: ladder close store unavailable", jobID)
		} else if bound {
			return hubJobEventPayload{}, fmt.Errorf("job %s cannot be reassigned: a bound ladder close can still act", jobID)
		}
	}
	h.mu.Lock()
	job = h.jobs[jobID]
	if job == nil || !job.Orphaned || job.Completed || job.Node == to {
		h.mu.Unlock()
		return hubJobEventPayload{}, errors.New("job reassignment rejected")
	}
	if _, knownNode := h.auth.Load().tokens[to]; !knownNode {
		h.mu.Unlock()
		return hubJobEventPayload{}, errors.New("job reassignment rejected")
	}
	from, epoch := job.Node, job.Epoch
	job.Reassigning = true
	h.mu.Unlock()
	err = h.transferJobOwner(ctx, jobID, from, to, epoch)
	h.mu.Lock()
	job.Reassigning = false
	if err != nil {
		h.mu.Unlock()
		return hubJobEventPayload{}, err
	}
	job.Epoch++
	if job.FencedNodes == nil {
		job.FencedNodes = make(map[string]uint64)
	}
	// A node may become the current owner again (A→B→A). Its old local epoch
	// is still fenced by the hub epoch comparison, but this node-level channel
	// must not deliver a revocation for the assignment it is about to own.
	delete(job.FencedNodes, to)
	if pending := h.pendingRevocations[to]; pending != nil {
		delete(pending, jobID)
		if len(pending) == 0 {
			delete(h.pendingRevocations, to)
		}
	}
	for node := range job.FencedNodes {
		job.FencedNodes[node] = job.Epoch
	}
	job.FencedNodes[from] = job.Epoch
	job.Reassignments = append(job.Reassignments, hubJobReassignment{From: from, To: to, Epoch: job.Epoch, At: h.now().UTC()})
	job.Node, job.Orphaned = to, false
	for node, epoch := range job.FencedNodes {
		h.enqueueRevocationLocked(node, hubJobRevokedEvent{Type: "job.revoked", JobID: jobID, Epoch: epoch})
	}
	payload := hubJobEventPayload{JobID: jobID, From: from, To: to, Epoch: job.Epoch, LastSeen: job.LastSeen}
	h.queueJobEventLocked("job.reassigned", payload)
	h.mu.Unlock()
	// The recipient also gets this on its next heartbeat/connect. Immediate
	// delivery narrows the window for an already-online receiving node.
	h.mu.Lock()
	newOwner := h.nodes[to]
	h.mu.Unlock()
	if newOwner != nil {
		newOwner.agent.queueAssignment(hubJobAssignedEvent{Type: "job.assigned", JobID: jobID, Epoch: payload.Epoch})
	}
	// The queue is also retried on reconnect and heartbeat; attempting now only
	// reduces the time to a local stop marker for an already-online predecessor.
	h.tryPendingRevocations(from)
	return payload, nil
}

func (h *HubServer) enqueueRevocationLocked(machineID string, event hubJobRevokedEvent) {
	pending := h.pendingRevocations[machineID]
	if pending == nil {
		pending = make(map[string]hubJobRevokedEvent)
		h.pendingRevocations[machineID] = pending
	}
	if prior, exists := pending[event.JobID]; !exists || prior.Epoch < event.Epoch {
		pending[event.JobID] = event
		h.queueJobEventLocked("job.revoked", hubJobEventPayload{JobID: event.JobID, Node: machineID, Epoch: event.Epoch})
	}
}

// queueJobEventLocked records only fixed job metadata for UI/event listeners.
// The caller owns h.mu.
func (h *HubServer) queueJobEventLocked(kind string, payload hubJobEventPayload) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return
	}
	node := payload.Node
	if node == "" {
		node = payload.From
	}
	h.recordUIEventWithJobLocked("job", strings.TrimPrefix(kind, "job."), node, payload.JobID, h.now().UTC())
	go h.broadcast(hubEvent{MachineID: node, Kind: kind, Payload: encoded, Received: h.now().UTC()})
}
