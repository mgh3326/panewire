package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const (
	relayUndeliverableReason    = "job_pane_closed"
	relayUnregisteredLaneReason = "lane_never_registered"
	relayUnregisteredLaneGrace  = 30 * time.Second
)

type endedLaneJob struct {
	job    *hubJobRecord
	closed time.Time
	reason string
}

type pendingUndeliverableNotice struct {
	inboxID                              int64
	key, lane, sender                    string
	jobID, reason, sourceLane, ownerLane string
	closed                               time.Time
	noRelay, noticesFiled, relayRetired  bool
	event                                hubJobEventPayload
	record                               handoffkeepRelayEvent
}

func (s *laneInboxStore) undecidedUndeliverableEvents() ([]pendingUndeliverableNotice, error) {
	ctx, done := s.op(s.life)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT event_key,id,relay_id,lane,sender,payload,class FROM lane_inbox WHERE kind='lane.event' AND delivery_stage IN ('','queued') AND NOT `+laneInboxSettled+` ORDER BY id`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []pendingUndeliverableNotice
	for rows.Next() {
		var item pendingUndeliverableNotice
		var raw string
		var class string
		if err := rows.Scan(&item.key, &item.inboxID, &item.record.ID, &item.lane, &item.sender, &raw, &class); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(raw), &item.event) != nil || !validProducerLaneEventID(item.event.EventID) || item.event.OwnerLane == "" {
			continue
		}
		item.key = relayEventDedupeKey("lane.event", item.event)
		item.event.DeliveryClass = class
		item.record.Kind, item.record.JobID = "lane.event", item.event.JobID
		item.record.Epoch, item.record.OwnerLane = int(item.event.Epoch), item.event.OwnerLane
		item.record.Machine, item.record.PaneID = item.sender, item.event.PaneID
		item.record.EventID, item.record.Text = item.event.EventID, item.event.Text
		events = append(events, item)
	}
	return events, rows.Err()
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
		gone, reason, ok := h.jobPaneGoneLocked(bound)
		if !ok {
			return endedLaneJob{}, false
		}
		return endedLaneJob{job: bound, closed: gone, reason: reason}, true
	}
	if bound := h.jobs[lane]; bound != nil {
		if !bound.Completed || bound.Orphaned {
			return endedLaneJob{}, false
		}
		gone, reason, ok := h.jobPaneGoneLocked(bound)
		if !ok {
			return endedLaneJob{}, false
		}
		return endedLaneJob{job: bound, closed: gone, reason: reason}, true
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
		closed, closeReason, gone := h.jobPaneGoneLocked(job)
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

func (h *HubServer) jobPaneGoneLocked(job *hubJobRecord) (time.Time, string, bool) {
	closed, reason, gone := job.PaneGoneAt, job.PaneGoneReason, job.PaneGone
	if !gone {
		closed, reason, gone = h.paneGoneEvidenceLocked(reportRelayRoute{Machine: job.Node, Pane: job.Pane, Job: job.JobID}, job.AgentLabel)
	}
	return closed, reason, gone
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
	for _, job := range h.jobs {
		if job.Node != machine || job.Pane != pane || job.Orphaned {
			continue
		}
		if !job.Completed || (!job.PaneGone && h.routePaneHeldLocked(reportRelayRoute{Machine: job.Node, Pane: job.Pane}, job.AgentLabel)) {
			h.mu.Unlock()
			return job.AgentLabel
		}
	}
	h.mu.Unlock()
	for lane, route := range loadReportRelayRoutes(h.reportRelayPath) {
		if route.Machine == machine && route.Pane == pane {
			return lane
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

func undeliverableNoticeJobID(lane, eventID string) string {
	digest := strings.TrimPrefix(undeliverableNoticeID(lane, eventID), "undeliverable:")
	return "undeliverable-" + digest
}

func (h *HubServer) notifyUndeliverableLaneEvent(ctx context.Context, event hubJobEventPayload, sourceLane string, route reportRelayRoute, ended endedLaneJob) bool {
	senderLane := sourceLane
	ownerLane := ""
	if ended.job != nil {
		ownerLane = ended.job.OwnerLane
	}
	if senderLane == "" && ownerLane == "" {
		return true
	}
	text := ""
	if ended.job == nil {
		text = "[panewire] undeliverable: " + event.EventID + " to " + event.OwnerLane + " — no lane route was registered within " + relayUnregisteredLaneGrace.String() + ""
	} else {
		successor := h.undeliverableSuccessor(ctx, ended.job, route)
		if successor == "" {
			successor = "none"
		}
		text = "[panewire] undeliverable: " + event.EventID + " to " + event.OwnerLane + " — the job's pane was observed gone at " + ended.closed.Format(time.RFC3339) + " (" + ended.reason + "); successor: " + successor
	}
	lanes := []string{senderLane}
	if ownerLane != "" && ownerLane != senderLane {
		lanes = append(lanes, ownerLane)
	}
	allFiled := true
	for _, lane := range lanes {
		if lane == "" {
			continue
		}
		noticeID := undeliverableNoticeID(event.OwnerLane, event.EventID)
		noticeJobID := undeliverableNoticeJobID(event.OwnerLane, event.EventID)
		if ended.job != nil {
			noticeJobID = ended.job.JobID
		}
		notice := hubJobEventPayload{
			JobID:      laneEventTransportID(lane, noticeID),
			OwnerLane:  lane,
			EventID:    noticeID,
			NotifyType: "info",
			Text:       text,
			Host:       "hub",
			Epoch:      1,
			Notice:     ownerNoticeFor(noticeJobID, "undeliverable", false),
		}
		result := h.relayLaneEventContext(ctx, notice, nil)
		if result.PersistFailed {
			allFiled = false
		}
	}
	return allFiled
}

func (h *HubServer) declareUndeliverable(key string, event hubJobEventPayload, configuredRoute reportRelayRoute, stored ...handoffkeepRelayEvent) bool {
	if !validProducerLaneEventID(event.EventID) {
		return false
	}
	rewrittenJobID := event.RoutedLane != ""
	terminalRoute := configuredRoute
	if rewrittenJobID {
		// RoutedLane keeps the inbox under the worker label, but terminal
		// evidence for a job-ID destination belongs to that exact job. A
		// stale label route may name a different, already-ended job.
		terminalRoute = reportRelayRoute{}
	}
	ended, ok := h.undeliverableLaneJob(event.OwnerLane, terminalRoute)
	if !ok {
		if rewrittenJobID {
			return false
		}
		if h.inbox == nil || configuredRoute.Machine != "" || configuredRoute.Pane != "" || !h.laneWasNeverRegistered(event.OwnerLane) {
			return false
		}
		if h.inbox.policy.inboxOnlyClass(event.OwnerLane, h.now()) != "" {
			return false
		}
		_, configuredLanes, routesAvailable := loadReportRelayRoutesForBounce(h.reportRelayPath)
		if !routesAvailable {
			return false
		}
		if _, exists := configuredLanes[event.OwnerLane]; exists {
			return false
		}
		created, found, err := h.inbox.store.eventCreatedAt(key)
		if err != nil || !found || h.now().Sub(created) < relayUnregisteredLaneGrace {
			return false
		}
		ended = endedLaneJob{closed: h.now().UTC(), reason: relayUnregisteredLaneReason}
		relayID := int64(0)
		if len(stored) > 0 {
			relayID = stored[0].ID
		}
		changed, err := h.inbox.store.declareUndeliverable(key, "unregistered:"+event.OwnerLane, ended.closed, ended.reason, event.SourceLane, "", relayID, event.DeliveryClass == "inbox", h.now().UTC())
		if err != nil {
			h.logger.Warn("undeliverable disposition was not recorded")
		}
		return changed
	}
	if h.inbox == nil {
		// Without an inbox row there is nowhere to persist the disposition.
		// Keep the historical best-effort notice-then-retire order.
		if !h.notifyUndeliverableLaneEvent(context.Background(), event, event.SourceLane, configuredRoute, ended) {
			return false
		}
		if len(stored) > 0 {
			h.retireRelayReplay(stored[0], relayUndeliverableReason)
		}
		return true
	}
	relayID := int64(0)
	if len(stored) > 0 {
		relayID = stored[0].ID
	}
	changed, err := h.inbox.store.declareUndeliverable(key, ended.job.JobID, ended.closed, ended.reason, event.SourceLane, ended.job.OwnerLane, relayID, event.DeliveryClass == "inbox", h.now().UTC())
	if err != nil {
		h.logger.Warn("undeliverable disposition was not recorded")
	}
	return changed
}

func (h *HubServer) laneWasNeverRegistered(lane string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.jobs[lane] != nil {
		return false
	}
	for _, job := range h.jobs {
		if job.AgentLabel == lane {
			return false
		}
	}
	return true
}

func (h *HubServer) retryUndeliverableInboxNotices(ctx context.Context) {
	if h.inbox == nil || !h.undeliverableMu.TryLock() {
		return
	}
	defer h.undeliverableMu.Unlock()
	// Preserve recovery for queued events whose destination becomes definitively
	// gone after receipt, and retry a transient disposition-write failure.
	undecided, err := h.inbox.store.undecidedUndeliverableEvents()
	if err != nil {
		h.logger.Warn("undeliverable discovery scan failed")
		return
	}
	routes := loadReportRelayRoutes(h.reportRelayPath)
	for _, item := range undecided {
		effectiveLane := item.event.OwnerLane
		if item.event.RoutedLane != "" {
			effectiveLane = item.event.RoutedLane
		}
		if item.lane != effectiveLane {
			continue
		}
		route := routes[item.event.OwnerLane]
		if item.event.RoutedLane != "" {
			if routedLaneRoute, ok := routes[item.event.RoutedLane]; ok {
				route = routedLaneRoute
			}
		}
		_, _, routed := h.resolveRelayRouteWithRoutes("lane.event", item.event, routes)
		if routed {
			continue
		}
		h.declareUndeliverable(item.key, item.event, route, item.record)
	}
	pending, err := h.inbox.store.pendingUndeliverableNotices()
	if err != nil {
		h.logger.Warn("undeliverable notice recovery scan failed")
		return
	}
	for _, item := range pending {
		var endedJob *hubJobRecord
		if item.reason != relayUnregisteredLaneReason {
			endedJob = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: item.jobID, OwnerLane: item.ownerLane}}
		}
		ended := endedLaneJob{job: endedJob, closed: item.closed, reason: item.reason}
		route := routes[item.event.OwnerLane]
		if !item.noticesFiled {
			if !h.notifyUndeliverableLaneEvent(ctx, item.event, item.sourceLane, route, ended) {
				continue
			}
			if err := h.inbox.store.markUndeliverableWork(item.key, true, false); err != nil {
				h.logger.Warn("undeliverable notice completion was not recorded")
				continue
			}
		}
		if item.relayRetired {
			continue
		}
		if item.noRelay {
			if err := h.inbox.store.markUndeliverableWork(item.key, false, true); err != nil {
				h.logger.Warn("undeliverable inbox-only completion was not recorded")
			}
			continue
		}
		if h.handoffkeep == nil || item.record.ID < 1 {
			continue
		}
		retired := h.retireRelayReplay(item.record, relayUndeliverableReason)
		if !retired {
			stored, found, readErr := h.handoffkeep.relayEvent(ctx, item.record.ID)
			retired = readErr == nil && found && (stored.DeliveredAt != "" || strings.HasPrefix(stored.DeliveredTo, relayReplayRetiredMarker))
		}
		if retired {
			if err := h.inbox.store.markUndeliverableWork(item.key, false, true); err != nil {
				h.logger.Warn("undeliverable relay retirement was not recorded")
			}
		}
	}
}
