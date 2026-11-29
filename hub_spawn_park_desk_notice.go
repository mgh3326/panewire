// Operator-desk notice delivery for needs-person spawn parks (hk 7320). See
// docs/hub-spawn-operations.md#parked for the wire text and durable identity.
package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/parkreason"
)

const (
	spawnDefaultParkDeskNotice = 2 * time.Minute
	spawnParkDeskNoticePage    = 64
)

func (p PlacementPolicy) spawnParkDeskNotice() time.Duration {
	if p.SpawnParkDeskNoticeSeconds > 0 {
		return time.Duration(p.SpawnParkDeskNoticeSeconds) * time.Second
	}
	return spawnDefaultParkDeskNotice
}

// checkNeedsPersonParkDeskNotices sends one stable lane event for each
// needs-person reason set that has lasted through the configured delay.
func (h *HubServer) checkNeedsPersonParkDeskNotices(ctx context.Context, now time.Time) {
	if h.inbox == nil {
		return
	}
	h.mu.Lock()
	delay := h.placementPolicy.spawnParkDeskNotice()
	h.mu.Unlock()
	h.parkNoticeMu.Lock()
	cursor := h.parkDeskNoticeCursor
	h.parkNoticeMu.Unlock()
	tasks, err := h.inbox.store.needsPersonParkDeskNoticeCandidates(ctx, now, delay, cursor, spawnParkDeskNoticePage)
	if err != nil {
		h.logger.Warn("hub spawn park desk notice scan failed", "error", err)
		return
	}
	last := len(tasks) < spawnParkDeskNoticePage
	outages := 0
	complete := true
	for _, task := range tasks {
		h.advanceParkDeskNoticeCursor(task)
		code := parkreason.Listed(task.ParkReason, now.Sub(spawnParkSince(task)))
		if code == "" {
			continue
		}
		notifyType, skip, outage := h.parkDeskNoticeType(ctx, task)
		if outage {
			outages++
			h.logger.Warn("hub spawn park desk notice priority unread", "request_id", task.Request.RequestID)
			if outages >= spawnParkNoticeOutages {
				complete = false
				break
			}
			continue
		}
		if skip {
			continue
		}
		current, err := h.inbox.store.spawnTask(ctx, task.Request.RequestID)
		if err != nil || !sameNeedsPersonPark(current, task, h.now().UTC()) {
			continue
		}
		event := spawnParkDeskNoticeEvent(current, code, notifyType, now)
		result := h.relayLaneEventContext(ctx, event, nil)
		if spawnParkNoticeRejected(result) {
			h.logger.Warn("hub spawn park desk notice rejected", "request_id", task.Request.RequestID, "status", result.PersistStatus)
			continue
		}
		if result.PersistFailed {
			continue
		}
		changed, err := h.inbox.store.recordSpawnParkDeskNotice(ctx, current)
		if err != nil {
			h.logger.Warn("hub spawn park desk notice not recorded", "request_id", task.Request.RequestID, "error", err)
			continue
		}
		if !changed {
			h.logger.Warn("hub spawn park desk notice left unrecorded", "request_id", task.Request.RequestID, "reason", task.ParkReason)
		}
	}
	if last && complete {
		h.parkNoticeMu.Lock()
		h.parkDeskNoticeCursor = spawnParkNoticeCursor{}
		h.parkNoticeMu.Unlock()
	}
}

func sameNeedsPersonPark(current, scanned hubSpawnTask, now time.Time) bool {
	return current.Status == "accepted" && current.Node == nil && current.Attempt == scanned.Attempt &&
		current.ParkReason == scanned.ParkReason && current.ParkReasonSince.Equal(scanned.ParkReasonSince) &&
		(current.Expires.IsZero() || now.Before(current.Expires)) &&
		parkreason.Listed(current.ParkReason, now.Sub(spawnParkSince(current))) != ""
}

func (h *HubServer) advanceParkDeskNoticeCursor(task hubSpawnTask) {
	h.parkNoticeMu.Lock()
	h.parkDeskNoticeCursor = spawnParkNoticeCursor{since: spawnParkSince(task).UnixMilli(), request: task.Request.RequestID}
	h.parkNoticeMu.Unlock()
}

func (h *HubServer) parkDeskNoticeType(ctx context.Context, task hubSpawnTask) (notifyType string, skip, outage bool) {
	flag := hubSpawnFlagArg(task.Request.Args, "--urgency")
	priority := task.ParkPriority
	if urgent, explicit := fleet.UrgencyFlag(flag); explicit {
		if urgent {
			return "blocked", false, false
		}
		return "info", false, false
	}
	if priority < 0 {
		read, down, err := h.readDeskParkedSpawnPriority(ctx, task)
		if down {
			return "", false, true
		}
		if err != nil || read < 0 {
			return "", true, false
		}
		priority = read
	}
	if fleet.UrgentTaskPriority(priority) {
		return "blocked", false, false
	}
	return "info", false, false
}

// readDeskParkedSpawnPriority uses the hub's configured handoffkeep client.
// A missing or unparsable --task, or no handoffkeep client, is permanent, so
// it stores non-urgent at once. A real hk request failure counts against the
// same park stretch and eventually falls back to non-urgent, so an outage
// cannot defer the desk line forever.
func (h *HubServer) readDeskParkedSpawnPriority(ctx context.Context, task hubSpawnTask) (priority int, down bool, err error) {
	priority = 0
	id, parseErr := strconv.ParseInt(hubSpawnFlagArg(task.Request.Args, "--task"), 10, 64)
	if parseErr != nil || id < 1 || h.handoffkeep == nil {
		return h.storeDeskParkPriorityZero(ctx, task)
	}
	status, payload, readErr := h.handoffkeep.do(ctx, http.MethodGet, h.handoffkeep.endpoint("/v1/tasks/"+strconv.FormatInt(id, 10)), nil)
	switch {
	case readErr != nil:
		return h.recordDeskParkPriorityFailure(ctx, task, true, readErr)
	case status == http.StatusNotFound:
	case status == http.StatusOK:
		var read struct {
			ID       int64  `json:"id"`
			Priority int    `json:"priority"`
			State    string `json:"state"`
		}
		if json.Unmarshal(payload, &read) != nil || read.ID != id || read.State == "" || read.Priority < 0 {
			return h.recordDeskParkPriorityFailure(ctx, task, false, fmt.Errorf("task priority response unreadable"))
		}
		priority = read.Priority
	default:
		if status == http.StatusUnauthorized || status == http.StatusRequestTimeout || status == http.StatusTooEarly || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
			return h.recordDeskParkPriorityFailure(ctx, task, true, fmt.Errorf("handoffkeep task read status %d", status))
		}
		return h.recordDeskParkPriorityFailure(ctx, task, false, fmt.Errorf("handoffkeep task read status %d", status))
	}
	changed, err := h.inbox.store.recordSpawnParkPriority(ctx, task, priority)
	if err != nil || !changed {
		return -1, false, err
	}
	return priority, false, nil
}

func (h *HubServer) recordDeskParkPriorityFailure(ctx context.Context, task hubSpawnTask, outage bool, cause error) (int, bool, error) {
	count, gaveUp, err := h.inbox.store.recordSpawnParkPriorityFailure(ctx, task, spawnParkPriorityFailures)
	if err != nil {
		return -1, false, err
	}
	if !gaveUp {
		if count == 1 {
			h.logger.Warn("hub spawn park desk notice task unreadable", "request_id", task.Request.RequestID, "error", cause)
		}
		return -1, outage, nil
	}
	h.logger.Warn("hub spawn park desk notice task unreadable; judged not urgent", "request_id", task.Request.RequestID, "passes", count, "error", cause)
	return h.storeDeskParkPriorityZero(ctx, task)
}

// storeDeskParkPriorityZero judges the parked row non-urgent for good. It is
// the answer for a permanent condition and for a failure that outlasted its
// retries.
func (h *HubServer) storeDeskParkPriorityZero(ctx context.Context, task hubSpawnTask) (int, bool, error) {
	changed, err := h.inbox.store.recordSpawnParkPriority(ctx, task, 0)
	if err != nil || !changed {
		return -1, false, err
	}
	return 0, false, nil
}

func spawnParkDeskNoticeEvent(task hubSpawnTask, code, notifyType string, now time.Time) hubJobEventPayload {
	entry := fleetParkedEntry(task, now)
	if entry.Host == "" {
		entry.Host = "-"
	}
	taskID := "-"
	if entry.TaskID > 0 {
		taskID = fmt.Sprint(entry.TaskID)
	}
	owner := task.Owner
	if owner == "" {
		owner = "-"
	}
	line := fmt.Sprintf("[panewire] SPAWN_NEEDS_PERSON %s task=%s host=%s reason=%s since=%s clears=%s owner=%s request=%s",
		task.Job, taskID, entry.Host, code, spawnParkSince(task).UTC().Format(time.RFC3339), parkreason.Clears(code), owner, task.Request.RequestID)
	eventID := fmt.Sprintf("spawn-needs-person:%s:%s", task.Request.RequestID, task.ParkReason)
	return hubJobEventPayload{
		EventID:    eventID,
		JobID:      task.Job,
		OwnerLane:  "operator-desk",
		NotifyType: notifyType,
		Text:       utf8PrefixWithin(line, laneEventTextLimit),
		Host:       "hub",
		Epoch:      1,
	}
}

func (s *laneInboxStore) needsPersonParkDeskNoticeCandidates(parent context.Context, now time.Time, delay time.Duration, after spawnParkNoticeCursor, limit int) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	patterns := parkreason.NeedsPersonPatterns()
	marks := make([]string, 0, len(patterns)+1)
	args := make([]any, 0, len(patterns)+5)
	for _, pattern := range patterns {
		marks = append(marks, "park_reason LIKE ?")
		args = append(args, "%"+pattern+"%")
	}
	nodeDownAge := delay
	if nodeDownAge < parkreason.NodeDownGrace {
		nodeDownAge = parkreason.NodeDownGrace
	}
	marks = append(marks, "(park_reason LIKE ? AND park_reason_since_ms<=?)")
	args = append(args, "%"+parkreason.NodeDisconnected+"%", now.Add(-nodeDownAge).UnixMilli())
	args = append([]any{now.Add(-delay).UnixMilli()}, args...)
	args = append(args, now.UnixMilli(), after.since, after.since, after.request, limit)
	query := `SELECT ` + spawnTaskColumns + ` FROM spawn_operations WHERE status='accepted' AND node_id IS NULL AND park_reason<>'' AND park_reason_since_ms>0 AND park_reason_since_ms<=? AND park_desk_notice_reason<>park_reason AND (` + strings.Join(marks, " OR ") + `) AND (expires_ms=0 OR expires_ms>?) AND (park_reason_since_ms>? OR (park_reason_since_ms=? AND request_id>?)) ORDER BY park_reason_since_ms,request_id LIMIT ?`
	rows, err := s.db.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := make([]hubSpawnTask, 0, limit)
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (s *laneInboxStore) recordSpawnParkDeskNotice(parent context.Context, task hubSpawnTask) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET park_desk_notice_reason=? WHERE request_id=? AND attempt=? AND park_reason=? AND status='accepted' AND node_id IS NULL`), task.ParkReason, task.Request.RequestID, task.Attempt, task.ParkReason)
	if err != nil {
		return false, err
	}
	n, _ := s.dialect.rowsMatched(result)
	return n == 1, nil
}
