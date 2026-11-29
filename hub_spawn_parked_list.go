package panewire

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/parkreason"
)

// The needs-person parked list (hk 7319, decision 554 A): the spawn requests
// parked for a reason a person must clear. The fleet status snapshot and GET
// /v1/state carry them in "parked"; the contract is docs/fleet-status.md
// "parked". Self-clearing parks are never listed (internal/parkreason).

// fleetParkedMax caps the "parked" array; parked_truncated says more exist.
const fleetParkedMax = 50

// FleetParked is one entry of the "parked" array.
type FleetParked struct {
	RequestID   string `json:"request_id"`
	Job         string `json:"job"`
	TaskID      int    `json:"task_id"`
	OwnerLane   string `json:"owner_lane"`
	Host        string `json:"host"`
	Reason      string `json:"reason"`
	Since       string `json:"since"`
	NextCheckAt string `json:"next_check_at"`
	Urgent      bool   `json:"urgent"`
}

// fleetParkedList is the "parked" array and its truncation flag, at the top
// level of the snapshot and of GET /v1/state.
type fleetParkedList struct {
	Parked          []FleetParked `json:"parked"`
	ParkedTruncated bool          `json:"parked_truncated,omitempty"`
}

// fleetParkedRead lists the requests parked for a needs-person reason at now,
// oldest wait first, at most fleetParkedMax of them.
func (h *HubServer) fleetParkedRead(ctx context.Context, now time.Time) (fleetParkedList, error) {
	list := fleetParkedList{Parked: []FleetParked{}}
	if h.inbox == nil {
		return list, nil
	}
	tasks, more, err := h.inbox.store.needsPersonParkedSpawns(ctx, now, fleetParkedMax)
	if err != nil {
		return list, err
	}
	for _, task := range tasks {
		list.Parked = append(list.Parked, fleetParkedEntry(task, now))
	}
	list.ParkedTruncated = more
	return list, nil
}

// needsPersonParkedSpawns reads the accepted, unbound rows whose reason set
// holds a needs-person code at now, oldest wait first. It answers at most
// limit of them and whether more exist. The SQL narrows the scan to the codes
// that can need a person, so a large self-clearing backlog cannot fill it; the
// class check in Go is the authority.
func (s *laneInboxStore) needsPersonParkedSpawns(parent context.Context, now time.Time, limit int) ([]hubSpawnTask, bool, error) {
	ctx, done := s.op(parent)
	defer done()
	patterns := parkreason.NeedsPersonPatterns()
	marks := make([]string, 0, len(patterns)+1)
	args := make([]any, 0, len(patterns)+3)
	for _, pattern := range patterns {
		marks = append(marks, "park_reason LIKE ?")
		args = append(args, "%"+pattern+"%")
	}
	// node_disconnected needs a person only after NodeDownGrace of its wait.
	marks = append(marks, "(park_reason LIKE ? AND park_reason_since_ms<=?)")
	args = append(args, "%"+parkreason.NodeDisconnected+"%", now.Add(-parkreason.NodeDownGrace).UnixMilli(), limit+1)
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE status='accepted' AND node_id IS NULL AND park_reason<>'' AND (`+strings.Join(marks, " OR ")+`) ORDER BY park_reason_since_ms,request_id LIMIT ?`), args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, false, err
		}
		if parkreason.Listed(task.ParkReason, now.Sub(spawnParkSince(task))) != "" {
			tasks = append(tasks, task)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	more := len(tasks) > limit
	if more {
		tasks = tasks[:limit]
	}
	return tasks, more, nil
}

// fleetParkedEntry is one row of the "parked" array. The host is the pinned
// host, else the tried host whose refusal names the listed cause. Urgent is the
// --urgency flag, else the task priority the notice path already read.
func fleetParkedEntry(task hubSpawnTask, now time.Time) FleetParked {
	code := parkreason.Listed(task.ParkReason, now.Sub(spawnParkSince(task)))
	host := hubSpawnArg(task.Request.Args, "--host")
	if host == "" || host == "auto" {
		host = spawnParkTriedHost(task.Tried, code)
	}
	urgent, explicit := fleet.UrgencyFlag(hubSpawnArg(task.Request.Args, "--urgency"))
	if !explicit {
		urgent = task.ParkPriority >= 0 && fleet.UrgentTaskPriority(task.ParkPriority)
	}
	taskID, _ := strconv.Atoi(hubSpawnArg(task.Request.Args, "--task"))
	return FleetParked{
		RequestID:   task.Request.RequestID,
		Job:         task.Job,
		TaskID:      taskID,
		OwnerLane:   task.Owner,
		Host:        host,
		Reason:      code,
		Since:       spawnParkSince(task).UTC().Format(time.RFC3339),
		NextCheckAt: task.NextCheck.UTC().Format(time.RFC3339),
		Urgent:      urgent,
	}
}

// spawnParkTriedHost names the first tried host whose refusal gives code, or
// "" when none does.
func spawnParkTriedHost(tried []hubSpawnTried, code string) string {
	if code == "" {
		return ""
	}
	for _, attempt := range tried {
		if attempt.Host != "" && parkCodeOfRefusal(strings.TrimPrefix(attempt.Reason, "hub_")) == code {
			return attempt.Host
		}
	}
	return ""
}

// spawnParkSince is when the task's current park reason set started, or the
// wait start for a row that predates the column.
func spawnParkSince(task hubSpawnTask) time.Time {
	if !task.ParkReasonSince.IsZero() {
		return task.ParkReasonSince
	}
	return task.ParkSince
}

// spawnParkClass names the class of a parked task's reason set at now:
// needs_person when a person must clear one of its codes, else self_clearing.
func spawnParkClass(task hubSpawnTask, now time.Time) string {
	if parkreason.Listed(task.ParkReason, now.Sub(spawnParkSince(task))) != "" {
		return string(parkreason.NeedsPerson)
	}
	return string(parkreason.SelfClearing)
}
