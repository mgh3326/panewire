package panewire

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Drain wake (hk 4473, operator decision 233). A design lane whose in-flight
// work falls to relay.drain_wake_threshold while hk still lists dispatchable
// backlog for its lane gets one line typed into its pane: "N backlog, M in work:
// dispatch the next batch". The line goes out on the drain edge, and at most
// once per relay.drain_wake_interval. Confirmed task IDs suppress unchanged
// repeats in memory. It is an interim until hk 4376 (a
// hub-owned queue) replaces the hk read. Policy: docs/quiet-delivery.md.

// drainWakeTaskLimit is the hk page size for the backlog read. The read
// follows the cursor until a short page.
const drainWakeTaskLimit = 1000

// drainWakeLane is one design lane's drain state. Only the lane-stall sweep
// goroutine touches it, under laneStallMu.
type drainWakeLane struct {
	known            bool      // an observation has been taken
	drained          bool      // the last observation was at or below the threshold
	pending          bool      // drained since the last written line and still owed one
	lastSent         time.Time // when the last line was queued; zero before the first
	unsaved          bool      // the last save of pending or lastSent failed; retried on the next sweep
	gen              uint64    // generation of the last queued line
	owedBy           string    // edge, unconfirmed or restored; process memory only
	pendingGen       uint64    // newest queued generation belonging to the current owed drain
	lastConfirmedGen uint64    // newest generation confirmed by the writer
	lastIDs          []int64   // sorted dispatchable IDs from the last confirmed line
	drainedJobs      []string  // active jobs at the last observation above threshold
}

// drainWakeDelivery is the writer's confirmation that line gen of lane was
// written to the node.
type drainWakeDelivery struct {
	lane string
	gen  uint64
	ids  []int64
}

// sweepDrainWakes runs in the lane-stall sweep goroutine after the stall
// observation. A lane first seen idle gets no line: the line answers a drain,
// and a lane only drains after it has had work. A line stays owed until the
// writer confirms it was written; a queued line the writer never wrote is sent
// again once the interval has passed. The owed line and the last queue time are
// kept in the inbox store (drain_wake_lanes), so a hub restart keeps them.
func (h *HubServer) sweepDrainWakes(ctx context.Context, now time.Time) {
	if h.inbox == nil || h.inbox.policy == nil {
		return
	}
	if h.drainWake == nil {
		owed, err := h.inbox.store.drainWakeOwed(ctx)
		if err != nil {
			h.loopNoteSilentError(loopLaneStallDrainWake, "hub_drain_wake.go:drainWakeOwed", err)
			h.logger.Warn("drain wake skipped: owed lines unreadable; retrying on the next sweep", "error", err)
			return
		}
		h.loopClearSilent("hub_drain_wake.go:drainWakeOwed")
		h.drainWake = owed
	}
	if h.drainWakeDelivered == nil {
		h.drainWakeDelivered = make(chan drainWakeDelivery, 64)
	}
	h.drainWakeSettle(ctx)
	h.loopTick(loopLaneStallDrainWake)
	if unreported, overdue := h.drainWakeReportLag(now); unreported {
		// A connected host has not heartbeated its active jobs since its hello,
		// so every lane count is a lower bound. Observe nothing; keep each lane's state.
		// Inside drainWakeReportGrace of its connect this is a normal reconnect, not an error.
		if overdue {
			h.loopNoteSilentError(loopLaneStallDrainWake, "hub_drain_wake.go:unreported", nil)
		} else {
			h.loopClearSilent("hub_drain_wake.go:unreported")
		}
		return
	}
	h.loopClearSilent("hub_drain_wake.go:unreported")
	routes := loadReportRelayRoutes(h.reportRelayPath)
	for lane := range routes {
		if ctx.Err() != nil {
			// Budget spent: the unobserved lanes keep their state for the next sweep.
			return
		}
		if !h.inbox.policy.designLane(lane) {
			continue
		}
		state := h.drainWake[lane]
		if state == nil {
			state = &drainWakeLane{}
			h.drainWake[lane] = state
		}
		before := *state
		h.drainWakeLaneStep(ctx, lane, state, routes, now)
		if !before.pending && state.pending {
			h.loopNoteMade(loopLaneStallDrainWake, lane)
		}
		if before.pending && !state.pending {
			h.loopNoteDone(loopLaneStallDrainWake, lane)
		}
		if !state.lastSent.Equal(before.lastSent) {
			h.loopNoteDone(loopLaneStallDrainWake, lane)
		}
		if state.pending == before.pending && state.lastSent.Equal(before.lastSent) && !state.unsaved {
			continue
		}
		h.persistDrainWake(ctx, lane, state)
	}
}

// drainWakeSettle applies the writer's confirmations and retries every save
// that failed. It reads no active jobs, so it runs even while a host is
// unreported; a failed save is never left behind for a later sweep to skip.
func (h *HubServer) drainWakeSettle(ctx context.Context) {
	for settled := false; !settled; {
		select {
		case done := <-h.drainWakeDelivered:
			state := h.drainWake[done.lane]
			if state == nil {
				continue
			}
			if done.gen > state.lastConfirmedGen {
				state.lastConfirmedGen = done.gen
				state.lastIDs = append([]int64(nil), done.ids...)
			}
			if state.pending && state.pendingGen == done.gen {
				state.pendingGen, state.pending = 0, false
				state.owedBy = ""
				h.persistDrainWake(ctx, done.lane, state)
			}
		default:
			settled = true
		}
	}
	for lane, state := range h.drainWake {
		if state.unsaved {
			h.persistDrainWake(ctx, lane, state)
		}
	}
}

// persistDrainWake writes one lane's state. A failed write stays dirty so the
// next sweep writes it again.
func (h *HubServer) persistDrainWake(ctx context.Context, lane string, state *drainWakeLane) {
	if err := h.inbox.store.saveDrainWake(ctx, lane, state); err != nil {
		state.unsaved = true
		h.logger.Warn("drain wake state not saved; retrying on the next sweep", "lane", lane, "error", err)
		return
	}
	state.unsaved = false
}

// drainWakeLaneStep advances one lane's drain state by one observation.
func (h *HubServer) drainWakeLaneStep(ctx context.Context, lane string, state *drainWakeLane, routes map[string]reportRelayRoute, now time.Time) {
	threshold := h.inbox.policy.Relay.DrainWakeThreshold
	interval := h.inbox.policy.Relay.drainWakeInterval
	inFlight := h.laneActiveJobCount(lane, routes)
	if inFlight > threshold {
		state.known, state.drained, state.pending, state.pendingGen = true, false, false, 0
		state.owedBy = ""
		state.drainedJobs = h.laneActiveJobIDs(lane, routes)
		return
	}
	if state.known && !state.drained {
		state.pending = true
		state.owedBy = "edge"
		// The drain edge is durable before any read or enqueue, so a restart
		// after this point still owes the line.
		h.persistDrainWake(ctx, lane, state)
	}
	state.known, state.drained = true, true
	if !state.pending {
		return
	}
	if !state.lastSent.IsZero() && now.Sub(state.lastSent) < interval {
		return
	}
	route, agent, routed := h.resolveRelayRoute("lane.event", hubJobEventPayload{OwnerLane: lane})
	if !routed || route.Sink || route.Pane == "" || agent == nil {
		// Unrouted: the line stays owed and the next sweep retries.
		return
	}
	backlogIDs, err := h.drainWakeBacklog(ctx, lane, drainWakeProject(lane))
	if err != nil {
		h.logger.Warn("drain wake skipped: hk backlog unavailable; retrying on the next sweep", "lane", lane, "error", err)
		return
	}
	if len(backlogIDs) == 0 {
		// Nothing open for the lane's project: the drain owes no line. The
		// remembered set goes too, so a later drain that finds the same IDs
		// again (a held task released) is not taken as unchanged. Every line
		// queued so far is settled as superseded, so a late confirmation of one
		// of them cannot restore the cleared set in drainWakeSettle.
		state.pending, state.pendingGen, state.owedBy = false, 0, ""
		state.lastIDs = nil
		state.lastConfirmedGen = state.gen
		h.persistDrainWake(ctx, lane, state)
		return
	}
	// hk 4631: the heartbeat drops live jobs (its 32-entry cap, its idle
	// retirement), so it can read zero while hk still shows claimed work. The
	// in-work count is the larger of the two; the line stays owed while it is
	// above the threshold. hk's developing and reviewing states are trusted as
	// in work, so a stale row there holds the line until it is closed in hk.
	hkInWork, err := h.drainWakeInWork(ctx, drainWakeProject(lane))
	if err != nil {
		h.logger.Warn("drain wake skipped: hk in-work unavailable; retrying on the next sweep", "lane", lane, "error", err)
		return
	}
	inFlight = max(inFlight, hkInWork)
	if inFlight > threshold {
		return
	}
	if len(state.lastIDs) > 0 && equalInt64s(backlogIDs, state.lastIDs) {
		state.pending, state.pendingGen, state.owedBy = false, 0, ""
		h.persistDrainWake(ctx, lane, state)
		h.emitFleet(fleetEvent{Kind: "drain_wake", Job: lane, Outcome: "skipped", Reason: "unchanged_backlog", Detail: "lane=" + lane})
		return
	}
	owedBy := state.owedBy
	if state.pendingGen != 0 && state.lastConfirmedGen < state.pendingGen {
		owedBy = "unconfirmed"
	}
	if owedBy == "" {
		owedBy = "restored"
	}
	// The owed state and the queue time are saved before the line is queued, so
	// a restart after the writer sends it keeps the interval. A failed save keeps
	// the line owed and queues nothing; the next sweep tries again.
	prevSent := state.lastSent
	state.lastSent = now
	h.persistDrainWake(ctx, lane, state)
	if state.unsaved {
		state.lastSent = prevSent
		return
	}
	state.gen++
	gen := state.gen
	delivered := h.drainWakeDelivered
	text := drainWakeText(len(backlogIDs), inFlight)
	event := hubRelayInjectEvent{Type: "relay.inject", JobID: laneEventTransportID(lane, "drain-wake"), Pane: route.Pane, Text: text}
	event.Delivered = func() {
		select {
		case delivered <- drainWakeDelivery{lane: lane, gen: gen, ids: append([]int64(nil), backlogIDs...)}:
		default:
			// The sweep is behind: the line stays owed and is sent again after the interval.
		}
	}
	if !h.queueWakeLine(agent, event) {
		// Not queued: the queue time is not a send, so restore it and let the next sweep retry.
		state.lastSent = prevSent
		h.persistDrainWake(ctx, lane, state)
		h.emitFleet(fleetEvent{Kind: "drain_wake", Job: lane, Outcome: "skipped", Reason: "unrouted", Detail: "lane=" + lane})
		return
	}
	// Queued, not written: the line stays owed until the writer confirms it.
	state.pendingGen = gen
	h.emitFleet(fleetEvent{Kind: "drain_wake", Job: lane, Outcome: "sent", Reason: "drained", Detail: fmt.Sprintf("lane=%s backlog=%d in_flight=%d pane=%s owed_by=%s drained_jobs=%s", lane, len(backlogIDs), inFlight, route.Pane, owedBy, strings.Join(state.drainedJobs, ","))})
}

// drainWakeReportGrace is how long a connected host may stay unreported after
// it connects before the sweep counts the skip as a silent error. The first
// heartbeat carries the active jobs, so a shorter wait is a normal reconnect.
// The stale-after bound (30s by default) measures connection liveness, not how
// late a first report can land, so it does not fit here.
const drainWakeReportGrace = 2 * time.Minute

// drainWakeReportLag reports whether a connected host has not yet heartbeated
// its active jobs since its hello (unreported), and whether one of them has
// stayed unreported past drainWakeReportGrace since its connect (overdue). The
// hello empties activeJobs, so until that heartbeat a drain read is not a drain
// (hk 4567). The connect time is the record's stateSince: a repeated hello on
// the same connection keeps it.
func (h *HubServer) drainWakeReportLag(now time.Time) (unreported, overdue bool) {
	auth := h.auth.Load()
	h.mu.Lock()
	defer h.mu.Unlock()
	ids, _ := h.drainWakeNodeReportStatusLocked(auth)
	for _, machineID := range ids {
		if now.Sub(h.nodes[machineID].stateSince) > drainWakeReportGrace {
			overdue = true
		}
	}
	return len(ids) != 0, overdue
}

// drainWakeNodeReportStatus snapshots connected nodes whose reports are still
// owed and configured nodes that are disconnected. The connected state comes
// from the same registration state used by drainWakeReportLag.
func (h *HubServer) drainWakeNodeReportStatus() (unreported, offline []string) {
	auth := h.auth.Load()
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.drainWakeNodeReportStatusLocked(auth)
}

// drainWakeNodeReportStatusLocked computes report status while the caller
// holds h.mu, so a gate can pair it with its reviewer snapshot atomically.
func (h *HubServer) drainWakeNodeReportStatusLocked(auth *hubAuthSet) (unreported, offline []string) {
	unreported = []string{}
	offline = []string{}
	for machineID, record := range h.nodes {
		if record.state == "connected" {
			if !record.activeReported {
				unreported = append(unreported, machineID)
			}
		}
	}
	if auth != nil {
		for machineID := range auth.tokens {
			if machineID == hubOperatorMachineID {
				continue
			}
			if record := h.nodes[machineID]; record == nil || record.state != "connected" {
				offline = append(offline, machineID)
			}
		}
	}
	sort.Strings(unreported)
	sort.Strings(offline)
	return unreported, offline
}

// drainWakeOwed reads the owed lines and last sends. A lane's known and drained
// flags are not stored: a restored lane is treated as drained, so only an owed
// line carries over, and a lane first seen after the restart still gets no line
// until it drains.
func (s *laneInboxStore) drainWakeOwed(ctx context.Context) (map[string]*drainWakeLane, error) {
	ctx, cancel := s.op(ctx)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT lane,pending,last_sent FROM drain_wake_lanes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	owed := make(map[string]*drainWakeLane)
	for rows.Next() {
		var lane string
		var pending, sentMS int64
		if err := rows.Scan(&lane, &pending, &sentMS); err != nil {
			return nil, err
		}
		state := &drainWakeLane{known: true, drained: true, pending: pending != 0}
		if pending != 0 {
			state.owedBy = "restored"
		}
		if sentMS > 0 {
			state.lastSent = time.UnixMilli(sentMS).UTC()
		}
		owed[lane] = state
	}
	return owed, rows.Err()
}

// saveDrainWake writes one lane's owed line and last send.
func (s *laneInboxStore) saveDrainWake(ctx context.Context, lane string, state *drainWakeLane) error {
	ctx, cancel := s.op(ctx)
	defer cancel()
	var pending, sentMS int64
	if state.pending {
		pending = 1
	}
	if !state.lastSent.IsZero() {
		sentMS = state.lastSent.UnixMilli()
	}
	_, err := s.db.ExecContext(ctx, s.q(s.dialect.upsert(`INSERT INTO drain_wake_lanes(lane,pending,last_sent) VALUES(?,?,?)`, "lane", s.dialect.assignIncoming("pending", "last_sent"))), lane, pending, sentMS)
	return err
}

// drainWakeOpenStates are the hk task states that count as a lane's open
// backlog: the two pre-start states (hk internal/store/states.go). backlog is
// the queued work; unstarted is hk's open pre-start state. hk has no "ready".
var drainWakeOpenStates = []string{"backlog", "unstarted"}

// drainWakeInWorkStates are the hk task states that count as work in flight for
// a project (hk 4631): a task a job has claimed is developing or reviewing.
var drainWakeInWorkStates = []string{"developing", "reviewing"}

// drainWakeBacklog returns sorted dispatchable task IDs across both open
// states. hk filters project and state server side; lane, decision and wait
// exclusions happen here.
func (h *HubServer) drainWakeBacklog(ctx context.Context, lane, project string) ([]int64, error) {
	var tasks []handoffkeepTask
	for _, state := range drainWakeOpenStates {
		page, err := h.drainWakeStateTasks(ctx, project, state)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, page...)
	}
	ids := make([]int64, 0, len(tasks))
	for _, task := range tasks {
		if task.Lane == lane && !task.AwaitingDecision {
			ids = append(ids, task.ID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unique := ids[:0]
	for _, id := range ids {
		if len(unique) == 0 || unique[len(unique)-1] != id {
			unique = append(unique, id)
		}
	}
	ids = unique
	if len(ids) == 0 {
		return ids, nil
	}
	waits, err := h.handoffkeep.openWaitTaskIDs(ctx)
	if err != nil {
		return nil, err
	}
	dispatchable := ids[:0]
	for _, id := range ids {
		if _, held := waits[id]; !held {
			dispatchable = append(dispatchable, id)
		}
	}
	return dispatchable, nil
}

// drainWakeInWork counts hk tasks for project in each in-work state, leaving out
// the ones awaiting an operator decision, as drainWakeBacklog does.
func (h *HubServer) drainWakeInWork(ctx context.Context, project string) (int, error) {
	return h.drainWakeCount(ctx, project, drainWakeInWorkStates)
}

// drainWakeCount sums drainWakeStateCount over states.
func (h *HubServer) drainWakeCount(ctx context.Context, project string, states []string) (int, error) {
	total := 0
	for _, state := range states {
		count, err := h.drainWakeStateCount(ctx, project, state)
		if err != nil {
			return 0, err
		}
		total += count
	}
	return total, nil
}

// drainWakeStateCount counts every task except tasks awaiting an operator
// decision. The in-work count keeps this established rule.
func (h *HubServer) drainWakeStateCount(ctx context.Context, project, state string) (int, error) {
	tasks, err := h.drainWakeStateTasks(ctx, project, state)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, task := range tasks {
		if !task.AwaitingDecision {
			count++
		}
	}
	return count, nil
}

// drainWakeStateTasks reads every page in ID order. An unadvancing cursor is
// an error, not a partial count.
func (h *HubServer) drainWakeStateTasks(ctx context.Context, project, state string) ([]handoffkeepTask, error) {
	var all []handoffkeepTask
	var afterID int64
	for {
		tasks, err := h.handoffkeep.listTasks(ctx, project, state, afterID, drainWakeTaskLimit)
		if err != nil {
			return nil, err
		}
		all = append(all, tasks...)
		if len(tasks) < drainWakeTaskLimit {
			return all, nil
		}
		next := tasks[len(tasks)-1].ID
		if next <= afterID {
			return nil, errors.New("handoffkeep task cursor did not advance")
		}
		afterID = next
	}
}

func equalInt64s(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (h *HubServer) laneActiveJobIDs(lane string, routes map[string]reportRelayRoute) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	seen := make(map[string]struct{})
	for _, record := range h.nodes {
		for _, job := range record.activeJobs {
			if job.JobID == "" {
				continue
			}
			if job.OwnerLane != lane {
				owner, routed := routes[job.OwnerLane]
				if !routed || owner.Parent != lane {
					continue
				}
			}
			seen[job.JobID] = struct{}{}
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) > 5 {
		ids = ids[:5]
	}
	return ids
}

// drainWakeProject maps a design lane to its hk project: the lane name without
// the -design suffix (panewire-design → panewire).
func drainWakeProject(lane string) string {
	return strings.TrimSuffix(lane, "-design")
}

func drainWakeText(backlog, inFlight int) string {
	return fmt.Sprintf("%d backlog, %d in work: dispatch the next batch", backlog, inFlight)
}
