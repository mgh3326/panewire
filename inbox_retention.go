package panewire

import (
	"database/sql"
	"encoding/json"
	"time"
)

// laneInboxTerminal is shared by retention and replay. Must-ack work completes
// only on ack; automatic interrupt read-on-insert never completes an item.
const laneInboxTerminal = `(delivery_stage='undeliverable' OR superseded_at>0 OR acked_at>0 OR (must_ack=0 AND (delivered_at>0 OR (class='inbox' AND read_at>0))))`

// laneInboxSettled is the evidence that the receiver already has an item:
// superseded, acked, confirmed delivered, or read by the receiver. A read
// stamped at insert (a non-must-ack interrupt) is not the receiver's read, so
// it never counts.
const laneInboxSettled = `(delivery_stage='undeliverable' OR superseded_at>0 OR acked_at>0 OR delivered_at>0 OR (read_at>0 AND (must_ack=1 OR class='inbox')))`

// settled reports whether the inbox already holds the event key as an item
// the receiver has been given. An absent item is not settled.
func (s *laneInboxStore) settled(key string) (bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	var settled bool
	where, args := s.eventKeyPredicate(key)
	err := s.db.QueryRowContext(ctx, s.q(`SELECT `+laneInboxSettled+` FROM lane_inbox WHERE `+where), args...).Scan(&settled)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return settled, err
}

func (s *laneInboxStore) undeliverable(key string) (bool, bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	where, args := s.eventKeyPredicate(key)
	var undeliverable, disposition bool
	err := s.db.QueryRowContext(ctx, s.q(`SELECT delivery_stage=?,undeliverable_job_id<>'' FROM lane_inbox WHERE `+where), append([]any{laneInboxStageUndeliverable}, args...)...).Scan(&undeliverable, &disposition)
	if err == sql.ErrNoRows {
		return false, false, nil
	}
	return undeliverable, disposition, err
}

// prune keeps all unread work, pending deliveries, and evidence touched within
// the replay window. Ranking includes every item, so K means newest K per lane,
// not K completed items in addition to an arbitrarily large unread backlog.
func (s *laneInboxStore) prune(now time.Time, policy inboxRetentionPolicy) (int64, error) {
	ctx, done := s.op(s.life)
	defer done()
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err := s.dialect.beforeInboxPrune(ctx, tx); err != nil {
		return 0, err
	}
	result, err := tx.ExecContext(ctx, s.q(`WITH ranked AS (
 SELECT id, ROW_NUMBER() OVER (PARTITION BY lane ORDER BY created_at DESC,id DESC) AS lane_rank FROM lane_inbox
 ) DELETE FROM lane_inbox WHERE (created_at<? OR id IN (SELECT id FROM ranked WHERE lane_rank>?))
 AND `+laneInboxTerminal+`
 AND NOT `+laneInboxUnread+`
	 AND NOT (delivery_stage='undeliverable' AND undeliverable_job_id<>'' AND (undeliverable_notices_filed=0 OR undeliverable_relay_retired=0))
 AND created_at<? AND read_at<? AND acked_at<? AND delivered_at<? AND superseded_at<?
 AND NOT (acked_at=0 AND superseded_at=0 AND ((hold_until>0 AND digest_batch='') OR (digest_at>0 AND digest_batch='')))
 AND NOT EXISTS (SELECT 1 FROM lane_inbox_batches b WHERE b.sent IN (0,2) AND (b.id=lane_inbox.digest_batch OR b.id=lane_inbox.escalation_batch))`), now.Add(-time.Duration(policy.Days)*24*time.Hour).UnixMilli(), policy.PerLane, now.Add(-relayReplayMaxAge).UnixMilli(), now.Add(-relayReplayMaxAge).UnixMilli(), now.Add(-relayReplayMaxAge).UnixMilli(), now.Add(-relayReplayMaxAge).UnixMilli(), now.Add(-relayReplayMaxAge).UnixMilli())
	if err != nil {
		return 0, err
	}
	count, err := s.dialect.rowsMatched(result)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	if count > 0 {
		// A lane can lose its last row. Pruned rows are never unread, so no
		// lane's unread set moves, but the lane list does.
		s.noteInboxChanged("")
	}
	return count, nil
}

// pruneInbox owns its schedule under flushMu, including when digest delivery
// is disabled or backing off. A failed prune retries at the next hourly pass.
func (h *HubServer) pruneInbox() {
	if h.inbox == nil || !h.inbox.flushMu.TryLock() {
		return
	}
	defer h.inbox.flushMu.Unlock()
	now := h.now().UTC()
	if h.closeCtx.Err() != nil || now.Before(h.inbox.nextPrune) {
		return
	}
	h.inbox.nextPrune = now.Add(time.Hour)
	if _, err := h.inbox.store.prune(now, h.inbox.policy.Retention); err != nil {
		h.logger.Warn("inbox retention prune failed", "error", h.inbox.store.loggable("retention", err))
	}
	// The hub store's other tables run in the same pass (hk 5297).
	counts, err := h.inbox.store.pruneHubStore(now, hubStoreRetentionBatch)
	if err != nil {
		h.logger.Warn("hub store retention prune failed", "error", h.inbox.store.loggable("retention", err))
	} else if counts.total() > 0 {
		h.logger.Info("hub store retention pruned", counts.attrs()...)
	}
}

// recordDelivery preserves receiver confirmation independently of handoffkeep.
// The confirmation is also the row's final delivery stage, so a sender reading
// ack-state sees that its event reached the pane.
func (s *laneInboxStore) recordDelivery(key, machine, pane string, now time.Time) error {
	ctx, done := s.op(s.life)
	defer done()
	where, keys := s.eventKeyPredicate(key)
	args := append([]any{now.UnixMilli(), laneInboxStageDelivered, machine, pane, now.UnixMilli()}, keys...)
	args = append(args, laneInboxStageUndeliverable)
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox SET delivered_at=CASE WHEN delivered_at=0 THEN ? ELSE delivered_at END,delivery_stage=?,delivery_reason='',delivery_machine=?,delivery_pane=?,delivery_at=? WHERE `+where+` AND delivery_stage<>?`), args...)
	return err
}

// recordStage moves a row to a stage the hub learned after it queued the
// event: held, typed, unconfirmed or dropped. A delivered row is final, so no
// later report can move it backwards.
func (s *laneInboxStore) recordStage(key, stage, reason, machine, pane string, now time.Time) error {
	if stage == "" || stage == laneInboxStageDelivered {
		return nil
	}
	ctx, done := s.op(s.life)
	defer done()
	where, keys := s.eventKeyPredicate(key)
	args := append([]any{stage, reason, machine, pane, now.UnixMilli()}, keys...)
	args = append(args, laneInboxStageDelivered, laneInboxStageUndeliverable)
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox SET delivery_stage=?,delivery_reason=?,delivery_machine=?,delivery_pane=?,delivery_at=? WHERE `+where+` AND delivery_stage<>? AND delivery_stage<>?`), args...)
	return err
}

// declareUndeliverable atomically settles a nonterminal inbox row and records
// the durable work owed for that decision.
func (s *laneInboxStore) declareUndeliverable(key, jobID string, closed time.Time, reason, sourceLane, ownerLane string, relayID int64, inboxOnly bool, now time.Time) (bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	where, args := s.eventKeyPredicate(key)
	var settled bool
	var raw string
	var class string
	var linkedRelayID int64
	if err := tx.QueryRowContext(ctx, s.q(`SELECT `+laneInboxSettled+`,payload,class,relay_id FROM lane_inbox WHERE `+where), args...).Scan(&settled, &raw, &class, &linkedRelayID); err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	if settled {
		return false, nil
	}
	var storedEvent hubJobEventPayload
	if json.Unmarshal([]byte(raw), &storedEvent) != nil || storedEvent.EventID == "" || !validProducerLaneEventID(storedEvent.EventID) {
		return false, nil
	}
	// Recovery provenance comes only from the first writer's stored payload.
	sourceLane = storedEvent.SourceLane
	if relayID < 1 {
		relayID = linkedRelayID
	}
	noRelay := relayID < 1
	noRelayColumn, retiredColumn := 0, 0
	if noRelay {
		noRelayColumn, retiredColumn = 1, 1
	}
	updateArgs := []any{laneInboxStageUndeliverable, relayUndeliverableReason, now.UnixMilli(), jobID, closed.UnixMilli(), reason, sourceLane, ownerLane, noRelayColumn, retiredColumn, relayID, relayID}
	updateArgs = append(updateArgs, args...)
	result, err := tx.ExecContext(ctx, s.q(`UPDATE lane_inbox SET delivery_stage=?,delivery_reason=?,delivery_at=?,undeliverable_job_id=?,undeliverable_closed_at=?,undeliverable_reason=?,undeliverable_source_lane=?,undeliverable_owner_lane=?,undeliverable_no_relay=?,undeliverable_notices_filed=0,undeliverable_relay_retired=?,relay_id=CASE WHEN ?>0 THEN ? ELSE relay_id END WHERE `+where+` AND NOT `+laneInboxSettled), updateArgs...)
	if err != nil {
		return false, err
	}
	changed, err := s.dialect.rowsMatched(result)
	if err != nil {
		return false, err
	}
	if changed == 0 {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.noteInboxChanged("")
	return true, nil
}

func (s *laneInboxStore) eventCreatedAt(key string) (time.Time, bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	where, args := s.eventKeyPredicate(key)
	var created int64
	err := s.db.QueryRowContext(ctx, s.q(`SELECT created_at FROM lane_inbox WHERE `+where), args...).Scan(&created)
	if err == sql.ErrNoRows {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return time.UnixMilli(created).UTC(), true, nil
}

func (s *laneInboxStore) pendingUndeliverableNotices() ([]pendingUndeliverableNotice, error) {
	ctx, done := s.op(s.life)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT event_key,id,relay_id,lane,sender,payload,undeliverable_job_id,undeliverable_closed_at,undeliverable_reason,undeliverable_source_lane,undeliverable_owner_lane,undeliverable_no_relay,undeliverable_notices_filed,undeliverable_relay_retired FROM lane_inbox WHERE kind='lane.event' AND undeliverable_job_id<>'' AND (undeliverable_notices_filed=0 OR undeliverable_relay_retired=0) ORDER BY id`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []pendingUndeliverableNotice
	for rows.Next() {
		var item pendingUndeliverableNotice
		var raw string
		var closedMS int64
		var noRelay, noticesFiled, relayRetired bool
		if err := rows.Scan(&item.key, &item.inboxID, &item.record.ID, &item.lane, &item.sender, &raw, &item.jobID, &closedMS, &item.reason, &item.sourceLane, &item.ownerLane, &noRelay, &noticesFiled, &relayRetired); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(raw), &item.event) == nil && item.event.OwnerLane != "" && validProducerLaneEventID(item.event.EventID) {
			item.key = relayEventDedupeKey("lane.event", item.event)
			item.closed = time.UnixMilli(closedMS).UTC()
			item.noRelay, item.noticesFiled, item.relayRetired = noRelay, noticesFiled, relayRetired
			item.record.Kind = "lane.event"
			item.record.JobID, item.record.Epoch = item.event.JobID, int(item.event.Epoch)
			item.record.OwnerLane, item.record.Machine, item.record.PaneID = item.event.OwnerLane, item.sender, item.event.PaneID
			item.record.EventID, item.record.Text = item.event.EventID, item.event.Text
			pending = append(pending, item)
		}
	}
	return pending, rows.Err()
}

func (s *laneInboxStore) markUndeliverableWork(key string, noticesFiled, relayRetired bool) error {
	ctx, done := s.op(s.life)
	defer done()
	where, args := s.eventKeyPredicate(key)
	set := ""
	values := []any{}
	if noticesFiled {
		set = "undeliverable_notices_filed=1"
	}
	if relayRetired {
		if set != "" {
			set += ","
		}
		set += "undeliverable_relay_retired=1"
	}
	if set == "" {
		return nil
	}
	values = append(values, args...)
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox SET `+set+` WHERE `+where), values...)
	if err == nil {
		s.noteInboxChanged("")
	}
	return err
}

// recordStageByRelayID is recordStage for a node report that names the
// durable handoffkeep row (relay.held, relay.released, relay.dropped).
func (s *laneInboxStore) recordStageByRelayID(relayID int64, stage, reason, machine, pane string, now time.Time) error {
	if relayID <= 0 || stage == "" || stage == laneInboxStageDelivered {
		return nil
	}
	ctx, done := s.op(s.life)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox SET delivery_stage=?,delivery_reason=?,delivery_machine=?,delivery_pane=?,delivery_at=? WHERE relay_id=? AND delivery_stage<>? AND delivery_stage<>?`), stage, reason, machine, pane, now.UnixMilli(), relayID, laneInboxStageDelivered, laneInboxStageUndeliverable)
	return err
}

// linkRelayID ties a row to the durable handoffkeep row the hub persisted for
// it, so the node reports that carry only that id can update the stage.
func (s *laneInboxStore) linkRelayID(key string, relayID int64) error {
	if relayID <= 0 {
		return nil
	}
	ctx, done := s.op(s.life)
	defer done()
	where, keys := s.eventKeyPredicate(key)
	args := append([]any{relayID}, keys...)
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox SET relay_id=? WHERE `+where+` AND relay_id=0`), args...)
	return err
}

// holds reports whether the inbox stores an item under the event key, whatever
// its state.
func (s *laneInboxStore) holds(key string) (bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	var n int
	where, args := s.eventKeyPredicate(key)
	if err := s.db.QueryRowContext(ctx, s.q(`SELECT count(*) FROM lane_inbox WHERE `+where), args...).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}
