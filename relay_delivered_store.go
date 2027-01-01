package panewire

import (
	"context"
	"database/sql"
	"time"
)

// relayDeliveredMaxAge bounds how long a delivered record can matter. Hub
// replay stops offering a row after relayReplayMaxAge, so anything older is
// dead weight; the tripled margin keeps the table from ever being the
// authority for what a replay might still retry.
const relayDeliveredMaxAge = 3 * 24 * time.Hour

// relayDelivered is the durable proof that one (lane, event_id) already
// reached a pane. The fingerprint pair exists so a repeat carrying a
// different payload — or naming a different destination pane — is a recorded
// mismatch rather than a silent duplicate.
type relayDelivered struct {
	Pane        string
	PayloadSHA  string
	DeliveredAt time.Time
}

// RecordRelayDelivered marks (lane, eventID) delivered. It is first-writer-
// wins like the relay row it shadows: a second delivery attempt under the
// same key never rewrites the first delivery's fingerprint, so replays keep
// comparing against the pane's original record. The delivery is recorded as
// an other delivery and as an order: its text is not at hand to name a head,
// nor its notify_type.
func (s *Store) RecordRelayDelivered(ctx context.Context, lane string, eventID int64, pane, payloadSHA string, at time.Time) error {
	return s.recordRelayDelivered(ctx, lane, eventID, pane, payloadSHA, "", "", at)
}

// RecordRelayDeliveredText is RecordRelayDelivered for a relay event whose text
// is at hand. The text's fingerprint is the payload SHA, and the pane's first
// delivery learns whether the text is a blocked-head notice (blockedHeadNotice)
// and, from notifyType, whether it is an order.
func (s *Store) RecordRelayDeliveredText(ctx context.Context, lane string, eventID int64, pane, text, notifyType string, at time.Time) error {
	return s.recordRelayDelivered(ctx, lane, eventID, pane, relayPayloadFingerprint(text), blockedHeadNotice(text), notifyType, at)
}

// recordRelayDelivered writes the replay row and, for a first delivery, the
// pane's first-delivery row. blockedHead is empty for an other delivery. An
// info moves only the row's delivered_at; every other notifyType, "" included,
// is an order.
func (s *Store) recordRelayDelivered(ctx context.Context, lane string, eventID int64, pane, payloadSHA, blockedHead, notifyType string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO relay_delivered(lane,event_id,pane,payload_sha,delivered_at) VALUES(?,?,?,?,?)`,
		lane, eventID, pane, payloadSHA, at.UnixMilli())
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		if notifyType == "order" || notifyType == "decision" {
			if _, err := tx.ExecContext(ctx, `INSERT INTO relay_pane_reply(pane,replied_at) VALUES(?,?)
ON CONFLICT(pane) DO UPDATE SET replied_at=MAX(relay_pane_reply.replied_at, excluded.replied_at)`, pane, at.UnixMilli()); err != nil {
				return err
			}
		}
		// order_at is the newest order and other_at the newest order that is no
		// blocked-head notice, so both only ever move forward. blocked_head
		// follows the newest order; a late older one leaves it alone, and two
		// orders in the same millisecond that disagree leave it empty, which
		// reads as an other delivery. An info carries order_at 0 and so changes
		// none of the three; it moves info_at, so that open can tell it from an
		// older binary's delivery, which moves neither (OpenStore).
		orderAt, otherAt, infoAt := at.UnixMilli(), int64(0), int64(0)
		if notifyType == relayNotifyTypeInfo {
			infoAt, orderAt, blockedHead = orderAt, 0, ""
		} else if blockedHead == "" {
			otherAt = orderAt
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO relay_pane_first_delivery(pane,delivered_at,blocked_head,other_at,order_at,info_at) VALUES(?,?,?,?,?,?)
ON CONFLICT(pane) DO UPDATE SET
 blocked_head=CASE
  WHEN excluded.order_at = 0 THEN relay_pane_first_delivery.blocked_head
  WHEN excluded.order_at > relay_pane_first_delivery.order_at THEN excluded.blocked_head
  WHEN excluded.order_at = relay_pane_first_delivery.order_at AND excluded.blocked_head <> relay_pane_first_delivery.blocked_head THEN ''
  ELSE relay_pane_first_delivery.blocked_head END,
 delivered_at=MAX(relay_pane_first_delivery.delivered_at, excluded.delivered_at),
 other_at=MAX(relay_pane_first_delivery.other_at, excluded.other_at),
 order_at=MAX(relay_pane_first_delivery.order_at, excluded.order_at),
 info_at=MAX(relay_pane_first_delivery.info_at, excluded.info_at)`, pane, at.UnixMilli(), blockedHead, otherAt, orderAt, infoAt); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO relay_pane_last_delivery(pane,delivered_at) VALUES(?,?)
ON CONFLICT(pane) DO UPDATE SET delivered_at=MAX(relay_pane_last_delivery.delivered_at, excluded.delivered_at)`, pane, at.UnixMilli()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM relay_delivered WHERE delivered_at < ?`, at.Add(-relayDeliveredMaxAge).UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

// RelayPaneReplyLastAt returns the newest delivered order/decision reply or
// proven prompt submission for pane. Both reads must succeed so callers fail
// closed when either source is unavailable.
func (s *Store) RelayPaneReplyLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	relayAt, relayOK, err := s.relayPaneReplyLastAt(ctx, pane)
	if err != nil {
		return time.Time{}, false, err
	}
	promptAt, promptOK, err := s.ProvenDeliveryLastAt(ctx, pane)
	if err != nil {
		return time.Time{}, false, err
	}
	if promptOK && (!relayOK || promptAt.After(relayAt)) {
		return promptAt, true, nil
	}
	return relayAt, relayOK, nil
}

func (s *Store) relayPaneReplyLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var repliedAt int64
	err := s.db.QueryRowContext(ctx, `SELECT replied_at FROM relay_pane_reply WHERE pane=?`, pane).Scan(&repliedAt)
	if err == sql.ErrNoRows {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return time.UnixMilli(repliedAt), true, nil
}

// RelayDeliveredLastAt is when the newest relay delivery to pane was recorded;
// ok is false when none was. It reads relay_pane_last_delivery, which pruning
// never removes and OpenStore seeds from the replay ledger on open.
func (s *Store) RelayDeliveredLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last int64
	err := s.db.QueryRowContext(ctx, `SELECT delivered_at FROM relay_pane_last_delivery WHERE pane = ?`, pane).Scan(&last)
	if err == sql.ErrNoRows {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return time.UnixMilli(last), true, nil
}

// RelayFirstDeliveredLastAt is the newest first-delivery time for pane.
// Replays do not advance it, and the per-pane maximum survives replay-row
// pruning.
func (s *Store) RelayFirstDeliveredLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT delivered_at FROM relay_pane_first_delivery WHERE pane=?`, pane).Scan(&last); err == sql.ErrNoRows {
		return time.Time{}, false, nil
	} else if err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}

// RelayFirstDelivery is a pane's newest first delivery that was an order, not
// an info, as the blocked-notice rule reads it. BlockedHead is the head of that
// delivery when it is a blocked-head notice and empty otherwise. OtherAt is the
// newest other delivery the store knows of, zero when there is none.
type RelayFirstDelivery struct {
	At          time.Time
	BlockedHead string
	OtherAt     time.Time
}

// RelayFirstDeliveryNotice reads the pane's first-delivery row; At is its
// order_at. ok is false when the pane has no order.
func (s *Store) RelayFirstDeliveryNotice(ctx context.Context, pane string) (RelayFirstDelivery, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var at, otherAt int64
	var blockedHead string
	err := s.db.QueryRowContext(ctx, `SELECT order_at, blocked_head, other_at FROM relay_pane_first_delivery WHERE pane=?`, pane).Scan(&at, &blockedHead, &otherAt)
	if err == sql.ErrNoRows || err == nil && at == 0 {
		return RelayFirstDelivery{}, false, nil
	}
	if err != nil {
		return RelayFirstDelivery{}, false, err
	}
	out := RelayFirstDelivery{At: time.UnixMilli(at), BlockedHead: blockedHead}
	if otherAt > 0 {
		out.OtherAt = time.UnixMilli(otherAt)
	}
	return out, true, nil
}

// migrateRelayPaneFirstDeliveryNotice adds blocked_head, other_at, order_at and
// info_at to a store created before them. A pre-existing row starts with other_at and
// order_at at its delivered_at: its delivery may have been any kind. A column
// and its backfill share one transaction, so a crash cannot leave a
// backfilled-to-zero row behind, and an open that finds every column changes
// nothing.
func migrateRelayPaneFirstDeliveryNotice(db *sql.DB) error {
	needHead := !storeHasColumn(db, "relay_pane_first_delivery", "blocked_head")
	needOther := !storeHasColumn(db, "relay_pane_first_delivery", "other_at")
	needOrder := !storeHasColumn(db, "relay_pane_first_delivery", "order_at")
	needInfo := !storeHasColumn(db, "relay_pane_first_delivery", "info_at")
	if !needHead && !needOther && !needOrder && !needInfo {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if needHead {
		if _, err := tx.Exec(`ALTER TABLE relay_pane_first_delivery ADD COLUMN blocked_head TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if needOther {
		if _, err := tx.Exec(`ALTER TABLE relay_pane_first_delivery ADD COLUMN other_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE relay_pane_first_delivery SET other_at=delivered_at`); err != nil {
			return err
		}
	}
	if needOrder {
		if _, err := tx.Exec(`ALTER TABLE relay_pane_first_delivery ADD COLUMN order_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE relay_pane_first_delivery SET order_at=delivered_at`); err != nil {
			return err
		}
	}
	if needInfo {
		if _, err := tx.Exec(`ALTER TABLE relay_pane_first_delivery ADD COLUMN info_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) RelayDeliveredByKey(ctx context.Context, lane string, eventID int64) (relayDelivered, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var record relayDelivered
	var deliveredAt int64
	err := s.db.QueryRowContext(ctx, `SELECT pane,payload_sha,delivered_at FROM relay_delivered WHERE lane=? AND event_id=?`, lane, eventID).Scan(&record.Pane, &record.PayloadSHA, &deliveredAt)
	if err == sql.ErrNoRows {
		return relayDelivered{}, false, nil
	}
	if err != nil {
		return relayDelivered{}, false, err
	}
	record.DeliveredAt = time.UnixMilli(deliveredAt)
	return record, true, nil
}

// DeleteRelayDelivered exists for tests and operator repair only: the relay
// path never un-delivers a recorded event.
func (s *Store) DeleteRelayDelivered(ctx context.Context, lane string, eventID int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.ExecContext(ctx, `DELETE FROM relay_delivered WHERE lane=? AND event_id=?`, lane, eventID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// Bounds on the applied report a node sends in its hello. The hub reads a
// hello under hubMaxMessageBytes (32 KiB); 1500 ids of up to 12 digits plus
// 64 lane names stay well inside it. Both sides read these constants.
const (
	relayAppliedMaxIDs     = 1500
	relayAppliedMaxLanes   = 64
	relayAppliedMaxPerLane = 256
)

// RelayAppliedIDs lists, per lane, the durable row ids this node's panes
// already received, newest first within each lane and bounded by the
// relayApplied* limits. It is the node's whole answer to "what did I apply":
// the hello carries it so the hub can close rows whose relay.delivered ack was
// lost with a socket (hk 3435).
func (s *Store) RelayAppliedIDs(ctx context.Context) (map[string][]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT lane,event_id FROM relay_delivered ORDER BY delivered_at DESC, event_id DESC LIMIT ?`, relayAppliedMaxIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	applied := make(map[string][]int64)
	for rows.Next() {
		var lane string
		var id int64
		if err := rows.Scan(&lane, &id); err != nil {
			return nil, err
		}
		ids, known := applied[lane]
		if lane == "" || id < 1 || len(ids) >= relayAppliedMaxPerLane || (!known && len(applied) >= relayAppliedMaxLanes) {
			continue
		}
		applied[lane] = append(ids, id)
	}
	return applied, rows.Err()
}
