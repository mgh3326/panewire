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
// comparing against the pane's original record.
func (s *Store) RecordRelayDelivered(ctx context.Context, lane string, eventID int64, pane, payloadSHA string, at time.Time) error {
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
		if _, err := tx.ExecContext(ctx, `INSERT INTO relay_pane_first_delivery(pane,delivered_at) VALUES(?,?)
ON CONFLICT(pane) DO UPDATE SET delivered_at=MAX(relay_pane_first_delivery.delivered_at, excluded.delivered_at)`, pane, at.UnixMilli()); err != nil {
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
