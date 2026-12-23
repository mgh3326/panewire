package panewire

import (
	"context"
	"database/sql"
	"time"
)

// DecisionReplyAfter reads only proven prompt submissions and delivered lane
// relays, using the daemon's own store regardless of its configured path.
func (s *Store) DecisionReplyAfter(ctx context.Context, pane, lane string, sinceMS int64) (bool, error) {
	var found bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (
  SELECT 1 FROM deliveries WHERE resolved_pane_id = ? AND completed_at_ms > ?
   AND submission_result NOT IN ('', 'unproven', 'composer_residue')
  UNION ALL
  SELECT 1 FROM relay_delivered WHERE pane = ? AND lane = ? AND lane <> '' AND delivered_at > ?
 )`, pane, sinceMS, pane, lane, sinceMS).Scan(&found)
	return found, err
}

// UnprovenDeliveryLastAt is the newest request time of a prompt that may be in
// pane without proof: one still being sent (its row is committed before the
// submission), or one whose submission was never proven.
func (s *Store) UnprovenDeliveryLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(requested_at_ms) FROM deliveries WHERE resolved_pane_id = ?
   AND (COALESCE(completed_at_ms,0) = 0 OR submission_result IN ('unproven', 'composer_residue'))`, pane).Scan(&last); err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}

// ProvenDeliveryLastAt is when the newest proven prompt submission to pane
// completed (the same submission_result filter DecisionReplyAfter applies: a
// prompt panewire prompt delivered, including an owner's answer). ok is false
// when the journal holds none.
func (s *Store) ProvenDeliveryLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(completed_at_ms) FROM deliveries WHERE resolved_pane_id = ? AND completed_at_ms IS NOT NULL
   AND submission_result NOT IN ('', 'unproven', 'composer_residue')`, pane).Scan(&last); err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}
