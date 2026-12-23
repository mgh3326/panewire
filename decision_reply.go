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

// pendingPromptReach bounds how long after its request a prompt still being
// sent can reach its pane. A row whose sender died stays pending for good, so
// it must stop counting as "now" at some point.
const pendingPromptReach = time.Hour

// AttemptedDeliveryLastAt is the newest time a prompt may have reached pane,
// proven or not: when a send that was attempted ended (an ambiguous failure
// included), or now for one still being sent. A prompt refused before it was
// sent is not one.
func (s *Store) AttemptedDeliveryLastAt(ctx context.Context, pane string, now time.Time) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(CASE WHEN COALESCE(completed_at_ms,0) = 0 THEN MIN(?, requested_at_ms + ?) ELSE completed_at_ms END)
  FROM deliveries WHERE resolved_pane_id = ?
   AND (COALESCE(completed_at_ms,0) = 0 OR COALESCE(herdr_acceptance,'') <> '' OR COALESCE(submission_result,'') <> '')`,
		now.UnixMilli(), pendingPromptReach.Milliseconds(), pane).Scan(&last); err != nil {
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
