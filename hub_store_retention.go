package panewire

import (
	"context"
	"strings"
	"time"
)

// The hub store's retention pass (hk 5297; design pw-4898-hub-store-mysql §1,
// operator answer dr-4898-1). pruneInbox runs it hourly, with the inbox prune.
// Each table deletes at most hubStoreRetentionBatch rows a pass, in its own
// short transaction. A row goes only past its window, and only when no live
// row still points at it. A non-terminal row is never deleted.

// hubStoreRetentionBatch bounds the rows each table deletes in one pass.
const hubStoreRetentionBatch = 1000

const (
	// A grant or start-by row is needed only while its attempt can still be
	// granted or fenced, which ends with the operation's terminal state. The day
	// is margin past that.
	spawnAttemptFenceRetention = 24 * time.Hour
	spawnOperationRetention    = 30 * 24 * time.Hour
	consultRetention           = 30 * 24 * time.Hour
	poolActionRetention        = 30 * 24 * time.Hour
	// A terminal obligation's row is the record of a delivery that ended; the
	// month is margin past the settle or confirm. Its incident and notice slot
	// share the window. An open obligation is never deleted.
	deliveryObligationRetention = 30 * 24 * time.Hour
)

// spawnTerminalStatuses is the SQL list of spawn statuses nothing moves again.
// 'retryable' is not in it: the expiry sweep returns it to accepted or gives
// it up. spawnPending is the complement for the live statuses.
const spawnTerminalStatuses = `'succeeded','failed','refused','given_up','cancelled','lost'`

// spawnTerminalStatus reports whether status is one of spawnTerminalStatuses.
func spawnTerminalStatus(status string) bool {
	switch status {
	case "succeeded", "failed", "refused", "given_up", "cancelled", "lost":
		return true
	}
	return false
}

// poolFinalMS is the final_ms a pool action in phase carries: the time it
// became final, or 0 while it is live.
func poolFinalMS(phase string, now time.Time) int64 {
	if phase == poolActionDone || phase == poolActionRefused {
		return now.UnixMilli()
	}
	return 0
}

// hubStoreRetentionCounts is what one pass deleted, per table.
type hubStoreRetentionCounts struct {
	SentBatches, Quarantine, AttemptGrants, AttemptStartBy, SpawnOperations, Consults, PoolActions int64
	DeliveryObligations, DeliveryIncidents, DeliveryNoticeSlots                                    int64
}

func (c hubStoreRetentionCounts) total() int64 {
	return c.SentBatches + c.Quarantine + c.AttemptGrants + c.AttemptStartBy + c.SpawnOperations + c.Consults + c.PoolActions + c.DeliveryObligations + c.DeliveryIncidents + c.DeliveryNoticeSlots
}

func (c hubStoreRetentionCounts) attrs() []any {
	return []any{
		"sent_batches", c.SentBatches, "batch_quarantine", c.Quarantine,
		"attempt_grants", c.AttemptGrants, "attempt_start_by", c.AttemptStartBy,
		"spawn_operations", c.SpawnOperations, "consults", c.Consults, "pool_actions", c.PoolActions,
		"delivery_obligations", c.DeliveryObligations, "delivery_incidents", c.DeliveryIncidents,
		"delivery_notice_slots", c.DeliveryNoticeSlots,
	}
}

// sentBatchesPrunable are sent batches no inbox item still names. A batch's
// items age out under the lane_inbox retention, so the batch follows them.
const sentBatchesPrunable = `SELECT b.id FROM lane_inbox_batches b WHERE b.sent=1 AND NOT EXISTS (SELECT 1 FROM lane_inbox i WHERE i.digest_batch=b.id) AND NOT EXISTS (SELECT 1 FROM lane_inbox i WHERE i.escalation_batch=b.id) ORDER BY b.id LIMIT ?`

// retiredSpawnGrants are the node request ids of grant rows whose operation is
// terminal past the given cut. An attempt's grant row is deletable when its
// operation is terminal (spawnTerminalStatuses: 'succeeded','failed','refused',
// 'given_up','cancelled', confirmed at hub_store_retention.go:30) and its
// terminal_ms is older than spawnAttemptFenceRetention (24h, confirmed at
// hub_store_retention.go:21). Selecting only rows that currently exist in
// spawn_attempt_grants ensures older undeletable rows (or rows whose grants were
// already pruned) never block newer deletable rows from advancing (hk 6084).
const retiredSpawnGrants = `SELECT so.node_id FROM spawn_operations so WHERE so.status IN (` + spawnTerminalStatuses + `) AND so.terminal_ms>0 AND so.terminal_ms<? AND so.node_id IS NOT NULL AND EXISTS (SELECT 1 FROM spawn_attempt_grants g WHERE g.node_id=so.node_id) ORDER BY so.terminal_ms,so.request_id LIMIT ?`

// retiredSpawnStartBy are the node request ids of start_by rows whose operation
// is terminal past the given cut, filtering to rows that currently exist in
// spawn_attempt_start_by so retention advances (hk 6084).
const retiredSpawnStartBy = `SELECT so.node_id FROM spawn_operations so WHERE so.status IN (` + spawnTerminalStatuses + `) AND so.terminal_ms>0 AND so.terminal_ms<? AND so.node_id IS NOT NULL AND EXISTS (SELECT 1 FROM spawn_attempt_start_by sb WHERE sb.node_id=so.node_id) ORDER BY so.terminal_ms,so.request_id LIMIT ?`

// spawnEndedBefore is the condition on an operation so that it became terminal
// before the bound cut.
const spawnEndedBefore = `so.status IN (` + spawnTerminalStatuses + `) AND so.terminal_ms>0 AND so.terminal_ms<?`

// spawnHold is one way another row still needs an ended operation so: when is
// the SQL condition on so, and reason names it in the old-rows list.
type spawnHold struct{ reason, when string }

// spawnStillNeededBy is what keeps an ended operation from retention, its
// reservation aside. Each condition is one row that points at the operation
// while its row is live: an undelivered or unrecorded notification, an
// unrecorded placement snapshot, an unfinished supersede landing, a queued or
// unnotified consult, or a live pool action of the job. A failed or refused
// operation whose hk task-failure comment is unposted stays too, since the
// sweep still owes that comment. The old-rows list (hub_old_rows.go) keeps
// back the same rows.
var spawnStillNeededBy = []spawnHold{
	{"task_fail_notice_owed", `(so.status IN ('failed','refused') AND so.task_fail_notice_ms=0)`},
	{"notification_owed", `EXISTS (SELECT 1 FROM spawn_notifications n WHERE n.request_id=so.request_id AND (n.delivered=0 OR n.telemetry_recorded=0))`},
	{"snapshot_unrecorded", `EXISTS (SELECT 1 FROM spawn_placement_snapshots p WHERE p.request_id=so.request_id AND p.recorded=0)`},
	{"supersede_landing_open", `EXISTS (SELECT 1 FROM supersede_landings l WHERE (l.request_id=so.request_id OR l.parent=so.request_id OR l.successor=so.request_id) AND l.state<>'done')`},
	{"consult_live", `EXISTS (SELECT 1 FROM consult_requests c WHERE c.request_id=so.request_id AND (c.state IN ('queued','running') OR (c.state='answered' AND c.notified=0)))`},
	{"pool_action_live", `EXISTS (SELECT 1 FROM pool_actions a WHERE a.job=so.job AND a.phase IN ('pending','guarded','settled'))`},
}

// spawnOperationsRetirable are operations terminal past the cut that no other
// row still needs: none of spawnStillNeededBy, and no reservation.
var spawnOperationsRetirable = func() string {
	query := `SELECT so.request_id FROM spawn_operations so WHERE ` + spawnEndedBefore
	for _, hold := range spawnStillNeededBy {
		query += "\n AND NOT " + hold.when
	}
	return query + `
 AND NOT EXISTS (SELECT 1 FROM spawn_reservations r WHERE r.request_id=so.request_id)
 ORDER BY so.terminal_ms,so.request_id LIMIT ?`
}()

// terminalObligations are closed obligations past the cut: state moved out of
// obligationOpen's set ('owed','noticed','exhausted', confirmed at
// delivery_obligation_store.go:31) more than deliveryObligationRetention ago.
// A member of a still-open incident stays, since the incident's answer would
// lose what it names.
var terminalObligations = `SELECT o.id FROM delivery_obligations o WHERE NOT (` + strings.Replace(obligationOpen, "state", "o.state", 1) + `) AND o.updated_at<? AND (o.incident_id=0 OR NOT EXISTS (SELECT 1 FROM delivery_incidents i WHERE i.id=o.incident_id AND i.state='open')) ORDER BY o.updated_at,o.id LIMIT ?`

// closedDeliveryIncidents are incidents closed past the cut that no obligation
// row still names.
const closedDeliveryIncidents = `SELECT i.id FROM delivery_incidents i WHERE i.state='closed' AND i.closed_at>0 AND i.closed_at<? AND NOT EXISTS (SELECT 1 FROM delivery_obligations o WHERE o.incident_id=i.id) ORDER BY i.closed_at,i.id LIMIT ?`

// coldNoticeSlots are notice-spacing slots past the cut whose key no open
// incident still holds.
const coldNoticeSlots = `SELECT s.design_lane,s.machine,s.fault FROM delivery_notice_slots s WHERE s.notice_at<? AND NOT EXISTS (SELECT 1 FROM delivery_incidents i WHERE i.state='open' AND i.design_lane=s.design_lane AND i.machine=s.machine AND i.fault=s.fault) ORDER BY s.notice_at LIMIT ?`

// pruneHubStore runs one bounded retention pass at now. limit caps the rows
// each table deletes. Each step is one statement in its own transaction, and a
// step that fails returns the counts it already made. A repeated pass is safe.
func (s *laneInboxStore) pruneHubStore(now time.Time, limit int) (hubStoreRetentionCounts, error) {
	var c hubStoreRetentionCounts
	ctx, done := s.op(s.life)
	defer done()
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if c.SentBatches, c.Quarantine, err = s.pruneSentBatches(ctx, limit); err != nil {
		return c, err
	}
	fenceCut := now.Add(-spawnAttemptFenceRetention).UnixMilli()
	if c.AttemptGrants, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("spawn_attempt_grants", "node_id", retiredSpawnGrants), fenceCut, limit); err != nil {
		return c, err
	}
	if c.AttemptStartBy, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("spawn_attempt_start_by", "node_id", retiredSpawnStartBy), fenceCut, limit); err != nil {
		return c, err
	}
	if c.SpawnOperations, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("spawn_operations", "request_id", spawnOperationsRetirable), now.Add(-spawnOperationRetention).UnixMilli(), limit); err != nil {
		return c, err
	}
	if c.Consults, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("consult_requests", "id", `SELECT id FROM consult_requests WHERE state NOT IN ('queued','running') AND NOT (state='answered' AND notified=0) AND updated_ms<? ORDER BY updated_ms,id LIMIT ?`), now.Add(-consultRetention).UnixMilli(), limit); err != nil {
		return c, err
	}
	// A final pool action is the dedupe fence for its job (hasPoolAction,
	// supersedeActionsOf). It goes only once its window has passed and the job
	// has no spawn row still in progress.
	if c.PoolActions, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("pool_actions", "id", `SELECT p.id FROM pool_actions p WHERE p.phase IN ('done','refused') AND p.final_ms>0 AND p.final_ms<? AND NOT EXISTS (SELECT 1 FROM spawn_operations so WHERE so.job=p.job AND so.status NOT IN (`+spawnTerminalStatuses+`)) ORDER BY p.final_ms,p.id LIMIT ?`), now.Add(-poolActionRetention).UnixMilli(), limit); err != nil {
		return c, err
	}
	// The obligation tables keep the record of a finished delivery for their
	// own window; an open obligation is never a candidate. Obligations go
	// first, so an incident whose members all aged out follows in the same
	// pass.
	deliveryCut := now.Add(-deliveryObligationRetention).UnixMilli()
	if c.DeliveryObligations, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("delivery_obligations", "id", terminalObligations), deliveryCut, limit); err != nil {
		return c, err
	}
	if c.DeliveryIncidents, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("delivery_incidents", "id", closedDeliveryIncidents), deliveryCut, limit); err != nil {
		return c, err
	}
	if c.DeliveryNoticeSlots, err = s.retentionExec(ctx, s.dialect.deleteWhereIn("delivery_notice_slots", "(design_lane,machine,fault)", coldNoticeSlots), deliveryCut, limit); err != nil {
		return c, err
	}
	return c, nil
}

// pruneSentBatches deletes sent batches no inbox item names, with their
// quarantine rows, in one transaction. The quarantine delete runs first, on
// the same candidate set the batch delete then uses.
func (s *laneInboxStore) pruneSentBatches(ctx context.Context, limit int) (batches, quarantine int64, err error) {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	q, err := tx.ExecContext(ctx, s.q(s.dialect.deleteWhereIn("lane_inbox_batch_quarantine", "batch_id", sentBatchesPrunable)), limit)
	if err != nil {
		return 0, 0, err
	}
	if quarantine, err = s.dialect.rowsMatched(q); err != nil {
		return 0, 0, err
	}
	b, err := tx.ExecContext(ctx, s.q(s.dialect.deleteWhereIn("lane_inbox_batches", "id", sentBatchesPrunable)), limit)
	if err != nil {
		return 0, 0, err
	}
	if batches, err = s.dialect.rowsMatched(b); err != nil {
		return 0, 0, err
	}
	return batches, quarantine, tx.Commit()
}

// retentionExec runs one bounded delete in its own transaction and reports the
// rows it removed.
func (s *laneInboxStore) retentionExec(ctx context.Context, query string, args ...any) (int64, error) {
	tx, err := s.beginTx(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, s.q(query), args...)
	if err != nil {
		return 0, err
	}
	n, err := s.dialect.rowsMatched(result)
	if err != nil {
		return 0, err
	}
	return n, tx.Commit()
}
