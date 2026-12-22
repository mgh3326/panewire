package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// quotaSettlementSchema is also installed by Postgres migration 0061 and MySQL
// migration 0058. A row is an end the hub still owes the predecessor's
// assignment after a quota replacement (hk 9734). The table holds open debts
// only: a finished one is deleted, so it needs no retention pass.
const quotaSettlementSchema = `CREATE TABLE IF NOT EXISTS quota_settlements (
 job TEXT NOT NULL, node TEXT NOT NULL, epoch BIGINT NOT NULL CHECK(epoch>0),
 successor TEXT NOT NULL, successor_request TEXT NOT NULL, end_reason TEXT NOT NULL,
 data TEXT NOT NULL, confirmed INTEGER NOT NULL DEFAULT 0 CHECK(confirmed IN (0,1)),
 created_ms BIGINT NOT NULL, updated_ms BIGINT NOT NULL,
 PRIMARY KEY (job, node, epoch))`

// quotaSettlementKey is the exact assignment the close ran against.
type quotaSettlementKey struct {
	Job, Node string
	Epoch     uint64
}

// quotaSettlement is one owed end. Confirmed is set once hk has shown the end
// and never goes back. CreatedMS and UpdatedMS are the hub clock.
type quotaSettlement struct {
	quotaSettlementKey
	Successor, SuccessorRequest, EndReason string
	Data                                   quotaSettlementData
	Confirmed                              bool
	CreatedMS, UpdatedMS                   int64
}

// quotaSettlementData is what a replay needs to rebuild a completed row.
type quotaSettlementData struct {
	Label, Owner, SpawnRequest string
}

var errQuotaSettlementIncomplete = errors.New("quota settlement needs a job, node, epoch, successor, successor request and end reason")

const quotaSettlementColumns = `job,node,epoch,successor,successor_request,end_reason,data,confirmed,created_ms,updated_ms`

func scanQuotaSettlement(scan func(...any) error) (quotaSettlement, error) {
	var row quotaSettlement
	var data string
	if err := scan(&row.Job, &row.Node, &row.Epoch, &row.Successor, &row.SuccessorRequest, &row.EndReason, &data, &row.Confirmed, &row.CreatedMS, &row.UpdatedMS); err != nil {
		return quotaSettlement{}, err
	}
	if err := json.Unmarshal([]byte(data), &row.Data); err != nil {
		return quotaSettlement{}, err
	}
	return row, nil
}

// saveQuotaSettlement stores an owed end and returns the stored row. An
// unconfirmed row of the same key takes the new successor, request, end reason
// and data and keeps its creation time; a confirmed one is left as it is. The
// Confirmed, CreatedMS and UpdatedMS of owed are ignored.
func (s *laneInboxStore) saveQuotaSettlement(parent context.Context, owed quotaSettlement, now time.Time) (quotaSettlement, error) {
	if owed.Job == "" || owed.Node == "" || owed.Epoch == 0 || owed.Successor == "" || owed.SuccessorRequest == "" || owed.EndReason == "" {
		return quotaSettlement{}, errQuotaSettlementIncomplete
	}
	data, err := json.Marshal(owed.Data)
	if err != nil {
		return quotaSettlement{}, err
	}
	ctx, cancel := s.op(parent)
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return quotaSettlement{}, err
	}
	defer tx.Rollback()
	// The upsert locks the row until the commit, even where the guard keeps
	// it, so the read below cannot see another saver's row.
	insert := s.dialect.upsertWhere(`INSERT INTO quota_settlements(`+quotaSettlementColumns+`) VALUES(?,?,?,?,?,?,?,0,?,?)`,
		"job,node,epoch", "quota_settlements", "confirmed=0", "successor", "successor_request", "end_reason", "data", "updated_ms")
	if _, err := tx.ExecContext(ctx, s.q(insert), owed.Job, owed.Node, owed.Epoch, owed.Successor, owed.SuccessorRequest, owed.EndReason, string(data), now.UnixMilli(), now.UnixMilli()); err != nil {
		return quotaSettlement{}, err
	}
	stored, err := scanQuotaSettlement(tx.QueryRowContext(ctx, s.q(`SELECT `+quotaSettlementColumns+` FROM quota_settlements WHERE job=? AND node=? AND epoch=?`), owed.Job, owed.Node, owed.Epoch).Scan)
	if err != nil {
		return quotaSettlement{}, err
	}
	if err := tx.Commit(); err != nil {
		return quotaSettlement{}, err
	}
	return stored, nil
}

// loadQuotaSettlement rereads a due row after its job lock is held.
func (s *laneInboxStore) loadQuotaSettlement(parent context.Context, key quotaSettlementKey) (quotaSettlement, error) {
	ctx, cancel := s.op(parent)
	defer cancel()
	return scanQuotaSettlement(s.db.QueryRowContext(ctx, s.q(`SELECT `+quotaSettlementColumns+` FROM quota_settlements WHERE job=? AND node=? AND epoch=?`), key.Job, key.Node, key.Epoch).Scan)
}

// confirmQuotaSettlement records that hk has shown the end of the row that
// still names successorRequest. It reports whether a row matched; a repeat
// matches again.
func (s *laneInboxStore) confirmQuotaSettlement(parent context.Context, key quotaSettlementKey, successorRequest string) (bool, error) {
	ctx, cancel := s.op(parent)
	defer cancel()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE quota_settlements SET confirmed=1 WHERE job=? AND node=? AND epoch=? AND successor_request=?`), key.Job, key.Node, key.Epoch, successorRequest)
	if err != nil {
		return false, err
	}
	n, err := s.dialect.rowsMatched(result)
	return n > 0, err
}

// dueQuotaSettlements lists up to limit rows, least recently updated first, so
// a row deferred after a failure goes behind the others. Pass true to list
// only confirmed rows.
func (s *laneInboxStore) dueQuotaSettlements(parent context.Context, limit int, confirmedOnly ...bool) ([]quotaSettlement, error) {
	ctx, cancel := s.op(parent)
	defer cancel()
	query := `SELECT ` + quotaSettlementColumns + ` FROM quota_settlements`
	if len(confirmedOnly) != 0 && confirmedOnly[0] {
		query += ` WHERE confirmed=1`
	}
	rows, err := s.db.QueryContext(ctx, s.q(query+` ORDER BY updated_ms,job,node,epoch LIMIT ?`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []quotaSettlement
	for rows.Next() {
		row, err := scanQuotaSettlement(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// deferQuotaSettlement moves a row back in the due order, including when
// several rows share the same clock tick.
func (s *laneInboxStore) deferQuotaSettlement(parent context.Context, key quotaSettlementKey, at time.Time) error {
	ctx, cancel := s.op(parent)
	defer cancel()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE quota_settlements SET updated_ms=CASE WHEN updated_ms>=? THEN updated_ms+1 ELSE ? END WHERE job=? AND node=? AND epoch=?`), at.UnixMilli(), at.UnixMilli(), key.Job, key.Node, key.Epoch)
	return err
}

// deleteQuotaSettlement removes a finished debt while it still names
// successorRequest; no such row is not an error.
func (s *laneInboxStore) deleteQuotaSettlement(parent context.Context, key quotaSettlementKey, successorRequest string) error {
	ctx, cancel := s.op(parent)
	defer cancel()
	_, err := s.db.ExecContext(ctx, s.q(`DELETE FROM quota_settlements WHERE job=? AND node=? AND epoch=? AND successor_request=?`), key.Job, key.Node, key.Epoch, successorRequest)
	return err
}
