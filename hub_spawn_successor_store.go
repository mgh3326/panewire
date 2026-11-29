package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// replaceSpawnLaunchFaultWithSuccessor atomically ends the predecessor and
// accepts its deterministic successor. A restart sees both or neither.
func (s *laneInboxStore) replaceSpawnLaunchFaultWithSuccessor(parent context.Context, old hubSpawnTask, request fleet.Submission, job string, outcome hubSpawnOutcome, now time.Time) (hubSpawnTask, bool, error) {
	ctx, done := s.op(parent)
	defer done()
	spawn, err := fleet.ValidateSubmission(request)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	sum := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(sum[:])
	resultRaw, err := json.Marshal(outcome)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	tx, err := s.beginTx(ctx)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	defer tx.Rollback()
	var existingFingerprint, existingOwner string
	err = tx.QueryRowContext(ctx, s.q(`SELECT fingerprint,owner FROM spawn_operations WHERE request_id=?`), request.RequestID).Scan(&existingFingerprint, &existingOwner)
	if err == nil {
		if existingFingerprint != fingerprint || existingOwner != old.Owner {
			return hubSpawnTask{}, false, errSpawnClaimed
		}
		if err = tx.Commit(); err != nil {
			return hubSpawnTask{}, false, err
		}
		task, err := s.spawnTask(parent, request.RequestID)
		return task, false, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, err
	}
	if s.spawnFrozen {
		return hubSpawnTask{}, false, errSpawnRollbackDrain
	}
	var role sql.NullString
	if err = tx.QueryRowContext(ctx, s.q(`SELECT task_role FROM spawn_reservations WHERE request_id=?`), old.Request.RequestID).Scan(&role); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, err
	}
	if role.Valid {
		if _, err = tx.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=NULL WHERE request_id=? AND task_role=?`), old.Request.RequestID, role.String); err != nil {
			return hubSpawnTask{}, false, err
		}
	}
	var taskRole any
	if role.Valid {
		taskRole = role.String
	}
	if _, err = tx.ExecContext(ctx, s.q(`INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,?)`), job, request.RequestID, taskRole); err != nil {
		return hubSpawnTask{}, false, err
	}
	status := "accepted"
	if len(request.StartConditions) != 0 {
		status = "waiting"
	}
	expires := now.Add(fleet.SpawnExpiresFor(spawn.Role, request.ExpiresSeconds))
	deadline := spawnAttemptDeadline(now, request.DeadlineSeconds, expires)
	_, err = tx.ExecContext(ctx, s.q(`INSERT INTO spawn_operations(request_id,job,owner,fingerprint,payload,status,created_ms,deadline_ms,expires_ms,replaced_from,replaced_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)`), request.RequestID, job, old.Owner, fingerprint, string(raw), status, now.UnixMilli(), deadline.UnixMilli(), expires.UnixMilli(), old.Job, "claim")
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	if err = s.enqueueSpawn(ctx, tx, request.RequestID); err != nil {
		return hubSpawnTask{}, false, err
	}
	nodeID := ""
	if old.Node != nil {
		nodeID = old.Node.RequestID
	}
	changed, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status='lost',result=?,terminal_ms=?,placed_account_key='',placed_attempt=0 WHERE request_id=? AND attempt=? AND status IN ('dispatching','reconciling','deadline_exceeded','dispatching_grant','reconciling_grant','deadline_exceeded_grant') AND node_id=?`), string(resultRaw), now.UnixMilli(), old.Request.RequestID, old.Attempt, nodeID)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	if n, _ := s.dialect.rowsMatched(changed); n != 1 {
		return hubSpawnTask{}, false, errSpawnClaimed
	}
	if err = s.endSpawnQueue(ctx, tx, old.Request.RequestID, "lost"); err != nil {
		return hubSpawnTask{}, false, err
	}
	accepted := hubSpawnTask{Request: request, Job: job, Owner: old.Owner, Status: status, ReplacedFrom: old.Job, ReplacedReason: "claim", Created: now, Deadline: deadline, Expires: expires, Attempt: 1}
	if err = s.commitNoting(tx, spawnEndedReads...); err != nil {
		return hubSpawnTask{}, false, err
	}
	return accepted, true, nil
}

func (s *laneInboxStore) spawnSuccessorByJob(parent context.Context, job string) (requestID, successorJob string, found bool, err error) {
	ctx, done := s.op(parent)
	defer done()
	err = s.db.QueryRowContext(ctx, s.q(`SELECT request_id,job FROM spawn_operations WHERE replaced_from=? AND replaced_reason='claim' ORDER BY created_ms DESC LIMIT 1`), job).Scan(&requestID, &successorJob)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	return requestID, successorJob, err == nil, err
}
