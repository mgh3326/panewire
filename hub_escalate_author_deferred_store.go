package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// Store of the deferred ladder steps (docs/escalate-author.md §Deferred steps).
// One row per (task, PR): the request the hub keeps owing while its author is
// busy, dirty, unpushed or waiting. The row is not a stage: it holds no
// reservation and no successor, so the holder keeps its role until the step
// actually runs. Rows survive a restart because they are ordinary store rows.

const (
	// ladderDeferralWaiting is an owed step the hub re-checks on every sweep.
	ladderDeferralWaiting = "waiting"
	// ladderDeferralNotice is a step that ended unlanded: FinalCode is fixed and
	// stored before the owner's event is sent. The row becomes ended once the
	// event is recorded, so a restart in between sends the same event again.
	ladderDeferralNotice = "notice"
	// ladderDeferralEnded is a step that ended unlanded and whose owner notice is
	// recorded; FinalCode names why and a later call for the same job answers it.
	ladderDeferralEnded = "ended"
)

// ladderDeferral is one deferred step, as stored.
type ladderDeferral struct {
	TaskID  string
	PR      string
	Job     string
	Round   int
	Request hubEscalateAuthorRequest
	State   string
	// FinalCode is the code the ended step answers with (notice and ended rows).
	FinalCode string
	// Reason is the last deferral reason (busy, dirty, unpushed, waiting,
	// pane_changed, placement, stage_expired, head_moved). Once the step ends it holds the reason the step
	// ended with, which is the text of its owner notice.
	Reason  string
	FirstMS int64
	LastMS  int64
	// PromptMS is when the commit-and-push line was last queued for the author
	// (0: never, or the queue refused it). A queued line counts as in flight for
	// ladderPromptInFlight; it is not queued again while it is.
	PromptMS int64
	// Prompted is true once the node's relay writer wrote the line for this
	// round (prompted_round). Only that delivery sets it, so the row never says
	// a line was sent that was not.
	Prompted bool
}

const ladderDeferralColumns = `task_id,pr,job,round,request,state,final_code,reason,first_ms,last_ms,prompt_ms,prompted_round`

const ladderDeferralTable = `CREATE TABLE IF NOT EXISTS ladder_deferred_steps (task_id TEXT NOT NULL,pr TEXT NOT NULL,job TEXT NOT NULL,round INTEGER NOT NULL,request TEXT NOT NULL,state TEXT NOT NULL,final_code TEXT NOT NULL DEFAULT '',reason TEXT NOT NULL DEFAULT '',first_ms BIGINT NOT NULL,last_ms BIGINT NOT NULL,prompt_ms BIGINT NOT NULL DEFAULT 0,prompted_round INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(task_id,pr))`

// ladderDeferralFor reads the deferred step of (task, PR), found false when
// there is none.
func (s *laneInboxStore) ladderDeferralFor(parent context.Context, taskID, pr string) (ladderDeferral, bool, error) {
	ctx, done := s.op(parent)
	defer done()
	return s.readLadderDeferral(ctx, s.db, taskID, pr)
}

func (s *laneInboxStore) readLadderDeferral(ctx context.Context, db ladderDeferralExec, taskID, pr string) (ladderDeferral, bool, error) {
	row := db.QueryRowContext(ctx, s.q(`SELECT `+ladderDeferralColumns+` FROM ladder_deferred_steps WHERE task_id=? AND pr=?`), taskID, pr)
	deferral, err := scanLadderDeferral(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ladderDeferral{}, false, nil
	}
	if err != nil {
		return ladderDeferral{}, false, err
	}
	return deferral, true, nil
}

// checkLadderOwed runs under the shared author lock. A claim or deferral
// cannot overwrite a waiting step or cutoff for a different round.
func (s *laneInboxStore) checkLadderOwed(ctx context.Context, tx *sql.Tx, key hubEscalateAuthorRequest, required bool) error {
	current, found, err := s.readLadderDeferral(ctx, tx, key.Task, key.PR)
	if err != nil {
		return err
	}
	if (!found && required) || (found && (current.Job != key.Job || current.Round != key.Round || current.State != ladderDeferralWaiting)) {
		return errLadderDeferralMoved
	}
	return nil
}

// openLadderDeferrals lists the rows the sweep works on: owed steps it re-checks,
// and ended steps whose owner notice is still owed.
func (s *laneInboxStore) openLadderDeferrals(parent context.Context) ([]ladderDeferral, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+ladderDeferralColumns+` FROM ladder_deferred_steps WHERE state IN (?,?) ORDER BY first_ms,task_id,pr`), ladderDeferralWaiting, ladderDeferralNotice)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var deferrals []ladderDeferral
	for rows.Next() {
		deferral, err := scanLadderDeferral(rows)
		if err != nil {
			return nil, err
		}
		deferrals = append(deferrals, deferral)
	}
	return deferrals, rows.Err()
}

// putLadderDeferral stores a deferred step: an insert when there is no row for
// its (task, PR), otherwise an update. The first call time is written only on
// the insert, and prompted_round is never written here: only the relay
// writer's delivery sets it (markLadderPrompted), so a stale copy cannot undo it.
func (s *laneInboxStore) putLadderDeferral(parent context.Context, deferral ladderDeferral) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.guardLadderWrite(ctx, tx, deferral.Request); err != nil {
		return err
	}
	if err := s.checkLadderOwed(ctx, tx, deferral.Request, false); err != nil {
		return err
	}
	if err := s.putLadderDeferralOn(ctx, tx, deferral); err != nil {
		return err
	}
	return tx.Commit()
}

// putLadderDeferralTx is putLadderDeferral inside the caller's transaction, so
// a stage release and its owed or notice row commit together (hk 7982).
func (s *laneInboxStore) putLadderDeferralTx(ctx context.Context, tx *sql.Tx, deferral ladderDeferral) error {
	return s.putLadderDeferralOn(ctx, tx, deferral)
}

// ladderDeferralExec is the statements a deferral write needs, which a
// database and a transaction both provide.
type ladderDeferralExec interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *laneInboxStore) putLadderDeferralOn(ctx context.Context, db ladderDeferralExec, deferral ladderDeferral) error {
	request, err := json.Marshal(deferral.Request)
	if err != nil {
		return err
	}
	var stored int
	if err := db.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM ladder_deferred_steps WHERE task_id=? AND pr=?`), deferral.TaskID, deferral.PR).Scan(&stored); err != nil {
		return err
	}
	if stored == 0 {
		_, err = db.ExecContext(ctx, s.q(`INSERT INTO ladder_deferred_steps(`+ladderDeferralColumns+`) VALUES(?,?,?,?,?,?,?,?,?,?,?,0)`),
			deferral.TaskID, deferral.PR, deferral.Job, deferral.Round, string(request), deferral.State, deferral.FinalCode, deferral.Reason, deferral.FirstMS, deferral.LastMS, deferral.PromptMS)
		return err
	}
	_, err = db.ExecContext(ctx, s.q(`UPDATE ladder_deferred_steps SET job=?,round=?,request=?,state=?,final_code=?,reason=?,last_ms=?,prompt_ms=? WHERE task_id=? AND pr=?`),
		deferral.Job, deferral.Round, string(request), deferral.State, deferral.FinalCode, deferral.Reason, deferral.LastMS, deferral.PromptMS, deferral.TaskID, deferral.PR)
	return err
}

// moveLadderDeferral updates a row only while it is still the one the caller
// read. A row that is gone or moved is errLadderDeferralMoved, never an insert.
func (s *laneInboxStore) moveLadderDeferral(parent context.Context, from, next ladderDeferral) error {
	ctx, done := s.op(parent)
	defer done()
	request, err := json.Marshal(next.Request)
	if err != nil {
		return err
	}
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.lockLadderAuthor(ctx, tx, next.Job); err != nil {
		return err
	}
	if from.State == ladderDeferralWaiting {
		if err := s.checkLadderFence(ctx, tx, next.Request); err != nil {
			return err
		}
		if from.Job == next.Job && from.Round != next.Round {
			// A claim racing this move takes the same author lock. If the
			// claim won, keep the round attached to its successor.
			if _, exists, err := s.readLadderWithdrawalStage(ctx, tx, from.Request); err != nil {
				return err
			} else if exists {
				return errLadderDeferralMoved
			}
		}
	}
	result, err := tx.ExecContext(ctx, s.q(`UPDATE ladder_deferred_steps SET job=?,round=?,request=?,state=?,final_code=?,reason=?,last_ms=?,prompt_ms=? WHERE task_id=? AND pr=? AND job=? AND round=? AND state=?`),
		next.Job, next.Round, string(request), next.State, next.FinalCode, next.Reason, next.LastMS, next.PromptMS, next.TaskID, next.PR, from.Job, from.Round, from.State)
	if err != nil {
		return err
	}
	if n, err := s.dialect.rowsMatched(result); err != nil {
		return err
	} else if n != 1 {
		return errLadderDeferralMoved
	}
	return tx.Commit()
}

var errLadderDeferralMoved = errors.New("the owed step changed")

// noteLadderStageWithdrawal records the reason in the transaction that releases
// the stage. The original deferral identity and deadline stay in place.
func (s *laneInboxStore) noteLadderStageWithdrawal(ctx context.Context, tx *sql.Tx, deferral ladderDeferral, reason string, now int64) error {
	result, err := tx.ExecContext(ctx, s.q(`UPDATE ladder_deferred_steps SET reason=?,last_ms=? WHERE task_id=? AND pr=? AND job=? AND round=? AND state=?`),
		reason, now, deferral.TaskID, deferral.PR, deferral.Job, deferral.Round, ladderDeferralWaiting)
	if err != nil {
		return err
	}
	matched, err := s.dialect.rowsMatched(result)
	if err != nil {
		return err
	}
	if matched != 1 {
		return sql.ErrNoRows
	}
	return nil
}

// markLadderPrompted records that the commit-and-push line of this round reached
// the node. It matches the round, so a line for a superseded request does not
// mark the later one.
func (s *laneInboxStore) markLadderPrompted(parent context.Context, taskID, pr string, round int) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE ladder_deferred_steps SET prompted_round=? WHERE task_id=? AND pr=? AND round=?`), round, taskID, pr, round)
	return err
}

// deleteLadderDeferral removes a deferred step that landed or was released.
func (s *laneInboxStore) deleteLadderDeferral(parent context.Context, taskID, pr string) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`DELETE FROM ladder_deferred_steps WHERE task_id=? AND pr=?`), taskID, pr)
	return err
}

// scanLadderDeferral reads one row in ladderDeferralColumns order.
func scanLadderDeferral(row interface{ Scan(dest ...any) error }) (ladderDeferral, error) {
	var deferral ladderDeferral
	var request string
	var promptedRound int64
	if err := row.Scan(&deferral.TaskID, &deferral.PR, &deferral.Job, &deferral.Round, &request, &deferral.State, &deferral.FinalCode, &deferral.Reason, &deferral.FirstMS, &deferral.LastMS, &deferral.PromptMS, &promptedRound); err != nil {
		return ladderDeferral{}, err
	}
	if err := json.Unmarshal([]byte(request), &deferral.Request); err != nil {
		return ladderDeferral{}, err
	}
	deferral.Prompted = promptedRound != 0 && promptedRound == int64(deferral.Round)
	return deferral, nil
}
