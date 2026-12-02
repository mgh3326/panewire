package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	ladderWithdrawnCode   = "withdrawn"
	ladderWithdrawnReason = "the requester withdrew the ladder step"
)

// The release outbox holds the durable withdrawal record and its one notice.
// Its synthetic request ID is distinct from a spawn request ID and stays the
// same across retries, including requests that supply a different reason.
func ladderWithdrawalPrefix(r hubEscalateAuthorRequest) string {
	return fmt.Sprintf("withdraw-%x-", sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%s", r.Task, r.Job, r.PR))))
}

func ladderWithdrawalID(r hubEscalateAuthorRequest) string {
	return fmt.Sprintf("%s%019d", ladderWithdrawalPrefix(r), r.Round)
}

// A withdrawal must preserve the owed row's supersession of earlier rounds
// even after that row is removed. The fixed-width round sorts numerically.
func (s *laneInboxStore) ladderWithdrawalSupersedes(parent context.Context, r hubEscalateAuthorRequest) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	prefix := ladderReleaseEventPrefix + ladderWithdrawalPrefix(r)
	var match int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT 1 FROM spawn_notifications WHERE event_id > ? AND event_id LIKE ? LIMIT 1`),
		ladderReleaseEventPrefix+ladderWithdrawalID(r), prefix+"%").Scan(&match)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return match == 1, err
}

func (s *laneInboxStore) ladderWithdrawn(ctx context.Context, request hubEscalateAuthorRequest) (bool, error) {
	_, _, found, err := s.ladderReleaseNotice(ctx, ladderWithdrawalID(request))
	return found, err
}

// replayLadderWithdrawal is called under ladderMu. A marked bound stage may
// still settle; an ended withdrawal cannot be staged again.
func (h *HubServer) replayLadderWithdrawal(ctx context.Context, request hubEscalateAuthorRequest) (hubEscalateAuthorResult, bool, error) {
	store := h.inbox.store
	withdrawn, err := store.ladderWithdrawn(ctx, request)
	if err != nil || !withdrawn {
		return hubEscalateAuthorResult{}, withdrawn, err
	}
	stage, matches, err := store.ladderWithdrawalStage(ctx, request)
	if err != nil {
		return hubEscalateAuthorResult{}, true, err
	}
	if matches && stage.Status == "staged" && stagedLadderClose(stage) != nil {
		result, err := h.escalateAuthorStep(ctx, request, nil)
		return result, true, err
	}
	return hubEscalateAuthorResult{Code: ladderWithdrawnCode, Reason: ladderWithdrawnReason}, true, nil
}

func (h *HubServer) withdrawEscalateAuthor(ctx context.Context, request hubEscalateAuthorRequest) (hubEscalateAuthorResult, error) {
	// A staged step can be waiting for capture or close while holding
	// ladderMu. Resolve that stage before waiting for ladderMu.
	result, err := h.recordEscalateAuthorWithdrawal(ctx, request, true)
	if err != nil || result.Code != "" {
		return result, err
	}
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	return h.recordEscalateAuthorWithdrawal(ctx, request, false)
}

func (h *HubServer) recordEscalateAuthorWithdrawal(ctx context.Context, request hubEscalateAuthorRequest, stagedOnly bool) (hubEscalateAuthorResult, error) {
	h.ladderWithdrawalMu.Lock()
	defer h.ladderWithdrawalMu.Unlock()

	store := h.inbox.store
	if withdrawn, err := store.ladderWithdrawn(ctx, request); err != nil {
		return hubEscalateAuthorResult{}, err
	} else if withdrawn {
		return hubEscalateAuthorResult{Code: "already_ended"}, nil
	}
	stage, matchesStage, err := store.ladderWithdrawalStage(ctx, request)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	staged := matchesStage && stage.Status == "staged"
	bound := staged && stagedLadderClose(stage) != nil
	if stagedOnly && !staged {
		return hubEscalateAuthorResult{}, nil
	}
	deferral, owed, err := store.ladderDeferralFor(ctx, request.Task, request.PR)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	owed = owed && deferral.Job == request.Job && deferral.Round == request.Round
	if !matchesStage && !owed {
		return hubEscalateAuthorResult{Code: "unknown"}, nil
	}
	if !matchesStage && deferral.State != ladderDeferralWaiting {
		return hubEscalateAuthorResult{Code: "already_ended"}, nil
	}

	unlock, err := h.poolActionLocks.lock(ctx, request.Job)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	defer unlock()
	holder, err := store.latestSpawnForJob(ctx, request.Job)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}

	var roleKey, restore string
	owner := holder.Owner
	if matchesStage {
		task := hubSpawnFlagArg(holder.Request.Args, "--task")
		if task != "" && task != request.Task {
			return hubEscalateAuthorResult{Code: "unknown"}, nil
		}
		if stage.Status != "staged" && task != "" {
			return hubEscalateAuthorResult{Code: "already_ended"}, nil
		}
		record, exists, err := h.readJobRecord(ctx, request.Job)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !exists {
			return hubEscalateAuthorResult{}, errors.New("the author's record is unreadable; retry")
		}
		if firstNonempty(task, hkRecordTaskID(record)) != request.Task {
			return hubEscalateAuthorResult{Code: "unknown"}, nil
		}
		if stage.Status != "staged" {
			return hubEscalateAuthorResult{Code: "already_ended"}, nil
		}
		owner = firstNonempty(escalateAuthorStr(record, "owner_lane"), stage.Owner, owner)
		if stagedLadderClose(stage) == nil {
			_, spawn, _, err := validateLadderHolder(holder.Request, hubSpawnFlagArg(stage.Request.Args, "--grade"), owner)
			if err != nil {
				return hubEscalateAuthorResult{}, err
			}
			roleKey = fleet.SpawnRoleKey(request.Task, spawn.Role, spawn.ReviewPass)
			state := escalateAuthorStr(record, "state")
			if state == "claimed" || state == "spawned" {
				restore = holder.Request.RequestID
			}
		}
	}

	reason := "withdrawn: " + request.WithdrawReason
	id := ladderWithdrawalID(request)
	payload, err := json.Marshal(ladderReleaseRecord{
		Body:   hubLadderReleaseBody{RequestID: id, Job: request.Job, Reason: reason},
		Notice: fmt.Sprintf("ladder step %s (round %d, %s): %s", request.Job, request.Round, request.PR, reason),
	})
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	now := h.now()
	note := func(ctx context.Context, tx *sql.Tx) error {
		if !bound && owed {
			if err := store.deleteWithdrawnLadderDeferral(ctx, tx, request); err != nil {
				return err
			}
		}
		return store.noteLadderRelease(ctx, tx, id, request.Job, owner, payload, now)
	}
	code := ladderWithdrawnCode
	switch {
	case matchesStage && !bound:
		h.mu.Lock()
		if job := h.jobs[holder.Job]; job != nil && job.Completed {
			restore = ""
		}
		err = h.releaseStagedRowNoting(ctx, stage.Request.RequestID, restore, roleKey, note)
		h.mu.Unlock()
	default:
		err = store.recordLadderWithdrawal(ctx, note)
		if bound {
			code = "bound"
		}
	}
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	h.relayLadderReleaseNotice(ctx, spawnNotification{id: ladderReleaseEventPrefix + id, request: id, owner: owner, raw: string(payload)})
	return hubEscalateAuthorResult{Code: code, Reason: reason}, nil
}

func (s *laneInboxStore) ladderWithdrawalStage(ctx context.Context, r hubEscalateAuthorRequest) (hubSpawnTask, bool, error) {
	next, _, ok := escalateAuthorJob(r.Job)
	if !ok {
		return hubSpawnTask{}, false, nil
	}
	stage, err := s.latestLadderSpawnForJob(ctx, next)
	if errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, nil
	}
	step := stage.Request.LadderStep
	return stage, step != nil && step.Parent == r.Job && step.PR == r.PR && step.Round == r.Round, err
}

func (s *laneInboxStore) deleteWithdrawnLadderDeferral(ctx context.Context, tx *sql.Tx, r hubEscalateAuthorRequest) error {
	_, err := tx.ExecContext(ctx, s.q(`DELETE FROM ladder_deferred_steps WHERE task_id=? AND pr=? AND job=? AND round=?`), r.Task, r.PR, r.Job, r.Round)
	return err
}

func (s *laneInboxStore) recordLadderWithdrawal(parent context.Context, note stagedNote) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := note(ctx, tx); err != nil {
		return err
	}
	return s.commitStagedNoting(tx, note)
}
