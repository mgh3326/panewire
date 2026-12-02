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
	return s.ladderWithdrawalAtOrAbove(ctx, s.db, r, false)
}

func (s *laneInboxStore) ladderWithdrawalAtOrAbove(ctx context.Context, db ladderDeferralExec, r hubEscalateAuthorRequest, inclusive bool) (bool, error) {
	prefix := ladderReleaseEventPrefix + ladderWithdrawalPrefix(r)
	op := ">"
	if inclusive {
		op = ">="
	}
	var match int
	err := db.QueryRowContext(ctx, s.q(`SELECT 1 FROM spawn_notifications WHERE event_id `+op+` ? AND event_id LIKE ? LIMIT 1`),
		ladderReleaseEventPrefix+ladderWithdrawalID(r), prefix+"%").Scan(&match)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return match == 1, err
}

var errLadderWithdrawn = errors.New(ladderWithdrawnReason)

// A committed withdrawal marker is authoritative even for a caller that
// already holds ladderMu. It bars creating a stage or owed row at or below
// the withdrawn round. The withdrawal transaction removes the unbound stage
// and owed row it ends. A bound stage stays until settlement.
// This read is also used for dispatch and replay. The store repeats it under
// the author lock at the write boundary.
func (s *laneInboxStore) ladderFence(ctx context.Context, r hubEscalateAuthorRequest) error {
	ctx, done := s.op(ctx)
	defer done()
	return s.checkLadderFence(ctx, s.db, r)
}

func (s *laneInboxStore) checkLadderFence(ctx context.Context, db ladderDeferralExec, r hubEscalateAuthorRequest) error {
	withdrawn, err := s.ladderWithdrawalAtOrAbove(ctx, db, r, true)
	if err == nil && withdrawn {
		return errLadderWithdrawn
	}
	return err
}

// lockLadderAuthor serializes writes for a step across hub processes. The
// author operation exists before the first stage or deferral, and stays put
// when the task role moves. Take this write lock before reading the marker or
// writing a stage or deferral. Using a write also takes SQLite's writer lock.
func (s *laneInboxStore) lockLadderAuthor(ctx context.Context, tx *sql.Tx, job string) error {
	_, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET job=job WHERE job=?`), job)
	return err
}

func (s *laneInboxStore) guardLadderWrite(ctx context.Context, tx *sql.Tx, r hubEscalateAuthorRequest) error {
	if err := s.lockLadderAuthor(ctx, tx, r.Job); err != nil {
		return err
	}
	return s.checkLadderFence(ctx, tx, r)
}

func ladderStageRequest(task string, step *fleet.LadderStepIdentity) hubEscalateAuthorRequest {
	return hubEscalateAuthorRequest{Task: task, Job: step.Parent, PR: step.PR, Round: step.Round}
}

func checkLadderWithdrawalRole(stage, holder hubSpawnTask) error {
	// A legacy stage for a chain head has no record of whether it
	// transferred the role or acquired a free one.
	if stage.Request.LadderStep.RoleFrom == nil && hubSpawnFlagArg(holder.Request.Args, "--task") == "" {
		return fmt.Errorf("stage %s has an unknown role transfer; an operator must resolve it", stage.Request.RequestID)
	}
	return nil
}

// underLadderFence runs one durable write of a step with the marker excluded.
func (h *HubServer) underLadderFence(ctx context.Context, r hubEscalateAuthorRequest, write func() error) error {
	h.ladderWithdrawalMu.Lock()
	defer h.ladderWithdrawalMu.Unlock()
	if err := h.inbox.store.ladderFence(ctx, r); err != nil {
		return err
	}
	return write()
}

type ladderRunKey struct {
	task, job, pr string
	round         int
}

func ladderRunKeyOf(r hubEscalateAuthorRequest) ladderRunKey {
	return ladderRunKey{task: r.Task, job: r.Job, pr: r.PR, round: r.Round}
}

// ladderRunStart registers a call after dispatch has selected a runnable
// step. The count is needed only until that step returns.
func (h *HubServer) ladderRunStart(r hubEscalateAuthorRequest) func() {
	h.ladderWithdrawalMu.Lock()
	defer h.ladderWithdrawalMu.Unlock()
	if h.ladderRunning == nil {
		h.ladderRunning = map[ladderRunKey]int{}
	}
	k := ladderRunKeyOf(r)
	h.ladderRunning[k]++
	return func() {
		h.ladderWithdrawalMu.Lock()
		defer h.ladderWithdrawalMu.Unlock()
		if h.ladderRunning[k]--; h.ladderRunning[k] == 0 {
			delete(h.ladderRunning, k)
		}
	}
}

var ladderWithdrawnResult = hubEscalateAuthorResult{Code: ladderWithdrawnCode, Reason: ladderWithdrawnReason, owedSettled: true}

// escalateAuthorStep answers withdrawn when a write lost to the marker.
func (h *HubServer) escalateAuthorStep(ctx context.Context, request hubEscalateAuthorRequest, deferral *ladderDeferral) (hubEscalateAuthorResult, error) {
	result, err := h.runEscalateAuthorStep(ctx, request, deferral)
	if err == nil {
		return result, nil
	}
	if withdrawn, readErr := h.inbox.store.ladderWithdrawn(ctx, request); readErr == nil && withdrawn {
		stage, matches, stageErr := h.inbox.store.ladderWithdrawalStage(ctx, request)
		if stageErr == nil && !(matches && stage.Status == "staged") {
			return ladderWithdrawnResult, nil
		}
	}
	return result, err
}

func (s *laneInboxStore) ladderWithdrawn(ctx context.Context, request hubEscalateAuthorRequest) (bool, error) {
	ctx, done := s.op(ctx)
	defer done()
	return s.ladderWithdrawnOn(ctx, s.db, request)
}

func (s *laneInboxStore) ladderWithdrawnOn(ctx context.Context, db ladderDeferralExec, request hubEscalateAuthorRequest) (bool, error) {
	id := ladderWithdrawalID(request)
	var found int
	err := db.QueryRowContext(ctx, s.q(`SELECT 1 FROM spawn_notifications WHERE event_id=? AND request_id=?`), ladderReleaseEventPrefix+id, id).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return found == 1, err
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
	// Record withdrawal for a known in-flight step before waiting on the
	// ladder mutex. The marker fences all subsequent creating writes.
	result, err := h.recordEscalateAuthorWithdrawal(ctx, request, true)
	if err != nil || result.Code != "" {
		return result, err
	}
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	return h.recordEscalateAuthorWithdrawal(ctx, request, false)
}

func (h *HubServer) recordEscalateAuthorWithdrawal(ctx context.Context, request hubEscalateAuthorRequest, knownOnly bool) (hubEscalateAuthorResult, error) {
	h.ladderWithdrawalMu.Lock()
	defer h.ladderWithdrawalMu.Unlock()
	for range 3 {
		result, err := h.tryEscalateAuthorWithdrawal(ctx, request, knownOnly)
		if !errors.Is(err, errLadderWithdrawalChanged) {
			return result, err
		}
	}
	return hubEscalateAuthorResult{}, errLadderWithdrawalChanged
}

func (h *HubServer) tryEscalateAuthorWithdrawal(ctx context.Context, request hubEscalateAuthorRequest, knownOnly bool) (hubEscalateAuthorResult, error) {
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
	if knownOnly && matchesStage && stage.Status != "staged" {
		return hubEscalateAuthorResult{}, nil
	}
	deferral, owed, err := store.ladderDeferralFor(ctx, request.Task, request.PR)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	// A terminal row also answers retries for later rounds of this job.
	// A queued escalation cannot turn that terminal answer into a live step.
	if !matchesStage && owed && deferral.Job == request.Job && deferral.State != ladderDeferralWaiting {
		return hubEscalateAuthorResult{Code: "already_ended"}, nil
	}
	owed = owed && deferral.State == ladderDeferralWaiting && deferral.Job == request.Job && deferral.Round == request.Round
	// A newer owed round keeps the cutoff for earlier rounds. An older
	// stage left by a previous hub must not arm a close after that cutoff.
	step := stage.Request.LadderStep
	coveredStage := owed && step != nil && step.Parent == request.Job && step.PR == request.PR && step.Round < request.Round
	staged := (matchesStage || coveredStage) && stage.Status == "staged"
	bound := staged && stagedLadderClose(stage) != nil
	running := stage.Job == "" && h.ladderRunning[ladderRunKeyOf(request)] > 0
	if !matchesStage && !owed && !running {
		if knownOnly {
			return hubEscalateAuthorResult{}, nil
		}
		return hubEscalateAuthorResult{Code: "unknown"}, nil
	}

	unlock, err := h.poolActionLocks.lock(ctx, request.Job)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	defer unlock()
	holder, err := store.latestSpawnForJob(ctx, request.Job)
	if running && !owed && errors.Is(err, sql.ErrNoRows) {
		return hubEscalateAuthorResult{Code: "unknown"}, nil
	}
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}

	var roleKey, restore string
	owner := holder.Owner
	if matchesStage || staged || (running && !owed) {
		task := hubSpawnFlagArg(holder.Request.Args, "--task")
		if task != "" && task != request.Task {
			return hubEscalateAuthorResult{Code: "unknown"}, nil
		}
		if matchesStage && !staged && task != "" {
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
		if matchesStage && !staged {
			return hubEscalateAuthorResult{Code: "already_ended"}, nil
		}
		owner = firstNonempty(escalateAuthorStr(record, "owner_lane"), stage.Owner, owner)
		if staged && !bound {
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
		if staged && !bound {
			if err := store.releaseStagedSpawnTx(ctx, tx, stage, restore, roleKey); err != nil {
				return err
			}
		}
		if !bound || coveredStage {
			if err := store.deleteWithdrawnLadderDeferral(ctx, tx, request); err != nil {
				return err
			}
		}
		return store.noteLadderRelease(ctx, tx, id, request.Job, owner, payload, now)
	}
	code := ladderWithdrawnCode
	switch {
	case staged && !bound:
		h.mu.Lock()
		if job := h.jobs[holder.Job]; job != nil && job.Completed {
			restore = ""
		}
		if restore != "" {
			if err := checkLadderWithdrawalRole(stage, holder); err != nil {
				h.mu.Unlock()
				return hubEscalateAuthorResult{}, err
			}
		}
		err = store.recordLadderWithdrawal(ctx, request, stage, deferral, note)
		h.mu.Unlock()
		if err == nil {
			h.noteStagedExit(stage)
		}
	default:
		err = store.recordLadderWithdrawal(ctx, request, stage, deferral, note)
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
	ctx, done := s.op(ctx)
	defer done()
	return s.readLadderWithdrawalStage(ctx, s.db, r)
}

func (s *laneInboxStore) readLadderWithdrawalStage(ctx context.Context, db ladderDeferralExec, r hubEscalateAuthorRequest) (hubSpawnTask, bool, error) {
	next, _, ok := escalateAuthorJob(r.Job)
	if !ok {
		return hubSpawnTask{}, false, nil
	}
	stage, err := s.readLatestLadderSpawn(ctx, db, next)
	if errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, nil
	}
	step := stage.Request.LadderStep
	return stage, step != nil && step.Parent == r.Job && step.PR == r.PR && step.Round == r.Round, err
}

func (s *laneInboxStore) deleteWithdrawnLadderDeferral(ctx context.Context, tx *sql.Tx, r hubEscalateAuthorRequest) error {
	_, err := tx.ExecContext(ctx, s.q(`DELETE FROM ladder_deferred_steps WHERE task_id=? AND pr=? AND job=? AND (round=? OR (round<? AND state=?))`), r.Task, r.PR, r.Job, r.Round, r.Round, ladderDeferralWaiting)
	return err
}

var errLadderWithdrawalChanged = errors.New("the ladder step changed during withdrawal; retry")

func (s *laneInboxStore) recordLadderWithdrawal(parent context.Context, request hubEscalateAuthorRequest, stage hubSpawnTask, deferral ladderDeferral, note stagedNote) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.lockLadderAuthor(ctx, tx, request.Job); err != nil {
		return err
	}
	if stage.Status == "staged" {
		// The binding CAS writes this row directly. Lock it before checking
		// whether the observed unbound stage has acquired a binding.
		if _, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET job=job WHERE request_id=? AND status='staged'`), stage.Request.RequestID); err != nil {
			return err
		}
	}
	if exists, err := s.ladderWithdrawnOn(ctx, tx, request); err != nil {
		return err
	} else if exists {
		return errLadderWithdrawalChanged
	}
	current, _, err := s.readLadderWithdrawalStage(ctx, tx, request)
	if err != nil {
		return err
	}
	if current.Request.RequestID != stage.Request.RequestID || current.Status != stage.Status ||
		(stage.Status == "staged" && (stagedLadderClose(current) == nil) != (stagedLadderClose(stage) == nil)) {
		return errLadderWithdrawalChanged
	}
	currentOwed, _, err := s.readLadderDeferral(ctx, tx, request.Task, request.PR)
	if err != nil {
		return err
	}
	if currentOwed.Job != deferral.Job || currentOwed.Round != deferral.Round || currentOwed.State != deferral.State {
		return errLadderWithdrawalChanged
	}
	if err := note(ctx, tx); err != nil {
		return err
	}
	return s.commitNoting(tx, readSpawnNotice)
}
