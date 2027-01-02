package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/fleetevent"
)

// Queue-core spawns separate placement from dispatch (#473): the App that ran
// the placement and holds its candidate trace is gone before the bound node
// answers, and a hub restart can bury the whole decision. The hub therefore
// persists a placement snapshot per attempt at bind time and produces the
// immutable hk placement record when the attempt reaches a terminal result,
// delivering it through the placement spool's outbox semantics (one record
// per attempt, retried across restarts, permanent refusals quarantined as
// hk 4604 does). The dispatch scheduler (hk 4581) reads the same snapshot by
// request id and attempt through spawnPlacementSnapshot.

// spawnAttemptTerminal reports whether an operation status ends the attempt:
// the node answered (succeeded, failed) or the attempt ended so another may
// begin (retryable). reconciling and deadline_exceeded still accept a later
// node answer for the same attempt.
func spawnAttemptTerminal(status string) bool {
	return status == "succeeded" || status == "failed" || status == "retryable" || status == "given_up"
}

// placementRecordDeliveryBudget bounds one outbox delivery; the record stays
// spooled and the next flush retries it.
const placementRecordDeliveryBudget = 2 * time.Second

// recorded is 0 for a mutable snapshot, 1 after delivery, and 2 when a
// completed attempt is frozen for delivery after the operation advances.
const placementSnapshotFrozen = 2

// saveSpawnPlacementSnapshot persists the latest placement trace for an
// attempt. A row whose record was already produced ignores later writes, so
// a stale App emission can never rewrite a delivered record's source.
func (s *laneInboxStore) saveSpawnPlacementSnapshot(parent context.Context, requestID string, attempt int, payload []byte, delivery string) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, s.q(s.dialect.upsertWhere(`INSERT INTO spawn_placement_snapshots(request_id,attempt,payload,delivery) VALUES(?,?,?,?)`, "request_id,attempt", "spawn_placement_snapshots", "recorded=0", "payload", "delivery")), requestID, attempt, string(payload), delivery); err != nil {
		return err
	}
	// The outbox row lands with the snapshot it names (hk 5298).
	if err := s.enqueuePlacementRecord(ctx, tx, requestID, attempt); err != nil {
		return err
	}
	return s.commitNoting(tx, readPlacementRecord)
}

// spawnPlacementSnapshot reads the persisted placement trace of one attempt,
// its placing App's delivery settings, and whether its record was already
// produced. The dispatch scheduler (hk 4581) looks attempts up by request id
// and attempt through this method. A cleared body is no snapshot.
func (s *laneInboxStore) spawnPlacementSnapshot(parent context.Context, requestID string, attempt int) (payload []byte, delivery string, recorded bool, err error) {
	ctx, done := s.op(parent)
	defer done()
	var raw string
	var marked int
	err = s.db.QueryRowContext(ctx, s.q(`SELECT payload,delivery,recorded FROM spawn_placement_snapshots WHERE request_id=? AND attempt=?`), requestID, attempt).Scan(&raw, &delivery, &marked)
	if err == sql.ErrNoRows {
		return nil, "", false, nil
	}
	if raw == oldRowsClearedSnapshot {
		return nil, delivery, marked == 1, err
	}
	return []byte(raw), delivery, marked == 1, err
}

// refusalSkipCode is the candidate reason the hub writes for a refusal of
// reason: the hub_ prefix, the engine's spawn_failed prefix dropped, and the
// code form.
func refusalSkipCode(reason string) string {
	return fleetevent.Code(fleetevent.Redact("hub_" + strings.TrimPrefix(reason, "spawn_failed:")))
}

// wroteExpiredRefusal reports whether candidate's skip reason is one an expired
// exclusion of its host wrote, with or without the remaining-time suffix.
func wroteExpiredRefusal(candidate fleet.PlacementCandidateRecord, exclusions []hubSpawnExclusion, now time.Time) bool {
	for _, excluded := range exclusions {
		if excluded.Machine != candidate.Host || excluded.liveAt(now) {
			continue
		}
		code := refusalSkipCode(excluded.Reason)
		if candidate.Reason == code || strings.HasPrefix(candidate.Reason, code+"_retry_in_") {
			return true
		}
	}
	return false
}

// continueSpawnPlacementTrace carries the original decision and its candidates
// into a later placement pass. A claimed-host retry is forced internally, but
// the request's original auto decision must not become a forced placement in hk.
func continueSpawnPlacementTrace(previous, current fleet.PlacementTrace, exclusions []hubSpawnExclusion, now time.Time) fleet.PlacementTrace {
	if previous.Source == "" {
		return current
	}
	current.DecidedAt, current.Source, current.Ranking = previous.DecidedAt, previous.Source, previous.Ranking
	current.StateSource, current.StateReason = previous.StateSource, previous.StateReason
	if current.Repo == "" {
		current.Repo = previous.Repo
	}
	// A carried-over row an expired refusal wrote is no longer a skip: the host
	// is placed again, so the row goes (hk 5214). Only that refusal's own row
	// goes; an engine skip of the same host, or any row no expired exclusion
	// wrote, is kept as it was. The prune runs on the carry-over only, so a row
	// this pass evaluated itself stays.
	live := liveExclusions(exclusions, now)
	liveHosts := make(map[string]bool, len(live))
	for _, excluded := range live {
		liveHosts[excluded.Machine] = true
	}
	candidates := slices.DeleteFunc(append([]fleet.PlacementCandidateRecord(nil), previous.Candidates...), func(candidate fleet.PlacementCandidateRecord) bool {
		return candidate.Outcome == "skipped" && !liveHosts[candidate.Host] && wroteExpiredRefusal(candidate, exclusions, now)
	})
	positions := make(map[string]int, len(candidates))
	for i, candidate := range candidates {
		positions[candidate.Host] = i
	}
	for _, candidate := range current.Candidates {
		if i, found := positions[candidate.Host]; found {
			candidates[i] = candidate
		} else {
			positions[candidate.Host] = len(candidates)
			candidates = append(candidates, candidate)
		}
	}
	for _, excluded := range live {
		if excluded.Machine == current.Chosen {
			continue
		}
		i, found := positions[excluded.Machine]
		if !found {
			i = len(candidates)
			positions[excluded.Machine] = i
			candidates = append(candidates, fleet.PlacementCandidateRecord{Host: excluded.Machine})
		}
		reason := refusalSkipCode(excluded.Reason)
		if excluded.ExpiresMS != 0 {
			// A bounded refusal shows how long it still holds (hk 5214).
			seconds := max(0, (excluded.ExpiresMS-now.UnixMilli()+999)/1000)
			reason += "_retry_in_" + strconv.FormatInt(seconds, 10) + "s"
		}
		candidates[i].Outcome = "skipped"
		candidates[i].Reason = reason
	}
	current.Candidates = candidates
	if current.Record != nil {
		record := *current.Record
		record.DecidedAt, record.Source, record.Ranking = current.DecidedAt, current.Source, current.Ranking
		record.StateSource, record.Candidates = current.StateSource, current.Candidates
		current.Record = &record
	}
	return current
}

// markSpawnPlacementRecorded seals an attempt's snapshot after its record is
// delivered or quarantined. A spooled-but-undelivered record keeps the row
// pending so the flush keeps retrying it.
func (s *laneInboxStore) markSpawnPlacementRecorded(parent context.Context, requestID string, attempt int) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_placement_snapshots SET recorded=1 WHERE request_id=? AND attempt=?`), requestID, attempt); err != nil {
		return err
	}
	// The mark and the outbox delete commit together: the row never leaves
	// before the seal, and a seal never leaves the row behind (hk 5298).
	if err := s.dequeuePlacementRecord(ctx, tx, requestID, attempt); err != nil {
		return err
	}
	return tx.Commit()
}

// freezeSpawnPlacementForRetry keeps a completed attempt self-contained before
// its operation row is reused. The caller advances the attempt in this same
// transaction, so recovery can always deliver the old record afterwards.
func (s *laneInboxStore) freezeSpawnPlacementForRetry(ctx context.Context, tx *sql.Tx, task hubSpawnTask) error {
	var raw string
	err := tx.QueryRowContext(ctx, s.q(`SELECT payload FROM spawn_placement_snapshots WHERE request_id=? AND attempt=? AND recorded=0`), task.Request.RequestID, task.Attempt).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if raw == oldRowsClearedSnapshot {
		return nil
	}
	var trace fleet.PlacementTrace
	if err := json.Unmarshal([]byte(raw), &trace); err != nil {
		return err
	}
	record := hubPlacementRecord(task, trace, task.Attempt)
	trace.Record, trace.Outcome, trace.Reason = &record, record.Outcome, record.Reason
	payload, err := json.Marshal(trace)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.q(`UPDATE spawn_placement_snapshots SET payload=?,recorded=? WHERE request_id=? AND attempt=? AND recorded=0`), string(payload), placementSnapshotFrozen, task.Request.RequestID, task.Attempt)
	return err
}

type pendingPlacementSnapshot struct {
	RequestID      string
	Attempt        int
	Job            string
	Status         string
	CurrentAttempt int
	Payload        []byte
	Delivery       string
}

// pendingPlacementSnapshots lists the attempts whose records are not yet
// sealed: awaiting a terminal result, or spooled and undelivered. It reads the
// outbox, oldest operation first, so a hub with nothing owed reads an empty
// table and never the snapshot history (hk 5298).
func (s *laneInboxStore) pendingPlacementSnapshots(parent context.Context) ([]pendingPlacementSnapshot, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, `SELECT p.request_id,p.attempt,o.job,o.status,o.attempt,p.payload,p.delivery FROM placement_record_outbox x JOIN spawn_placement_snapshots p ON p.request_id=x.request_id AND p.attempt=x.attempt JOIN spawn_operations o ON o.request_id=p.request_id WHERE p.recorded<>1 ORDER BY o.created_ms,p.request_id,p.attempt`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pendingPlacementSnapshot
	for rows.Next() {
		var row pendingPlacementSnapshot
		if err := rows.Scan(&row.RequestID, &row.Attempt, &row.Job, &row.Status, &row.CurrentAttempt, &row.Payload, &row.Delivery); err != nil {
			return nil, err
		}
		if string(row.Payload) == oldRowsClearedSnapshot {
			continue
		}
		row.Status = spawnLogicalStatus(row.Status)
		out = append(out, row)
	}
	return out, rows.Err()
}

// attemptOver reports whether this attempt can no longer produce a record:
// its operation reached a terminal status or a newer attempt already began.
func (p pendingPlacementSnapshot) attemptOver() bool {
	return spawnAttemptTerminal(p.Status) || p.CurrentAttempt > p.Attempt
}

// notePlacementTrace persists the latest placement trace a hub spawn's App
// emits, together with the App's delivery settings so the record posts the
// way this attempt's own App would have. When the attempt's terminal result
// is already recorded — the App's final emission follows the node's answer —
// it delivers from this snapshot.
func (h *HubServer) notePlacementTrace(task hubSpawnTask, tr fleet.PlacementTrace, delivery string) error {
	if h.inbox == nil || task.Request.RequestID == "" {
		return errors.New("placement snapshot store unavailable")
	}
	// A quota refresh pauses this same attempt. Keep the candidate trace,
	// but let its eventual terminal result determine the immutable record.
	if tr.Reason == "quota_refresh_pending" || tr.Record != nil && tr.Record.Reason == "quota_refresh_pending" {
		tr.Record, tr.Outcome, tr.Reason = nil, "", ""
	}
	payload, err := json.Marshal(tr)
	if err != nil {
		return err
	}
	if err := h.persistPlacementTrace(task, payload, delivery); err != nil {
		current, readErr := h.inbox.store.spawnTask(h.closeCtx, task.Request.RequestID)
		if tr.Record != nil && readErr == nil && current.Attempt == task.Attempt && spawnAttemptTerminal(current.Status) {
			h.enqueueFinishedPlacementRecord(h.closeCtx, task, *tr.Record, delivery)
		}
		return err
	}
	// Even a finished App emission waits for the operation's terminal row.
	current, err := h.inbox.store.spawnTask(h.closeCtx, task.Request.RequestID)
	if err != nil || current.Attempt != task.Attempt || !spawnAttemptTerminal(current.Status) {
		return nil
	}
	if !h.wakePlacementRecords() {
		h.deliverPlacementRecord(h.closeCtx, task.Request.RequestID, task.Attempt)
	}
	return nil
}

// persistPlacementTrace serializes fresh and deferred writes for an attempt.
// A newer successful trace retires an older deferred copy before binding.
func (h *HubServer) persistPlacementTrace(task hubSpawnTask, payload []byte, delivery string) error {
	release, err := h.placementTraces.lock(h.closeCtx, task.Request.RequestID)
	if err != nil {
		return err
	}
	defer release()
	return h.persistPlacementTraceLocked(task, payload, delivery)
}

// The request's placementTraces lock must be held across this save and the
// retirement of any older deferred copy.
func (h *HubServer) persistPlacementTraceLocked(task hubSpawnTask, payload []byte, delivery string) error {
	previous, previousDelivery, _, readErr := h.inbox.store.spawnPlacementSnapshot(h.closeCtx, task.Request.RequestID, task.Attempt)
	var base *placementDeferredBase
	if readErr == nil {
		base = &placementDeferredBase{Exists: len(previous) != 0, Payload: previous, Delivery: previousDelivery}
		h.rememberPlacementTraceBase(task.Request.RequestID, task.Attempt, *base, false)
	} else {
		base = h.cachedPlacementTraceBase(task.Request.RequestID, task.Attempt)
	}
	err := h.inbox.store.saveSpawnPlacementSnapshot(h.closeCtx, task.Request.RequestID, task.Attempt, payload, delivery)
	if err != nil {
		err = h.inbox.store.saveSpawnPlacementSnapshot(h.closeCtx, task.Request.RequestID, task.Attempt, payload, delivery)
	}
	if err != nil {
		h.logger.Warn("placement snapshot could not be persisted", "request_id", task.Request.RequestID, "job", task.Job, "attempt", task.Attempt)
		if base == nil {
			// Without a known base a deferred write cannot be fenced. Leave
			// placement pending and retry once the store can be read.
			return err
		}
		h.placementAppMu.Lock()
		if e := h.loadPlacementDeferredSavesLocked(); e == nil {
			if e := h.deferPlacementTraceSaveLocked(task.Request.RequestID, task.Attempt, payload, delivery, base); e != nil {
				h.logger.Warn("placement deferred saves could not be persisted", "request_id", task.Request.RequestID, "attempt", task.Attempt)
			}
		}
		h.placementAppMu.Unlock()
		return err
	}
	h.rememberPlacementTraceBase(task.Request.RequestID, task.Attempt, placementDeferredBase{Exists: true, Payload: payload, Delivery: delivery}, false)
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	if err := h.loadPlacementDeferredSavesLocked(); err != nil {
		// The snapshot is durable. Preserve the unreadable file for repair,
		// without stopping unrelated requests whose snapshots saved normally.
		return nil
	}
	_ = h.retireDeferredTraceSaveLocked(task.Request.RequestID, task.Attempt)
	return nil
}

// The caller holds placementAppMu. A failure leaves the older file in place;
// its base condition keeps a later retry from overwriting a newer snapshot.
func (h *HubServer) retireDeferredTraceSaveLocked(requestID string, attempt int) error {
	old := h.placementDeferredSaves
	kept := make([]placementDeferredSave, 0, len(old))
	for _, d := range old {
		if d.RequestID != requestID || d.Attempt != attempt {
			kept = append(kept, d)
		}
	}
	if len(kept) != len(old) {
		h.placementDeferredSaves = kept
		if err := h.writePlacementDeferredSavesLocked(); err != nil {
			h.placementDeferredSaves = old
			h.logger.Warn("placement deferred saves could not be retired", "request_id", requestID, "attempt", attempt)
			return err
		}
	}
	return nil
}

// lockPlacementTrace restores any deferred trace before another placement
// pass or a replay reads the row. Replay holds the lock through its commit.
func (h *HubServer) lockPlacementTrace(ctx context.Context, task hubSpawnTask, replay bool) (func(), error) {
	release, err := h.placementTraces.lock(ctx, task.Request.RequestID)
	if err != nil {
		return nil, err
	}
	h.placementAppMu.Lock()
	err = h.loadPlacementDeferredSavesLocked()
	var deferred *placementDeferredSave
	if err == nil {
		for _, save := range h.placementDeferredSaves {
			if save.RequestID == task.Request.RequestID && save.Attempt == task.Attempt {
				copy := save
				deferred = &copy
				break
			}
		}
	}
	h.placementAppMu.Unlock()
	if err == nil && deferred != nil {
		var resolved bool
		var observed *placementDeferredBase
		resolved, observed, err = h.recoverDeferredPlacementSnapshot(ctx, *deferred)
		if observed != nil {
			h.rememberPlacementTraceBase(task.Request.RequestID, task.Attempt, *observed, true)
		}
		if err == nil && !resolved {
			h.logger.Warn("deferred placement trace conflicts with snapshot; replay held", "request_id", task.Request.RequestID, "attempt", task.Attempt)
			err = errors.New("deferred placement trace conflicts with snapshot")
		} else if err == nil {
			h.placementAppMu.Lock()
			err = h.retireDeferredTraceSaveLocked(task.Request.RequestID, task.Attempt)
			h.placementAppMu.Unlock()
			if !replay {
				// The fenced file may be retired later; this pass reads the
				// restored snapshot before it emits another trace.
				err = nil
			}
		}
	} else if err != nil {
		if !replay {
			// A damaged file must not prevent a fresh request from placing.
			return release, nil
		}
		// A saved snapshot can be frozen without knowing the contents of a
		// damaged deferred file. A missing one must wait for its trace.
		var payload []byte
		payload, _, _, err = h.inbox.store.spawnPlacementSnapshot(ctx, task.Request.RequestID, task.Attempt)
		if err == nil && len(payload) == 0 {
			err = errors.New("placement trace unavailable for replay")
		}
	}
	if err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// wakePlacementRecords gives the outbox its own bounded worker. A hub without
// a running coordinator uses the synchronous delivery path instead.
func (h *HubServer) wakePlacementRecords() bool {
	if !h.placementAsync.Load() || h.placementKick == nil {
		return false
	}
	select {
	case h.placementKick <- struct{}{}:
	default:
	}
	return true
}

func (h *HubServer) runPlacementRecords(parent context.Context) {
	if h.inbox == nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(h.closeCtx, cancel)
	defer stop()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	gate := h.inbox.store.readGate(readPlacementRecord)
	for {
		if ctx.Err() != nil {
			return
		}
		h.stepPlacementRecords(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-h.placementKick:
			// An attempt ended or a record is owed: this wake reads.
			gate.touch()
		case <-gate.wake:
		}
	}
}

// stepPlacementRecords is one iteration of the probe: it reads the outbox only
// when a write kicked the probe, its due time passed or the backstop lapsed,
// so an idle probe sends no query (hk 5302; read_gate.go).
func (h *HubServer) stepPlacementRecords(ctx context.Context) {
	h.gatedRead(readPlacementRecord, loopPlacementRecords, func() readResult { return h.flushPlacementRecords(ctx) })
}

// deliverPlacementRecord builds the attempt's hk placement record from its
// persisted snapshot and the terminal outcome, and enqueues it exactly once.
// A missing snapshot means placement never produced a trace (a refusal
// before the plan ranked hosts), so there is nothing to record.
func (h *HubServer) deliverPlacementRecord(ctx context.Context, requestID string, attempt int) {
	if h.inbox == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, placementRecordDeliveryBudget)
	defer cancel()
	job := ""
	release, err := h.placementTraces.lock(ctx, requestID)
	if err != nil {
		h.notePlacementStall(requestID, job, attempt, "trace_lock_timeout")
		return
	}
	defer release()
	if h.deferredPlacementTracePending(requestID, attempt) {
		h.notePlacementStall(requestID, job, attempt, "deferred_trace_pending")
		return
	}
	payload, delivery, recorded, err := h.inbox.store.spawnPlacementSnapshot(ctx, requestID, attempt)
	if err != nil {
		h.logger.Warn("placement snapshot could not be read", "request_id", requestID, "attempt", attempt)
		return
	}
	if recorded {
		h.clearPlacementStall(requestID, attempt)
		return
	}
	task, err := h.inbox.store.spawnTask(ctx, requestID)
	if err != nil {
		h.notePlacementStall(requestID, job, attempt, "operation_unreadable")
		return
	}
	job = task.Job
	if len(payload) == 0 {
		// Placement never produced a trace (a refusal before the plan ranked
		// hosts), so there is nothing to record. completeSpawn reports a
		// landed attempt that has none (noteMissingPlacementSnapshot).
		return
	}
	var tr fleet.PlacementTrace
	if err := json.Unmarshal(payload, &tr); err != nil {
		h.logger.Warn("placement snapshot could not be decoded", "request_id", requestID, "attempt", attempt)
		return
	}
	if task.Attempt == attempt && !spawnAttemptTerminal(task.Status) {
		return
	}
	if task.Attempt != attempt && tr.Record == nil {
		// A superseded attempt whose snapshot carries no finished record
		// cannot be rebuilt: the operation's outcome now belongs to a newer
		// attempt.
		h.notePlacementStall(requestID, job, attempt, "superseded_attempt_has_no_finished_record")
		return
	}
	app, err := h.placementRecordApp(delivery)
	if err != nil {
		h.logger.Warn("placement record delivery unavailable; snapshot remains pending", "request_id", requestID, "attempt", attempt)
		return
	}
	result, err := app.EnqueuePlacementRecord(ctx, hubPlacementRecord(task, tr, attempt))
	if err != nil {
		h.notePlacementStall(requestID, job, attempt, placementEnqueueReason(err))
		return
	}
	if !h.reportPlacementDelivery(requestID, job, attempt, result) {
		// hk did not take it yet; the pending row keeps the flush retrying.
		return
	}
	if err := h.inbox.store.markSpawnPlacementRecorded(ctx, requestID, attempt); err != nil {
		h.logger.Warn("placement snapshot could not be marked recorded", "request_id", requestID, "attempt", attempt)
	}
}

// hubPlacementRecord combines the persisted trace with the attempt's
// terminal outcome into the immutable hk record. A trace that already
// carries an outcome is the record finishPlacement completed in the App; it
// is posted as built. Otherwise the verdict comes from the outcome: a landed
// job is placed, a refusal before the node's hk job claim is refused, and
// anything past it failed.
func hubPlacementRecord(task hubSpawnTask, tr fleet.PlacementTrace, attempt int) fleet.PlacementRecord {
	return boundPlacementRecordText(buildHubPlacementRecord(task, tr, attempt))
}

// boundPlacementRecordText applies the hk reason contract (hubPlacementReasonText)
// to the record's reason and to every candidate reason. The candidates are
// cloned first: they can share a backing array with the trace the caller keeps.
func boundPlacementRecordText(rec fleet.PlacementRecord) fleet.PlacementRecord {
	rec.Reason = hubPlacementReasonText(rec.Reason)
	rec.Candidates = slices.Clone(rec.Candidates)
	for i := range rec.Candidates {
		rec.Candidates[i].Reason = hubPlacementReasonText(rec.Candidates[i].Reason)
	}
	return rec
}

func buildHubPlacementRecord(task hubSpawnTask, tr fleet.PlacementTrace, attempt int) fleet.PlacementRecord {
	if task.Attempt == attempt && (task.Outcome.Reason == "timeout" || task.Status == "given_up" || spawnOutcomeNotStarted(task.Outcome)) {
		// An in-process placement error can race the authoritative deadline or
		// not-started result. The terminal operation decides this verdict.
		tr.Record, tr.Outcome, tr.Reason = nil, "", ""
	}
	if tr.Record != nil {
		// The snapshot carries the record finishPlacement completed: it is
		// posted verbatim — never re-derived from the trace's lossy
		// projection or mixed with the operation's current outcome (which
		// may belong to a newer attempt). The hub owns the identity keys.
		rec := *tr.Record
		rec.JobID, rec.Attempt = task.Job, attempt
		return rec
	}
	o := task.Outcome
	if task.Attempt != attempt {
		// The row's outcome belongs to a newer attempt; a superseded
		// attempt is only rebuilt from a self-contained trace, so its
		// execution fields come from the trace alone.
		o = hubSpawnOutcome{}
	}
	rec := fleet.PlacementRecord{
		JobID: task.Job, Attempt: attempt, TaskID: tr.TaskID,
		DecidedAt: tr.DecidedAt, ToolVersion: fleet.BuildVersion,
		Source: tr.Source, Ranking: tr.Ranking, StateSource: tr.StateSource,
		Outcome: tr.Outcome, Reason: tr.Reason,
		Candidates: tr.Candidates,
		PlacementExecution: fleet.PlacementExecution{
			Host:       firstNonEmptyString(o.Host, tr.Chosen),
			PaneID:     o.Pane,
			Profile:    firstNonEmptyString(o.Profile, tr.Profile),
			Model:      o.Model,
			Pool:       firstNonEmptyString(o.Pool, tr.Pool),
			AccountKey: firstNonEmptyString(o.AccountKey, tr.AccountKey),
			// The outcome carries the spawn role (implementer, reviewer,
			// consult); hk stores the work class. The trace role is already
			// one, and the mapping is idempotent on it.
			Role:   fleet.PlacementWorkClass(firstNonEmptyString(o.Role, tr.Role), ""),
			Family: tr.Family,
			Repo:   tr.Repo,
		},
	}
	if rec.Outcome != "" {
		// Contact is not launch acceptance here either: a refused trace
		// posts no chosen host even when the operation row names the
		// contacted one.
		if rec.Outcome == "refused" {
			rec.Host = ""
		}
		return rec
	}
	switch {
	case o.RC == 0:
		raised := tr.Raised
		if o.Profile != "" && o.Profile != tr.Profile {
			raised = "" // the node launched another seat than the one marked
		}
		rec.Outcome, rec.Reason = "placed", fleet.PlacedReason(tr.StateReason, raised)
	case !o.NodeResult:
		// No node answer arrived — a bound attempt that starved in the
		// queue never contacted its host, so like every other pre-claim
		// path it is a refusal, not a launch failure the host owns.
		rec.Outcome, rec.Reason = "refused", o.Reason
	case o.Pane != "" || !spawnStageBeforeJobClaim(o.Stage) && !spawnOutcomeNotStarted(o):
		rec.Outcome, rec.Reason = "failed", o.Reason
	default:
		rec.Outcome, rec.Reason = "refused", o.Reason
	}
	// The host the attempt bound is its candidate: mark it in the trace, or
	// add the contacted-host row a pre-plan trace never listed. A placed or
	// failed record keeps the host chosen (a failed verdict means the node
	// claimed the job; the launch failed after), as finishPlacement does;
	// only a refused verdict downgrades the row.
	chosen := rec.Outcome != "refused"
	marked := false
	for i := range rec.Candidates {
		if rec.Candidates[i].Host != rec.Host || rec.Host == "" {
			continue
		}
		marked = true
		if chosen {
			rec.Candidates[i].Outcome, rec.Candidates[i].Reason = "chosen", "available"
		} else {
			rec.Candidates[i].Outcome, rec.Candidates[i].Reason = "refused", rec.Reason
		}
	}
	if !marked && rec.Host != "" {
		outcome, reason := "refused", rec.Reason
		if chosen {
			outcome, reason = "chosen", "available"
		}
		rec.Candidates = append(rec.Candidates, fleet.PlacementCandidateRecord{Host: rec.Host, Outcome: outcome, Reason: reason})
	}
	if rec.Candidates == nil {
		rec.Candidates = []fleet.PlacementCandidateRecord{}
	}
	// Contact is not launch acceptance: a refused record names no chosen
	// host, matching the records finishPlacement produces.
	if rec.Outcome == "refused" {
		rec.Host = ""
	}
	return rec
}

// placementDeferredSave is a snapshot write the store refused, persisted to
// the hub's deferred file and retried by the flush until a pending row
// exists — a restart between the refused write and its retry must not
// orphan the spooled record the emission produced.
type placementDeferredSave struct {
	RequestID string                 `json:"request_id"`
	Attempt   int                    `json:"attempt"`
	Payload   []byte                 `json:"payload"`
	Delivery  string                 `json:"delivery,omitempty"`
	Base      *placementDeferredBase `json:"base,omitempty"`
}

// Base is the snapshot observed before a failed save. It fences a retry from
// overwriting a newer snapshot if retiring the deferred file failed.
type placementDeferredBase struct {
	Exists   bool   `json:"exists"`
	Payload  []byte `json:"payload,omitempty"`
	Delivery string `json:"delivery,omitempty"`
}

type placementTraceBaseKey struct {
	RequestID string
	Attempt   int
}

// The in-process base spans a placement pass: its first snapshot read is
// successful before the App starts, even if the store fails during an emission.
func (h *HubServer) rememberPlacementTraceBase(requestID string, attempt int, base placementDeferredBase, existingOnly bool) {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	key := placementTraceBaseKey{RequestID: requestID, Attempt: attempt}
	if _, exists := h.placementTraceBases[key]; existingOnly && !exists {
		return
	}
	if h.placementTraceBases == nil {
		h.placementTraceBases = make(map[placementTraceBaseKey]placementDeferredBase)
	}
	base.Payload = append([]byte(nil), base.Payload...)
	h.placementTraceBases[key] = base
}

func (h *HubServer) cachedPlacementTraceBase(requestID string, attempt int) *placementDeferredBase {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	base, exists := h.placementTraceBases[placementTraceBaseKey{RequestID: requestID, Attempt: attempt}]
	if !exists {
		return nil
	}
	base.Payload = append([]byte(nil), base.Payload...)
	return &base
}

func (h *HubServer) forgetPlacementTraceBase(requestID string, attempt int) {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	delete(h.placementTraceBases, placementTraceBaseKey{RequestID: requestID, Attempt: attempt})
}

// saveDeferredPlacementSnapshot only replaces the row that a failed write
// observed. Legacy or unreadable-base saves cannot replace a different row;
// they stay on disk for this attempt instead of risking another attempt's data.
func (s *laneInboxStore) saveDeferredPlacementSnapshot(parent context.Context, d placementDeferredSave) (bool, *placementDeferredBase, error) {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return false, nil, err
	}
	defer tx.Rollback()
	var written bool
	if d.Base != nil && d.Base.Exists {
		result, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_placement_snapshots SET payload=?,delivery=? WHERE request_id=? AND attempt=? AND recorded=0 AND payload=? AND delivery=?`), string(d.Payload), d.Delivery, d.RequestID, d.Attempt, string(d.Base.Payload), d.Base.Delivery)
		if err != nil {
			return false, nil, err
		}
		n, err := s.dialect.rowsMatched(result)
		if err != nil {
			return false, nil, err
		}
		written = n != 0
	} else if written, err = s.insertOnce(ctx, tx, `INSERT INTO spawn_placement_snapshots(request_id,attempt,payload,delivery) VALUES(?,?,?,?)`, "request_id,attempt", d.RequestID, d.Attempt, string(d.Payload), d.Delivery); err != nil {
		return false, nil, err
	}
	if written {
		if err := s.enqueuePlacementRecord(ctx, tx, d.RequestID, d.Attempt); err != nil {
			return false, nil, err
		}
	}
	if err := s.commitNoting(tx, readPlacementRecord); err != nil {
		return false, nil, err
	}
	if written {
		return true, &placementDeferredBase{Exists: true, Payload: d.Payload, Delivery: d.Delivery}, nil
	}
	var payload, delivery string
	var recorded int
	err = s.db.QueryRowContext(ctx, s.q(`SELECT payload,delivery,recorded FROM spawn_placement_snapshots WHERE request_id=? AND attempt=?`), d.RequestID, d.Attempt).Scan(&payload, &delivery, &recorded)
	if errors.Is(err, sql.ErrNoRows) {
		return false, &placementDeferredBase{}, nil
	}
	if err != nil {
		return false, nil, err
	}
	// The attempt's record was sealed long ago and its body cleared: the
	// deferred copy is dropped.
	if payload == oldRowsClearedSnapshot && recorded == 1 {
		return true, nil, nil
	}
	observed := &placementDeferredBase{Exists: true, Payload: []byte(payload), Delivery: delivery}
	if payload == string(d.Payload) && delivery == d.Delivery {
		return true, observed, nil
	}
	if recorded == placementSnapshotFrozen && d.Base != nil && d.Base.Exists && payload == string(d.Base.Payload) && delivery == d.Base.Delivery {
		// The save was deferred after this attempt had already frozen.
		return true, observed, nil
	}
	// A known base that changed was superseded by a later successful save.
	// A frozen row is held for reconciliation: it may carry the old result.
	return d.Base != nil && recorded != placementSnapshotFrozen, observed, nil
}

func samePlacementDeferredSave(a, b placementDeferredSave) bool {
	if a.RequestID != b.RequestID || a.Attempt != b.Attempt || string(a.Payload) != string(b.Payload) || a.Delivery != b.Delivery {
		return false
	}
	if a.Base == nil || b.Base == nil {
		return a.Base == nil && b.Base == nil
	}
	return a.Base.Exists == b.Base.Exists && string(a.Base.Payload) == string(b.Base.Payload) && a.Base.Delivery == b.Base.Delivery
}

// deferPlacementTraceSave keeps a failed snapshot write, in memory and in
// the deferred file, so the flush retries the row insert. The latest
// emission replaces an older deferred one for the same attempt.
func (h *HubServer) deferPlacementTraceSave(requestID string, attempt int, payload []byte, delivery string) {
	release, err := h.placementTraces.lock(h.closeCtx, requestID)
	if err != nil {
		return
	}
	defer release()
	previous, previousDelivery, _, readErr := h.inbox.store.spawnPlacementSnapshot(h.closeCtx, requestID, attempt)
	var base *placementDeferredBase
	if readErr == nil {
		base = &placementDeferredBase{Exists: len(previous) != 0, Payload: previous, Delivery: previousDelivery}
	}
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	if err := h.loadPlacementDeferredSavesLocked(); err != nil {
		return
	}
	if err := h.deferPlacementTraceSaveLocked(requestID, attempt, payload, delivery, base); err != nil {
		h.logger.Warn("placement deferred saves could not be persisted", "request_id", requestID, "attempt", attempt)
	}
}

func (h *HubServer) deferPlacementTraceSaveLocked(requestID string, attempt int, payload []byte, delivery string, base *placementDeferredBase) error {
	kept := false
	for i, d := range h.placementDeferredSaves {
		if d.RequestID == requestID && d.Attempt == attempt {
			h.placementDeferredSaves[i].Payload = payload
			h.placementDeferredSaves[i].Delivery = delivery
			h.placementDeferredSaves[i].Base = base
			kept = true
			break
		}
	}
	if !kept {
		h.placementDeferredSaves = append(h.placementDeferredSaves, placementDeferredSave{RequestID: requestID, Attempt: attempt, Payload: payload, Delivery: delivery, Base: base})
	}
	return h.writePlacementDeferredSavesLocked()
}

// writePlacementDeferredSavesLocked rewrites the deferred file; an empty
// list removes it. Caller holds placementAppMu.
func (h *HubServer) writePlacementDeferredSavesLocked() error {
	path := h.inbox.deferredPath
	if len(h.placementDeferredSaves) == 0 {
		err := os.Remove(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			syncDirectoryBestEffort(filepath.Dir(path))
		}
		return nil
	}
	raw, err := json.Marshal(h.placementDeferredSaves)
	if err != nil {
		return err
	}
	return replaceFileAtomically(path, ".placement-deferred-*", raw, 0o600)
}

// loadPlacementDeferredSavesLocked restores deferred saves from the file,
// once per hub run — a restart must not forget a refused write. Caller
// holds placementAppMu.
func (h *HubServer) loadPlacementDeferredSavesLocked() error {
	if h.placementDeferredLoaded {
		return nil
	}
	raw, err := os.ReadFile(h.inbox.deferredPath)
	if err != nil {
		if os.IsNotExist(err) {
			h.placementDeferredLoaded = true
			return nil
		}
		h.logger.Warn("placement deferred saves could not be read")
		return err
	}
	var saves []placementDeferredSave
	if err := json.Unmarshal(raw, &saves); err != nil {
		h.logger.Warn("placement deferred saves unreadable")
		return err
	}
	h.placementDeferredSaves = saves
	h.placementDeferredLoaded = true
	return nil
}

// retryDeferredTraceSaves lands the deferred snapshot writes. Once a row
// exists, the normal reconciliation picks up the record it tracks.
func (h *HubServer) retryDeferredTraceSaves() {
	ctx, cancel := context.WithTimeout(h.closeCtx, placementRecordDeliveryBudget)
	defer cancel()
	h.placementAppMu.Lock()
	if err := h.loadPlacementDeferredSavesLocked(); err != nil {
		h.placementAppMu.Unlock()
		return
	}
	deferred := append([]placementDeferredSave(nil), h.placementDeferredSaves...)
	start := 0
	if len(deferred) != 0 {
		start = h.placementDeferredCursor % len(deferred)
		h.placementDeferredCursor = (start + 1) % len(deferred)
	}
	h.placementAppMu.Unlock()
	for i := range deferred {
		if ctx.Err() != nil {
			return
		}
		d := deferred[(start+i)%len(deferred)]
		release, err := h.placementTraces.lock(ctx, d.RequestID)
		if err != nil {
			continue
		}
		h.placementAppMu.Lock()
		index := -1
		for i, current := range h.placementDeferredSaves {
			if samePlacementDeferredSave(current, d) {
				index = i
				break
			}
		}
		h.placementAppMu.Unlock()
		if index < 0 {
			release()
			continue
		}
		resolved, observed, err := h.recoverDeferredPlacementSnapshot(ctx, d)
		if observed != nil {
			h.rememberPlacementTraceBase(d.RequestID, d.Attempt, *observed, true)
		}
		if err != nil || !resolved {
			release()
			continue
		}
		h.placementAppMu.Lock()
		// Entries for other requests may have moved while the store call ran.
		index = -1
		for i, current := range h.placementDeferredSaves {
			if samePlacementDeferredSave(current, d) {
				index = i
				break
			}
		}
		if index < 0 {
			h.placementAppMu.Unlock()
			release()
			continue
		}
		old := h.placementDeferredSaves
		h.placementDeferredSaves = append(append([]placementDeferredSave(nil), old[:index]...), old[index+1:]...)
		if err := h.writePlacementDeferredSavesLocked(); err != nil {
			h.placementDeferredSaves = old
			h.logger.Warn("placement deferred saves could not be persisted", "request_id", d.RequestID, "attempt", d.Attempt)
		}
		h.placementAppMu.Unlock()
		release()
	}
}

// hasDeferredTraceSaves reports whether a failed save still waits for a
// row. The deferred file counts — its entries are loaded on the first retry.
func (h *HubServer) hasDeferredTraceSaves() bool {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	if len(h.placementDeferredSaves) > 0 {
		return true
	}
	if h.placementDeferredLoaded {
		return false
	}
	_, err := os.Stat(h.inbox.deferredPath)
	return err == nil || !os.IsNotExist(err)
}

// A conflicting legacy save is retained until it can be reconciled. Do not
// publish a record built from only the other copy of this attempt's trace.
func (h *HubServer) deferredPlacementTracePending(requestID string, attempt int) bool {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	if err := h.loadPlacementDeferredSavesLocked(); err != nil {
		return true
	}
	for _, d := range h.placementDeferredSaves {
		if d.RequestID == requestID && d.Attempt == attempt {
			return true
		}
	}
	return false
}

// enqueueFinishedPlacementRecord spools an already-completed record when its
// snapshot row could not be persisted: the durable file keeps the delivery
// obligation the row would have tracked.
func (h *HubServer) enqueueFinishedPlacementRecord(ctx context.Context, task hubSpawnTask, rec fleet.PlacementRecord, delivery string) {
	ctx, cancel := context.WithTimeout(ctx, placementRecordDeliveryBudget)
	defer cancel()
	app, err := h.placementRecordApp(delivery)
	if err != nil {
		h.logger.Warn("placement record delivery unavailable after snapshot write failure", "request_id", task.Request.RequestID, "attempt", task.Attempt)
		return
	}
	rec.JobID, rec.Attempt = task.Job, task.Attempt
	result, err := app.EnqueuePlacementRecord(ctx, rec)
	if err != nil {
		h.notePlacementStall(task.Request.RequestID, task.Job, task.Attempt, placementEnqueueReason(err))
		return
	}
	// The spooled file keeps the obligation; the report says why it waits.
	h.reportPlacementDelivery(task.Request.RequestID, task.Job, task.Attempt, result)
}

// placementDelivery holds the placing App's delivery-relevant settings: the
// state directory the placement spool lives in and the shared-quota override
// that points the record post at the right hk. It is persisted on the
// attempt's snapshot row, so the record posts the way its own App would
// have, even beside a concurrent spawn with different settings.
type placementDelivery struct {
	StateDir string         `json:"state_dir,omitempty"`
	Home     string         `json:"home,omitempty"`
	Quota    map[string]any `json:"quota,omitempty"`
}

// placementRecordApp returns the fleet App whose state directory holds the
// placement spool and whose hk client delivers the records, built for the
// delivery settings the placing App persisted. Clients are cached per
// delivery JSON; a different one builds a fresh App.
func (h *HubServer) placementRecordApp(delivery string) (*fleet.App, error) {
	h.placementAppMu.Lock()
	defer h.placementAppMu.Unlock()
	if h.placementRecordClient != nil && h.placementDeliveryKey == delivery {
		return h.placementRecordClient, nil
	}
	build := h.placementAppFn
	if build == nil {
		build = func() (*fleet.App, error) { return fleet.New(io.Discard, io.Discard) }
	}
	app, err := build()
	if err != nil {
		return nil, err
	}
	var d placementDelivery
	if json.Unmarshal([]byte(delivery), &d) == nil {
		if d.StateDir != "" {
			app.StateDir = d.StateDir
		}
		if d.Home != "" {
			app.Home = d.Home
		}
		if d.Quota != nil {
			app.Config.Quota = d.Quota
		}
	}
	h.placementRecordClient = app
	h.placementDeliveryKey = delivery
	return app, nil
}

// pendingPlacementRecords reports whether any attempt's snapshot still waits
// for its record. The flush checks this cheap row before paying for the
// delivery App; it reads the outbox, which is empty when nothing is owed. An
// empty outbox is false with no error; any other failure is returned, so the
// probe's gate retries instead of recording an empty pass (hk 5302).
func (h *HubServer) pendingPlacementRecords(ctx context.Context) (bool, error) {
	if h.inbox == nil {
		return false, nil
	}
	var one int
	err := h.inbox.store.db.QueryRowContext(ctx, `SELECT 1 FROM placement_record_outbox LIMIT 1`).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// flushPlacementRecords retries records still spooled from before a restart.
// Without a pending snapshot there is nothing the outbox owes, so no delivery
// App is built.
//
// It reports what the probe's gate needs (hk 5302): a snapshot whose attempt is
// over is looked at again after placementRecordRetry until its record is
// sealed, a deferred trace save keeps the probe alive the same way, and an
// outbox that holds only running attempts needs no poll: the write that ends
// an attempt kicks the probe.
func (h *HubServer) flushPlacementRecords(ctx context.Context) readResult {
	if h.inbox == nil {
		return readResult{}
	}
	h.loopTick(loopPlacementRecords)
	owed, err := h.pendingPlacementRecords(ctx)
	if err != nil {
		h.loopNoteSilentError(loopPlacementRecords, "hub_placement_record.go:pendingPlacementRecords", err)
		return readResult{failed: true}
	}
	if !owed && !h.hasDeferredTraceSaves() {
		return readResult{}
	}
	// Deferred saves retry first: a landed row turns an orphaned spooled
	// record back into a pending one the reconciliation below can seal.
	h.retryDeferredTraceSaves()
	owed, err = h.pendingPlacementRecords(ctx)
	if err != nil {
		h.loopNoteSilentError(loopPlacementRecords, "hub_placement_record.go:pendingPlacementRecords", err)
		return readResult{failed: true}
	}
	h.loopClearSilent("hub_placement_record.go:pendingPlacementRecords")
	if !owed {
		return h.placementRecordIdle()
	}
	pending, err := h.inbox.store.pendingPlacementSnapshots(h.closeCtx)
	if err != nil {
		h.loopNoteSilentError(loopPlacementRecords, "hub_placement_record.go:pendingPlacementSnapshots", err)
		h.logger.Warn("placement snapshots could not be listed; records stay pending", "error", err)
		return readResult{failed: true}
	}
	h.loopClearSilent("hub_placement_record.go:pendingPlacementSnapshots")
	for _, row := range pending {
		h.loopNoteMade(loopPlacementRecords, row.RequestID+"/"+strconv.Itoa(row.Attempt))
	}
	if len(pending) == 0 {
		return h.placementRecordIdle()
	}
	result := h.placementRecordIdle()
	// Reconcile each attempt separately, using the delivery settings saved
	// with that attempt even when several share the same spool directory.
	for _, row := range pending {
		if ctx.Err() != nil {
			return readResult{failed: true}
		}
		if !row.attemptOver() {
			continue
		}
		result.found, result.retry = true, placementRecordRetry
		app, err := h.placementRecordApp(row.Delivery)
		if err != nil {
			h.notePlacementStall(row.RequestID, row.Job, row.Attempt, "delivery_app_unavailable")
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, placementRecordDeliveryBudget)
		release, err := h.placementTraces.lock(attemptCtx, row.RequestID)
		if err != nil {
			cancel()
			h.notePlacementStall(row.RequestID, row.Job, row.Attempt, "trace_lock_timeout")
			continue
		}
		if h.deferredPlacementTracePending(row.RequestID, row.Attempt) {
			release()
			cancel()
			h.notePlacementStall(row.RequestID, row.Job, row.Attempt, "deferred_trace_pending")
			continue
		}
		if app.PlacementSpooled(row.Job, row.Attempt) {
			if h.reportPlacementDelivery(row.RequestID, row.Job, row.Attempt, app.FlushPlacementRecord(attemptCtx, row.Job, row.Attempt)) {
				if err := h.inbox.store.markSpawnPlacementRecorded(attemptCtx, row.RequestID, row.Attempt); err != nil {
					h.logger.Warn("placement snapshot could not be marked recorded", "request_id", row.RequestID, "attempt", row.Attempt)
				}
			}
			release()
			cancel()
			continue
		}
		if spawnAttemptTerminal(row.Status) && row.CurrentAttempt == row.Attempt {
			release()
			cancel()
			h.deliverPlacementRecord(h.closeCtx, row.RequestID, row.Attempt)
			continue
		}
		// A superseded attempt is still owed its record when the snapshot is
		// self-contained (the trace carries its own verdict); only one whose
		// outcome a newer attempt overwrote cannot be rebuilt and is sealed.
		var tr fleet.PlacementTrace
		if json.Unmarshal(row.Payload, &tr) == nil && tr.Outcome != "" {
			release()
			cancel()
			h.deliverPlacementRecord(h.closeCtx, row.RequestID, row.Attempt)
			continue
		}
		h.logger.Warn("placement record dropped: a newer attempt overwrote this attempt's outcome", "request_id", row.RequestID, "job", row.Job, "attempt", row.Attempt, "current_attempt", row.CurrentAttempt)
		_ = h.inbox.store.markSpawnPlacementRecorded(attemptCtx, row.RequestID, row.Attempt)
		h.clearPlacementStall(row.RequestID, row.Attempt)
		release()
		cancel()
	}
	return result
}

// placementRecordRetry is how soon the probe looks at an over attempt's
// snapshot again: the cadence it always had (hk 5302).
const placementRecordRetry = 2 * time.Second

// placementRecordIdle is the probe's result when no snapshot is owed a pass:
// nothing to look at, unless a deferred trace save is still waiting to land.
func (h *HubServer) placementRecordIdle() readResult {
	if h.hasDeferredTraceSaves() {
		return readResult{retry: placementRecordRetry}
	}
	return readResult{}
}
