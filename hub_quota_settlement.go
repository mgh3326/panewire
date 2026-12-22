package panewire

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	quotaSettlementLimit  = 50
	quotaSettlementMaxAge = 7 * 24 * time.Hour
)

// quotaCloseAssignment captures the holder's assignment under the job lock.
// See docs/quota-stop.md for the legacy replacement settlement contract.
func (h *HubServer) quotaCloseAssignment(holder hubSpawnTask, record map[string]any) (quotaSettlementKey, error) {
	job, node := holder.Job, spawnHolderHost(holder)
	disk, found, diskErr := h.ownerAssignment(job)
	if node == "" || errors.Is(diskErr, errOwnerAssignmentStoreUnavailable) {
		return quotaSettlementKey{}, nil
	}
	h.mu.Lock()
	resident := h.jobs[job]
	var known bool
	var grant fleet.JobOwner
	if resident != nil {
		known = true
		grant = fleet.JobOwner{Node: resident.Node, Epoch: resident.Epoch}
	}
	h.mu.Unlock()
	switch {
	case known:
		if found && (disk.Node != grant.Node || disk.Epoch != grant.Epoch) {
			return quotaSettlementKey{}, nil
		}
	case found:
		if disk.Ended {
			return quotaSettlementKey{}, nil
		}
		grant = fleet.JobOwner{Node: disk.Node, Epoch: disk.Epoch}
	default:
		owner, _, err := fleet.JobOwnerFromRecord(record)
		if err != nil {
			return quotaSettlementKey{}, diskErr
		}
		grant = owner
	}
	if grant.Node != node || grant.Epoch == 0 {
		return quotaSettlementKey{}, diskErr
	}
	return quotaSettlementKey{Job: job, Node: node, Epoch: grant.Epoch}, nil
}

func (h *HubServer) saveQuotaClose(ctx context.Context, key quotaSettlementKey, holder hubSpawnTask, label, successor, request, reason string) (quotaSettlement, error) {
	if key.Epoch == 0 {
		h.logger.Warn("quota-stop replacement has no predecessor assignment", "job", holder.Job, "node", spawnHolderHost(holder))
		return quotaSettlement{}, nil
	}
	return h.inbox.store.saveQuotaSettlement(ctx, quotaSettlement{
		quotaSettlementKey: key,
		Successor:          successor, SuccessorRequest: request, EndReason: reason,
		Data: quotaSettlementData{Label: label, Owner: holder.Owner, SpawnRequest: holder.Request.RequestID},
	}, h.now())
}

// quotaMarkLost avoids a hub-local read after a failed pointer write. Replay
// checks the exact write, and the older implementer path checks before claiming.
func (h *HubServer) quotaMarkLost(ctx context.Context, app *fleet.App, holder hubSpawnTask, label, reason string) (bool, string) {
	if host, known := app.NodeID(); known && host == spawnHolderHost(holder) {
		if err := app.MarkJobLostBecause(ctx, holder.Job, reason); err != nil {
			return false, "hk_write_failed"
		}
		return true, nodeJobMarkLostLost
	}
	return h.markHolderJobLostBecause(ctx, app, holder, label, reason)
}

func (h *HubServer) finishQuotaSettlement(row quotaSettlement, lost bool, reason string) {
	// A completed reply only proves a terminal result for the caller's
	// role decision. Replay compares the terminal result with the pointer.
	if row.Epoch == 0 || reason == nodeJobMarkLostCompleted {
		return
	}
	if lost || row.Confirmed {
		h.confirmAndSettleQuota(h.closeCtx, row, nil)
	}
}

func (h *HubServer) confirmQuotaSettlement(ctx context.Context, row quotaSettlement) bool {
	if row.Confirmed {
		return true
	}
	confirmed, err := h.inbox.store.confirmQuotaSettlement(ctx, row.quotaSettlementKey, row.SuccessorRequest)
	if err != nil {
		h.logger.Warn("quota-stop predecessor confirmation unavailable", "job", row.Job)
	}
	return err == nil && confirmed
}

func (h *HubServer) confirmAndSettleQuota(ctx context.Context, row quotaSettlement, record map[string]any) {
	if h.confirmQuotaSettlement(ctx, row) {
		h.settleQuotaSettlement(ctx, row, record, nil)
	}
}

func (h *HubServer) settleQuotaSettlement(ctx context.Context, row quotaSettlement, record map[string]any, readTransferRecord predecessorRecordReader) {
	data := poolActionData{Label: row.Data.Label, Owner: row.Data.Owner, SpawnRequest: row.Data.SpawnRequest, EndReason: row.EndReason}
	closed := hubClosedAssignment{job: row.Job, node: row.Node, epoch: row.Epoch}
	if _, err := h.settlePredecessor(ctx, closed, data, record, true, readTransferRecord); err != nil {
		h.logger.Warn("job assignment end unavailable", "job", row.Job)
		return
	}
	h.deleteQuotaSettlement(ctx, row)
}

func (h *HubServer) deleteQuotaSettlement(ctx context.Context, row quotaSettlement) bool {
	if err := h.inbox.store.deleteQuotaSettlement(ctx, row.quotaSettlementKey, row.SuccessorRequest); err != nil {
		h.logger.Warn("quota-stop predecessor settlement deletion unavailable", "job", row.Job)
		return false
	}
	return true
}

func (h *HubServer) replayQuotaSettlements(ctx context.Context, app *fleet.App) error {
	budget := h.quotaRetryBudget
	if budget <= 0 {
		budget = quotaRetryBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	limit := quotaSettlementLimit
	if app == nil {
		// The pass without hk moves no row, so a count limit would hide the
		// rows behind ones that wait for hk. Its time budget bounds it.
		limit = math.MaxInt32
	}
	rows, err := h.inbox.store.dueQuotaSettlements(ctx, limit, app == nil)
	if err != nil {
		return err
	}
	if app == nil {
		h.orderLocalQuotaReplay(rows)
	}
	for _, due := range rows {
		if ctx.Err() != nil {
			break
		}
		if app == nil {
			h.noteLocalQuotaReplay(due.quotaSettlementKey)
		}
		h.replayQuotaSettlement(ctx, app, due.quotaSettlementKey)
	}
	return nil
}

// orderLocalQuotaReplay puts the rows a pass without hk tried least recently
// first, so rows that keep failing cannot use up every such pass's budget ahead
// of one that can finish. The times are kept in memory: no stored row moves.
func (h *HubServer) orderLocalQuotaReplay(rows []quotaSettlement) {
	h.mu.Lock()
	defer h.mu.Unlock()
	tried := make(map[quotaSettlementKey]time.Time, len(rows))
	for _, row := range rows {
		if at, ok := h.quotaLocalTried[row.quotaSettlementKey]; ok {
			tried[row.quotaSettlementKey] = at
		}
	}
	h.quotaLocalTried = tried
	slices.SortStableFunc(rows, func(a, b quotaSettlement) int {
		return tried[a.quotaSettlementKey].Compare(tried[b.quotaSettlementKey])
	})
}

func (h *HubServer) noteLocalQuotaReplay(key quotaSettlementKey) {
	at := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.quotaLocalTried[key] = at
}

func (h *HubServer) replayQuotaSettlement(ctx context.Context, app *fleet.App, key quotaSettlementKey) {
	unlock, locked := h.poolActionLocks.tryLock(key.Job)
	if !locked {
		return
	}
	defer unlock()
	store := h.inbox.store
	row, err := store.loadQuotaSettlement(ctx, key)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			h.logger.Warn("quota-stop predecessor settlement unavailable", "job", key.Job)
		}
		return
	}
	closed := hubClosedAssignment{job: key.Job, node: key.Node, epoch: key.Epoch}
	if app == nil && row.Confirmed {
		if pending, _ := h.hasPendingOwnerTransfer(key.Job); pending {
			// Only the pass with hk can obtain transfer proof.
			if _, moved, _ := h.checkClosedAssignment(closed); moved {
				h.deleteQuotaSettlement(ctx, row)
			}
			return
		}
	}
	// Only the pass with hk moves rows: the order is its queue. It moves the
	// row before a read can exhaust the pass's context. A finished row is
	// deleted; everything still owed goes to the back of the queue.
	if app != nil {
		if err := store.deferQuotaSettlement(ctx, key, h.now()); err != nil {
			h.logger.Warn("quota-stop predecessor settlement deferral unavailable", "job", key.Job)
			return
		}
	}
	if row.Confirmed {
		var readTransferRecord predecessorRecordReader
		if app != nil {
			readTransferRecord = app.ExistingJob
		}
		h.settleQuotaSettlement(ctx, row, nil, readTransferRecord)
		return
	}
	if app == nil {
		return
	}
	_, moved, err := h.checkClosedAssignment(closed)
	if moved {
		h.deleteQuotaSettlement(ctx, row)
		return
	}
	if err != nil {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, key.Job)
	cancel()
	if err != nil {
		return
	}
	if exists {
		owner, _, ownerErr := fleet.JobOwnerFromRecord(record)
		grant := fleet.JobOwner{Node: key.Node, Epoch: key.Epoch}
		state, _ := record["state"].(string)
		switch {
		case ownerErr == nil && owner.Node != "" && owner != grant:
			h.deleteQuotaSettlement(ctx, row)
			return
		case ownerErr == nil && state == "lost" && record["end_reason"] == row.EndReason:
			h.confirmAndSettleQuota(ctx, row, record)
			return
		case hkTerminalState(state) && (state != "lost" || record["end_reason"] != row.EndReason):
			h.deleteQuotaSettlement(ctx, row)
			return
		case state != "claimed" && state != "spawned":
			return
		}
	}
	if h.now().After(time.UnixMilli(row.CreatedMS).Add(quotaSettlementMaxAge)) && h.deleteQuotaSettlement(ctx, row) {
		h.logger.Warn("quota-stop predecessor settlement expired", "job", row.Job, "node", row.Node, "epoch", row.Epoch)
	}
}
