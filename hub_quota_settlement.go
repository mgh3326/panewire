package panewire

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	quotaSettlementLimit  = 50
	quotaSettlementMaxAge = 7 * 24 * time.Hour
)

// quotaCloseAssignment captures the holder's assignment under the job lock.
// See docs/quota-stop.md for the legacy replacement settlement contract.
func (h *HubServer) quotaCloseAssignment(holder hubSpawnTask, record map[string]any) quotaSettlementKey {
	job, node := holder.Job, spawnHolderHost(holder)
	assignment, found, err := h.ownerAssignment(job)
	if node == "" || err != nil {
		return quotaSettlementKey{}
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
		if found && (assignment.Node != grant.Node || assignment.Epoch != grant.Epoch) {
			return quotaSettlementKey{}
		}
	case found:
		if assignment.Ended {
			return quotaSettlementKey{}
		}
		grant = fleet.JobOwner{Node: assignment.Node, Epoch: assignment.Epoch}
	default:
		grant, _, err = fleet.JobOwnerFromRecord(record)
	}
	if err != nil || grant.Node != node || grant.Epoch == 0 {
		return quotaSettlementKey{}
	}
	return quotaSettlementKey{Job: job, Node: node, Epoch: grant.Epoch}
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
	if row.Epoch == 0 {
		return
	}
	if reason == nodeJobMarkLostCompleted && !row.Confirmed {
		h.deleteQuotaSettlement(h.closeCtx, row)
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
	if !h.confirmQuotaSettlement(ctx, row) {
		return
	}
	data := poolActionData{Label: row.Data.Label, Owner: row.Data.Owner, SpawnRequest: row.Data.SpawnRequest, EndReason: row.EndReason}
	closed := hubClosedAssignment{job: row.Job, node: row.Node, epoch: row.Epoch}
	if _, err := h.settlePredecessor(ctx, closed, data, record, true); err != nil {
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

func (h *HubServer) replayQuotaSettlements(ctx context.Context, app *fleet.App) {
	budget := h.quotaRetryBudget
	if budget <= 0 {
		budget = quotaRetryBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	rows, err := h.inbox.store.dueQuotaSettlements(ctx, quotaSettlementLimit, app == nil)
	if err != nil {
		h.logger.Warn("quota-stop predecessor settlements unavailable")
		return
	}
	for _, due := range rows {
		if ctx.Err() != nil {
			break
		}
		h.replayQuotaSettlement(ctx, app, due.quotaSettlementKey)
	}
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
	// Move the row before a read can exhaust the pass's context. A finished
	// row is deleted; everything still owed goes to the back of the queue.
	if err := store.deferQuotaSettlement(ctx, key, h.now()); err != nil {
		h.logger.Warn("quota-stop predecessor settlement deferral unavailable", "job", key.Job)
		return
	}
	if row.Confirmed {
		h.confirmAndSettleQuota(ctx, row, nil)
		return
	}
	if app == nil {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, key.Job)
	cancel()
	if err == nil && exists {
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
		}
	}
	if h.now().After(time.UnixMilli(row.CreatedMS).Add(quotaSettlementMaxAge)) && h.deleteQuotaSettlement(ctx, row) {
		h.logger.Warn("quota-stop predecessor settlement expired", "job", row.Job, "node", row.Node, "epoch", row.Epoch)
	}
}
