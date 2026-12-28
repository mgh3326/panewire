package panewire

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// quotaStopReasonFields returns the pool and the reset token of a job.lost
// "quota_stop" reason ("quota_stop pool=<p> reset_at=<t>"); pool is "" when the
// reason names none. The stop's own pool is the only place its band is
// recorded: the job record's pool is the launch pool, the catalog pool for both
// Devin bands (hk 4582).
func quotaStopReasonFields(reason string) (pool, reset string) {
	fields := strings.Fields(reason)
	if len(fields) < 2 || fields[0] != "quota_stop" || !strings.HasPrefix(fields[1], "pool=") {
		return "", ""
	}
	if len(fields) >= 3 && strings.HasPrefix(fields[2], "reset_at=") {
		reset = strings.TrimPrefix(fields[2], "reset_at=")
	}
	return strings.TrimPrefix(fields[1], "pool="), reset
}

// quotaStopReasonWindow returns the Devin paid banner window, if relayed.
func quotaStopReasonWindow(reason string) string {
	for _, field := range strings.Fields(reason) {
		if value, found := strings.CutPrefix(field, "window="); found {
			return value
		}
	}
	return ""
}

// quotaStopReasonSeq returns the pane state the stop was observed in
// ("quota_stop pool=<p> reset_at=<t> seq=<n>"), ok false when the reason names
// none (a node that predates the field, or a stop with no known state).
func quotaStopReasonSeq(reason string) (seq int64, ok bool) {
	for _, field := range strings.Fields(reason) {
		if value, found := strings.CutPrefix(field, "seq="); found {
			n, err := strconv.ParseInt(value, 10, 64)
			return n, err == nil && n != 0
		}
	}
	return 0, false
}

// quotaStopReasonResetObserved reports whether the node observed the stop's reset
// ("... reset_observed=1"). A node that predates the token relays its own default
// as reset_at, so the give-up writes only a reset the marker vouches for (hk 5777).
func quotaStopReasonResetObserved(reason string) bool {
	for _, field := range strings.Fields(reason) {
		if field == "reset_observed=1" {
			return true
		}
	}
	return false
}

// quotaStopReasonAt returns when the stop was announced ("... at=<unix>"), ok
// false when the reason names none.
func quotaStopReasonAt(reason string) (time.Time, bool) {
	for _, field := range strings.Fields(reason) {
		if value, found := strings.CutPrefix(field, "at="); found {
			n, err := strconv.ParseInt(value, 10, 64)
			return time.Unix(n, 0), err == nil && n > 0
		}
	}
	return time.Time{}, false
}

// quotaStopReasonCreditExhaustedAt returns the timestamp of a provider credit
// rejection carried by a quota-stop handoff.
func quotaStopReasonCreditExhaustedAt(reason string) (time.Time, bool) {
	for _, field := range strings.Fields(reason) {
		if value, ok := strings.CutPrefix(field, "credit_exhausted_at="); ok {
			at, err := time.Parse(time.RFC3339Nano, value)
			return at.UTC(), err == nil
		}
	}
	return time.Time{}, false
}

const quotaStopCreditTimestampSkew = 5 * time.Minute

// quotaStopReasonValidatedCreditExhaustedAt accepts a relayed provider time
// when it agrees with the stop announcement, is not too far in the future,
// and is still within the durable account mark's lifetime. Relays may be
// delayed, so age alone does not invalidate a timestamp until that lifetime
// expires. Small future clock skew is clamped to hub time.
func quotaStopReasonValidatedCreditExhaustedAt(reason string, now time.Time) (time.Time, bool) {
	creditAt, ok := quotaStopReasonCreditExhaustedAt(reason)
	if !ok {
		return time.Time{}, false
	}
	announcedAt, ok := quotaStopReasonAt(reason)
	if !ok || !withinTimeSkew(creditAt, announcedAt, quotaStopCreditTimestampSkew) ||
		creditAt.After(now.Add(quotaStopCreditTimestampSkew)) || announcedAt.After(now.Add(quotaStopCreditTimestampSkew)) ||
		!now.Before(creditAt.Add(fleet.AccountCreditMarkTTL)) || !now.Before(announcedAt.Add(fleet.AccountCreditMarkTTL)) {
		return time.Time{}, false
	}
	if creditAt.After(now) {
		creditAt = now
	}
	return creditAt.UTC(), true
}

func withinTimeSkew(a, b time.Time, skew time.Duration) bool {
	return !a.Before(b.Add(-skew)) && !a.After(b.Add(skew))
}

// quotaHoldKey is the pool_cooling key a provider-limit stop of pool holds:
// account, when the stopped job's record names an account key of that pool, else
// the pool's band (hk 11292, docs/fleet-state.md "Hold"). Devin's two bands hold
// by band whatever the account.
func quotaHoldKey(pool, account string) string {
	if quotaAccountHoldable(pool) && fleetStateAccountKeyPattern.MatchString(account) && strings.HasPrefix(account, pool+":") {
		return account
	}
	return fleet.BandKey(pool)
}

// quotaAccountHoldable reports whether a stop of pool can hold one account.
func quotaAccountHoldable(pool string) bool {
	return pool != "devin" && pool != "devin-free"
}

// Pool cooling is held in hub memory and is lost on hub restart.
func (h *HubServer) observePoolCooling(reason string, now time.Time) bool {
	pool, until, ok := h.quotaStopCooling(reason, now)
	if ok {
		// A stop of the catalog pool devin is a paid-band stop: the SWE-2 free
		// rungs draw on the free band and cool apart under their own key, so the
		// paid stop holds only the paid band (fleet.BandKey, hk 4582).
		h.coolUntil(fleet.BandKey(pool), until, now)
	}
	return ok
}

// observeJobLostCooling is observePoolCooling for a job.lost, which names its
// job: the hub's record of that job's placement on machine names the account to
// hold (hk 11292). It runs on the node's websocket reader, which must not wait
// on the store, so a pool that can hold one account is cooled by a worker that
// reads the record, a moment after the return.
func (h *HubServer) observeJobLostCooling(machine string, event hubJobEventPayload, received time.Time) bool {
	pool, until, ok := h.quotaStopCooling(event.Reason, received)
	if !ok {
		return false
	}
	if h.inbox == nil || !quotaAccountHoldable(pool) || !until.After(received) {
		h.coolUntil(fleet.BandKey(pool), until, received)
		return true
	}
	h.closeMu.Lock()
	defer h.closeMu.Unlock()
	if !h.closed {
		h.spawnWorkers.Add(1)
		go func() {
			defer h.spawnWorkers.Done()
			account := h.placedJobAccount(h.closeCtx, machine, event.JobID)
			h.coolUntil(quotaHoldKey(pool, account), until, received)
		}()
	}
	return true
}

// placedJobAccount is the account of the hub's record of job's placement on
// machine, "" when the hub did not place the job there or cannot read it.
func (h *HubServer) placedJobAccount(ctx context.Context, machine, job string) string {
	task, err := h.inbox.store.latestSpawnForJob(ctx, job)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) && h.logger != nil {
			h.logger.Warn("quota stop account lookup failed", "job", job, "error", err)
		}
		return ""
	}
	if spawnHolderHost(task) != machine {
		return ""
	}
	return placedAccountKeyOf(task)
}

// quotaStopCooling reads what a quota stop's reason cools: the pool (or the
// account key a hold names in its place) and until when. ok is false for a
// reason that cools nothing.
func (h *HubServer) quotaStopCooling(reason string, now time.Time) (pool string, until time.Time, ok bool) {
	pool, reset := quotaStopReasonFields(reason)
	if pool == "commandcode" {
		if _, creditStop := quotaStopReasonValidatedCreditExhaustedAt(reason, now); creditStop {
			return "", time.Time{}, false
		}
	}
	if pool == "" || !fleetStateTokenPattern.MatchString(fleet.BandKey(pool)) {
		return "", time.Time{}, false
	}
	until = now.Add(5 * time.Minute)
	if announced, ok := quotaStopReasonAt(reason); ok && reset == "" {
		// A stop with no observed reset cools for five minutes from when it was
		// announced (hk 5777): the relay no longer writes that default itself.
		until = announced.Add(5 * time.Minute)
	}
	if reset != "" {
		parsed, err := time.Parse(time.RFC3339Nano, reset)
		if err != nil {
			if h.logger != nil {
				h.logger.Warn("quota stop reset is invalid", "pool", pool)
			}
		} else {
			until = parsed
		}
	}
	return pool, until, true
}

// coolUntil cools key until the later of until and its standing deadline; a
// deadline that is not ahead of now cools nothing.
func (h *HubServer) coolUntil(key string, until, now time.Time) {
	if !until.After(now) {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.poolCooling == nil {
		h.poolCooling = make(map[string]time.Time)
	}
	if until.After(h.poolCooling[key]) {
		h.poolCooling[key] = until
	}
}

func (h *HubServer) fleetSnapshot(now time.Time) fleetStateSnapshot {
	snap := h.stateStore().snapshot(now)
	marks, _ := h.snapshotAccountCreditMarks(now)
	snap.AccountCreditExhausted = marks
	h.mu.Lock()
	defer h.mu.Unlock()
	for pool, until := range h.poolCooling {
		if !until.After(now) {
			delete(h.poolCooling, pool)
		}
	}
	snap.Cooling = maps.Clone(h.poolCooling)
	return snap
}
