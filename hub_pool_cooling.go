package panewire

import (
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

// quotaStopReasonAccount returns the account a quota_stop reason names
// ("quota_stop pool=<p> account=<key>"), or "" when it names none. A
// commandcode credit stop is scoped to one account, so its successor excludes
// no pool: the account mark keeps it off the spent account while the pool's
// other accounts stay placeable (hk 5138).
func quotaStopReasonAccount(reason string) string {
	for _, field := range strings.Fields(reason) {
		if account, ok := strings.CutPrefix(field, "account="); ok {
			return account
		}
	}
	return ""
}

func quotaStopReasonAccountMarkOnly(reason string) bool {
	for _, field := range strings.Fields(reason) {
		if field == "account_mark_only=1" {
			return true
		}
	}
	return false
}

func quotaStopReasonCreditExhaustedAt(reason string) (time.Time, bool) {
	for _, field := range strings.Fields(reason) {
		if value, ok := strings.CutPrefix(field, "credit_exhausted_at="); ok {
			at, err := time.Parse(time.RFC3339Nano, value)
			return at.UTC(), err == nil
		}
	}
	return time.Time{}, false
}

// Pool cooling is held in hub memory and is lost on hub restart.
func (h *HubServer) observePoolCooling(reason string, now time.Time) bool {
	if quotaStopReasonAccountMarkOnly(reason) {
		return false
	}
	pool, reset := quotaStopReasonFields(reason)
	if pool == "" {
		return false
	}
	// A stop of the catalog pool devin is a paid-band stop: the SWE-2 free
	// rungs draw on the free band and cool apart under their own key, so the
	// paid stop holds only the paid band (fleet.BandKey, hk 4582).
	pool = fleet.BandKey(pool)
	if !fleetStateTokenPattern.MatchString(pool) {
		return false
	}
	until := now.Add(5 * time.Minute)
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
	if !until.After(now) {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.poolCooling == nil {
		h.poolCooling = make(map[string]time.Time)
	}
	if until.After(h.poolCooling[pool]) {
		h.poolCooling[pool] = until
	}
	return true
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
