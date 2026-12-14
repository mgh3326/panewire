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

// Pool cooling is held in hub memory and is lost on hub restart.
func (h *HubServer) observePoolCooling(reason string, now time.Time) bool {
	pool, _ := quotaStopReasonFields(reason)
	if pool == "commandcode" {
		if _, creditStop := quotaStopReasonValidatedCreditExhaustedAt(reason, now); creditStop {
			return false
		}
	}
	if pool == "" {
		return false
	}
	_, reset := quotaStopReasonFields(reason)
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
