package panewire

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/fleetevent"
	"github.com/mgh3326/panewire/internal/quota"
)

// The hub's quota history: once an hour, one fleet event per account and
// window from the readings the hub already holds, and the record of what each
// long window left unused when it reset (quota_history_record.go). The
// contract is docs/quota-history.md. Selection, admission and the fleet status
// document read none of it.

const (
	// quotaHistoryTickEvery is how often the loop wakes; the first wake of a
	// clock hour runs that hour's pass.
	quotaHistoryTickEvery = time.Minute
	quotaHistoryHKTimeout = 30 * time.Second
)

var errQuotaHistoryRecord = errors.New("stored quota reset record is unreadable or of an unknown version")

// quotaHistoryState is owned by the loop goroutine, so it needs no lock and
// none is held across an hk call.
type quotaHistoryState struct {
	// hour is the clock hour of the last pass.
	hour time.Time
	// record is nil until the stored document was read; until then nothing is
	// written.
	record *quotaHistoryRecord
	// warned marks a record that could not be read, which is logged once.
	warned bool
	// owed are the events of recorded facts, sent after a record write.
	owed []fleetEvent
}

// quotaHistoryReading is one account window as its newest fresh measurement states
// it. A zero ResetsAt and a nil UsedPct were not measured.
type quotaHistoryReading struct {
	Pool, Account, Window string
	UsedPct               *float64
	ResetsAt, MeasuredAt  time.Time
}

// runQuotaHistory runs the hourly pass until the maintenance context ends. The
// start pass waits for the first wake: a hub that just started holds no
// reading until its nodes publish again.
func (h *HubServer) runQuotaHistory(ctx context.Context) {
	if !h.quotaHistoryOn {
		return
	}
	ticker := time.NewTicker(quotaHistoryTickEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.quotaHistoryTick(ctx)
		}
	}
}

// quotaHistoryTick runs the pass of the current clock hour unless it already
// ran, in this process or, by the stored record, in one before it. A panic
// ends this hour's pass only.
func (h *HubServer) quotaHistoryTick(ctx context.Context) {
	h.loopTick(loopQuotaHistory)
	defer func() {
		if recovered := recover(); recovered != nil {
			h.loopNoteError(loopQuotaHistory)
			h.logger.Error("quota history pass panicked; retrying next hour", "panic", fmt.Sprint(recovered))
		}
	}()
	now := h.now().UTC()
	hour := now.Truncate(time.Hour)
	st := &h.quotaHistory
	if st.hour.Equal(hour) {
		return
	}
	if st.record == nil {
		h.loadQuotaHistory(ctx)
		if st.record != nil && st.record.Hour.Equal(hour) {
			st.hour = hour
			return
		}
	}
	st.hour = hour
	h.quotaHistoryPass(ctx, now)
}

func (h *HubServer) quotaHistoryPass(ctx context.Context, now time.Time) {
	readings, fresh, err := h.quotaHistoryReadings(ctx, now)
	if err != nil {
		h.loopNoteError(loopQuotaHistory)
		h.logger.Warn("quota history readings not taken; retrying next hour", "error", err)
		return
	}
	for _, reading := range readings {
		h.emitFleet(reading.event())
	}
	st := &h.quotaHistory
	if st.record == nil {
		return
	}
	// The record's windows are ordered by account, so one account's rows are
	// adjacent.
	last := ""
	for _, window := range st.record.Windows {
		if window.Account != last && !fresh[window.Account] {
			h.emitFleet(fleetEvent{Kind: "quota_reading", Outcome: "stale", Reason: window.Pool, Quota: &fleetevent.Quota{Pool: window.Pool, Account: window.Account}})
		}
		last = window.Account
	}
	for _, reading := range readings {
		if closed, ok := st.record.observe(reading); ok {
			st.owed = append(st.owed, closed.event())
		}
	}
	st.record.At, st.record.Hour = now, now.Truncate(time.Hour)
	st.record.prune(now)
	h.writeQuotaWeek(ctx, now)
	h.writeQuotaHistory(ctx)
}

// quotaHistoryReadings takes every stored quota reading the spawn gate would
// call fresh and keeps, per account and window, the newest measurement. fresh
// names the accounts with such a reading, whether or not it held a window.
func (h *HubServer) quotaHistoryReadings(ctx context.Context, now time.Time) ([]quotaHistoryReading, map[string]bool, error) {
	app := h.fleetStatusApp()
	if app == nil {
		return nil, nil, errors.New("fleet config is unavailable, so freshness cannot be judged")
	}
	snap, err := (fleetStatusState{h}).Snapshot(ctx)
	if err != nil {
		return nil, nil, err
	}
	readings, fresh := quotaHistoryNewest(app, &snap, h.stateStore().snapshot(now).States, now)
	return readings, fresh, nil
}

func quotaHistoryNewest(app *fleet.App, snap *fleet.FleetSnapshot, states []FleetStateMessage, now time.Time) ([]quotaHistoryReading, map[string]bool) {
	type accountWindow struct{ account, window string }
	fresh := make(map[string]bool)
	newest := make(map[accountWindow]quotaHistoryReading)
	for _, message := range states {
		if message.Kind != fleetStateKindQuota || message.Quota == nil || !fleetStateAccountKeyPattern.MatchString(message.Quota.AccountKey) {
			continue
		}
		if !fleetStatusReadingFresh(app, snap, message, message.Quota.Pool, now) {
			continue
		}
		fresh[message.Quota.AccountKey] = true
		// A later confirmation of an unchanged reading measures it again.
		measured := message.MeasuredAt.UTC()
		if message.ConfirmedAt != nil && message.ConfirmedAt.After(measured) {
			measured = message.ConfirmedAt.UTC()
		}
		for _, bucket := range message.Quota.Buckets {
			window, ok := quotaHistoryWindowName(bucket)
			if !ok {
				continue
			}
			key := accountWindow{message.Quota.AccountKey, window}
			if have, seen := newest[key]; seen && !measured.After(have.MeasuredAt) {
				continue
			}
			resetsAt, err := time.Parse(time.RFC3339Nano, bucket.ResetsAt)
			if err != nil {
				resetsAt = time.Time{}
			}
			newest[key] = quotaHistoryReading{Pool: message.Quota.Pool, Account: key.account, Window: window, UsedPct: quota.Validated(bucket.UsedPct), ResetsAt: resetsAt.UTC(), MeasuredAt: measured}
		}
	}
	out := make([]quotaHistoryReading, 0, len(newest))
	for _, reading := range newest {
		out = append(out, reading)
	}
	slices.SortFunc(out, func(a, b quotaHistoryReading) int {
		return cmp.Or(strings.Compare(a.Account, b.Account), strings.Compare(a.Window, b.Window))
	})
	return out, fresh
}

// quotaHistoryWindowName names a bucket's window within its account: the
// window itself for an account bucket, "<window>:<group>" for a metering group
// (agy has no other kind). A per-model limit is not a window of its own.
func quotaHistoryWindowName(bucket FleetStateBucket) (string, bool) {
	switch bucket.Scope {
	case "", quota.ScopeAccount:
		return bucket.Window, bucket.Window != ""
	case quota.ScopeGroup:
		return bucket.Window + ":" + bucket.Model, bucket.Window != "" && bucket.Model != ""
	}
	return "", false
}

func (r quotaHistoryReading) event() fleetEvent {
	return fleetEvent{Kind: "quota_reading", Outcome: "ok", Reason: r.Pool, Quota: &fleetevent.Quota{
		Pool: r.Pool, Account: r.Account, Window: r.Window, UsedPct: r.UsedPct,
		ResetsAt: quotaHistoryTime(r.ResetsAt), MeasuredAt: quotaHistoryTime(r.MeasuredAt),
	}}
}

// quotaHistoryTime is a time as the events carry it, absent when unknown.
func quotaHistoryTime(at time.Time) string {
	if at.IsZero() {
		return ""
	}
	return at.UTC().Format(time.RFC3339)
}

// loadQuotaHistory reads the stored record. A missing document starts an empty
// one; any other failure leaves the record unset, so nothing is written over a
// document this hub did not understand.
func (h *HubServer) loadQuotaHistory(ctx context.Context) {
	read := h.quotaHistoryRead
	if read == nil {
		read = readHKDocumentBody
	}
	readCtx, cancel := context.WithTimeout(ctx, quotaHistoryHKTimeout)
	defer cancel()
	body, found, err := read(readCtx, quotaHistoryDocKey)
	record := &quotaHistoryRecord{V: quotaHistoryVersion}
	if err == nil && found {
		record.V = 0
		if json.Unmarshal([]byte(body), record) != nil || record.V != quotaHistoryVersion {
			err = errQuotaHistoryRecord
		}
	}
	st := &h.quotaHistory
	if err != nil {
		h.loopNoteError(loopQuotaHistory)
		if !st.warned {
			st.warned = true
			h.logger.Warn("quota reset record not read; writing nothing until it is", "key", quotaHistoryDocKey, "error", err)
		}
		return
	}
	record.sortWindows()
	st.record, st.warned = record, false
}

// writeQuotaHistory writes the record and only then sends the events of what it
// newly records. A failed write keeps both for the next pass.
func (h *HubServer) writeQuotaHistory(ctx context.Context) {
	st := &h.quotaHistory
	if err := h.publishQuotaDocument(ctx, quotaHistoryDocKey, st.record); err != nil {
		h.loopNoteError(loopQuotaHistory)
		h.logger.Warn("quota reset record not written; retrying next hour", "key", quotaHistoryDocKey, "error", err)
		return
	}
	for _, event := range st.owed {
		h.emitFleet(event)
	}
	st.owed = nil
}

func (h *HubServer) publishQuotaDocument(ctx context.Context, key string, doc any) error {
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, quotaHistoryHKTimeout)
	defer cancel()
	return h.loopsPublish(writeCtx, key, string(body))
}
