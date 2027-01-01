package panewire

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/fleetevent"
)

// The quota reset record (docs/quota-history.md): the last reading of every
// window of six days or longer, the windows that closed, and the weekly
// summary made from them. The hub is its only writer.

const (
	quotaHistoryDocKey  = "ops/quota-resets"
	quotaWeekDocPrefix  = "ops/quota-weeks/"
	quotaHistoryVersion = 1

	// quotaHistoryMinWindow is the shortest window whose closes are recorded.
	quotaHistoryMinWindow = 6 * 24 * time.Hour
	// quotaHistoryEarlyFallPct is the fall in used_pct that, with a later reset
	// time, closes a window before its announced reset.
	quotaHistoryEarlyFallPct = 5.0
	quotaHistoryKeepDays     = 400
	quotaHistoryMaxClosed    = 1000
)

// quotaWeekZone is Asia/Seoul, which has no daylight saving: the weeks need no
// time zone database on the hub's host.
var quotaWeekZone = time.FixedZone("Asia/Seoul", 9*60*60)

type quotaHistoryRecord struct {
	V  int       `json:"v"`
	At time.Time `json:"at"`
	// Hour is the clock hour of the last pass, so a restart within it does not
	// take the hour's readings again.
	Hour time.Time `json:"hour"`
	// Week is the ISO week written last and WeekCloses the closes it held.
	Week       string               `json:"week,omitempty"`
	WeekCloses int                  `json:"week_closes,omitempty"`
	Windows    []quotaHistoryWindow `json:"windows"`
	Closed     []quotaClose         `json:"closed"`
}

// quotaHistoryWindow is one account window's last reading before its close.
type quotaHistoryWindow struct {
	Pool       string    `json:"pool"`
	Account    string    `json:"account"`
	Window     string    `json:"window"`
	UsedPct    *float64  `json:"used_pct,omitempty"`
	ResetsAt   time.Time `json:"resets_at,omitzero"`
	MeasuredAt time.Time `json:"measured_at"`
	// FullSince is when this window was first read at 100 %.
	FullSince time.Time `json:"full_since,omitzero"`
}

// quotaClose is one window that reset. UsedPct and UnusedPct are absent when
// no reading of the window carried a percentage.
type quotaClose struct {
	Pool            string    `json:"pool"`
	Account         string    `json:"account"`
	Window          string    `json:"window"`
	ClosedAt        time.Time `json:"closed_at"`
	ResetsAt        time.Time `json:"resets_at"`
	UsedPct         *float64  `json:"used_pct,omitempty"`
	UnusedPct       *float64  `json:"unused_pct,omitempty"`
	HoursAt100      float64   `json:"hours_at_100"`
	LastReadingAgeS int64     `json:"last_reading_age_s"`
	Early           bool      `json:"early"`
}

func (c quotaClose) event() fleetEvent {
	return fleetEvent{Kind: "quota_reset", Outcome: "ok", Reason: c.Pool, Quota: &fleetevent.Quota{
		Pool: c.Pool, Account: c.Account, Window: c.Window, UsedPct: c.UsedPct,
		ClosedAt: quotaHistoryTime(c.ClosedAt), ResetsAt: quotaHistoryTime(c.ResetsAt), UnusedPct: c.UnusedPct,
		HoursAt100: &c.HoursAt100, LastReadingAgeS: &c.LastReadingAgeS, Early: &c.Early,
	}}
}

// quotaHistoryLong reports whether a window is long enough to be recorded.
func quotaHistoryLong(window string) bool {
	length, _, _ := strings.Cut(window, ":")
	duration, err := fleet.WindowDuration(length)
	return err == nil && duration >= quotaHistoryMinWindow
}

func newQuotaHistoryWindow(r quotaHistoryReading) quotaHistoryWindow {
	window := quotaHistoryWindow{Pool: r.Pool, Account: r.Account, Window: r.Window, UsedPct: r.UsedPct, ResetsAt: r.ResetsAt, MeasuredAt: r.MeasuredAt}
	if r.UsedPct != nil && *r.UsedPct >= 100 {
		window.FullSince = r.MeasuredAt
	}
	return window
}

// observe folds one reading into the record and answers the close it proves.
func (record *quotaHistoryRecord) observe(r quotaHistoryReading) (quotaClose, bool) {
	if !quotaHistoryLong(r.Window) {
		return quotaClose{}, false
	}
	for i := range record.Windows {
		if window := &record.Windows[i]; window.Account == r.Account && window.Window == r.Window {
			closed, ok := window.observe(r)
			if ok {
				record.Closed = append(record.Closed, closed)
			}
			return closed, ok
		}
	}
	record.Windows = append(record.Windows, newQuotaHistoryWindow(r))
	record.sortWindows()
	return quotaClose{}, false
}

func (record *quotaHistoryRecord) sortWindows() {
	slices.SortFunc(record.Windows, func(a, b quotaHistoryWindow) int {
		return cmp.Or(strings.Compare(a.Account, b.Account), strings.Compare(a.Window, b.Window))
	})
}

// observe applies the close rule: a later reset time, with the old one passed
// or the use fallen. A reset time that moves with neither is the same window.
func (window *quotaHistoryWindow) observe(r quotaHistoryReading) (quotaClose, bool) {
	if !r.MeasuredAt.After(window.MeasuredAt) {
		return quotaClose{}, false
	}
	known := !window.ResetsAt.IsZero()
	passed := known && !window.ResetsAt.After(r.MeasuredAt)
	fell := window.UsedPct != nil && r.UsedPct != nil && *window.UsedPct-*r.UsedPct >= quotaHistoryEarlyFallPct
	// The later time must name a window still open: a provider's reset time
	// that jitters by a moment past the old one is not the next window.
	next := known && r.ResetsAt.After(window.ResetsAt) && r.ResetsAt.After(r.MeasuredAt)
	if next && (passed || fell) {
		closed := window.close(r.MeasuredAt, passed)
		*window = newQuotaHistoryWindow(r)
		return closed, true
	}
	// A reading of an ended or emptied window that does not name the next one
	// must not replace the last reading before the close. A reading without a
	// percentage replaces nothing.
	if passed || (fell && r.ResetsAt.IsZero()) || r.UsedPct == nil {
		return quotaClose{}, false
	}
	window.UsedPct, window.MeasuredAt = r.UsedPct, r.MeasuredAt
	if !r.ResetsAt.IsZero() {
		window.ResetsAt = r.ResetsAt
	}
	if *r.UsedPct >= 100 && window.FullSince.IsZero() {
		window.FullSince = r.MeasuredAt
	}
	return quotaClose{}, false
}

// close is the record of window, ended at its reset time when that has passed
// and otherwise early, at the reading that showed it.
func (window quotaHistoryWindow) close(seen time.Time, passed bool) quotaClose {
	closed := quotaClose{
		Pool: window.Pool, Account: window.Account, Window: window.Window,
		ClosedAt: window.ResetsAt, ResetsAt: window.ResetsAt, UsedPct: window.UsedPct,
	}
	if !passed {
		closed.ClosedAt, closed.Early = seen, true
	}
	if window.UsedPct != nil {
		closed.UnusedPct = new(max(0, 100-*window.UsedPct))
	}
	if !window.FullSince.IsZero() {
		closed.HoursAt100 = math.Round(max(0, closed.ClosedAt.Sub(window.FullSince).Hours())*100) / 100
	}
	closed.LastReadingAgeS = int64(max(0, closed.ClosedAt.Sub(window.MeasuredAt)) / time.Second)
	return closed
}

// prune drops closes older than the retention, then the oldest beyond the row
// cap.
func (record *quotaHistoryRecord) prune(now time.Time) {
	cut := now.AddDate(0, 0, -quotaHistoryKeepDays)
	record.Closed = slices.DeleteFunc(record.Closed, func(c quotaClose) bool { return c.ClosedAt.Before(cut) })
	slices.SortStableFunc(record.Closed, func(a, b quotaClose) int { return a.ClosedAt.Compare(b.ClosedAt) })
	if extra := len(record.Closed) - quotaHistoryMaxClosed; extra > 0 {
		record.Closed = slices.Delete(record.Closed, 0, extra)
	}
}

type quotaWeekDoc struct {
	V     int             `json:"v"`
	Week  string          `json:"week"`
	At    time.Time       `json:"at"`
	Rows  []quotaWeekRow  `json:"rows"`
	Pools []quotaWeekPool `json:"pools"`
}

// quotaWeekTotal sums closes: UnusedPct is the mean over the closes that had a
// percentage, HoursAt100 their sum.
type quotaWeekTotal struct {
	Resets      int      `json:"resets"`
	EarlyResets int      `json:"early_resets"`
	UnusedPct   *float64 `json:"unused_pct,omitempty"`
	HoursAt100  float64  `json:"hours_at_100"`

	unusedSum float64
	unusedN   int
}

type quotaWeekRow struct {
	Pool    string `json:"pool"`
	Account string `json:"account"`
	Window  string `json:"window"`
	quotaWeekTotal
}

type quotaWeekPool struct {
	Pool   string `json:"pool"`
	Window string `json:"window"`
	quotaWeekTotal
}

func (total *quotaWeekTotal) add(c quotaClose) {
	total.Resets++
	if c.Early {
		total.EarlyResets++
	}
	total.HoursAt100 += c.HoursAt100
	if c.UnusedPct != nil {
		total.unusedSum += *c.UnusedPct
		total.unusedN++
		total.UnusedPct = new(total.unusedSum / float64(total.unusedN))
	}
}

// quotaWeekName is the ISO week of at in Asia/Seoul, "2026-W52".
func quotaWeekName(at time.Time) string {
	year, week := at.In(quotaWeekZone).ISOWeek()
	return fmt.Sprintf("%04d-W%02d", year, week)
}

// week summarises the closes of one ISO week and answers how many they were.
func (record *quotaHistoryRecord) week(name string, now time.Time) (quotaWeekDoc, int) {
	type rowKey struct{ pool, account, window string }
	rows := make(map[rowKey]*quotaWeekRow)
	pools := make(map[rowKey]*quotaWeekPool)
	closes := 0
	for _, c := range record.Closed {
		if quotaWeekName(c.ClosedAt) != name {
			continue
		}
		closes++
		key := rowKey{c.Pool, c.Account, c.Window}
		if rows[key] == nil {
			rows[key] = &quotaWeekRow{Pool: c.Pool, Account: c.Account, Window: c.Window}
		}
		rows[key].add(c)
		key.account = ""
		if pools[key] == nil {
			pools[key] = &quotaWeekPool{Pool: c.Pool, Window: c.Window}
		}
		pools[key].add(c)
	}
	doc := quotaWeekDoc{V: quotaHistoryVersion, Week: name, At: now, Rows: make([]quotaWeekRow, 0, len(rows)), Pools: make([]quotaWeekPool, 0, len(pools))}
	for _, row := range rows {
		doc.Rows = append(doc.Rows, *row)
	}
	for _, pool := range pools {
		doc.Pools = append(doc.Pools, *pool)
	}
	slices.SortFunc(doc.Rows, func(a, b quotaWeekRow) int {
		return cmp.Or(strings.Compare(a.Pool, b.Pool), strings.Compare(a.Window, b.Window), strings.Compare(a.Account, b.Account))
	})
	slices.SortFunc(doc.Pools, func(a, b quotaWeekPool) int {
		return cmp.Or(strings.Compare(a.Pool, b.Pool), strings.Compare(a.Window, b.Window))
	})
	return doc, closes
}

// detail is the week in one line within a fleet event's detail bound.
func (doc quotaWeekDoc) detail() string {
	if len(doc.Pools) == 0 {
		return "no resets"
	}
	line := ""
	for i, pool := range doc.Pools {
		unused, noun := "unknown", "resets"
		if pool.UnusedPct != nil {
			unused = fmt.Sprintf("%.0f%%", *pool.UnusedPct)
		}
		if pool.Resets == 1 {
			noun = "reset"
		}
		part := fmt.Sprintf("%s %s unused %s (%d %s)", pool.Pool, pool.Window, unused, pool.Resets, noun)
		if i > 0 {
			part = ", " + part
		}
		more := fmt.Sprintf(", +%d more", len(doc.Pools)-i)
		if len(line)+len(part)+len(more) > fleetEventMaxDetail {
			return line + more
		}
		line += part
	}
	return line
}

// writeQuotaWeek writes the ended ISO week's summary at the first pass of a
// week and owes its one event. A close recorded after its week was written
// (its reading arrived late) rewrites that document, with no second event.
func (h *HubServer) writeQuotaWeek(ctx context.Context, now time.Time) {
	st := &h.quotaHistory
	ended := quotaWeekName(now.AddDate(0, 0, -7))
	doc, closes := st.record.week(ended, now)
	first := st.record.Week != ended
	if !first && closes <= st.record.WeekCloses {
		return
	}
	key := quotaWeekDocPrefix + ended
	if err := h.publishQuotaDocument(ctx, key, doc); err != nil {
		h.loopNoteError(loopQuotaHistory)
		h.logger.Warn("quota week summary not written; retrying next hour", "key", key, "error", err)
		return
	}
	st.record.Week, st.record.WeekCloses = ended, closes
	if first {
		st.owed = append(st.owed, fleetEvent{Kind: "quota_week", Outcome: "ok", Reason: ended, Detail: doc.detail()})
	}
}
