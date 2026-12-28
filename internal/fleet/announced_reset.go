package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/mgh3326/handoffkeep/client"
)

// A quota reset a provider announced in advance (docs/config.md §Announced
// quota reset, decision 648, hk 11027). What a pool spends before that time
// comes back, so ranking judges the pool by the announced time instead of the
// measured reset. A reset can reach an account late, so an entry stands for a
// grace past that time. Admission never reads it. The entries live in one hk
// document; readers never write it.
const (
	announcedResetDocKey = "ops/quota-announced-resets"
	announcedResetSchema = "panewire.quota-announced-resets.v1"
	// announcedResetMaxAge bounds how long an entry stands, and how far ahead
	// an announced time may be entered.
	announcedResetMaxAge = 48 * time.Hour
	// announcedResetGrace is how long an entry stands past its announced time
	// while the reading shows no reset.
	announcedResetGrace = 4 * time.Hour
	// announcedResetMinAhead is the shortest time to reset ranking uses, so an
	// announced time that is near or past never divides by zero or less.
	announcedResetMinAhead = time.Hour
	announcedResetKeep     = 50
	// announcedResetCacheTTL is how long a long-lived process keeps a read.
	announcedResetCacheTTL = 60 * time.Second
	// announcedResetUnread is the selection record's word for a document that
	// could not be read or parsed.
	announcedResetUnread = "announced_reset_unread"

	announcedStands     = "stands"
	announcedEnded      = "ended"
	announcedNotApplied = "not_applied"
)

// announcedResetTimeout bounds one read or write of the document: ranking
// never waits longer for it. A variable only so a test can shrink it.
var announcedResetTimeout = 3 * time.Second

// AnnouncedResetBaseline is an account's longest window as it was read when the
// entry was made; a later reading is compared with it to see the reset happen.
type AnnouncedResetBaseline struct {
	Window   string    `json:"window"`
	ResetsAt time.Time `json:"resets_at"`
	UsedPct  float64   `json:"used_pct"`
}

// AnnouncedResetEntry is one announced reset of a pool. Baselines is by account
// key.
type AnnouncedResetEntry struct {
	ID              string                            `json:"id"`
	Pool            string                            `json:"pool"`
	At              time.Time                         `json:"at"`
	Source          string                            `json:"source"`
	OperatorMessage string                            `json:"operator_message"`
	SetBy           string                            `json:"set_by"`
	SetAt           time.Time                         `json:"set_at"`
	Baselines       map[string]AnnouncedResetBaseline `json:"baselines"`
	ClearedAt       *time.Time                        `json:"cleared_at,omitempty"`
	ClearedBy       string                            `json:"cleared_by,omitempty"`
	ClearReason     string                            `json:"clear_reason,omitempty"`
}

type announcedResetDoc struct {
	Schema  string                `json:"schema"`
	Entries []AnnouncedResetEntry `json:"entries"`
}

// AnnouncedResetRef names the entry a view was ranked by.
type AnnouncedResetRef struct {
	ID      string
	At      time.Time
	Window  string
	LinePct float64
	Pace    string
	// OverPct is an over-line window's projection at At, at least 100.
	OverPct float64
}

// overProjection is where the use since the entry was set leads by the
// announced time, at least 100. It keeps an over-line pool comparable with
// another pool that is also on pace to run out. As in projectAtReset, the
// first twentieth of the span is too short to extrapolate.
func (e AnnouncedResetEntry) overProjection(base, used float64, now time.Time) float64 {
	fraction := float64(now.Sub(e.SetAt)) / float64(e.At.Sub(e.SetAt))
	if !e.At.After(e.SetAt) || fraction < 0.05 || fraction >= 1 {
		return 100
	}
	return max(100, base+(used-base)/fraction)
}

// line is the share available by now on a straight path to the default cutoff.
func (e AnnouncedResetEntry) line(base float64, now time.Time) float64 {
	switch {
	case base >= defaultAdmissionCutoff:
		return base
	case !e.At.After(e.SetAt) || !now.Before(e.At):
		return defaultAdmissionCutoff
	case !now.After(e.SetAt):
		return base
	}
	return base + (defaultAdmissionCutoff-base)*float64(now.Sub(e.SetAt))/float64(e.At.Sub(e.SetAt))
}

func (e AnnouncedResetEntry) ref(key string, windows []ViewWindow, now time.Time) *AnnouncedResetRef {
	base := e.Baselines[key]
	current, _, _ := longestViewWindow(windows)
	line := e.line(base.UsedPct, now)
	ref := &AnnouncedResetRef{ID: e.ID, At: e.At, Window: base.Window, LinePct: math.Round(line*10) / 10, Pace: "under"}
	if current.UsedPct > line {
		ref.Pace, ref.OverPct = "over", e.overProjection(base.UsedPct, current.UsedPct, now)
	}
	return ref
}

func (r *AnnouncedResetRef) under() bool {
	return r != nil && r.Pace == "under"
}

func (r *AnnouncedResetRef) over() bool {
	return r != nil && r.Pace == "over"
}

func (r *AnnouncedResetRef) record() map[string]any {
	out := map[string]any{"id": r.ID, "at": r.At.UTC().Format(time.RFC3339)}
	if r.Pace != "" {
		out["line_pct"], out["pace"] = r.LinePct, r.Pace
	}
	return out
}

// note is the entry as the text plan and a record's why name it.
func (r *AnnouncedResetRef) note() string {
	if r == nil {
		return ""
	}
	note := fmt.Sprintf(" announced_reset=%s at=%s", r.ID, r.At.UTC().Format(time.RFC3339))
	if r.Pace != "" {
		note += fmt.Sprintf(" line_pct=%.1f pace=%s", r.LinePct, r.Pace)
	}
	return note
}

// timeEnded says why an entry is over whatever any reading shows, or "".
func (e AnnouncedResetEntry) timeEnded(now time.Time) string {
	switch {
	case e.ClearedAt != nil:
		return fmt.Sprintf("cleared by %s at %s: %s", e.ClearedBy, e.ClearedAt.UTC().Format(time.RFC3339), e.ClearReason)
	case !now.Before(e.At.Add(announcedResetGrace)):
		return "the announced time passed 4h ago or more"
	case !now.Before(e.SetAt.Add(announcedResetMaxAge)):
		return "48h have passed since it was set"
	}
	return ""
}

// longestViewWindow is the window of the longest duration; false when no label
// parses.
func longestViewWindow(windows []ViewWindow) (ViewWindow, time.Duration, bool) {
	var best ViewWindow
	var bestLen time.Duration
	found := false
	for _, w := range windows {
		if d, err := windowDuration(w.Window); err == nil && (!found || d > bestLen) {
			best, bestLen, found = w, d, true
		}
	}
	return best, bestLen, found
}

// announcedResetState is whether e stands for the account key, whose current
// account-scoped windows are windows, at now: stands, ended or not_applied, and
// why. It is the only rule for it; no reader writes what it answers.
func announcedResetState(e AnnouncedResetEntry, key string, windows []ViewWindow, now time.Time) (string, string) {
	if why := e.timeEnded(now); why != "" {
		return announcedEnded, why
	}
	base, ok := e.Baselines[key]
	if !ok {
		return announcedNotApplied, "no baseline for this account"
	}
	current, _, ok := longestViewWindow(windows)
	if !ok || current.Window != base.Window {
		return announcedNotApplied, "the longest window is not the one read at entry"
	}
	reset, err := time.Parse(time.RFC3339Nano, current.ResetsAt)
	switch {
	case err != nil:
		return announcedNotApplied, "the longest window has no reset"
	case reset.After(base.ResetsAt.Add(time.Hour)):
		return announcedEnded, "the reset happened: the window now ends later"
	case current.UsedPct <= base.UsedPct-1:
		return announcedEnded, "the reset happened: the used share fell"
	}
	if !now.Before(e.At) {
		return announcedStands, "the announced time has passed; the reading shows no reset yet"
	}
	return announcedStands, "the reading shows no reset yet"
}

// standingAnnouncedReset is the newest entry that stands for the account key on
// this reading, or nil. Only account-scoped buckets count.
func standingAnnouncedReset(entries []AnnouncedResetEntry, key string, buckets []accountBucket, now time.Time) *AnnouncedResetRef {
	var windows []ViewWindow
	for _, b := range buckets {
		if b.Scope == "account" && b.UsedPct != nil {
			windows = append(windows, ViewWindow{Window: b.Window, UsedPct: *b.UsedPct, ResetsAt: b.ResetsAt})
		}
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if e := entries[i]; e.Pool == accountPool(key) {
			if state, _ := announcedResetState(e, key, windows, now); state == announcedStands {
				return e.ref(key, windows, now)
			}
		}
	}
	return nil
}

// announcedResetDocument reads the document; exists is false when hk has none.
// A document that does not parse, or names another schema, is an error.
func (c *hkQuota) announcedResetDocument(ctx context.Context) (doc announcedResetDoc, exists bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, announcedResetTimeout)
	defer cancel()
	var stored client.Document
	err = c.get(ctx, "/v1/documents/"+url.PathEscape(announcedResetDocKey), &stored)
	var backend *BackendError
	if errors.As(err, &backend) && backend.Status == http.StatusNotFound && backend.Code == "not_found" {
		return announcedResetDoc{}, false, nil
	}
	if err != nil {
		return announcedResetDoc{}, false, err
	}
	if json.Unmarshal([]byte(stored.Body), &doc) != nil || doc.Schema != announcedResetSchema {
		return announcedResetDoc{}, true, fmt.Errorf("the document body is not %s", announcedResetSchema)
	}
	return doc, true, nil
}

func (c *hkQuota) putAnnouncedResetDocument(ctx context.Context, doc announcedResetDoc) error {
	ctx, cancel := context.WithTimeout(ctx, announcedResetTimeout)
	defer cancel()
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return c.request(ctx, http.MethodPut, "/v1/documents/"+url.PathEscape(announcedResetDocKey), client.Document{Key: announcedResetDocKey, Kind: "note", Body: string(body)}, nil)
}

// announcedCacheInit guards the lazy creation of an App's cache, which a copy
// of the App then shares.
var announcedCacheInit sync.Mutex

func (a *App) announcedCache() *announcedResetCache {
	announcedCacheInit.Lock()
	defer announcedCacheInit.Unlock()
	if a.announced == nil {
		a.announced = &announcedResetCache{}
	}
	return a.announced
}

// announcedResetCache is one App's last read of the document.
type announcedResetCache struct {
	mu     sync.Mutex
	loaded bool
	at     time.Time
	read   announcedRead
}

// announcedRead is one read of the document: unread marks one that could not be
// read or parsed, which has no entries.
type announcedRead struct {
	entries []AnnouncedResetEntry
	unread  bool
}

// announcedPlan is one plan's read of the document, made at the first reading
// that needs it.
type announcedPlan struct {
	mu   sync.Mutex
	done bool
	read announcedRead
}

type announcedPlanKey struct{}

// withAnnouncedResets gives the plan ctx belongs to one read of the document:
// every reading ranked under the returned context shares it, however long the
// plan takes. unread reports whether that read failed; a plan that ranked no
// account reading made none.
func (a *App) withAnnouncedResets(ctx context.Context) (context.Context, func() bool) {
	plan, ok := ctx.Value(announcedPlanKey{}).(*announcedPlan)
	if !ok {
		plan = &announcedPlan{}
		ctx = context.WithValue(ctx, announcedPlanKey{}, plan)
	}
	return ctx, func() bool {
		plan.mu.Lock()
		defer plan.mu.Unlock()
		return plan.read.unread
	}
}

// announcedResets is what ranking reads: the plan's read, else one at most 60s
// old. No document is no entries. It never fails.
func (a *App) announcedResets(ctx context.Context) announcedRead {
	plan, ok := ctx.Value(announcedPlanKey{}).(*announcedPlan)
	if !ok {
		return a.cachedAnnouncedResets(ctx)
	}
	plan.mu.Lock()
	defer plan.mu.Unlock()
	if plan.done {
		return plan.read
	}
	read := a.cachedAnnouncedResets(ctx)
	// A caller that gave up says nothing about the document.
	if ctx.Err() == nil {
		plan.done, plan.read = true, read
	}
	return read
}

func (a *App) cachedAnnouncedResets(ctx context.Context) announcedRead {
	c := a.announcedCache()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loaded && a.Now().Sub(c.at) < announcedResetCacheTTL {
		return c.read
	}
	var read announcedRead
	// A host with no handoffkeep endpoint has no document to read.
	if a.quotaURL() != "" {
		hk, err := a.quotaClient()
		if err == nil {
			var doc announcedResetDoc
			doc, _, err = hk.announcedResetDocument(ctx)
			read.entries = doc.Entries
		}
		read.unread = err != nil
	}
	if ctx.Err() == nil {
		c.loaded, c.at, c.read = true, a.Now(), read
	}
	return read
}

func (a *App) announcedResetEntries(ctx context.Context) []AnnouncedResetEntry {
	return a.announcedResets(ctx).entries
}
