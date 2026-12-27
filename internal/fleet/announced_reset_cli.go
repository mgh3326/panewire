package fleet

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

const announcedResetUsage = `usage: panewire quota announced-reset set|list|clear ...

  set    --pool P --at RFC3339 --source TEXT --operator-message ID --by LANE [--account FP] [--json]
  list   [--json]
  clear  --pool P --reason TEXT --by LANE [--json]`

var announcedResetValueFlags = map[string]bool{
	"pool": true, "at": true, "source": true, "operator-message": true,
	"by": true, "account": true, "reason": true,
}

// AnnouncedResetMain is `panewire quota announced-reset`. isDesignLane is the
// relay policy's design-lane classifier, nil for the built-in list.
func AnnouncedResetMain(ctx context.Context, args []string, out, errOut io.Writer, isDesignLane func(string) bool) int {
	if len(args) == 0 {
		fmt.Fprintln(errOut, announcedResetUsage)
		return exitUsage
	}
	a, err := New(out, errOut)
	if err == nil {
		a.IsDesignLane = isDesignLane
		err = a.announcedResetCommand(ctx, args)
	}
	if err != nil {
		fmt.Fprintln(errOut, "panewire:", err)
		return featureExitCode(err)
	}
	return 0
}

func (a *App) announcedResetCommand(ctx context.Context, args []string) error {
	values, bools, positional, err := parseFeatureFlags(args[1:], announcedResetValueFlags, map[string]bool{"json": true})
	if err != nil {
		return fail(exitUsage, "%v", err)
	}
	if len(positional) != 0 {
		return fail(exitUsage, "announced-reset %s takes flags only", args[0])
	}
	switch args[0] {
	case "set":
		return a.announcedResetSet(ctx, values, bools["json"])
	case "list":
		return a.announcedResetList(ctx, bools["json"])
	case "clear":
		return a.announcedResetClear(ctx, values, bools["json"])
	}
	return fail(exitUsage, "%s", announcedResetUsage)
}

// announcedResetStore is the hk client the command reads and writes with, the
// one the quota reads use.
func (a *App) announcedResetStore() (*hkQuota, error) {
	if a.quotaURL() == "" {
		return nil, fail(exitConfig, "no handoffkeep endpoint is configured")
	}
	return a.quotaClient()
}

// readAnnouncedResets is the command's read: unlike ranking's, it refuses a
// document it cannot read, so nothing overwrites one.
func readAnnouncedResets(ctx context.Context, store *hkQuota) (announcedResetDoc, error) {
	doc, _, err := store.announcedResetDocument(ctx)
	if err != nil {
		return doc, fail(exitStateConflict, "%s cannot be read or parsed (%v); nothing written", announcedResetDocKey, err)
	}
	doc.Schema = announcedResetSchema
	return doc, nil
}

// writeAnnouncedResets writes doc and reads it back: every id must be in the
// stored document, and cleared when cleared is set.
func writeAnnouncedResets(ctx context.Context, store *hkQuota, doc announcedResetDoc, ids []string, cleared bool) error {
	if err := store.putAnnouncedResetDocument(ctx, doc); err != nil {
		return fail(exitStateConflict, "writing %s failed: %v", announcedResetDocKey, err)
	}
	stored, _, err := store.announcedResetDocument(ctx)
	if err != nil {
		return fail(exitStateConflict, "wrote %s but could not read it back: %v", announcedResetDocKey, err)
	}
	for _, id := range ids {
		if !slices.ContainsFunc(stored.Entries, func(e AnnouncedResetEntry) bool { return e.ID == id && (!cleared || e.ClearedAt != nil) }) {
			return fail(exitStateConflict, "wrote %s but entry %s is not there on read-back", announcedResetDocKey, id)
		}
	}
	return nil
}

type announcedAccountState struct {
	State string `json:"state"`
	Why   string `json:"why"`
}

// announcedEntryState is an entry as a whole: ended when it was cleared, its
// time passed, or every account it was made for shows the reset. An account
// that cannot be read keeps it standing.
func (a *App) announcedEntryState(ctx context.Context, e AnnouncedResetEntry, now time.Time) (string, string, map[string]announcedAccountState) {
	if why := e.timeEnded(now); why != "" {
		return announcedEnded, why, nil
	}
	accounts := map[string]announcedAccountState{}
	ended := len(e.Baselines) > 0
	why := ""
	for _, key := range slices.Sorted(maps.Keys(e.Baselines)) {
		state := announcedAccountState{State: announcedNotApplied, Why: "no reading"}
		if acc, err := a.Source.SharedAccount(ctx, key); err == nil && acc.Quota != nil {
			state.State, state.Why = announcedResetState(e, key, acc.Quota.Windows, now)
		}
		accounts[key] = state
		ended = ended && state.State == announcedEnded
		if why != "" {
			why += "; "
		}
		why += key + ": " + state.Why
	}
	if ended {
		return announcedEnded, why, accounts
	}
	return announcedStands, why, accounts
}

// announcedEligibility is the baseline an account's reading gives an entry for
// the time at, or why the account is left out.
func announcedEligibility(key string, acc SharedAccount, at time.Time) (AnnouncedResetBaseline, string) {
	var none AnnouncedResetBaseline
	if why := sharedReason(key, acc); why != "" {
		return none, why
	}
	switch v := acc.Quota; {
	case v == nil:
		return none, "no_readable_window"
	case v.Groups != nil || v.Group != "":
		return none, "group_scoped_reading"
	default:
		current, length, ok := longestViewWindow(v.Windows)
		if !ok || length < 24*time.Hour {
			return none, "no_window_of_a_day_or_more"
		}
		reset, err := time.Parse(time.RFC3339Nano, current.ResetsAt)
		if err != nil {
			return none, "no_reset"
		}
		if !reset.After(at) {
			return none, "measured_reset_not_after_at (" + current.ResetsAt + ")"
		}
		return AnnouncedResetBaseline{Window: current.Window, ResetsAt: reset, UsedPct: current.UsedPct}, ""
	}
}

// announcedPoolRefusal refuses a free or credit pool: neither is ranked by a
// window's reset.
func (a *App) announcedPoolRefusal(pool string, now time.Time) error {
	policy, err := a.poolPolicy()
	if err != nil {
		return fail(exitConfig, "pool policy unreadable: %v", err)
	}
	admission, err := loadAdmissionPolicy(os.Getenv, a.Home)
	if err != nil {
		return fail(exitConfig, "admission policy unreadable: %v", err)
	}
	if policy.isFree(CatalogRow{Pool: pool}) {
		return fail(exitUsage, "%s is a free pool", pool)
	}
	if policy.isCredit(pool) || admission.pool(pool, now).Class == "credit" {
		return fail(exitUsage, "%s is a credit pool", pool)
	}
	return nil
}

func (a *App) announcedResetSet(ctx context.Context, values map[string]string, asJSON bool) error {
	now := a.Now()
	pool, by := values["pool"], values["by"]
	source, message := strings.TrimSpace(values["source"]), strings.TrimSpace(values["operator-message"])
	account := values["account"]
	if !validID(pool) {
		return fail(exitUsage, "set needs --pool")
	}
	at, err := time.Parse(time.RFC3339, values["at"])
	switch {
	case err != nil:
		return fail(exitUsage, "set needs --at as RFC3339")
	case !at.After(now):
		return fail(exitUsage, "--at %s is not in the future", values["at"])
	case at.Sub(now) > announcedResetMaxAge:
		return fail(exitUsage, "--at %s is more than 48h ahead", values["at"])
	case source == "":
		return fail(exitUsage, "set needs a non-empty --source")
	case message == "":
		return fail(exitUsage, "set needs a non-empty --operator-message")
	case by != "operator-desk" && !a.designSessionLane(by):
		return fail(exitUsage, "--by %q is neither operator-desk nor a design-session lane", by)
	case account != "" && !accountFP.MatchString(account):
		return fail(exitUsage, "--account must be an account fingerprint (16 hex digits)")
	}
	if err := a.announcedPoolRefusal(pool, now); err != nil {
		return err
	}
	store, err := a.announcedResetStore()
	if err != nil {
		return err
	}
	doc, err := readAnnouncedResets(ctx, store)
	if err != nil {
		return err
	}
	for _, e := range doc.Entries {
		if e.Pool != pool {
			continue
		}
		if state, why, _ := a.announcedEntryState(ctx, e, now); state == announcedStands {
			return fail(exitStateConflict, "%s already has a standing entry %s (%s); clear it first", pool, e.ID, why)
		}
	}
	records, err := a.Source.Presence(ctx)
	if err != nil {
		return fail(exitConfig, "host presence unreadable: %v", err)
	}
	var keys []string
	for _, r := range records {
		p, fp, _ := strings.Cut(r.AccountKey, ":")
		if p == pool && accountFP.MatchString(fp) && (account == "" || fp == account) && !slices.Contains(keys, r.AccountKey) {
			keys = append(keys, r.AccountKey)
		}
	}
	slices.Sort(keys)
	baselines := map[string]AnnouncedResetBaseline{}
	leftOut := map[string]string{}
	var reasons []string
	for _, key := range keys {
		acc, err := a.Source.SharedAccount(ctx, key)
		if err != nil {
			acc = SharedAccount{Key: key, Degraded: true}
		}
		baseline, why := announcedEligibility(key, acc, at)
		if why != "" {
			leftOut[key] = why
			reasons = append(reasons, key+" "+why)
			continue
		}
		baselines[key] = baseline
	}
	if len(baselines) == 0 {
		if len(keys) == 0 {
			reasons = []string{"host presence names none"}
		}
		return fail(exitStateConflict, "no eligible account on %s: %s", pool, strings.Join(reasons, ", "))
	}
	raw := make([]byte, 6)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	entry := AnnouncedResetEntry{ID: "ar-" + hex.EncodeToString(raw), Pool: pool, At: at.UTC(), Source: source, OperatorMessage: message, SetBy: by, SetAt: now.UTC(), Baselines: baselines}
	doc.Entries = append(doc.Entries, entry)
	if extra := len(doc.Entries) - announcedResetKeep; extra > 0 {
		doc.Entries = doc.Entries[extra:]
	}
	if err := writeAnnouncedResets(ctx, store, doc, []string{entry.ID}, false); err != nil {
		return err
	}
	if asJSON {
		return writeJSON(a.Out, map[string]any{"entry": entry, "left_out": leftOut})
	}
	fmt.Fprintf(a.Out, "set %s pool=%s at=%s\n", entry.ID, pool, entry.At.Format(time.RFC3339))
	for _, key := range keys {
		if b, ok := baselines[key]; ok {
			fmt.Fprintf(a.Out, "account %s %s used=%.1f%% measured_reset=%s\n", key, b.Window, b.UsedPct, b.ResetsAt.UTC().Format(time.RFC3339))
			continue
		}
		fmt.Fprintf(a.Out, "left out %s: %s\n", key, leftOut[key])
	}
	return nil
}

func (a *App) announcedResetList(ctx context.Context, asJSON bool) error {
	store, err := a.announcedResetStore()
	if err != nil {
		return err
	}
	doc, err := readAnnouncedResets(ctx, store)
	if err != nil {
		return err
	}
	type listed struct {
		AnnouncedResetEntry
		State    string                           `json:"state"`
		Why      string                           `json:"why"`
		Accounts map[string]announcedAccountState `json:"accounts,omitempty"`
	}
	now := a.Now()
	rows := []listed{}
	for _, e := range doc.Entries {
		state, why, accounts := a.announcedEntryState(ctx, e, now)
		rows = append(rows, listed{e, state, why, accounts})
	}
	if asJSON {
		return writeJSON(a.Out, map[string]any{"schema": announcedResetSchema, "entries": rows})
	}
	tw := tabwriter.NewWriter(a.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tPOOL\tAT\tSTATE\tSET BY\tSET AT\tMESSAGE\tSOURCE\tWHY")
	line := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	for _, r := range rows {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", r.ID, r.Pool, r.At.UTC().Format(time.RFC3339), r.State, line(r.SetBy), r.SetAt.UTC().Format(time.RFC3339), line(r.OperatorMessage), line(r.Source), line(r.Why))
	}
	return tw.Flush()
}

func (a *App) announcedResetClear(ctx context.Context, values map[string]string, asJSON bool) error {
	pool, by, reason := values["pool"], strings.TrimSpace(values["by"]), strings.TrimSpace(values["reason"])
	if !validID(pool) || by == "" || reason == "" {
		return fail(exitUsage, "clear needs --pool, --reason and --by")
	}
	store, err := a.announcedResetStore()
	if err != nil {
		return err
	}
	doc, err := readAnnouncedResets(ctx, store)
	if err != nil {
		return err
	}
	now := a.Now().UTC()
	var ids []string
	var cleared []AnnouncedResetEntry
	for i := range doc.Entries {
		if e := &doc.Entries[i]; e.Pool == pool && e.timeEnded(now) == "" {
			e.ClearedAt, e.ClearedBy, e.ClearReason = &now, by, reason
			ids, cleared = append(ids, e.ID), append(cleared, *e)
		}
	}
	if len(ids) == 0 {
		return fail(exitStateConflict, "%s has no standing entry", pool)
	}
	if err := writeAnnouncedResets(ctx, store, doc, ids, true); err != nil {
		return err
	}
	if asJSON {
		return writeJSON(a.Out, map[string]any{"cleared": cleared})
	}
	fmt.Fprintf(a.Out, "cleared %s pool=%s\n", strings.Join(ids, ","), pool)
	return nil
}

// ReadAnnouncedResets is the entries `quota status` shows, read as ranking
// reads them; unread marks a document that could not be read or parsed.
func ReadAnnouncedResets(ctx context.Context) (entries []AnnouncedResetEntry, unread bool) {
	c, err := LoadConfig(configPath(io.Discard))
	if err != nil {
		return nil, true
	}
	a := &App{Config: c, Now: time.Now}
	read := a.announcedResets(ctx)
	return read.entries, read.unread
}

// AnnouncedResetStatus is the announced_reset object of a `quota status` row.
type AnnouncedResetStatus struct {
	At              time.Time `json:"at"`
	Source          string    `json:"source"`
	OperatorMessage string    `json:"operator_message"`
	SetBy           string    `json:"set_by"`
	SetAt           time.Time `json:"set_at"`
	State           string    `json:"state"`
	Why             string    `json:"why"`

	LinePct *float64 `json:"line_pct,omitempty"`
	Pace    string   `json:"pace,omitempty"`
	ref     *AnnouncedResetRef
}

// Standing is the entry StatusBand ranks a reading by, nil when it does not
// stand.
func (s *AnnouncedResetStatus) Standing() *AnnouncedResetRef {
	if s == nil || s.State != announcedStands {
		return nil
	}
	return s.ref
}

// AnnouncedResetStatusOf is what `quota status` says about one account's
// reading: the standing entry, else the newest ended one set in the last 48h
// that was made for this account. Nil shows nothing.
func AnnouncedResetStatusOf(entries []AnnouncedResetEntry, pool, account string, windows []StatusWindow, now time.Time) *AnnouncedResetStatus {
	key := pool + ":" + account
	var current []ViewWindow
	for _, w := range windows {
		if w.Scope == "account" && w.UsedPct != nil && WindowRead(pool, w.Window) {
			current = append(current, ViewWindow{Window: w.Window, UsedPct: *w.UsedPct, ResetsAt: w.ResetsAt})
		}
	}
	var ended *AnnouncedResetStatus
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		if _, made := e.Baselines[key]; !made || e.Pool != pool || !now.Before(e.SetAt.Add(announcedResetMaxAge)) {
			continue
		}
		state, why := announcedResetState(e, key, current, now)
		row := &AnnouncedResetStatus{At: e.At, Source: e.Source, OperatorMessage: e.OperatorMessage, SetBy: e.SetBy, SetAt: e.SetAt, State: state, Why: why}
		switch {
		case state == announcedStands:
			row.ref = e.ref(key, current, now)
			row.LinePct, row.Pace = &row.ref.LinePct, row.ref.Pace
			return row
		case state == announcedEnded && ended == nil:
			ended = row
		}
	}
	return ended
}

// AnnouncedResetWindow is the index of the window `quota status` shows an
// announced reset beside: the longest account window, else the first.
func AnnouncedResetWindow(windows []StatusWindow) int {
	row, longest := 0, time.Duration(0)
	for i, w := range windows {
		if d, err := windowDuration(w.Window); err == nil && w.Scope == "account" && d > longest {
			row, longest = i, d
		}
	}
	return row
}
