package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota/shared"
)

const announcedDocRoute = "/v1/documents/ops%2Fquota-announced-resets"

type annBucket struct {
	window  string
	used    float64
	resetIn time.Duration
}

// annSource is the fixture's hosts and presence with one of the two production
// readers for the account readings.
type annSource struct {
	*fakePlacementSource
	reader PlacementSource
}

func (s annSource) SharedAccount(ctx context.Context, key string) (SharedAccount, error) {
	return s.reader.SharedAccount(ctx, key)
}

type annFixture struct {
	a    *App
	s    Spawn
	q    *fakeQuota
	hk   *spawnHK
	now  time.Time
	keys map[string]string
}

// newAnnFixture is a selection whose account readings come from a fake hk
// through the production reader, one account per pool, all on this host.
func newAnnFixture(t *testing.T, pools []string, buckets map[string][]annBucket) *annFixture {
	t.Helper()
	rows := []CatalogRow{}
	all := []CatalogRow{
		{Profile: "sonnet", Effort: "high", Grade: "A", Pool: "claude", Gate: "default", ModelID: "m"},
		{Profile: "devin-swe2", Effort: "high", Grade: "A", Pool: "devin", Gate: "default", ModelID: "paid"},
		{Profile: "codex-luna", Effort: "high", Grade: "A", Pool: "codex", Gate: "default", ModelID: "m"},
	}
	for _, row := range all {
		if slices.Contains(pools, row.Pool) {
			rows = append(rows, row)
		}
	}
	a, s, q := selFixture(t, "A", rows, nil, pools)
	f := &annFixture{a: a, s: s, q: q, hk: useFakeHK(t), now: a.Now(), keys: map[string]string{}}
	src := a.Source.(*fakePlacementSource)
	for _, record := range src.presence {
		f.keys[accountPool(record.AccountKey)] = record.AccountKey
	}
	a.Source = annSource{src, fleetSource{a}}
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "devin-swe2": "devin", "codex-luna": "codex"})
	observed := map[string]string{}
	for pool, windows := range buckets {
		observed[f.keys[pool]] = f.observation(windows)
	}
	f.hk.Handle(func(r hkRequest) (int, string, bool) {
		path, ok := strings.CutPrefix(r.Path, "/v1/quota/accounts/")
		if !ok {
			return 0, "", false
		}
		key, err := url.PathUnescape(strings.TrimSuffix(path, "/latest"))
		if err != nil || observed[key] == "" {
			return http.StatusOK, `{"observation":null}`, true
		}
		return http.StatusOK, observed[key], true
	})
	return f
}

func (f *annFixture) rawBuckets(windows []annBucket) []map[string]any {
	var out []map[string]any
	for _, w := range windows {
		out = append(out, map[string]any{"window": w.window, "used_pct": w.used, "resets_at": f.now.Add(w.resetIn).Format(time.RFC3339), "scope": "account"})
	}
	return out
}

func (f *annFixture) observation(windows []annBucket) string {
	b, _ := json.Marshal(map[string]any{"observation": map[string]any{"kind": "auto", "measured_at": f.now, "buckets": f.rawBuckets(windows)}})
	return string(b)
}

// entry is an entry for pool ending in ahead, made from the baseline window.
func (f *annFixture) entry(pool string, ahead time.Duration, base annBucket) AnnouncedResetEntry {
	return AnnouncedResetEntry{ID: "ar-" + pool, Pool: pool, At: f.now.Add(ahead), Source: "post", OperatorMessage: "A589", SetBy: "operator-desk", SetAt: f.now,
		Baselines: map[string]AnnouncedResetBaseline{f.keys[pool]: {Window: base.window, ResetsAt: f.now.Add(base.resetIn), UsedPct: base.used}}}
}

func (f *annFixture) setDoc(t *testing.T, entries ...AnnouncedResetEntry) {
	t.Helper()
	body, err := json.Marshal(announcedResetDoc{Schema: announcedResetSchema, Entries: entries})
	if err != nil {
		t.Fatal(err)
	}
	f.hk.SetDoc(announcedResetDocKey, string(body))
}

// selectNow runs one selection with a fresh read of the document.
func (f *annFixture) selectNow(t *testing.T) *selPlan {
	t.Helper()
	f.a.announced = nil
	sel, err := f.a.selectProfile(context.Background(), f.s)
	if err != nil {
		t.Fatal(err)
	}
	return sel
}

func (f *annFixture) docReads() int {
	return announcedDocRequests(f.hk, http.MethodGet)
}

func announcedDocRequests(hk *spawnHK, method string) int {
	n := 0
	for _, route := range hk.Routes() {
		if route == method+" "+announcedDocRoute {
			n++
		}
	}
	return n
}

func rankedPools(sel *selPlan) []string {
	var pools []string
	for _, c := range sel.ranked {
		if !slices.Contains(pools, c.row.Pool) {
			pools = append(pools, c.row.Pool)
		}
	}
	return pools
}

// usedForUrgency is the 7d used share that reads as the given waste urgency
// with resetIn left.
func usedForUrgency(urgency, hours float64) float64 {
	return (100 - urgency*hours) * (1 - hours/168)
}

func hoursD(h float64) time.Duration { return time.Duration(h * float64(time.Hour)) }

// The 2026-12-26 case: claude at waste urgency 10.406, devin 1.996, codex at
// 1% used with its 7d reset 156h away.
func announcedCase() map[string][]annBucket {
	return map[string][]annBucket{
		"claude": {{"7d", usedForUrgency(10.406, 5.92), hoursD(5.92)}},
		"devin":  {{"7d", usedForUrgency(1.996, 30), hoursD(30)}},
		"codex":  {{"7d", 1, hoursD(156)}},
	}
}

var codexBase = annBucket{"7d", 1, hoursD(156)}

func TestAnnouncedResetState(t *testing.T) {
	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	const key = "codex:0000000000000001"
	base := AnnouncedResetBaseline{Window: "7d", ResetsAt: now.Add(156 * time.Hour), UsedPct: 40}
	entry := AnnouncedResetEntry{ID: "ar-1", Pool: "codex", At: now.Add(12 * time.Hour), SetAt: now.Add(-time.Hour), Baselines: map[string]AnnouncedResetBaseline{key: base}}
	week := func(used float64, reset time.Time) []ViewWindow {
		return []ViewWindow{{Window: "5h", UsedPct: 3, ResetsAt: now.Add(time.Hour).Format(time.RFC3339)}, {Window: "7d", UsedPct: used, ResetsAt: reset.Format(time.RFC3339)}}
	}
	cleared := now
	with := func(change func(*AnnouncedResetEntry)) AnnouncedResetEntry {
		e := entry
		change(&e)
		return e
	}
	for _, tt := range []struct {
		name    string
		entry   AnnouncedResetEntry
		key     string
		windows []ViewWindow
		at      time.Time
		want    string
	}{
		{"stands", entry, key, week(40, base.ResetsAt), now, announcedStands},
		{"reset moved by an hour only", entry, key, week(40, base.ResetsAt.Add(time.Hour)), now, announcedStands},
		{"used fell by less than a point", entry, key, week(39.5, base.ResetsAt), now, announcedStands},
		{"cleared", with(func(e *AnnouncedResetEntry) { e.ClearedAt = &cleared }), key, week(40, base.ResetsAt), now, announcedEnded},
		{"announced time reached", entry, key, week(40, base.ResetsAt), entry.At, announcedStands},
		{"three hours past the announced time", entry, key, week(40, base.ResetsAt), entry.At.Add(3 * time.Hour), announcedStands},
		{"the grace is over", entry, key, week(40, base.ResetsAt), entry.At.Add(4 * time.Hour), announcedEnded},
		{"the window moved inside the grace", entry, key, week(40, base.ResetsAt.Add(2*time.Hour)), entry.At.Add(3 * time.Hour), announcedEnded},
		{"48h since set", with(func(e *AnnouncedResetEntry) { e.At = now.Add(100 * time.Hour) }), key, week(40, base.ResetsAt), entry.SetAt.Add(48 * time.Hour), announcedEnded},
		{"no baseline", entry, "codex:0000000000000002", week(40, base.ResetsAt), now, announcedNotApplied},
		{"another longest window", entry, key, []ViewWindow{{Window: "30d", UsedPct: 40, ResetsAt: base.ResetsAt.Format(time.RFC3339)}}, now, announcedNotApplied},
		{"no reset", entry, key, []ViewWindow{{Window: "7d", UsedPct: 40}}, now, announcedNotApplied},
		{"window ends later", entry, key, week(40, base.ResetsAt.Add(time.Hour+time.Second)), now, announcedEnded},
		{"used share fell", entry, key, week(39, base.ResetsAt), now, announcedEnded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, why := announcedResetState(tt.entry, tt.key, tt.windows, tt.at); got != tt.want {
				t.Fatalf("state = %s (%s), want %s", got, why, tt.want)
			}
		})
	}
}

func setArgs(change map[string]string) []string {
	values := map[string]string{"pool": "codex", "at": "", "source": "provider post", "operator-message": "A589", "by": "panewire-design"}
	for k, v := range change {
		values[k] = v
	}
	args := []string{"set"}
	for _, k := range []string{"pool", "at", "source", "operator-message", "by", "account"} {
		if v, ok := values[k]; ok {
			args = append(args, "--"+k, v)
		}
	}
	return args
}

func TestAnnouncedResetSetRefusals(t *testing.T) {
	for _, tt := range []struct {
		name    string
		change  map[string]string
		ahead   time.Duration
		prepare func(t *testing.T, f *annFixture)
		buckets []annBucket
		want    string
	}{
		{name: "at not in the future", ahead: -time.Minute, want: "not in the future"},
		{name: "at more than 48h ahead", ahead: 49 * time.Hour, want: "more than 48h"},
		{name: "empty source", change: map[string]string{"source": " "}, want: "--source"},
		{name: "empty operator message", change: map[string]string{"operator-message": ""}, want: "--operator-message"},
		{name: "by a worker lane", change: map[string]string{"by": "workers"}, want: "neither operator-desk nor a design-session lane"},
		{name: "by another desk", change: map[string]string{"by": "repo-operator-desk"}, want: "neither operator-desk nor a design-session lane"},
		{name: "free pool", change: map[string]string{"pool": "kiro"}, prepare: func(t *testing.T, f *annFixture) {
			path := filepath.Join(t.TempDir(), "pool-order.json")
			if err := os.WriteFile(path, []byte(riskPolicyFree(`"kiro"`)), 0o600); err != nil {
				t.Fatal(err)
			}
			f.a.Config.Local["pool_policy"] = path
		}, want: "is a free pool"},
		{name: "credit pool", change: map[string]string{"pool": "openai-api"}, want: "is a credit pool"},
		{name: "a standing entry", prepare: func(t *testing.T, f *annFixture) {
			f.setDoc(t, f.entry("codex", time.Hour, codexBase))
		}, want: "clear it first"},
		{name: "unparseable document", prepare: func(_ *testing.T, f *annFixture) { f.hk.SetDoc(announcedResetDocKey, "{not json") }, want: "cannot be read or parsed"},
		{name: "another schema", prepare: func(_ *testing.T, f *annFixture) {
			f.hk.SetDoc(announcedResetDocKey, `{"schema":"other","entries":[]}`)
		}, want: "cannot be read or parsed"},
		{name: "unreadable document", prepare: func(_ *testing.T, f *annFixture) {
			f.hk.Handle(hkFails("GET "+announcedDocRoute, http.StatusInternalServerError, `{"error":"internal"}`))
		}, want: "cannot be read or parsed"},
		{name: "no presence", change: map[string]string{"account": "00000000000000ff"}, want: "host presence names none"},
		{name: "no reading", buckets: []annBucket{}, want: "no_readable_window"},
		{name: "window under a day", buckets: []annBucket{{"5h", 1, 4 * time.Hour}}, want: "no_window_of_a_day_or_more"},
		{name: "measured reset not after at", buckets: []annBucket{{"7d", 1, 5 * time.Hour}}, want: "measured_reset_not_after_at"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			buckets := tt.buckets
			if buckets == nil {
				buckets = []annBucket{codexBase}
			}
			f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": buckets})
			if tt.prepare != nil {
				tt.prepare(t, f)
			}
			ahead := tt.ahead
			if ahead == 0 {
				ahead = 12 * time.Hour
			}
			change := map[string]string{"at": f.now.Add(ahead).Format(time.RFC3339)}
			for k, v := range tt.change {
				change[k] = v
			}
			err := f.a.announcedResetCommand(context.Background(), setArgs(change))
			if err == nil || exitCode(err) == 0 || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "\n") {
				t.Fatalf("err = %v, want one line naming %q", err, tt.want)
			}
			if puts := announcedDocRequests(f.hk, http.MethodPut); puts != 0 {
				t.Fatalf("a refused set wrote %d times", puts)
			}
		})
	}
}

func riskPolicyFree(pool string) string {
	return `{"version": 3, "source_doc": "policy/quota-stop", "order": ["free", "waste", "ranked"], "free": [{"pool": ` + pool + `}], "credit_pools": ["anthropic-api", "openai-api"]}`
}

func TestAnnouncedResetSetListClear(t *testing.T) {
	f := newAnnFixture(t, []string{"codex", "devin"}, announcedCase())
	out := f.a.Out.(*bytes.Buffer)
	ctx := context.Background()
	// An account presence names that cannot take the entry is left out.
	src := f.a.Source.(annSource)
	src.presence = append(src.presence, PresenceRecord{HostID: "other", AccountKey: "codex:00000000000000ff", LastSeen: f.now})
	at := f.now.Add(hoursD(12.9)).Format(time.RFC3339)
	if err := f.a.announcedResetCommand(ctx, setArgs(map[string]string{"at": at, "by": "operator-desk"})); err != nil {
		t.Fatal(err)
	}
	if text := out.String(); !strings.Contains(text, "account "+f.keys["codex"]+" 7d used=1.0%") || !strings.Contains(text, "left out codex:00000000000000ff: not_observed") {
		t.Fatalf("set output:\n%s", text)
	}
	list := func() []map[string]any {
		t.Helper()
		out.Reset()
		f.a.announced = nil
		if err := f.a.announcedResetCommand(ctx, []string{"list", "--json"}); err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Entries []map[string]any `json:"entries"`
		}
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return doc.Entries
	}
	entries := list()
	if len(entries) != 1 || entries[0]["state"] != announcedStands || entries[0]["set_by"] != "operator-desk" || entries[0]["operator_message"] != "A589" {
		t.Fatalf("list after set: %v", entries)
	}
	if sel := f.selectNow(t); sel.chosen.row.Pool != "codex" {
		t.Fatalf("with the entry codex is chosen, got %s", sel.chosen.row.Pool)
	}
	if err := f.a.announcedResetCommand(ctx, []string{"clear", "--pool", "codex", "--reason", "no reset came", "--by", "operator-desk"}); err != nil {
		t.Fatal(err)
	}
	entries = list()
	if len(entries) != 1 || entries[0]["state"] != announcedEnded || entries[0]["cleared_by"] != "operator-desk" || entries[0]["clear_reason"] != "no reset came" || entries[0]["cleared_at"] == nil {
		t.Fatalf("list after clear: %v", entries)
	}
	if sel := f.selectNow(t); sel.chosen.row.Pool != "devin" || sel.chosen.announced != nil {
		t.Fatalf("a cleared entry ranks nothing: chose %s %+v", sel.chosen.row.Pool, sel.chosen.announced)
	}
	if err := f.a.announcedResetCommand(ctx, []string{"clear", "--pool", "codex", "--reason", "again", "--by", "operator-desk"}); err == nil || !strings.Contains(err.Error(), "no standing entry") {
		t.Fatalf("second clear: %v", err)
	}
	// An ended entry stays as the record beside the next one.
	out.Reset()
	f.a.announced = nil
	if err := f.a.announcedResetCommand(ctx, setArgs(map[string]string{"at": at})); err != nil {
		t.Fatal(err)
	}
	entries = list()
	if len(entries) != 2 || entries[0]["state"] != announcedEnded || entries[1]["state"] != announcedStands {
		t.Fatalf("list keeps the record: %v", entries)
	}
}

func TestAnnouncedResetKeepsNewestFiftyAndReplacesAResetOne(t *testing.T) {
	f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {codexBase}})
	var old []AnnouncedResetEntry
	for range announcedResetKeep {
		e := f.entry("codex", -5*time.Hour, codexBase)
		old = append(old, e)
	}
	// Not past its time, but the reading shows that reset happened.
	seen := f.entry("codex", 6*time.Hour, annBucket{"7d", 30, hoursD(100)})
	seen.ID = "ar-happened"
	f.setDoc(t, append(old, seen)...)
	if err := f.a.announcedResetCommand(context.Background(), setArgs(map[string]string{"at": f.now.Add(12 * time.Hour).Format(time.RFC3339)})); err != nil {
		t.Fatalf("an entry whose reset happened does not stand: %v", err)
	}
	store, err := f.a.announcedResetStore()
	if err != nil {
		t.Fatal(err)
	}
	doc, _, err := store.announcedResetDocument(context.Background())
	if err != nil || len(doc.Entries) != announcedResetKeep || doc.Entries[announcedResetKeep-2].ID != "ar-happened" {
		t.Fatalf("entries = %d, %v", len(doc.Entries), err)
	}
}

func TestAnnouncedResetWriteNotThereOnReadBack(t *testing.T) {
	f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {codexBase}})
	f.hk.Handle(func(r hkRequest) (int, string, bool) {
		return http.StatusOK, `{"document":{},"changed":true}`, r.Method == http.MethodPut
	})
	err := f.a.announcedResetCommand(context.Background(), setArgs(map[string]string{"at": f.now.Add(12 * time.Hour).Format(time.RFC3339)}))
	if err == nil || exitCode(err) == 0 || !strings.Contains(err.Error(), "not there on read-back") {
		t.Fatalf("err = %v", err)
	}
}

// Acceptance 2 and 5.
func TestAnnouncedResetRanking(t *testing.T) {
	f := newAnnFixture(t, []string{"claude", "devin", "codex"}, announcedCase())
	urgency := func(sel *selPlan, profile string) float64 {
		v, _ := candOutcome(sel.record(), profile, "high")["waste_urgency"].(float64)
		return v
	}
	without := f.selectNow(t)
	if got := rankedPools(without); !slices.Equal(got, []string{"claude", "devin", "codex"}) {
		t.Fatalf("order without the entry: %v", got)
	}
	if got := urgency(without, "codex-luna"); math.Abs(got-0.551) > 0.001 {
		t.Fatalf("codex urgency without the entry = %v", got)
	}
	f.setDoc(t, f.entry("codex", hoursD(12.9), codexBase))
	with := f.selectNow(t)
	if got := rankedPools(with); !slices.Equal(got, []string{"claude", "codex", "devin"}) {
		t.Fatalf("order with the entry: %v", got)
	}
	for profile, want := range map[string]float64{"codex-luna": 7.67, "sonnet": 10.406, "devin-swe2": 1.996} {
		if got := urgency(with, profile); math.Abs(got-want) > 0.01 {
			t.Fatalf("%s urgency = %v, want %v", profile, got, want)
		}
	}
	others := slices.DeleteFunc(rankedPools(with), func(p string) bool { return p == "codex" })
	if before := slices.DeleteFunc(rankedPools(without), func(p string) bool { return p == "codex" }); !slices.Equal(others, before) {
		t.Fatalf("the other pools changed order: %v then %v", before, others)
	}
	row := candOutcome(with.record(), "codex-luna", "high")
	mark, _ := row["announced_reset"].(map[string]any)
	if mark["id"] != "ar-codex" || mark["at"] != f.now.Add(hoursD(12.9)).UTC().Format(time.RFC3339) || math.Abs(row["reset_hours"].(float64)-12.9) > 0.001 {
		t.Fatalf("codex row: %v", row)
	}
	if other := candOutcome(with.record(), "sonnet", "high"); other["announced_reset"] != nil {
		t.Fatalf("claude was not ranked by it: %v", other)
	}
}

// An entry stands through the grace after its time and ranks with one hour
// left; so does one less than an hour ahead.
func TestAnnouncedResetGraceRanksWithOneHour(t *testing.T) {
	for _, tt := range []struct {
		name  string
		ahead time.Duration
		ranks bool
	}{
		{"30 minutes ahead", 30 * time.Minute, true},
		{"3 hours past", -3 * time.Hour, true},
		{"4 hours past", -4 * time.Hour, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {codexBase}})
			f.setDoc(t, f.entry("codex", tt.ahead, codexBase))
			row := candOutcome(f.selectNow(t).record(), "codex-luna", "high")
			if !tt.ranks {
				if row["announced_reset"] != nil || row["reset_hours"] != 156.0 {
					t.Fatalf("an ended entry ranks nothing: %v", row)
				}
				return
			}
			if row["announced_reset"] == nil || row["reset_hours"] != 1.0 || row["waste_urgency"] != 99.0 {
				t.Fatalf("row: %v", row)
			}
		})
	}
}

// Acceptance 3: a pool on pace to use its window up is neither paced behind
// credit nor dropped as projected_exhaust while the entry stands.
func TestAnnouncedResetProjection(t *testing.T) {
	t.Run("not paced behind credit", func(t *testing.T) {
		base := annBucket{"7d", 60, hoursD(120)}
		f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {base}})
		src := f.a.Source.(annSource)
		src.presence = append(src.presence, PresenceRecord{HostID: "local", AccountKey: "anthropic-api:0000000000000009", LastSeen: f.now})
		serveOMPRouting(t, f.a)
		f.q.CatalogRows = append(f.q.CatalogRows, ompRow("omp-opus", "anthropic/claude-opus-5-5", "anthropic-api"))
		f.q.PoolViews = map[string]PoolView{"anthropic-api": {Status: "ok", Class: "spend", Credit: balance(80, 30*24*time.Hour)(f.now)}}
		f.q.GateDo = gatePools(map[string]string{"codex-luna": "codex", "omp-opus": "anthropic-api"})
		without := f.selectNow(t)
		row := candOutcome(without.record(), "codex-luna", "high")
		if without.chosen.seatName != "omp-opus" || row["paced"] != true || row["behind_credit"] != true {
			t.Fatalf("without the entry codex is paced behind credit: %s %v", without.chosen.seatName, row)
		}
		f.setDoc(t, f.entry("codex", 12*time.Hour, base))
		with := f.selectNow(t)
		row = candOutcome(with.record(), "codex-luna", "high")
		if with.chosen.seatName != "codex-luna" || row["paced"] != nil || row["waste_risk"] != true || row["long_projected_pct"] != 60.0 || row["projected_pct"] != 60.0 {
			t.Fatalf("with the entry: %s %v", with.chosen.seatName, row)
		}
	})
	t.Run("not projected_exhaust", func(t *testing.T) {
		long := annBucket{"30d", 10, hoursD(100)}
		f := newAnnFixture(t, []string{"codex", "devin"}, map[string][]annBucket{"codex": {long, {"7d", 60, hoursD(120)}}, "devin": {{"7d", 50, hoursD(30)}}})
		without := f.selectNow(t)
		if row := candOutcome(without.record(), "codex-luna", "high"); row["reason"] != "projected_exhaust" {
			t.Fatalf("without the entry: %v", row)
		}
		f.setDoc(t, f.entry("codex", 12*time.Hour, long))
		with := f.selectNow(t)
		if row := candOutcome(with.record(), "codex-luna", "high"); row["reason"] != nil || with.chosen.row.Pool != "codex" {
			t.Fatalf("with the entry: %s %v", with.chosen.row.Pool, row)
		}
	})
}

// Acceptance 4: the cutoff still ranks a pool last, and admission reads the
// same reading the same way.
func TestAnnouncedResetLeavesCutoffAndAdmission(t *testing.T) {
	base := annBucket{"7d", 99, hoursD(100)}
	f := newAnnFixture(t, []string{"codex", "devin"}, map[string][]annBucket{"codex": {base}, "devin": {{"7d", 95, hoursD(100)}}})
	f.a.BenchCatalog = func(context.Context) ([]CatalogRow, error) { return f.q.CatalogRows, nil }
	verdict := func() Result {
		f.a.announced = nil
		return f.a.nativeGate(context.Background(), QuotaRequest{Profile: "codex-luna", Effort: "high", Role: "implementer", AccountKey: f.keys["codex"]}, false)
	}
	without, before := f.selectNow(t), verdict()
	f.setDoc(t, f.entry("codex", 12*time.Hour, base))
	with, after := f.selectNow(t), verdict()
	for _, sel := range []*selPlan{without, with} {
		if got := rankedPools(sel); !slices.Equal(got, []string{"devin", "codex"}) {
			t.Fatalf("order: %v", got)
		}
		if row := candOutcome(sel.record(), "codex-luna", "high"); row["at_admission_cutoff"] != true {
			t.Fatalf("codex row: %v", row)
		}
	}
	if candOutcome(with.record(), "codex-luna", "high")["announced_reset"] == nil {
		t.Fatal("the entry stands for this reading")
	}
	if before.Code != quotaGateBlocked || before != after {
		t.Fatalf("admission verdict without %+v, with %+v", before, after)
	}
}

// Acceptance 6: the hub snapshot and the hk read give the same view.
func TestAnnouncedResetReadersAgree(t *testing.T) {
	f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {codexBase}})
	f.setDoc(t, f.entry("codex", hoursD(12.9), codexBase))
	key := f.keys["codex"]
	f.a.Config.Hub = map[string]any{"hub_url": "https://hub.invalid"}
	f.a.State = &fakeStateReader{snap: fsSnapshot(t, f.now, fsPublisher("host-a", true, f.now), map[string]any{"host": "host-a", "kind": "quota", "key": key, "measured_at": f.now, "quota": map[string]any{"account_key": key, "buckets": f.rawBuckets([]annBucket{codexBase})}})}
	hub, why := f.a.hubSharedAccount(context.Background(), key)
	if why != "" {
		t.Fatalf("hub read: %s", why)
	}
	direct, err := fleetSource{f.a}.SharedAccount(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	for name, acc := range map[string]SharedAccount{"hub": hub, "hk": direct} {
		v := acc.Quota
		if v == nil || v.Announced == nil || v.Announced.ID != "ar-codex" || math.Abs(*v.Urgency-7.67) > 0.01 || math.Abs(*v.ResetHours-12.9) > 0.001 || *v.RankProjected != 1 || *v.WorstLongProjected != 1 || *v.Projected != 1 || v.Windows[0].ResetsAt != f.now.Add(codexBase.resetIn).Format(time.RFC3339) || math.Abs(*v.Shortest.resetHours-12.9) > 0.001 {
			t.Fatalf("%s view: %+v", name, v)
		}
	}
	// StatusBand ranks by the same entry.
	policy, err := LoadPoolPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	used := 60.0
	windows := []StatusWindow{{Window: "7d", UsedPct: &used, ResetsAt: f.now.Add(120 * time.Hour).Format(time.RFC3339), Scope: "account"}}
	if got := StatusBand(policy, "codex", "spend", false, windows, f.now); got != "ranked" {
		t.Fatalf("band without = %s", got)
	}
	if got := StatusBand(policy, "codex", "spend", false, windows, f.now, &AnnouncedResetRef{ID: "ar-1", At: f.now.Add(time.Hour)}); got != "waste" {
		t.Fatalf("band with = %s", got)
	}
}

// Acceptance 7.
func TestAnnouncedResetUnreadableDocument(t *testing.T) {
	old := announcedResetTimeout
	announcedResetTimeout = 200 * time.Millisecond
	t.Cleanup(func() { announcedResetTimeout = old })
	for _, tt := range []struct {
		name    string
		prepare func(t *testing.T, f *annFixture)
		unread  bool
	}{
		{name: "missing", prepare: func(*testing.T, *annFixture) {}},
		{name: "HTTP 500", unread: true, prepare: func(_ *testing.T, f *annFixture) {
			f.hk.Handle(hkFails("GET "+announcedDocRoute, http.StatusInternalServerError, `{"error":"internal"}`))
		}},
		{name: "timeout", unread: true, prepare: func(t *testing.T, f *annFixture) {
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			f.hk.Handle(func(r hkRequest) (int, string, bool) {
				if r.Path == announcedDocRoute {
					<-release
					return http.StatusOK, `{}`, true
				}
				return 0, "", false
			})
		}},
		{name: "malformed", unread: true, prepare: func(_ *testing.T, f *annFixture) { f.hk.SetDoc(announcedResetDocKey, "{not json") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newAnnFixture(t, []string{"claude", "devin", "codex"}, announcedCase())
			tt.prepare(t, f)
			sel := f.selectNow(t)
			if got := rankedPools(sel); !slices.Equal(got, []string{"claude", "devin", "codex"}) || sel.chosen.row.Pool != "claude" {
				t.Fatalf("plan as today: %v chose %s", got, sel.chosen.row.Pool)
			}
			if got := slices.Contains(sel.degraded, announcedResetUnread); got != tt.unread {
				t.Fatalf("degraded = %v, want unread %t", sel.degraded, tt.unread)
			}
			if reads := f.docReads(); reads != 1 {
				t.Fatalf("one selection read the document %d times", reads)
			}
		})
	}
}

func TestAnnouncedResetReadCache(t *testing.T) {
	f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {codexBase}})
	ctx := context.Background()
	read := func(want int) {
		t.Helper()
		f.a.announcedResets(ctx)
		if got := f.docReads(); got != want {
			t.Fatalf("reads = %d, want %d", got, want)
		}
	}
	read(1)
	_ = f.a.Sleep(ctx, 59*time.Second)
	read(1)
	_ = f.a.Sleep(ctx, time.Second)
	read(2)
	// A plan keeps its one read however long it takes.
	plan, _ := f.a.withAnnouncedResets(ctx)
	f.a.announcedResets(plan)
	_ = f.a.Sleep(ctx, 2*time.Minute)
	f.a.announcedResets(plan)
	if got := f.docReads(); got != 2 {
		t.Fatalf("a plan read again: %d", got)
	}
	read(3)
}

// Acceptance 9, the selection record and `plan`.
func TestAnnouncedResetPlanAndRecord(t *testing.T) {
	f := newAnnFixture(t, []string{"devin", "codex"}, announcedCase())
	f.q.LaunchValue = Launch{Profile: "codex-luna", ModelID: "m", Effort: "high", Grade: "A", Gate: "default", Pool: "codex"}
	f.a.LoadRatio = func(context.Context) (float64, error) { return 0.2, nil }
	out := f.a.Out.(*bytes.Buffer)
	plan := func(args ...string) string {
		t.Helper()
		out.Reset()
		f.a.announced = nil
		reads := f.docReads()
		if err := f.a.planCmd(context.Background(), append([]string{"--grade", "A", "--t", "T1"}, args...)); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if got := f.docReads() - reads; got != 1 {
			t.Fatalf("one plan read the document %d times", got)
		}
		return out.String()
	}
	if text := plan() + plan("--json"); strings.Contains(text, "announced") {
		t.Fatalf("no document, no new word:\n%s", text)
	}
	f.setDoc(t, f.entry("codex", hoursD(12.9), codexBase))
	at := f.now.Add(hoursD(12.9)).UTC().Format(time.RFC3339)
	text := plan()
	chosenLine, _, _ := strings.Cut(text[strings.Index(text, "chosen host="):], "\n")
	if !strings.Contains(chosenLine, "seat=codex-luna@high") || !strings.HasSuffix(chosenLine, "announced_reset=ar-codex at="+at+" line_pct=1.0 pace=under") {
		t.Fatalf("text plan:\n%s", text)
	}
	var doc struct {
		Chosen    map[string]any `json:"chosen"`
		Selection struct {
			Chosen map[string]any `json:"chosen"`
		} `json:"selection"`
	}
	if err := json.Unmarshal([]byte(plan("--json")), &doc); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"id": "ar-codex", "at": at}
	for name, chosen := range map[string]map[string]any{"chosen": doc.Chosen, "selection.chosen": doc.Selection.Chosen} {
		got, _ := chosen["announced_reset"].(map[string]any)
		if got["id"] != want["id"] || got["at"] != want["at"] || got["line_pct"] != 1.0 || got["pace"] != "under" {
			t.Fatalf("%s: %v", name, chosen)
		}
	}
	if why, _ := doc.Selection.Chosen["why"].(string); !strings.Contains(why, "announced_reset=ar-codex") {
		t.Fatalf("why = %q", why)
	}
}

func TestAnnouncedResetStatus(t *testing.T) {
	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	const account = "0000000000000001"
	used, fell := 40.0, 2.0
	entry := AnnouncedResetEntry{ID: "ar-1", Pool: "codex", At: now.Add(12 * time.Hour), Source: "post", OperatorMessage: "A589", SetBy: "operator-desk", SetAt: now.Add(-time.Hour),
		Baselines: map[string]AnnouncedResetBaseline{"codex:" + account: {Window: "7d", ResetsAt: now.Add(100 * time.Hour), UsedPct: 40}}}
	windows := func(used *float64) []StatusWindow {
		return []StatusWindow{{Window: "7d", UsedPct: used, ResetsAt: now.Add(100 * time.Hour).Format(time.RFC3339), Scope: string(shared.KindAuto)}, {Window: "7d", UsedPct: used, ResetsAt: now.Add(100 * time.Hour).Format(time.RFC3339), Scope: "account"}}
	}
	status := AnnouncedResetStatusOf([]AnnouncedResetEntry{entry}, "codex", account, windows(&used), now)
	if status == nil || status.State != announcedStands || status.Standing() == nil || status.Source != "post" || status.OperatorMessage != "A589" || status.SetBy != "operator-desk" {
		t.Fatalf("standing: %+v", status)
	}
	status = AnnouncedResetStatusOf([]AnnouncedResetEntry{entry}, "codex", account, windows(&fell), now)
	if status == nil || status.State != announcedEnded || status.Standing() != nil || !strings.Contains(status.Why, "reset happened") {
		t.Fatalf("ended: %+v", status)
	}
	for name, got := range map[string]*AnnouncedResetStatus{
		"another account":   AnnouncedResetStatusOf([]AnnouncedResetEntry{entry}, "codex", "0000000000000002", windows(&used), now),
		"another pool":      AnnouncedResetStatusOf([]AnnouncedResetEntry{entry}, "claude", account, windows(&used), now),
		"48h after the set": AnnouncedResetStatusOf([]AnnouncedResetEntry{entry}, "codex", account, windows(&used), entry.SetAt.Add(48*time.Hour)),
	} {
		if got != nil {
			t.Fatalf("%s: %+v", name, got)
		}
	}
}

func TestAnnouncedResetLine(t *testing.T) {
	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	e := AnnouncedResetEntry{SetAt: now, At: now.Add(20 * time.Hour)}
	for _, tt := range []struct {
		name  string
		base  float64
		hours int
		want  float64
	}{
		{"before", 21, -1, 21}, {"start", 21, 0, 21}, {"half", 21, 10, 60},
		{"at", 21, 20, 99}, {"after", 21, 21, 99}, {"above", 99.5, 10, 99.5},
	} {
		if got := e.line(tt.base, now.Add(time.Duration(tt.hours)*time.Hour)); got != tt.want {
			t.Errorf("%s: got %g, want %g", tt.name, got, tt.want)
		}
	}
	e.At = e.SetAt
	if got := e.line(0, now); got != 99 {
		t.Errorf("zero interval: %g", got)
	}
}

func TestAnnouncedResetPace(t *testing.T) {
	for _, tt := range []struct {
		name  string
		used  float64
		ahead time.Duration
		want  string
		pace  string
	}{
		{"over", 75, 10 * time.Hour, "devin", "over"},
		{"under", 40, 10 * time.Hour, "codex", "under"},
		{"on line", 49.5, 10 * time.Hour, "codex", "under"},
		{"near reset", 90, time.Hour, "codex", "under"},
		{"near exhaustion", 97, time.Hour, "devin", "over"},
		{"grace", 97, -time.Hour, "codex", "under"},
		{"only candidate", 75, 10 * time.Hour, "codex", "over"},
		{"cutoff", 99, time.Hour, "devin", "over"},
		{"exhausted", 100, time.Hour, "devin", "over"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pools := []string{"codex", "devin"}
			if tt.name == "only candidate" {
				pools = []string{"codex"}
			}
			f := newAnnFixture(t, pools, map[string][]annBucket{"codex": {{"7d", tt.used, hoursD(156)}}, "devin": {{"7d", 10, hoursD(30)}}})
			e := f.entry("codex", tt.ahead, annBucket{"7d", 0, hoursD(156)})
			e.SetAt = e.At.Add(-20 * time.Hour)
			f.setDoc(t, e)
			sel := f.selectNow(t)
			row := candOutcome(sel.record(), "codex-luna", "high")
			if sel.chosen.row.Pool != tt.want {
				t.Fatalf("chosen %s: %v", sel.chosen.row.Pool, row)
			}
			if tt.used == 100 {
				if row["reason"] != "window_exhausted" {
					t.Fatalf("exhausted: %v", row)
				}
				return
			}
			mark, _ := row["announced_reset"].(map[string]any)
			if row["reason"] != nil || mark["pace"] != tt.pace || mark["line_pct"] != math.Round(e.line(0, f.now)*10)/10 {
				t.Fatalf("candidate: %v", row)
			}
			if tt.pace == "over" {
				if row["paced"] != true || row["waste_risk"] != false || row["tier"] != "ranked" || row["waste_urgency"].(float64) > 0 || row["long_projected_pct"] != e.overProjection(0, tt.used, f.now) {
					t.Fatalf("over: %v", row)
				}
			} else if row["waste_risk"] != true || row["tier"] != "waste" || row["long_projected_pct"] != tt.used {
				t.Fatalf("under: %v", row)
			}
			windows := []StatusWindow{{Window: "7d", UsedPct: &tt.used, Scope: "account", ResetsAt: f.now.Add(hoursD(156)).Format(time.RFC3339)}}
			status := AnnouncedResetStatusOf([]AnnouncedResetEntry{e}, "codex", strings.SplitN(f.keys["codex"], ":", 2)[1], windows, f.now)
			if got := StatusBand(sel.policy, "codex", "spend", false, windows, f.now, status.Standing()); got != row["tier"] {
				t.Fatalf("band %s: %v", got, row)
			}
		})
	}
}

func TestAnnouncedResetOverProjection(t *testing.T) {
	set := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	e := AnnouncedResetEntry{SetAt: set, At: set.Add(20 * time.Hour)}
	for _, tt := range []struct {
		name             string
		base, used, want float64
		after            time.Duration
	}{
		{"half way", 0, 75, 150, 10 * time.Hour},
		{"from a base", 20, 70, 120, 10 * time.Hour},
		{"just over the line", 0, 49.75, 100, 10 * time.Hour},
		{"too early", 0, 50, 100, 59 * time.Minute},
		{"before set", 0, 50, 100, -time.Hour},
		{"at the reset", 0, 99.5, 100, 20 * time.Hour},
	} {
		if got := e.overProjection(tt.base, tt.used, set.Add(tt.after)); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
	e.At = set
	if got := e.overProjection(0, 50, set); got != 100 {
		t.Errorf("empty span: %v", got)
	}
}

// Both pools are on pace to run out; the smaller overrun per hour to the reset
// is first, as for every ranked pool.
func TestAnnouncedResetOverRanksBehindSmallerOverrun(t *testing.T) {
	f := newAnnFixture(t, []string{"codex", "devin"}, map[string][]annBucket{"codex": {{"7d", 83, hoursD(156)}}, "devin": {{"7d", 51, hoursD(84)}}})
	e := f.entry("codex", 10*time.Hour, annBucket{"7d", 0, hoursD(156)})
	e.SetAt = e.At.Add(-20 * time.Hour)
	f.setDoc(t, e)
	sel := f.selectNow(t)
	if sel.chosen.row.Pool != "devin" {
		t.Fatalf("chosen %s: %v", sel.chosen.row.Pool, candOutcome(sel.record(), "codex-luna", "high"))
	}
}

func TestAnnouncedResetHeadroom(t *testing.T) {
	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	ref := &AnnouncedResetRef{At: now.Add(time.Hour), Window: "7d", Pace: "under"}
	used := 97.0
	week := accountBucket{Scope: "account", Window: "7d", UsedPct: &used, ResetsAt: now.Add(100 * time.Hour).Format(time.RFC3339)}
	short := accountBucket{Scope: "account", Window: "5h", UsedPct: &used, ResetsAt: now.Add(3 * time.Hour).Format(time.RFC3339)}
	policy, err := LoadPoolPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	for _, windows := range [][]accountBucket{{week}, {week, short}} {
		v := accountPoolView(windows, now, ref)
		fit := policy.headroomFor(v.Shortest, time.Hour, &burnRate{pctPerH: 10})
		if fit.fits != (len(windows) == 1) {
			t.Errorf("shortest %v: %+v", v.Shortest, fit)
		}
	}
}

func TestAnnouncedResetOverZeroMinimum(t *testing.T) {
	f := newAnnFixture(t, []string{"codex"}, map[string][]annBucket{"codex": {{"7d", 75, hoursD(156)}}})
	e := f.entry("codex", 10*time.Hour, annBucket{"7d", 0, hoursD(156)})
	e.SetAt = f.now.Add(-10 * time.Hour)
	f.setDoc(t, e)
	path := filepath.Join(t.TempDir(), "pool-order.json")
	policy := riskPolicy(`, "waste_risk": {"min_unused_pct": 0}`)
	if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
		t.Fatal(err)
	}
	f.a.Config.Local["pool_policy"] = path
	sel := f.selectNow(t)
	row := candOutcome(sel.record(), "codex-luna", "high")
	if sel.chosen.row.Pool != "codex" || row["waste_risk"] != false || row["paced"] != true {
		t.Fatalf("sole over-line pool: %v", row)
	}
}
