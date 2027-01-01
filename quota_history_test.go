package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	quotaTestClaude = "claude:0123456789abcdef"
	quotaTestCodex  = "codex:fedcba9876543210"
)

// A Wednesday, away from every week boundary.
var quotaTestStart = time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)

// quotaHistoryFixture is a hub on a fake clock over an in-memory hk: docs
// outlive the hub, so a second fixture over them is a restart.
type quotaHistoryFixture struct {
	t        *testing.T
	hub      *HubServer
	now      time.Time
	docs     map[string]string
	writes   []string
	events   []fleetEvent
	logs     strings.Builder
	readErr  error
	writeErr error
}

func newQuotaHistoryFixture(t *testing.T, now time.Time, docs map[string]string) *quotaHistoryFixture {
	t.Helper()
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANEWIRE_CONFIG", config)
	f := &quotaHistoryFixture{t: t, now: now, docs: docs}
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": "operator-token"},
		Now:    func() time.Time { return f.now },
		Logger: slog.New(slog.NewTextHandler(&f.logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	hub.fleetEvents = func(_ time.Time, ev fleetEvent) bool {
		f.events = append(f.events, ev)
		return true
	}
	hub.quotaHistoryRead = func(_ context.Context, key string) (string, bool, error) {
		if f.readErr != nil {
			return "", false, f.readErr
		}
		body, found := f.docs[key]
		return body, found, nil
	}
	hub.loopsDocPublish = func(_ context.Context, key, body string) error {
		if f.writeErr != nil {
			return f.writeErr
		}
		f.docs[key] = body
		f.writes = append(f.writes, key)
		return nil
	}
	f.hub = hub
	return f
}

// publish stores one host's reading of account, measured age ago, under a live
// publisher.
func (f *quotaHistoryFixture) publish(host, account string, age time.Duration, buckets ...FleetStateBucket) {
	pool, _, _ := strings.Cut(account, ":")
	measured := f.now.Add(-age)
	f.hub.stateStore().publish(FleetStateMessage{
		Host: host, Kind: fleetStateKindQuota, Key: account, MeasuredAt: measured, ReceivedAt: measured,
		Quota: &FleetStateQuota{AccountKey: account, Pool: pool, Buckets: buckets},
	}, 0)
	f.hub.stateStore().publish(FleetStateMessage{
		Host: host, Kind: fleetStateKindPublisher, ReceivedAt: f.now,
		Publisher: &FleetStatePublisher{Connected: true, LastSeen: f.now},
	}, 0)
}

// pass runs one tick at the fake clock and answers the events it emitted.
func (f *quotaHistoryFixture) pass() []fleetEvent {
	before := len(f.events)
	f.hub.quotaHistoryTick(context.Background())
	return f.events[before:]
}

func (f *quotaHistoryFixture) record() quotaHistoryRecord {
	f.t.Helper()
	var record quotaHistoryRecord
	if err := json.Unmarshal([]byte(f.docs[quotaHistoryDocKey]), &record); err != nil {
		f.t.Fatalf("record %q: %v", f.docs[quotaHistoryDocKey], err)
	}
	return record
}

func quotaEvents(events []fleetEvent, kind string) []fleetEvent {
	var out []fleetEvent
	for _, ev := range events {
		if ev.Kind == kind {
			out = append(out, ev)
		}
	}
	return out
}

func quotaTestBucket(window string, used float64, resets time.Time) FleetStateBucket {
	bucket := FleetStateBucket{Window: window, UsedPct: &used, Scope: "account"}
	if !resets.IsZero() {
		bucket.ResetsAt = resets.Format(time.RFC3339Nano)
	}
	return bucket
}

func TestQuotaHistoryReadingsPerAccountAndWindow(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	resets := f.now.Add(72 * time.Hour)
	f.publish("node-a", quotaTestClaude, 4*time.Minute, quotaTestBucket("5h", 10, resets), quotaTestBucket("7d", 20, resets))
	f.publish("node-b", quotaTestClaude, time.Minute, quotaTestBucket("5h", 11, resets), quotaTestBucket("7d", 21, resets),
		FleetStateBucket{Window: "7d", UsedPct: new(float64(99)), Scope: "model", Model: "big"})
	// No percentage, and a metering group, which is a window of its own.
	f.publish("node-a", quotaTestCodex, time.Minute, FleetStateBucket{Window: "7d", Scope: "account"},
		FleetStateBucket{Window: "7d", UsedPct: new(float64(5)), Scope: "group", Model: "gemini"})

	events := quotaEvents(f.pass(), "quota_reading")
	var got []string
	for _, ev := range events {
		encoded, err := json.Marshal(ev.Quota)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.Outcome+" "+ev.Reason+" "+string(encoded))
	}
	at := func(d time.Duration) string { return f.now.Add(d).Format(time.RFC3339) }
	want := []string{
		`ok claude {"pool":"claude","account":"claude:0123456789abcdef","window":"5h","used_pct":11,"resets_at":"` + at(72*time.Hour) + `","measured_at":"` + at(-time.Minute) + `"}`,
		`ok claude {"pool":"claude","account":"claude:0123456789abcdef","window":"7d","used_pct":21,"resets_at":"` + at(72*time.Hour) + `","measured_at":"` + at(-time.Minute) + `"}`,
		`ok codex {"pool":"codex","account":"codex:fedcba9876543210","window":"7d","measured_at":"` + at(-time.Minute) + `"}`,
		`ok codex {"pool":"codex","account":"codex:fedcba9876543210","window":"7d:gemini","used_pct":5,"measured_at":"` + at(-time.Minute) + `"}`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("events\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	f.now = f.now.Add(time.Minute)
	if again := f.pass(); len(again) != 0 {
		t.Fatalf("second tick of the hour emitted %+v", again)
	}

	// The next hour only claude is measured: codex, which the record knows,
	// gets one stale line with no numbers.
	f.now = quotaTestStart.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, time.Minute, quotaTestBucket("7d", 22, resets))
	events = quotaEvents(f.pass(), "quota_reading")
	if len(events) != 2 || events[0].Outcome != "ok" || events[1].Outcome != "stale" || events[1].Reason != "codex" {
		t.Fatalf("events = %+v, want claude ok then codex stale", events)
	}
	stale, err := json.Marshal(events[1].Quota)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"pool":"codex","account":"codex:fedcba9876543210"}`; string(stale) != want {
		t.Fatalf("stale quota = %s, want %s", stale, want)
	}
}

func TestQuotaResetCloseRule(t *testing.T) {
	type reading struct {
		used   float64
		resets time.Duration // from the start
	}
	const week = 7 * 24 * time.Hour
	first := quotaTestStart.Add(-time.Minute) // when the first reading is measured
	second := first.Add(time.Hour)
	for _, tc := range []struct {
		name     string
		window   string
		readings []reading
		closedAt time.Time // zero: no close
		early    bool
		used     float64
		age      time.Duration
	}{
		{name: "reset passed and use fell", window: "7d", readings: []reading{{70, 30 * time.Minute}, {1, 30*time.Minute + week}},
			closedAt: quotaTestStart.Add(30 * time.Minute), used: 70, age: 31 * time.Minute},
		{name: "reset passed without a fall", window: "7d", readings: []reading{{3, 30 * time.Minute}, {4, 30*time.Minute + week}},
			closedAt: quotaTestStart.Add(30 * time.Minute), used: 3, age: 31 * time.Minute},
		{name: "early reset", window: "7d", readings: []reading{{80, 72 * time.Hour}, {2, week + time.Hour}},
			closedAt: second, early: true, used: 80, age: time.Hour},
		{name: "idle window moves with nothing used", window: "7d", readings: []reading{{0, week}, {0, week + time.Hour}, {0, week + 2*time.Hour}}},
		{name: "reset time moves by minutes", window: "7d", readings: []reading{{40, 72 * time.Hour}, {40, 72*time.Hour + 3*time.Minute}}},
		{name: "a passed reset time that jitters", window: "7d", readings: []reading{{40, 30 * time.Minute}, {40, 30*time.Minute + time.Second}}},
		{name: "five-hour window reset", window: "5h", readings: []reading{{70, 30 * time.Minute}, {1, 5*time.Hour + 30*time.Minute}}},
		{name: "five-hour window early", window: "5h", readings: []reading{{80, 4 * time.Hour}, {2, 6 * time.Hour}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
			var events []fleetEvent
			for i, r := range tc.readings {
				f.now = quotaTestStart.Add(time.Duration(i) * time.Hour)
				f.publish("node-a", quotaTestClaude, time.Minute, quotaTestBucket(tc.window, r.used, quotaTestStart.Add(r.resets)))
				events = append(events, f.pass()...)
			}
			record := f.record()
			resets := quotaEvents(events, "quota_reset")
			if tc.closedAt.IsZero() {
				if len(resets) != 0 || len(record.Closed) != 0 {
					t.Fatalf("closed %+v, want none", record.Closed)
				}
				if tc.window == "5h" && len(record.Windows) != 0 {
					t.Fatalf("record holds a short window: %+v", record.Windows)
				}
				return
			}
			want := quotaClose{
				Pool: "claude", Account: quotaTestClaude, Window: "7d",
				ClosedAt: tc.closedAt, ResetsAt: quotaTestStart.Add(tc.readings[0].resets),
				UsedPct: &tc.used, UnusedPct: new(100 - tc.used),
				LastReadingAgeS: int64(tc.age / time.Second), Early: tc.early,
			}
			wantBody, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(record.Closed)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "["+string(wantBody)+"]" {
				t.Fatalf("closed %s, want [%s]", got, wantBody)
			}
			if len(resets) != 1 || resets[0].Outcome != "ok" || resets[0].Reason != "claude" {
				t.Fatalf("reset events = %+v, want one", resets)
			}
			q := resets[0].Quota
			if q.Window != "7d" || q.ClosedAt != quotaHistoryTime(want.ClosedAt) || q.ResetsAt != quotaHistoryTime(want.ResetsAt) ||
				*q.UsedPct != tc.used || *q.UnusedPct != 100-tc.used || *q.HoursAt100 != 0 || *q.LastReadingAgeS != want.LastReadingAgeS || *q.Early != tc.early {
				t.Fatalf("reset event quota = %+v", q)
			}
		})
	}
}

func TestQuotaResetHoursAt100(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	resets := quotaTestStart.Add(2*time.Hour + 30*time.Minute)
	for i, used := range []float64{90, 100, 100} {
		f.now = quotaTestStart.Add(time.Duration(i) * time.Hour)
		f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", used, resets))
		f.pass()
	}
	f.now = quotaTestStart.Add(3 * time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 0, resets.Add(7*24*time.Hour)))
	f.pass()
	// First read at 100 % at +1h, closed at +2h30m.
	if closed := f.record().Closed; len(closed) != 1 || closed[0].HoursAt100 != 1.5 || *closed[0].UnusedPct != 0 {
		t.Fatalf("closed = %+v, want 1.5 hours at 100", closed)
	}
}

// An account read freshly is not stale, even when the reading holds no window
// to record (a free-tier-only reading).
func TestQuotaHistoryFreshReadingWithoutAWindowIsNotStale(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 10, f.now.Add(72*time.Hour)))
	f.pass()
	f.now = quotaTestStart.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, 0)
	if events := f.pass(); len(quotaEvents(events, "quota_reading")) != 0 {
		t.Fatalf("events = %+v, want no reading and no stale line", events)
	}
}

// A provider that answers a passed or emptied window with no reset time must
// not lose the last reading before the close.
func TestQuotaResetKeepsLastReadingWithoutAResetTime(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	resets := quotaTestStart.Add(30 * time.Minute)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 60, resets))
	f.pass()
	f.now = quotaTestStart.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 0, time.Time{}))
	f.pass()
	f.now = quotaTestStart.Add(2 * time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 3, f.now.Add(7*24*time.Hour)))
	f.pass()
	if closed := f.record().Closed; len(closed) != 1 || *closed[0].UsedPct != 60 || !closed[0].ClosedAt.Equal(resets) {
		t.Fatalf("closed = %+v, want used 60 at %s", closed, resets)
	}
}

func TestQuotaHistoryRestartEmitsNothingTwice(t *testing.T) {
	docs := map[string]string{}
	f := newQuotaHistoryFixture(t, quotaTestStart, docs)
	soon, later := quotaTestStart.Add(30*time.Minute), quotaTestStart.Add(90*time.Minute)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 70, soon))
	f.publish("node-a", quotaTestCodex, 0, quotaTestBucket("7d", 50, later))
	f.pass()
	f.now = quotaTestStart.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 1, soon.Add(7*24*time.Hour)))
	f.publish("node-a", quotaTestCodex, 0, quotaTestBucket("7d", 55, later))
	f.pass()
	if got := len(quotaEvents(f.events, "quota_reset")); got != 1 {
		t.Fatalf("quota_reset events = %d, want 1", got)
	}
	if got := len(quotaEvents(f.events, "quota_week")); got != 1 {
		t.Fatalf("quota_week events = %d, want 1", got)
	}

	// A new hub in the same hour takes no second reading of it.
	g := newQuotaHistoryFixture(t, f.now.Add(5*time.Minute), docs)
	g.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 1, soon.Add(7*24*time.Hour)))
	if events := g.pass(); len(events) != 0 || len(g.writes) != 0 {
		t.Fatalf("restart within the hour: events %+v writes %v", events, g.writes)
	}

	// The next hour: claude's close is not repeated, and codex, last read
	// before the restart, closes.
	g.now = quotaTestStart.Add(2 * time.Hour)
	g.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 2, soon.Add(7*24*time.Hour)))
	g.publish("node-a", quotaTestCodex, 0, quotaTestBucket("7d", 0, later.Add(7*24*time.Hour)))
	events := g.pass()
	resets := quotaEvents(events, "quota_reset")
	if len(resets) != 1 || resets[0].Quota.Account != quotaTestCodex || *resets[0].Quota.UsedPct != 55 || resets[0].Quota.ClosedAt != quotaHistoryTime(later) {
		t.Fatalf("resets after restart = %+v, want codex used 55", resets)
	}
	if weeks := quotaEvents(events, "quota_week"); len(weeks) != 0 {
		t.Fatalf("restart emitted %+v", weeks)
	}
	if closed := g.record().Closed; len(closed) != 2 {
		t.Fatalf("closed = %+v, want two", closed)
	}
}

func TestQuotaHistoryUnreadableRecordIsNeverOverwritten(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		readErr    error
	}{
		{name: "read fails", body: `{"v":1}`, readErr: errors.New("hk unreachable")},
		{name: "broken JSON", body: `{"v":1,`},
		{name: "unknown version", body: `{"v":2,"windows":[]}`},
		{name: "not a record", body: `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{quotaHistoryDocKey: tc.body})
			f.readErr = tc.readErr
			for i := range 3 {
				f.now = quotaTestStart.Add(time.Duration(i) * time.Hour)
				f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 10, f.now.Add(time.Hour)))
				events := f.pass()
				if len(events) != 1 || events[0].Kind != "quota_reading" || events[0].Outcome != "ok" {
					t.Fatalf("pass %d events = %+v, want the reading only", i, events)
				}
			}
			if len(f.writes) != 0 || f.docs[quotaHistoryDocKey] != tc.body {
				t.Fatalf("writes = %v, record = %q", f.writes, f.docs[quotaHistoryDocKey])
			}
			if got := strings.Count(f.logs.String(), "quota reset record not read"); got != 1 {
				t.Fatalf("warned %d times, want once:\n%s", got, f.logs.String())
			}
		})
	}
}

// The read is tried again at the next pass, and what it finds is honoured.
func TestQuotaHistoryReadRecovers(t *testing.T) {
	docs := map[string]string{}
	f := newQuotaHistoryFixture(t, quotaTestStart, docs)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 70, quotaTestStart.Add(30*time.Minute)))
	f.pass()
	g := newQuotaHistoryFixture(t, quotaTestStart.Add(time.Hour), docs)
	g.readErr = errors.New("hk unreachable")
	g.pass()
	g.readErr = nil
	g.now = quotaTestStart.Add(2 * time.Hour)
	g.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 1, g.now.Add(7*24*time.Hour)))
	if resets := quotaEvents(g.pass(), "quota_reset"); len(resets) != 1 || *resets[0].Quota.UsedPct != 70 {
		t.Fatalf("resets = %+v, want one with used 70", resets)
	}
}

func TestQuotaResetWriteFailureRecordsOnce(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	resets := quotaTestStart.Add(30 * time.Minute)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 70, resets))
	f.pass()
	stored := maps.Clone(f.docs)

	f.writeErr = errors.New("hk refused")
	f.now = quotaTestStart.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 1, resets.Add(7*24*time.Hour)))
	if got := quotaEvents(f.pass(), "quota_reset"); len(got) != 0 {
		t.Fatalf("emitted %+v for an unrecorded close", got)
	}
	if !maps.Equal(stored, f.docs) {
		t.Fatalf("docs changed under a failed write: %v", f.docs)
	}

	f.writeErr = nil
	f.now = quotaTestStart.Add(2 * time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 2, resets.Add(7*24*time.Hour)))
	if got := quotaEvents(f.pass(), "quota_reset"); len(got) != 1 || got[0].Quota.ClosedAt != quotaHistoryTime(resets) {
		t.Fatalf("resets after the write recovered = %+v, want one", got)
	}
	f.now = quotaTestStart.Add(3 * time.Hour)
	if got := quotaEvents(f.pass(), "quota_reset"); len(got) != 0 {
		t.Fatalf("emitted the close twice: %+v", got)
	}
	if closed := f.record().Closed; len(closed) != 1 {
		t.Fatalf("closed = %+v, want one", closed)
	}
}

// The hub runs in UTC; the week turns at Monday 00:00 in Seoul, Sunday 15:00
// UTC.
func TestQuotaHistoryWeekInSeoul(t *testing.T) {
	sunday := time.Date(2027, 1, 10, 13, 0, 0, 0, time.UTC) // Sun 22:00 KST, 2027-W01
	f := newQuotaHistoryFixture(t, sunday, map[string]string{})
	resets := sunday.Add(30 * time.Minute)
	publish := func(claude, codex float64, claudeResets, codexResets time.Time) {
		f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", claude, claudeResets))
		f.publish("node-a", quotaTestCodex, 0, quotaTestBucket("7d", codex, codexResets))
	}
	publish(88, 60, resets, resets)
	f.pass()
	f.now = sunday.Add(time.Hour) // Sun 23:00 KST
	publish(0, 0, resets.Add(7*24*time.Hour), resets.Add(7*24*time.Hour))
	f.pass()
	if _, written := f.docs[quotaWeekDocPrefix+"2027-W01"]; written {
		t.Fatal("the running week was summarised on Sunday")
	}

	f.now = sunday.Add(2 * time.Hour) // Mon 00:00 KST, 2027-W02
	events := quotaEvents(f.pass(), "quota_week")
	if len(events) != 1 || events[0].Reason != "2027-W01" || events[0].Detail != "claude 7d unused 12% (1 reset), codex 7d unused 40% (1 reset)" {
		t.Fatalf("week events = %+v", events)
	}
	var doc quotaWeekDoc
	if err := json.Unmarshal([]byte(f.docs[quotaWeekDocPrefix+"2027-W01"]), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Rows) != 2 || doc.Rows[0].Account != quotaTestClaude || *doc.Rows[0].UnusedPct != 12 || doc.Rows[0].Resets != 1 ||
		len(doc.Pools) != 2 || *doc.Pools[1].UnusedPct != 40 {
		t.Fatalf("week doc = %+v", doc)
	}
	f.now = sunday.Add(3 * time.Hour)
	if got := quotaEvents(f.pass(), "quota_week"); len(got) != 0 {
		t.Fatalf("second summary of one week: %+v", got)
	}

	// A week with no close is written with an empty list.
	f.now = sunday.Add(7*24*time.Hour + 2*time.Hour) // Mon 00:00 KST, 2027-W03
	events = quotaEvents(f.pass(), "quota_week")
	if len(events) != 1 || events[0].Reason != "2027-W02" || events[0].Detail != "no resets" {
		t.Fatalf("empty week events = %+v", events)
	}
	if body := f.docs[quotaWeekDocPrefix+"2027-W02"]; !strings.Contains(body, `"rows":[]`) {
		t.Fatalf("empty week doc = %s", body)
	}
}

func TestQuotaHistoryWeekWriteFailureEmitsOnce(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	f.writeErr = errors.New("hk refused")
	if got := f.pass(); len(got) != 0 {
		t.Fatalf("emitted %+v with nothing written", got)
	}
	f.writeErr = nil
	for i, want := range []int{1, 0} {
		f.now = quotaTestStart.Add(time.Duration(i+1) * time.Hour)
		if got := quotaEvents(f.pass(), "quota_week"); len(got) != want {
			t.Fatalf("pass %d quota_week = %+v, want %d", i, got, want)
		}
	}
}

// The event reaches the fleet event log with its quota object.
func TestQuotaHistoryFleetEventLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events", fleetEventFileName)
	reading := quotaHistoryReading{Pool: "claude", Account: quotaTestClaude, Window: "7d", UsedPct: new(float64(12)), MeasuredAt: quotaTestStart}
	if !appendFleetEvent(path, fleetEventMaxBytes, reading.event()) {
		t.Fatal("event not written")
	}
	line, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := `"quota":{"pool":"claude","account":"claude:0123456789abcdef","window":"7d","used_pct":12,"measured_at":"2027-01-06T10:00:00Z"}`
	if !strings.Contains(string(line), want) {
		t.Fatalf("line = %s, want %s", line, want)
	}
}

// A window that reset just before the boundary is often read only after the
// week was written: its row still lands in that week, with no second event.
func TestQuotaHistoryLateCloseRewritesItsWeek(t *testing.T) {
	monday := time.Date(2027, 1, 10, 15, 0, 0, 0, time.UTC) // Mon 00:00 KST
	f := newQuotaHistoryFixture(t, monday.Add(-time.Hour), map[string]string{})
	resets := monday.Add(-10 * time.Minute)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 30, resets))
	f.pass()
	f.now = monday
	f.pass()
	f.now = monday.Add(time.Hour)
	f.publish("node-a", quotaTestClaude, 0, quotaTestBucket("7d", 0, resets.Add(7*24*time.Hour)))
	if got := quotaEvents(f.pass(), "quota_week"); len(got) != 0 {
		t.Fatalf("second quota_week: %+v", got)
	}
	if body := f.docs[quotaWeekDocPrefix+"2027-W01"]; !strings.Contains(body, `"unused_pct":70`) {
		t.Fatalf("week doc = %s", body)
	}
}

func TestQuotaHistoryWeekDetailBounded(t *testing.T) {
	var doc quotaWeekDoc
	for range 100 {
		doc.Pools = append(doc.Pools, quotaWeekPool{Pool: "commandcode", Window: "7d", quotaWeekTotal: quotaWeekTotal{Resets: 2}})
	}
	detail := doc.detail()
	if len(detail) > fleetEventMaxDetail || !strings.Contains(detail, "unused unknown (2 resets)") || !strings.HasSuffix(detail, " more") {
		t.Fatalf("detail (%d bytes) = %s", len(detail), detail)
	}
}

func TestQuotaResetRetention(t *testing.T) {
	record := &quotaHistoryRecord{}
	record.Closed = append(record.Closed, quotaClose{ClosedAt: quotaTestStart.AddDate(0, 0, -401)})
	for i := range quotaHistoryMaxClosed + 5 {
		record.Closed = append(record.Closed, quotaClose{ClosedAt: quotaTestStart.Add(-time.Duration(i) * time.Minute)})
	}
	record.prune(quotaTestStart)
	if len(record.Closed) != quotaHistoryMaxClosed || !record.Closed[0].ClosedAt.Equal(quotaTestStart.Add(-999*time.Minute)) ||
		!record.Closed[999].ClosedAt.Equal(quotaTestStart) {
		t.Fatalf("kept %d, first %s", len(record.Closed), record.Closed[0].ClosedAt)
	}
}

func TestQuotaHistoryLoopPanicLeavesFleetStatus(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	f.hub.quotaHistoryRead = func(context.Context, string) (string, bool, error) { panic("boom") }
	f.pass()
	if !strings.Contains(f.logs.String(), "quota history pass panicked") {
		t.Fatalf("logs = %s", f.logs.String())
	}
	written := 0
	f.hub.fleetStatusPublish = func(context.Context, string) error { written++; return nil }
	f.hub.publishFleetStatus(context.Background())
	if written != 1 {
		t.Fatalf("fleet status writes = %d, want 1", written)
	}
}

func TestQuotaHistoryLoopRegistration(t *testing.T) {
	f := newQuotaHistoryFixture(t, quotaTestStart, map[string]string{})
	if !slices.Contains(loopMechanisms, loopQuotaHistory) || loopKindOf(loopQuotaHistory) != loopKindScan {
		t.Fatal("quota_history is not a registered scan loop")
	}
	if got := f.hub.loopInterval(loopQuotaHistory); got != 0 {
		t.Fatalf("interval of a hub without quota history = %s, want 0", got)
	}
	// Off, the loop returns at once; on, it ends with its context.
	f.hub.runQuotaHistory(context.Background())
	f.hub.quotaHistoryOn = true
	if got := f.hub.loopInterval(loopQuotaHistory); got != quotaHistoryTickEvery {
		t.Fatalf("interval = %s", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.hub.runQuotaHistory(ctx)
}
