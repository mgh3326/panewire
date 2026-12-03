package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// dbHealthFixture is a hub on a SQLite inbox whose clock, database ping and
// lane-notice relay the test controls. The probe is driven by hand: no
// maintenance loop runs.
type dbHealthFixture struct {
	t       *testing.T
	h       *HubServer
	now     time.Time
	logs    *bytes.Buffer
	down    bool
	refuse  int // notice persists to refuse before the next one lands
	relays  int
	relayed []hubJobEventPayload
}

// dbDownErr is the shape of a driver failure: its text names the address,
// which the reduced cause must not carry.
var dbDownErr = &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("dial tcp 10.0.0.5:3306: connection refused")}

func newDBHealthFixture(t *testing.T) *dbHealthFixture {
	t.Helper()
	f := &dbHealthFixture{t: t, now: time.Date(2026, 12, 2, 19, 37, 58, 0, time.UTC), logs: &bytes.Buffer{}}
	h, err := NewHubServer(HubServerConfig{
		Tokens:         map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3"),
		Now:            func() time.Time { return f.now },
		Logger:         slog.New(slog.NewTextHandler(f.logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if h.dbHealth == nil {
		t.Fatal("a hub with a database store has no database health state")
	}
	h.dbHealth.ping = func(context.Context) error {
		if f.down {
			return dbDownErr
		}
		return nil
	}
	h.dbHealth.relay = func(_ context.Context, event hubJobEventPayload) relayLaneEventResult {
		f.relays++
		if f.refuse > 0 {
			f.refuse--
			return relayLaneEventResult{PersistFailed: true}
		}
		f.relayed = append(f.relayed, event)
		return relayLaneEventResult{Routed: true}
	}
	f.h = h
	return f
}

// after moves the clock by d and runs one probe at the new time.
func (f *dbHealthFixture) after(d time.Duration) {
	f.now = f.now.Add(d)
	f.h.probeDatabase(context.Background())
}

func (f *dbHealthFixture) state() hubDatabaseHealthBody {
	return f.h.databaseHealthSnapshot()
}

// The database failing is declared unavailable at the second failed probe,
// 30 s after the first, so well within two minutes; the one ERROR line names
// the state, the time it began and the reduced cause, and no raw error text.
func TestHubDatabaseUnavailableIsDeclaredWithinTwoMinutes(t *testing.T) {
	f := newDBHealthFixture(t)
	start := f.now
	f.down = true

	f.after(0)
	if got := f.state(); got.State != hubDatabaseStateOK {
		t.Fatalf("after one failed probe state = %+v, want ok: one failure is not an outage", got)
	}
	f.after(hubDatabaseProbeInterval)
	got := f.state()
	if got.State != hubDatabaseStateUnavailable {
		t.Fatalf("after two failed probes state = %+v, want unavailable", got)
	}
	if declared := f.now.Sub(start); declared > 2*time.Minute {
		t.Fatalf("declared %v after the first failure, want within 2m", declared)
	}
	if got.Since != start.Format(time.RFC3339) || got.Cause != "hub database probe failed (*net.OpError)" {
		t.Fatalf("state = %+v, want since %s and the reduced cause", got, start.Format(time.RFC3339))
	}
	if n := loopLedgerCountLines(f.logs, `level=ERROR msg="hub database unavailable"`); n != 1 {
		t.Fatalf("unavailable lines = %d, want exactly 1\n%s", n, f.logs.String())
	}
	if strings.Contains(f.logs.String(), "10.0.0.5") {
		t.Fatalf("the log names the server address:\n%s", f.logs.String())
	}
}

// While the outage lasts the hub logs at most one repeat every 15 minutes,
// however many probes fail: 120 failed probes over one hour make 4 repeats.
func TestHubDatabaseRepeatsAtMostEveryFifteenMinutes(t *testing.T) {
	f := newDBHealthFixture(t)
	f.down = true
	f.after(0)
	f.after(hubDatabaseProbeInterval)
	for i := 0; i < 120; i++ {
		f.after(hubDatabaseProbeInterval)
	}
	if n := loopLedgerCountLines(f.logs, `msg="hub database still unavailable"`); n != 4 {
		t.Fatalf("repeat lines = %d over 60 min of failed probes, want 4\n%s", n, f.logs.String())
	}
	if n := loopLedgerCountLines(f.logs, `msg="hub database unavailable"`); n != 1 {
		t.Fatalf("transition lines = %d, want 1", n)
	}
}

// Recovery logs one line with the duration and sends exactly one lane notice
// to the loops owner lane, naming since, until, duration and cause. Later good
// probes send nothing more.
func TestHubDatabaseRecoveryLogsOnceAndSendsOneNotice(t *testing.T) {
	f := newDBHealthFixture(t)
	start := f.now
	f.down = true
	f.after(0)
	f.after(hubDatabaseProbeInterval)

	f.down = false
	f.after(10*time.Minute + 30*time.Second)
	if got := f.state(); got.State != hubDatabaseStateOK {
		t.Fatalf("after a good probe state = %+v, want ok", got)
	}
	if n := loopLedgerCountLines(f.logs, `msg="hub database available again"`); n != 1 {
		t.Fatalf("recovery lines = %d, want 1\n%s", n, f.logs.String())
	}
	if len(f.relayed) != 1 {
		t.Fatalf("notices sent = %d, want 1", len(f.relayed))
	}
	notice := f.relayed[0]
	if notice.OwnerLane != f.h.loopsNoticeLane() {
		t.Fatalf("notice lane = %q, want %q", notice.OwnerLane, f.h.loopsNoticeLane())
	}
	for _, want := range []string{
		"since " + start.Format(time.RFC3339),
		"until " + f.now.Format(time.RFC3339),
		"(11m0s)",
		"hub database probe failed (*net.OpError)",
	} {
		if !strings.Contains(notice.Text, want) {
			t.Fatalf("notice %q lacks %q", notice.Text, want)
		}
	}
	f.after(hubDatabaseProbeInterval)
	f.after(hubDatabaseProbeInterval)
	if len(f.relayed) != 1 {
		t.Fatalf("notices after more good probes = %d, want still 1", len(f.relayed))
	}
}

// A recovery notice is owed until it persists. A refused persist is retried on
// the next good probe, and nothing is sent while the database is unavailable or
// failing. Each outage gets its own notice, so the second recovery adds one.
func TestHubDatabaseRecoveryNoticeIsRetriedNotDroppedAndNotSentWhileDown(t *testing.T) {
	f := newDBHealthFixture(t)
	start := f.now
	f.down = true
	f.after(0)
	f.after(hubDatabaseProbeInterval)

	f.down = false
	f.refuse = 1
	f.after(time.Minute)
	if len(f.relayed) != 0 || f.relays != 1 {
		t.Fatalf("refused persist: relays=%d landed=%d, want 1 and 0", f.relays, len(f.relayed))
	}

	// A failing probe is not yet an outage, and must not send the owed notice.
	f.down = true
	f.after(time.Minute)
	if f.relays != 1 {
		t.Fatalf("relays after one failed probe = %d, want still 1", f.relays)
	}
	f.after(time.Minute)
	if f.state().State != hubDatabaseStateUnavailable {
		t.Fatalf("state = %+v, want unavailable again", f.state())
	}
	if f.relays != 1 {
		t.Fatalf("relays while unavailable = %d, want still 1: a notice is not sent while the database is down", f.relays)
	}

	f.down = false
	f.after(time.Minute)
	// The first outage's notice was refused and is retried now; the second
	// outage's notice is sent after it.
	if len(f.relayed) != 2 || f.relays != 3 {
		t.Fatalf("on recovery: landed=%d relays=%d, want 2 and 3", len(f.relayed), f.relays)
	}
	if !strings.Contains(f.relayed[0].Text, "since "+start.Format(time.RFC3339)) {
		t.Fatalf("first notice %q is not the first outage", f.relayed[0].Text)
	}
	f.after(time.Minute)
	if f.relays != 3 || len(f.relayed) != 2 {
		t.Fatalf("a persisted notice was sent again: relays=%d landed=%d", f.relays, len(f.relayed))
	}
}

// GET /v1/health/database answers 200 {"state":"ok"} and 503 with since and
// cause during an outage. A real ping on the store answers ok.
func TestHubDatabaseHealthEndpoint(t *testing.T) {
	f := newDBHealthFixture(t)
	h := f.h
	serve := func() *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		h.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/health/database", nil))
		return recorder
	}

	if got := serve(); got.Code != http.StatusOK || got.Body.String() != "{\"state\":\"ok\"}\n" {
		t.Fatalf("ok: status %d body %q", got.Code, got.Body.String())
	}

	f.down = true
	f.after(0)
	f.after(hubDatabaseProbeInterval)
	got := serve()
	if got.Code != http.StatusServiceUnavailable {
		t.Fatalf("outage: status %d, want 503", got.Code)
	}
	var body hubDatabaseHealthBody
	if err := json.NewDecoder(got.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	want := hubDatabaseHealthBody{State: hubDatabaseStateUnavailable, Since: f.now.Add(-hubDatabaseProbeInterval).Format(time.RFC3339), Cause: "hub database probe failed (*net.OpError)"}
	if body != want {
		t.Fatalf("outage body = %+v, want %+v", body, want)
	}

	f.down = false
	f.after(time.Minute)
	if got := serve(); got.Code != http.StatusOK {
		t.Fatalf("after recovery: status %d, want 200", got.Code)
	}

	// The probe as the hub wires it: a real ping on the SQLite store.
	live := newDBHealthFixture(t)
	live.h.dbHealth.ping = live.h.inbox.store.db.PingContext
	live.h.probeDatabase(context.Background())
	if got := live.state(); got.State != hubDatabaseStateOK {
		t.Fatalf("a real ping on a working store: state = %+v", got)
	}
	if strings.Contains(live.logs.String(), "unavailable") {
		t.Fatalf("a working store logged an outage:\n%s", live.logs.String())
	}
}
