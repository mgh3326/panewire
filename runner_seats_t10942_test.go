package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The CI runner seat dry run (hk 10942, docs/runner-seats.md).

// rsTwoRunners is one label served by a runner on each of two machines.
const rsTwoRunners = `{"v":1,"mode":"dry-run","repositories":[{"repository":"owner/name","never_touch":["runner-x"],"runners":[
 {"runner":"runner-a","machine":"node-a","labels":["checks"]},
 {"runner":"runner-b","machine":"node-b","labels":["checks"]}]}]}`

const rsDocPrefix = "ops/runner-seats/owner--name/"

func rsFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "runner-seats.json")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func rsParse(t *testing.T, contents string) *runnerSeatSettings {
	t.Helper()
	settings, err := parseRunnerSeatSettings([]byte(contents))
	if err != nil {
		t.Fatal(err)
	}
	return settings
}

// rsStore is the hk documents a test hub reads and writes.
type rsStore struct {
	mu       sync.Mutex
	docs     map[string]string
	reads    []string
	writes   []string
	readErr  error
	writeErr error
}

func (s *rsStore) attach(h *HubServer) {
	h.runnerSeatDocRead = func(_ context.Context, key string) (string, bool, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.reads = append(s.reads, key)
		if s.readErr != nil {
			return "", false, s.readErr
		}
		body, found := s.docs[key]
		return body, found, nil
	}
	h.loopsDocPublish = func(_ context.Context, key, body string) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !strings.HasPrefix(key, runnerSeatDocPrefix) {
			return nil
		}
		s.writes = append(s.writes, key)
		if s.writeErr != nil {
			return s.writeErr
		}
		s.docs[key] = body
		return nil
	}
}

func (s *rsStore) fail(read, write error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readErr, s.writeErr = read, write
}

// taken answers the keys read and written since the last call.
func (s *rsStore) taken() (reads, writes []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reads, writes, s.reads, s.writes = s.reads, s.writes, nil, nil
	return reads, writes
}

func (s *rsStore) body(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.docs[key]
}

func (s *rsStore) record(t *testing.T, date string) runnerSeatRecord {
	t.Helper()
	var record runnerSeatRecord
	if err := json.Unmarshal([]byte(s.body(rsDocPrefix+date)), &record); err != nil {
		t.Fatalf("record for %s: %v", date, err)
	}
	return record
}

// rsBeat is a heartbeat's three figure objects; an empty one is left out.
type rsBeat struct{ load, memory, disk string }

// rsHost is a 4-core host with no swap used and 100 GiB free.
func rsHost(load5 float64) rsBeat {
	return rsBeat{
		load:   fmt.Sprintf(`"host_load":{"load5":%v,"swap_used_gb":0,"worker_procs":0,"ncpu":4}`, load5),
		memory: `"host_memory":{"free_pct":50,"source":"proc_meminfo","swap_used_mb":0,"swap_total_mb":100}`,
		disk:   fmt.Sprintf(`"host_disk":{"free_bytes":%d,"total_bytes":%d}`, 100*hostDiskGiB, 500*hostDiskGiB),
	}
}

var (
	rsCalm = rsHost(2)  // 0.5 per core
	rsHot  = rsHost(16) // 4 per core
)

type rsFixture struct {
	h      *HubServer
	store  *rsStore
	logs   *syncBuffer
	now    time.Time
	agents map[string]*hubAgent
}

func newRSFixture(t *testing.T, settings string, store *rsStore, start time.Time) *rsFixture {
	t.Helper()
	if store == nil {
		store = &rsStore{}
	}
	if store.docs == nil {
		store.docs = map[string]string{}
	}
	f := &rsFixture{store: store, logs: &syncBuffer{}, now: start, agents: map[string]*hubAgent{}}
	h, err := NewHubServer(HubServerConfig{
		Tokens:            map[string]string{"operator": t14OperatorToken, "node-a": "node-token-a", "node-b": "node-token-b"},
		CIRunnerSeatsPath: rsFile(t, settings),
		Now:               func() time.Time { return f.now },
		Logger:            slog.New(slog.NewTextHandler(f.logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if h.runnerSeats == nil {
		t.Fatalf("the feature is off: %s", f.logs.String())
	}
	store.attach(h)
	f.h = h
	return f
}

var rsStart = time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

func (f *rsFixture) beat(machine string, beat rsBeat) {
	if f.agents[machine] == nil {
		f.agents[machine] = &hubAgent{}
		f.h.connect(machine, "test", "fixture", f.agents[machine], true)
	}
	payload := `{"status":"alive"`
	for _, part := range []string{beat.load, beat.memory, beat.disk} {
		if part != "" {
			payload += "," + part
		}
	}
	f.h.handleAgentMessage(machine, "fixture", f.agents[machine], []byte(`{"type":"event","kind":"heartbeat","payload":`+payload+`}}`))
}

// tick runs a due pass at the current time and waits for its writes.
func (f *rsFixture) tick(t *testing.T) {
	t.Helper()
	f.h.tickRunnerSeats(t.Context())
	f.settle(t)
}

func (f *rsFixture) settle(t *testing.T) {
	t.Helper()
	st := f.h.runnerSeats
	eventually(t, 10*time.Second, "the record writes to end", func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		for _, record := range st.repositories {
			if record.day != nil && record.day.writing || slices.ContainsFunc(record.ended, func(day *runnerSeatDay) bool { return day.writing }) {
				return false
			}
		}
		return true
	})
}

// pass moves the clock a minute, sends one heartbeat per machine and ticks.
func (f *rsFixture) pass(t *testing.T, a, b rsBeat) {
	t.Helper()
	f.now = f.now.Add(time.Minute)
	f.beat("node-a", a)
	f.beat("node-b", b)
	f.tick(t)
}

func (f *rsFixture) open(runner string) bool {
	return f.h.runnerSeats.seats[runnerSeatKey{"owner/name", runner, "checks"}].open
}

func (f *rsFixture) reason(runner string) string {
	return f.h.runnerSeats.seats[runnerSeatKey{"owner/name", runner, "checks"}].reason
}

func TestRunnerSeatsSettingsDefaultsAndOverrides(t *testing.T) {
	settings, err := loadRunnerSeatSettings(rsFile(t, `{"v":1,"mode":"dry-run","repositories":[
	 {"repository":"owner/name","never_touch":["runner-x"],"runners":[
	  {"runner":"runner-a","machine":"node-a","labels":["checks","pure"],"limits":{"open_swap_pct_at_most":100}},
	  {"runner":"runner-b","machine":"node-a","labels":["checks"],"limits":{"close_load_per_core_above":1,"close_swap_pct_above":2,"close_swap_load_per_core_above":3,"close_free_disk_gib_below":4,"open_load_per_core_below":5,"open_swap_pct_at_most":6,"open_free_disk_gib_above":0}}]},
	 {"repository":"owner/other","runners":[{"runner":"runner-a","machine":"node-b","labels":["checks"]}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := defaultRunnerSeatLimits()
	if want != (runnerSeatLimits{closeLoad: 3, closeSwap: 90, closeSwapLoad: 1.5, closeDisk: 15, openLoad: 1.5, openSwap: 90, openDisk: 20}) {
		t.Fatalf("defaults=%+v", want)
	}
	if len(settings.repositories) != 2 || settings.repositories[0].name != "owner/name" || len(settings.repositories[0].runners) != 2 {
		t.Fatalf("settings=%+v", settings)
	}
	first, second := settings.repositories[0].runners[0], settings.repositories[0].runners[1]
	want.openSwap = 100
	if first.runner != "runner-a" || first.machine != "node-a" || !slices.Equal(first.labels, []string{"checks", "pure"}) || first.limits != want {
		t.Fatalf("runner-a=%+v", first)
	}
	if second.limits != (runnerSeatLimits{closeLoad: 1, closeSwap: 2, closeSwapLoad: 3, closeDisk: 4, openLoad: 5, openSwap: 6}) {
		t.Fatalf("runner-b limits=%+v", second.limits)
	}
}

func TestRunnerSeatsSettingsRefusals(t *testing.T) {
	const runner = `{"runner":"runner-a","machine":"node-a","labels":["checks"]}`
	file := func(repositories string) string {
		return `{"v":1,"mode":"dry-run","repositories":[` + repositories + `]}`
	}
	repository := func(runners string) string { return `{"repository":"owner/name","runners":[` + runners + `]}` }
	limits := func(body string) string {
		return file(repository(`{"runner":"runner-a","machine":"node-a","labels":["checks"],"limits":` + body + `}`))
	}
	for _, tc := range []struct{ name, contents, fault string }{
		{"not JSON", `{"v":1`, "not JSON"},
		{"trailing data", file(repository(runner)) + `{}`, "not JSON"},
		{"not an object", `[]`, "not an object"},
		{"null", `null`, "not an object"},
		{"unknown top key", `{"v":1,"mode":"dry-run","repositories":[],"extra":1}`, `unknown key "extra"`},
		{"other letter case", `{"V":1,"mode":"dry-run","repositories":[]}`, `unknown key "V"`},
		{"unknown repository key", file(`{"repository":"owner/name","runners":[` + runner + `],"extra":1}`), `unknown key "extra"`},
		{"unknown runner key", file(repository(`{"runner":"runner-a","machine":"node-a","labels":["checks"],"extra":1}`)), `unknown key "extra"`},
		{"unknown limit key", limits(`{"extra":1}`), `unknown key "extra"`},
		{"no v", `{"mode":"dry-run","repositories":[]}`, "v is not 1"},
		{"v 2", `{"v":2,"mode":"dry-run","repositories":[]}`, "v is not 1"},
		{"v a string", `{"v":"1","mode":"dry-run","repositories":[]}`, "v is not 1"},
		{"no mode", `{"v":1,"repositories":[]}`, "mode is not"},
		{"another mode", `{"v":1,"mode":"write","repositories":[]}`, "mode is not"},
		{"no repositories", `{"v":1,"mode":"dry-run"}`, "repositories is not a list"},
		{"repository without owner", file(`{"repository":"name","runners":[` + runner + `]}`), "is not owner/name"},
		{"repository with a path", file(`{"repository":"a/b/c","runners":[` + runner + `]}`), "is not owner/name"},
		{"repository with no name", file(`{"repository":"owner/","runners":[` + runner + `]}`), "is not owner/name"},
		{"repository dot name", file(`{"repository":"owner/..","runners":[` + runner + `]}`), "is not owner/name"},
		{"repository twice", file(repository(runner) + `,` + repository(runner)), "listed twice"},
		{"repository twice in another case", file(repository(runner) + `,{"repository":"Owner/Name","runners":[` + runner + `]}`), "listed twice"},
		{"two repositories with one record", file(`{"repository":"a--b/c","runners":[` + runner + `]},{"repository":"a/b--c","runners":[` + runner + `]}`), "listed twice"},
		{"runner twice", file(repository(runner + `,` + runner)), `runner "runner-a" is listed twice`},
		{"runner also never touched", file(`{"repository":"owner/name","never_touch":["runner-a"],"runners":[` + runner + `]}`), "also in never_touch"},
		{"never_touch empty name", file(`{"repository":"owner/name","never_touch":[""],"runners":[` + runner + `]}`), "empty runner"},
		{"empty runner list", file(repository(``)), "runners is empty"},
		{"empty runner name", file(repository(`{"runner":"","machine":"node-a","labels":["checks"]}`)), "runner is empty"},
		{"empty machine", file(repository(`{"runner":"runner-a","machine":"","labels":["checks"]}`)), "machine is empty"},
		{"no machine", file(repository(`{"runner":"runner-a","labels":["checks"]}`)), "machine is empty"},
		{"empty label list", file(repository(`{"runner":"runner-a","machine":"node-a","labels":[]}`)), "labels is empty"},
		{"empty label", file(repository(`{"runner":"runner-a","machine":"node-a","labels":[""]}`)), "empty label"},
		{"repeated label", file(repository(`{"runner":"runner-a","machine":"node-a","labels":["checks","checks"]}`)), `label "checks" is repeated`},
		{"limits null", limits(`null`), "not an object"},
		{"negative limit", limits(`{"close_swap_pct_above":-1}`), "close_swap_pct_above is negative"},
		{"infinite limit", limits(`{"close_swap_pct_above":1e999}`), "not a finite number"},
		{"null limit", limits(`{"close_swap_pct_above":null}`), "not a finite number"},
		{"text limit", limits(`{"close_swap_pct_above":"90"}`), "not a finite number"},
	} {
		settings, err := parseRunnerSeatSettings([]byte(tc.contents))
		if err == nil || settings != nil || !strings.Contains(err.Error(), tc.fault) {
			t.Errorf("%s: settings=%v err=%v; want a refusal naming %q", tc.name, settings, err, tc.fault)
		}
	}
}

func TestRunnerSeatsRefusedFileLeavesTheFeatureOff(t *testing.T) {
	root := t.TempDir()
	for name, path := range map[string]string{
		"refused":   rsFile(t, `{"v":2}`),
		"missing":   filepath.Join(root, "absent.json"),
		"directory": root,
		"too big":   rsFile(t, strings.Repeat(" ", runnerSeatSettingsMaxBytes+1)),
	} {
		logs := &syncBuffer{}
		h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken}, CIRunnerSeatsPath: path, Logger: slog.New(slog.NewTextHandler(logs, nil))})
		if err != nil {
			t.Fatalf("%s: the hub did not start: %v", name, err)
		}
		t.Cleanup(func() { _ = h.Close() })
		if h.runnerSeats != nil {
			t.Errorf("%s: the feature is on", name)
		}
		if got := logs.lines("level=ERROR"); len(got) != 1 || !strings.Contains(got[0], "ci runner seats are off") {
			t.Errorf("%s: errors=%q, want one", name, got)
		}
		response := httptest.NewRecorder()
		h.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if response.Code != http.StatusOK {
			t.Errorf("%s: healthz=%d", name, response.Code)
		}
	}
}

func rsAuth(t *testing.T) string {
	t.Helper()
	auth := filepath.Join(t.TempDir(), "hub-auth.env")
	if err := os.WriteFile(auth, []byte("HUB_TOKEN_"+hubOperatorMachineID+"="+controlPlaneOperatorToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return auth
}

func TestRunnerSeatsWithoutTheFlagNothingRuns(t *testing.T) {
	for name, args := range map[string][]string{"absent": nil, "empty": {"--ci-runner-seats", ""}} {
		logs := &syncBuffer{}
		hub, _, code, err := newHubServerForCLI(append([]string{"--hub-auth", rsAuth(t), "--inbox-store", filepath.Join(t.TempDir(), "inbox.sqlite3")}, args...), slog.New(slog.NewTextHandler(logs, nil)))
		if err != nil || code != ExitOK {
			t.Fatalf("%s: code=%d err=%v", name, code, err)
		}
		t.Cleanup(func() { _ = hub.Close() })
		store := &rsStore{docs: map[string]string{}}
		store.attach(hub)
		// Neither waits for the context: with the feature off the loop returns.
		hub.runRunnerSeats(context.Background())
		hub.tickRunnerSeats(t.Context())
		if reads, writes := store.taken(); hub.runnerSeats != nil || len(reads)+len(writes) != 0 {
			t.Fatalf("%s: reads=%v writes=%v", name, reads, writes)
		}
		if got := logs.lines("ci runner seat"); len(got) != 0 {
			t.Fatalf("%s: logged %q", name, got)
		}
	}
}

// The flag reaches a running hub: its maintenance loop reads, decides and
// writes the record.
func TestRunnerSeatsRunUnderTheHubFromTheFlag(t *testing.T) {
	hub, _, code, err := newHubServerForCLI([]string{"--hub-auth", rsAuth(t), "--inbox-store", filepath.Join(t.TempDir(), "inbox.sqlite3"),
		"--fleet-status-interval", "0", "--ci-runner-seats", rsFile(t, rsTwoRunners)}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || code != ExitOK {
		t.Fatalf("code=%d err=%v", code, err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	store := &rsStore{docs: map[string]string{}}
	store.attach(hub)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); hub.RunMaintenance(ctx) }()
	defer func() { cancel(); <-done }()
	var body string
	eventually(t, 10*time.Second, "a record write", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		for key, stored := range store.docs {
			if strings.HasPrefix(key, rsDocPrefix) {
				body = stored
			}
		}
		return body != ""
	})
	if !strings.Contains(body, `"mode":"dry-run"`) || !strings.Contains(body, `"runner":"runner-b","machine":"node-b","label":"checks","open":true`) {
		t.Fatalf("record=%s", body)
	}
}

func TestRunnerSeatsTableAndLimits(t *testing.T) {
	under := func(v float64) float64 { return math.Nextafter(v, math.Inf(-1)) }
	over := func(v float64) float64 { return math.Nextafter(v, math.Inf(1)) }
	f := func(load, swap, disk float64) runnerSeatFigures {
		return runnerSeatFigures{LoadPerCore: load, SwapPct: swap, FreeDiskGiB: disk}
	}
	const keep, closeSeat, openSeat = runnerSeatKeep, runnerSeatClose, runnerSeatOpen
	for _, tc := range []struct {
		name    string
		open    bool
		figures runnerSeatFigures
		answer  runnerSeatAnswer
		reason  string
	}{
		{"close load under", true, f(under(3), 0, 100), keep, "keep"},
		{"close load at", true, f(3, 0, 100), keep, "keep"},
		{"close load over", true, f(over(3), 0, 100), closeSeat, "load"},
		{"close swap under", true, f(2, under(90), 100), keep, "keep"},
		{"close swap at", true, f(2, 90, 100), keep, "keep"},
		{"close swap over", true, f(2, over(90), 100), closeSeat, "swap"},
		{"close swap load under", true, f(under(1.5), 95, 100), keep, "keep"},
		{"close swap load at", true, f(1.5, 95, 100), keep, "keep"},
		{"close swap load over", true, f(over(1.5), 95, 100), closeSeat, "swap"},
		{"close disk under", true, f(1, 0, under(15)), closeSeat, "disk"},
		{"close disk at", true, f(1, 0, 15), keep, "keep"},
		{"close disk over", true, f(1, 0, over(15)), keep, "keep"},
		{"every close condition", true, f(4, 95, 1), closeSeat, "load,swap,disk"},
		{"an open seat never opens", true, f(0, 0, 100), keep, "keep"},
		{"open load under", false, f(under(1.5), 0, 100), openSeat, "recovered"},
		{"open load at", false, f(1.5, 0, 100), keep, "keep"},
		{"open load over", false, f(over(1.5), 0, 100), keep, "keep"},
		{"open swap under", false, f(1, under(90), 100), openSeat, "recovered"},
		{"open swap at", false, f(1, 90, 100), openSeat, "recovered"},
		{"open swap over", false, f(1, over(90), 100), keep, "keep"},
		{"open disk under", false, f(1, 0, under(20)), keep, "keep"},
		{"open disk at", false, f(1, 0, 20), keep, "keep"},
		{"open disk over", false, f(1, 0, over(20)), openSeat, "recovered"},
		{"a closed seat never closes", false, f(4, 95, 1), keep, "keep"},
	} {
		answer, reason := runnerSeatAnswerFor(tc.open, tc.figures, defaultRunnerSeatLimits())
		if answer != tc.answer || reason != tc.reason {
			t.Errorf("%s: answer=%d reason=%q, want %d %q", tc.name, answer, reason, tc.answer, tc.reason)
		}
	}

	// Row 1: no figures for the machine is keep, whatever the seat was.
	settings := rsParse(t, rsTwoRunners)
	key := runnerSeatKey{"owner/name", "runner-a", "checks"}
	seats, changes := decideRunnerSeats(settings, nil, map[runnerSeatKey]runnerSeat{key: {want: runnerSeatOpen, run: 2}})
	if got := seats[key]; len(changes) != 0 || got != (runnerSeat{reason: "no_figures"}) {
		t.Fatalf("seat=%+v changes=%v", got, changes)
	}
}

func TestRunnerSeatsFiguresOfANode(t *testing.T) {
	now := rsStart
	node := func(spoil func(*hubNodeRecord)) *hubNodeRecord {
		load, cores, used, total := 12.0, 4, 7.0, 100.0
		record := &hubNodeRecord{state: "connected", lastHeartbeat: now, hostDiskAt: now,
			hostLoad:   &HubHostLoad{Load5: load, NCPU: &cores},
			hostMemory: &HubHostMemory{SwapUsedMB: &used, SwapTotalMB: &total},
			hostDisk:   &HubHostDisk{FreeBytes: 15 * hostDiskGiB, TotalBytes: 100 * hostDiskGiB},
		}
		if spoil != nil {
			spoil(record)
		}
		return record
	}
	// Exact at the limits they are compared with.
	if got, ok := runnerSeatFiguresOf(node(nil), now); !ok || got != (runnerSeatFigures{LoadPerCore: 3, SwapPct: 7, FreeDiskGiB: 15}) {
		t.Fatalf("figures=%+v ok=%t", got, ok)
	}
	zero := 0.0
	if got, ok := runnerSeatFiguresOf(node(func(r *hubNodeRecord) { r.hostMemory = &HubHostMemory{SwapUsedMB: &zero, SwapTotalMB: &zero} }), now); !ok || got.SwapPct != 0 {
		t.Fatalf("swap total 0: figures=%+v ok=%t", got, ok)
	}
	for _, tc := range []struct {
		name   string
		usable bool
		spoil  func(*hubNodeRecord)
	}{
		{"heartbeat 2 minutes old", true, func(r *hubNodeRecord) { r.lastHeartbeat = now.Add(-2 * time.Minute) }},
		{"heartbeat older", false, func(r *hubNodeRecord) { r.lastHeartbeat = now.Add(-2*time.Minute - 1) }},
		{"disk 5 minutes old", true, func(r *hubNodeRecord) { r.hostDiskAt = now.Add(-5 * time.Minute) }},
		{"disk older", false, func(r *hubNodeRecord) { r.hostDiskAt = now.Add(-5*time.Minute - 1) }},
		{"no load", false, func(r *hubNodeRecord) { r.hostLoad = nil }},
		{"no cores", false, func(r *hubNodeRecord) { r.hostLoad.NCPU = nil }},
		{"no memory", false, func(r *hubNodeRecord) { r.hostMemory = nil }},
		{"no swap used", false, func(r *hubNodeRecord) { r.hostMemory.SwapUsedMB = nil }},
		{"no swap total", false, func(r *hubNodeRecord) { r.hostMemory.SwapTotalMB = nil }},
		{"no disk", false, func(r *hubNodeRecord) { r.hostDisk = nil }},
		{"disconnected", false, func(r *hubNodeRecord) { r.state = "disconnected" }},
		{"stale", false, func(r *hubNodeRecord) { r.state = "stale" }},
	} {
		if _, ok := runnerSeatFiguresOf(node(tc.spoil), now); ok != tc.usable {
			t.Errorf("%s: usable=%t, want %t", tc.name, ok, tc.usable)
		}
	}
}

// Through the heartbeat path: unusable figures change nothing and clear the
// hold, so the three passes start again.
func TestRunnerSeatsUnusableFiguresClearTheHold(t *testing.T) {
	without := func(change func(*rsBeat)) rsBeat {
		beat := rsHot
		change(&beat)
		return beat
	}
	// spoil runs one pass in which node-a's figures are not usable.
	sent := func(beat rsBeat) func(*testing.T, *rsFixture) {
		return func(t *testing.T, f *rsFixture) { f.pass(t, beat, rsCalm) }
	}
	for name, spoil := range map[string]func(*testing.T, *rsFixture){
		"no load": sent(without(func(b *rsBeat) { b.load = "" })),
		"no core count": sent(without(func(b *rsBeat) {
			b.load = `"host_load":{"load5":16,"swap_used_gb":0,"worker_procs":0}`
		})),
		"no swap used": sent(without(func(b *rsBeat) {
			b.memory = `"host_memory":{"free_pct":50,"source":"proc_meminfo","swap_total_mb":100}`
		})),
		"no swap total": sent(without(func(b *rsBeat) {
			b.memory = `"host_memory":{"free_pct":50,"source":"proc_meminfo","swap_used_mb":0}`
		})),
		// A new session has no earlier reading to keep.
		"no disk": func(t *testing.T, f *rsFixture) {
			f.h.disconnect("node-a", f.agents["node-a"])
			delete(f.agents, "node-a")
			f.pass(t, without(func(b *rsBeat) { b.disk = "" }), rsCalm)
		},
		"disconnected": func(t *testing.T, f *rsFixture) {
			f.h.disconnect("node-a", f.agents["node-a"])
			f.now = f.now.Add(time.Minute)
			f.beat("node-b", rsCalm)
			f.tick(t)
			delete(f.agents, "node-a")
		},
		"old heartbeat": func(t *testing.T, f *rsFixture) {
			f.now = f.now.Add(3 * time.Minute)
			f.beat("node-b", rsCalm)
			f.tick(t)
		},
		"old disk under newer heartbeats": func(t *testing.T, f *rsFixture) {
			f.now = f.now.Add(5 * time.Minute)
			f.pass(t, without(func(b *rsBeat) { b.disk = "" }), rsCalm)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRSFixture(t, rsTwoRunners, nil, rsStart)
			f.pass(t, rsHot, rsCalm)
			f.pass(t, rsHot, rsCalm)
			spoil(t, f)
			if !f.open("runner-a") || f.reason("runner-a") != "no_figures" {
				t.Fatalf("open=%t reason=%q", f.open("runner-a"), f.reason("runner-a"))
			}
			f.pass(t, rsHot, rsCalm)
			f.pass(t, rsHot, rsCalm)
			if !f.open("runner-a") {
				t.Fatal("closed after two passes: the hold was not cleared")
			}
			f.pass(t, rsHot, rsCalm)
			if f.open("runner-a") {
				t.Fatal("not closed after three passes")
			}
		})
	}
}

func rsDecide(settings *runnerSeatSettings, seats *map[runnerSeatKey]runnerSeat, figures map[string]runnerSeatFigures) []string {
	next, changes := decideRunnerSeats(settings, figures, *seats)
	*seats = next
	var out []string
	for _, c := range changes {
		state := "closed"
		if c.open {
			state = "open"
		}
		out = append(out, c.key.runner+"/"+c.key.label+" "+state+" "+c.reason)
	}
	return out
}

func rsFigures(load float64) runnerSeatFigures {
	return runnerSeatFigures{LoadPerCore: load, FreeDiskGiB: 100}
}

func rsBoth(a, b float64) map[string]runnerSeatFigures {
	return map[string]runnerSeatFigures{"node-a": rsFigures(a), "node-b": rsFigures(b)}
}

func TestRunnerSeatsHold(t *testing.T) {
	settings := rsParse(t, rsTwoRunners)
	seats := map[runnerSeatKey]runnerSeat{}
	step := func(load float64, want ...string) {
		t.Helper()
		if got := rsDecide(settings, &seats, rsBoth(load, 1)); !slices.Equal(got, want) {
			t.Fatalf("load %v: changes=%v, want %v", load, got, want)
		}
	}
	step(4)
	step(4)
	step(2) // interrupted: the count starts at one again
	step(4)
	step(4)
	step(4, "runner-a/checks closed load")
	step(4) // no change takes effect twice
	step(4)
	step(4)
	step(4)
	step(1)
	step(1)
	step(2)
	step(1)
	step(1)
	step(1, "runner-a/checks open recovered")
	step(1)
	step(4) // the count started again after the effect
	step(4)
	step(4, "runner-a/checks closed load")

	// The rule leaves the state it was given alone.
	before := map[runnerSeatKey]runnerSeat{{"owner/name", "runner-a", "checks"}: {open: true, want: runnerSeatClose, run: 2}}
	given := before[runnerSeatKey{"owner/name", "runner-a", "checks"}]
	decideRunnerSeats(settings, rsBoth(4, 1), before)
	if len(before) != 1 || before[runnerSeatKey{"owner/name", "runner-a", "checks"}] != given {
		t.Fatalf("state changed: %+v", before)
	}
}

func TestRunnerSeatsFloor(t *testing.T) {
	settings := rsParse(t, rsTwoRunners)
	a, b := runnerSeatKey{"owner/name", "runner-a", "checks"}, runnerSeatKey{"owner/name", "runner-b", "checks"}
	thrice := func(seats *map[runnerSeatKey]runnerSeat, figures map[string]runnerSeatFigures) (got []string) {
		for range runnerSeatHold {
			got = append(got, rsDecide(settings, seats, figures)...)
		}
		return got
	}
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Fatalf("%s: changes=%v, want %v", name, got, want)
		}
	}

	seats := map[runnerSeatKey]runnerSeat{}
	check("both would close", thrice(&seats, rsBoth(5, 4)), "runner-a/checks closed load")
	if !seats[b].open || seats[b].reason != "floor" {
		t.Fatalf("runner-b=%+v, want the lower load kept open by the floor", seats[b])
	}
	check("the last open seat stays", thrice(&seats, rsBoth(5, 9)))
	if !seats[b].open || seats[b].reason != "floor" {
		t.Fatalf("runner-b=%+v", seats[b])
	}
	// The kept seat closes in the first pass another one is open.
	seats[a] = runnerSeat{open: true}
	check("another one opened", rsDecide(settings, &seats, rsBoth(2, 9)), "runner-b/checks closed load")

	// The tie breaks: lower swap, more free disk, then the runner name.
	for _, tc := range []struct {
		name   string
		a, b   runnerSeatFigures
		closed string
	}{
		{"swap", runnerSeatFigures{4, 20, 100}, runnerSeatFigures{4, 10, 50}, "runner-a"},
		{"disk", runnerSeatFigures{4, 10, 50}, runnerSeatFigures{4, 10, 60}, "runner-a"},
		{"name", runnerSeatFigures{4, 10, 60}, runnerSeatFigures{4, 10, 60}, "runner-b"},
	} {
		seats = map[runnerSeatKey]runnerSeat{}
		check(tc.name, thrice(&seats, map[string]runnerSeatFigures{"node-a": tc.a, "node-b": tc.b}), tc.closed+"/checks closed load")
	}

	// All closed: the lowest usable one opens at once.
	seats = map[runnerSeatKey]runnerSeat{a: {}, b: {}}
	check("all closed", rsDecide(settings, &seats, rsBoth(9, 8)), "runner-b/checks open floor")
	check("only once", rsDecide(settings, &seats, rsBoth(9, 8)))
	seats = map[runnerSeatKey]runnerSeat{a: {}, b: {}}
	check("one usable", rsDecide(settings, &seats, map[string]runnerSeatFigures{"node-a": rsFigures(9)}), "runner-a/checks open floor")
	if seats[b].open {
		t.Fatal("a seat without figures changed")
	}
	seats = map[runnerSeatKey]runnerSeat{a: {}, b: {}}
	check("none usable", rsDecide(settings, &seats, nil))

	// An open seat without figures does not count.
	seats = map[runnerSeatKey]runnerSeat{a: {}, b: {open: true}}
	check("the open one has no figures", rsDecide(settings, &seats, map[string]runnerSeatFigures{"node-a": rsFigures(9)}), "runner-a/checks open floor")
	if !seats[b].open {
		t.Fatal("a seat without figures changed")
	}

	// The open seat stays even when a closed one has the lower load.
	seats = map[runnerSeatKey]runnerSeat{a: {}, b: {open: true}}
	check("closed one is lower", thrice(&seats, rsBoth(2, 5)))
	if seats[a].open || !seats[b].open || seats[b].reason != "floor" {
		t.Fatalf("seats=%+v", seats)
	}

	// Two labels of one runner are judged apart, as is each repository.
	settings = rsParse(t, `{"v":1,"mode":"dry-run","repositories":[
	 {"repository":"owner/name","runners":[{"runner":"runner-a","machine":"node-a","labels":["checks","pure"]},{"runner":"runner-b","machine":"node-b","labels":["checks"]}]},
	 {"repository":"owner/other","runners":[{"runner":"runner-a","machine":"node-a","labels":["checks"]}]}]}`)
	seats = map[runnerSeatKey]runnerSeat{}
	check("labels apart", thrice(&seats, rsBoth(5, 4)), "runner-a/checks closed load")
	if !seats[runnerSeatKey{"owner/name", "runner-a", "pure"}].open || !seats[runnerSeatKey{"owner/other", "runner-a", "checks"}].open {
		t.Fatalf("seats=%+v; want the only seat of a label and of a repository kept", seats)
	}
}

func rsStored(t *testing.T, open bool, since time.Time, cut int, changes ...runnerSeatChangeRow) string {
	t.Helper()
	body, err := json.Marshal(runnerSeatRecord{V: 1, Mode: runnerSeatMode, At: since, ChangesCut: cut, Changes: changes,
		Seats: []runnerSeatRow{{Runner: "runner-a", Machine: "node-a", Label: "checks", Open: open, Since: since}}})
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestRunnerSeatsRestartTakesTheStoredSeats(t *testing.T) {
	since := rsStart.Add(-3 * time.Hour)
	change := runnerSeatChangeRow{Time: since, Runner: "runner-a", Label: "checks", Reason: "load"}
	const today, yesterday = rsDocPrefix + "2026-11-18", rsDocPrefix + "2026-11-17"
	for _, tc := range []struct {
		name    string
		docs    map[string]string
		reads   []string
		open    bool
		since   time.Time
		changes int
		cut     int
		warns   int
	}{
		{"today", map[string]string{today: rsStored(t, false, since, 2, change), yesterday: rsStored(t, true, since, 0)}, []string{today}, false, since, 1, 2, 0},
		{"yesterday", map[string]string{yesterday: rsStored(t, false, since, 2, change)}, []string{today, yesterday}, false, since, 0, 0, 0},
		{"missing", nil, []string{today, yesterday}, true, rsStart, 0, 0, 0},
		{"unreadable", map[string]string{today: `not json`}, []string{today, yesterday}, true, rsStart, 0, 0, 1},
		{"another version", map[string]string{today: `{"v":2}`}, []string{today, yesterday}, true, rsStart, 0, 0, 1},
		{"unreadable today", map[string]string{today: `not json`, yesterday: rsStored(t, false, since, 0)}, []string{today, yesterday}, false, since, 0, 0, 1},
	} {
		f := newRSFixture(t, rsTwoRunners, &rsStore{docs: tc.docs}, rsStart)
		f.tick(t)
		reads, _ := f.store.taken()
		if !slices.Equal(reads, tc.reads) {
			t.Errorf("%s: reads=%v, want %v", tc.name, reads, tc.reads)
		}
		record := f.store.record(t, "2026-11-18")
		if got := record.Seats[0]; got.Open != tc.open || !got.Since.Equal(tc.since) {
			t.Errorf("%s: runner-a=%+v, want open=%t since %s", tc.name, got, tc.open, tc.since)
		}
		if got := record.Seats[1]; !got.Open || !got.Since.Equal(rsStart) {
			t.Errorf("%s: runner-b, which no record names, =%+v", tc.name, got)
		}
		if len(record.Changes) != tc.changes || record.ChangesCut != tc.cut {
			t.Errorf("%s: changes=%v cut=%d, want %d and %d", tc.name, record.Changes, record.ChangesCut, tc.changes, tc.cut)
		}
		if got := f.logs.lines("level=WARN"); len(got) != tc.warns {
			t.Errorf("%s: warnings=%q, want %d", tc.name, got, tc.warns)
		}
	}
}

func TestRunnerSeatsNoPassUntilTheRecordIsRead(t *testing.T) {
	since := rsStart.Add(-time.Hour)
	f := newRSFixture(t, rsTwoRunners, &rsStore{docs: map[string]string{rsDocPrefix + "2026-11-18": rsStored(t, false, since, 0)}}, rsStart)
	f.store.fail(errors.New("hk unreachable"), nil)
	// Calm figures would open the closed seat in three passes, if any ran.
	for range 4 {
		f.pass(t, rsCalm, rsCalm)
	}
	reads, writes := f.store.taken()
	if len(reads) != 4 || len(writes) != 0 || len(f.h.runnerSeats.seats) != 0 {
		t.Fatalf("reads=%v writes=%v seats=%v; want one read a minute and no pass", reads, writes, f.h.runnerSeats.seats)
	}
	if got := f.logs.lines("level=WARN"); len(got) != 1 {
		t.Fatalf("warnings=%q, want one for the streak", got)
	}
	f.now = f.now.Add(59 * time.Second)
	f.tick(t)
	if reads, _ := f.store.taken(); len(reads) != 0 {
		t.Fatalf("read again within the minute: %v", reads)
	}
	f.store.fail(nil, nil)
	f.now = f.now.Add(time.Second)
	f.tick(t)
	if _, writes := f.store.taken(); len(writes) != 1 || f.open("runner-a") {
		t.Fatalf("writes=%v open=%t", writes, f.open("runner-a"))
	}
}

func TestRunnerSeatsRecordFieldsAndOrder(t *testing.T) {
	f := newRSFixture(t, rsTwoRunners, nil, time.Date(2026, 11, 18, 12, 56, 0, 0, time.UTC))
	disk := rsHot
	disk.disk = ""
	for range 4 { // 12:57 to 13:00, whose hourly turn writes
		f.pass(t, rsHot, disk)
	}
	want := `{"v":1,"mode":"dry-run","at":"2026-11-18T13:00:00Z","seats":[` +
		`{"runner":"runner-a","machine":"node-a","label":"checks","open":true,"since":"2026-11-18T12:57:00Z","reason":"floor","figures":{"load_per_core":4,"swap_pct":0,"free_disk_gib":100}},` +
		`{"runner":"runner-b","machine":"node-b","label":"checks","open":true,"since":"2026-11-18T12:57:00Z","reason":"no_figures","figures":null}],` +
		`"changes":[],"changes_cut":0}`
	if got := f.store.body(rsDocPrefix + "2026-11-18"); got != want {
		t.Fatalf("record=%s\nwant   %s", got, want)
	}
	// runner-b reports its disk: it can take the label, so runner-a closes.
	f.pass(t, rsHot, rsCalm)
	want = `{"v":1,"mode":"dry-run","at":"2026-11-18T13:01:00Z","seats":[` +
		`{"runner":"runner-a","machine":"node-a","label":"checks","open":false,"since":"2026-11-18T13:01:00Z","reason":"load","figures":{"load_per_core":4,"swap_pct":0,"free_disk_gib":100}},` +
		`{"runner":"runner-b","machine":"node-b","label":"checks","open":true,"since":"2026-11-18T12:57:00Z","reason":"keep","figures":{"load_per_core":0.5,"swap_pct":0,"free_disk_gib":100}}],` +
		`"changes":[{"time":"2026-11-18T13:01:00Z","runner":"runner-a","label":"checks","open":false,"reason":"load","figures":{"load_per_core":4,"swap_pct":0,"free_disk_gib":100}}],"changes_cut":0}`
	if got := f.store.body(rsDocPrefix + "2026-11-18"); got != want {
		t.Fatalf("record=%s\nwant   %s", got, want)
	}
	lines := f.logs.lines("ci runner seat changed")
	if len(lines) != 1 {
		t.Fatalf("change lines=%q", lines)
	}
	for _, part := range []string{"level=INFO", "repository=owner/name", "runner=runner-a", "label=checks", "seat=closed", "reason=load", "load_per_core=4", "swap_pct=0", "free_disk_gib=100", "mode=dry-run"} {
		if !strings.Contains(lines[0], part) {
			t.Errorf("change line lacks %s: %s", part, lines[0])
		}
	}
}

func TestRunnerSeatsRecordKeepsTheNewest500Changes(t *testing.T) {
	changes := make([]runnerSeatChangeRow, runnerSeatChangesMax)
	for i := range changes {
		changes[i] = runnerSeatChangeRow{Time: rsStart.Add(time.Duration(i-runnerSeatChangesMax) * time.Second), Runner: "runner-a", Label: "checks", Reason: fmt.Sprintf("stored-%d", i)}
	}
	f := newRSFixture(t, rsTwoRunners, &rsStore{docs: map[string]string{rsDocPrefix + "2026-11-18": rsStored(t, true, rsStart, 3, changes...)}}, rsStart)
	for range 3 {
		f.pass(t, rsHot, rsCalm)
	}
	record := f.store.record(t, "2026-11-18")
	if len(record.Changes) != 500 || record.ChangesCut != 4 || record.Changes[0].Reason != "stored-1" || record.Changes[499].Reason != "load" {
		t.Fatalf("changes=%d cut=%d first=%q last=%q", len(record.Changes), record.ChangesCut, record.Changes[0].Reason, record.Changes[len(record.Changes)-1].Reason)
	}
}

func TestRunnerSeatsRecordWriteTurns(t *testing.T) {
	f := newRSFixture(t, rsTwoRunners, nil, rsStart)
	writes := func() int { _, w := f.store.taken(); return len(w) }
	f.pass(t, rsCalm, rsCalm) // 12:01, the hour's first
	if got := writes(); got != 1 {
		t.Fatalf("first pass writes=%d", got)
	}
	for f.now.Before(rsStart.Add(59 * time.Minute)) {
		f.pass(t, rsCalm, rsCalm)
	}
	if got := writes(); got != 0 {
		t.Fatalf("wrote %d times in an hour without a change", got)
	}
	f.pass(t, rsCalm, rsCalm) // 13:00
	if got := writes(); got != 1 {
		t.Fatalf("new hour writes=%d", got)
	}
	f.pass(t, rsHot, rsCalm)
	f.pass(t, rsHot, rsCalm)
	f.pass(t, rsHot, rsCalm)
	if got := writes(); got != 1 || len(f.store.record(t, "2026-11-18").Changes) != 1 {
		t.Fatalf("after a change writes=%d", got)
	}
	// A late pass counts once, and no pass comes within a minute.
	f.now = f.now.Add(10 * time.Minute)
	f.beat("node-a", rsCalm)
	f.beat("node-b", rsCalm)
	f.tick(t)
	f.now = f.now.Add(59 * time.Second)
	f.tick(t)
	if seat := f.h.runnerSeats.seats[runnerSeatKey{"owner/name", "runner-a", "checks"}]; seat.run != 1 {
		t.Fatalf("seat=%+v, want one pass counted", seat)
	}
}

func TestRunnerSeatsFailedWriteIsTriedAgain(t *testing.T) {
	f := newRSFixture(t, rsTwoRunners, nil, rsStart)
	f.pass(t, rsHot, rsCalm)
	f.pass(t, rsHot, rsCalm)
	f.store.taken()
	f.store.fail(nil, errors.New("hk refused"))
	f.pass(t, rsHot, rsCalm) // the change
	f.now = f.now.Add(30 * time.Second)
	f.tick(t)
	f.now = f.now.Add(-30 * time.Second)
	f.pass(t, rsHot, rsCalm)
	f.pass(t, rsHot, rsCalm)
	if _, writes := f.store.taken(); len(writes) != 3 {
		t.Fatalf("writes=%v, want one a pass", writes)
	}
	warnings := func() int { return len(f.logs.lines("record not written")) }
	if got := warnings(); got != 1 {
		t.Fatalf("warnings=%d, want one for the streak", got)
	}
	f.store.fail(nil, nil)
	f.pass(t, rsHot, rsCalm)
	if record := f.store.record(t, "2026-11-18"); len(record.Changes) != 1 {
		t.Fatalf("changes=%+v; the owed change was lost", record.Changes)
	}
	f.store.taken()
	f.pass(t, rsHot, rsCalm)
	if _, writes := f.store.taken(); len(writes) != 0 {
		t.Fatalf("wrote again with nothing owed: %v", writes)
	}
	f.store.fail(nil, errors.New("hk refused"))
	f.now = f.now.Add(time.Hour)
	f.pass(t, rsHot, rsCalm)
	if got := warnings(); got != 2 {
		t.Fatalf("warnings=%d, want one more for a new streak", got)
	}
}

func TestRunnerSeatsOwedChangesStayInTheirDate(t *testing.T) {
	f := newRSFixture(t, rsTwoRunners, nil, time.Date(2026, 11, 18, 23, 55, 0, 0, time.UTC))
	f.pass(t, rsHot, rsCalm) // 23:56
	f.pass(t, rsHot, rsCalm)
	f.store.fail(nil, errors.New("hk refused"))
	f.pass(t, rsHot, rsCalm) // 23:58, the change
	f.pass(t, rsHot, rsCalm) // 23:59
	f.pass(t, rsHot, rsCalm) // 00:00, still refused
	f.store.taken()
	f.store.fail(nil, nil)
	f.pass(t, rsHot, rsCalm)
	_, writes := f.store.taken()
	if want := []string{rsDocPrefix + "2026-11-18", rsDocPrefix + "2026-11-19"}; !slices.Equal(slices.Sorted(slices.Values(writes)), want) {
		t.Fatalf("writes=%v, want %v", writes, want)
	}
	old, next := f.store.record(t, "2026-11-18"), f.store.record(t, "2026-11-19")
	if len(old.Changes) != 1 || len(next.Changes) != 0 || old.Seats[0].Open || next.Seats[0].Open {
		t.Fatalf("old=%+v\nnew=%+v", old, next)
	}
	// Written once more, and no more.
	f.now = f.now.Add(time.Hour)
	f.pass(t, rsHot, rsCalm)
	if _, writes := f.store.taken(); !slices.Equal(writes, []string{rsDocPrefix + "2026-11-19"}) {
		t.Fatalf("writes=%v", writes)
	}
}

func TestRunnerSeatsBlockedWriteDelaysNothing(t *testing.T) {
	f := newRSFixture(t, rsTwoRunners, nil, rsStart)
	entered, release := make(chan string, 8), make(chan struct{})
	var released sync.Once
	free := func() { released.Do(func() { close(release) }) }
	t.Cleanup(free)
	f.h.loopsDocPublish = func(_ context.Context, key, _ string) error {
		entered <- key
		<-release
		return nil
	}
	// within fails when step waits for the blocked writer.
	within := func(label string, step func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { defer close(done); step() }()
		eventually(t, 10*time.Second, label, func() bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		})
	}
	minute := func() {
		t.Helper()
		f.now = f.now.Add(time.Minute)
		within("a heartbeat", func() {
			f.beat("node-a", rsHot)
			f.beat("node-b", rsCalm)
		})
		within("a pass", func() { f.h.tickRunnerSeats(t.Context()) })
	}
	minute()
	eventually(t, 10*time.Second, "the write to start", func() bool { return len(entered) == 1 })
	minute()
	minute()
	if f.open("runner-a") {
		t.Fatal("the decision did not go on while a write was blocked")
	}
	if len(entered) != 1 {
		t.Fatalf("writes started=%d, want the one still in flight", len(entered))
	}
	// The change the blocked write did not carry is still owed.
	free()
	f.settle(t)
	minute()
	f.settle(t)
	if len(entered) != 2 {
		t.Fatalf("writes started=%d, want the owed one", len(entered))
	}
}
