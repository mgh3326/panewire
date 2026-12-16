package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// hk 9190: --split-reason records the reason in the task's hk document before
// the hub request, counts weekly, and never reaches the hub. The fakes are the
// spawn fixtures (hubFixture, useFakeHK); no test touches a live hk.

// splitReasonHub accepts submissions and records each one. Its events are the
// hubFixture event log, so a test can order the hk document write against the
// hub request.
type splitReasonHub struct {
	*fakeHub
	events *[]string
	got    []Submission
}

func (h *splitReasonHub) Submit(_ context.Context, r Submission) (Accepted, error) {
	*h.events = append(*h.events, "hub.submit")
	h.got = append(h.got, r)
	return Accepted{Job: "job-a", Request: r.RequestID}, nil
}

// splitReasonFixture is a pushed worktree ready to submit job-a for task 42
// through a recording hub, with task 42 served by the fake hk.
func splitReasonFixture(t *testing.T) (*App, Spawn, *splitReasonHub, *spawnHK) {
	t.Helper()
	// pointsAt lets a reviewer or consult, which checks out detached, submit.
	a, s, _, hub, events := hubFixture(t, gitState{pushed: true, pointsAt: []string{"refs/remotes/origin/wk/feat"}}, "wk/feat", hubHosts())
	a.Config.Local["machine_id"] = "source-a"
	if err := os.MkdirAll(s.CWD, 0700); err != nil {
		t.Fatal(err)
	}
	submit := &splitReasonHub{fakeHub: hub, events: events}
	a.Hub = submit
	// -p names a file: the brief is read from it, never taken as text.
	brief := filepath.Join(t.TempDir(), "brief.md")
	if err := os.WriteFile(brief, []byte("brief for the split reason test\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Prompt = brief
	s.Label, s.T, s.Owner, s.Host, s.OverrideReason, s.Containment = "job-a", "T1", "parent", "h1", "fixture", "hk:12"
	s.Task = "42"
	hk := useFakeHK(t)
	hk.SetTask("42", `{"id":42,"title":"split target (grade B, T1)","state":"ready","project":"panewire","expected":"24h0m0s","refs":{}}`)
	return a, s, submit, hk
}

// splitReasonPuts are the requests that wrote the task's split-reason document.
func splitReasonPuts(hk *spawnHK, key string) []hkRequest {
	var out []hkRequest
	for _, r := range hk.Requests() {
		if r.Method == http.MethodPut && r.Path == "/v1/documents/"+strings.ReplaceAll(key, "/", "%2F") {
			out = append(out, r)
		}
	}
	return out
}

// storedSplitReason is the split-reason record hk holds under key.
func storedSplitReason(t *testing.T, hk *spawnHK, key string) splitReasonDoc {
	t.Helper()
	hk.mu.Lock()
	raw, ok := hk.docs[key]
	hk.mu.Unlock()
	if !ok {
		t.Fatalf("hk holds no document %s", key)
	}
	var stored struct {
		Body string `json:"body"`
	}
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		t.Fatal(err)
	}
	var rec splitReasonDoc
	if err := json.Unmarshal([]byte(stored.Body), &rec); err != nil {
		t.Fatalf("stored body is not a record: %v\n%s", err, stored.Body)
	}
	return rec
}

// Acceptance 1: the first spawn puts one note bound to the task, then submits.
func TestSplitReasonRecordsBeforeHubRequest(t *testing.T) {
	a, s, hub, hk := splitReasonFixture(t)
	s.SplitReason = "the schema migration has to land first"
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	puts := splitReasonPuts(hk, "spawn-split-reason/42")
	if len(puts) != 1 {
		t.Fatalf("puts of spawn-split-reason/42: %d, want 1", len(puts))
	}
	var wire struct {
		Kind   string `json:"kind"`
		TaskID *int64 `json:"task_id"`
	}
	if err := json.Unmarshal(puts[0].Body, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Kind != "note" || wire.TaskID == nil || *wire.TaskID != 42 {
		t.Fatalf("document kind %q task_id %v, want note bound to 42", wire.Kind, wire.TaskID)
	}
	rec := storedSplitReason(t, hk, "spawn-split-reason/42")
	if rec.Schema != "spawn-split-reason/v1" || rec.Task != 42 || rec.Project != "panewire" {
		t.Fatalf("record header %+v", rec)
	}
	if rec.Expected == nil || *rec.Expected != "24h0m0s" {
		t.Fatalf("expected %v, want 24h0m0s", rec.Expected)
	}
	if len(rec.Reasons) != 1 || rec.Reasons[0].Text != s.SplitReason || rec.Reasons[0].Job != s.Job {
		t.Fatalf("reasons %+v, want one entry %q by %s", rec.Reasons, s.SplitReason, s.Job)
	}
	if len(rec.Spawns) != 1 || rec.Spawns[0].Job != s.Job || rec.Spawns[0].Role != "implementer" {
		t.Fatalf("spawns %+v, want one implementer spawn by %s", rec.Spawns, s.Job)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	order := strings.Join(*hub.events, "\n")
	if strings.Index(order, "doc.put") < 0 || strings.Index(order, "doc.put") > strings.Index(order, "hub.submit") {
		t.Fatalf("document write does not precede the hub request: %q", *hub.events)
	}
}

// Acceptance 2: a repeated reason adds a spawn; a new reason adds a reason.
func TestSplitReasonRepeatAddsSpawnNotReason(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	ctx := t.Context()
	s.SplitReason = "same reason"
	a.recordSplitReason(ctx, s, "req-1", splitReasonCheck{})
	s.Job = "job-b"
	a.recordSplitReason(ctx, s, "req-2", splitReasonCheck{})
	rec := storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(rec.Reasons) != 1 || len(rec.Spawns) != 2 {
		t.Fatalf("after a repeat: reasons %d spawns %d, want 1 and 2", len(rec.Reasons), len(rec.Spawns))
	}
	s.Job = "job-c"
	s.SplitReason = "a new reason"
	a.recordSplitReason(ctx, s, "req-3", splitReasonCheck{})
	rec = storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(rec.Reasons) != 2 || len(rec.Spawns) != 3 {
		t.Fatalf("after a new reason: reasons %d spawns %d, want 2 and 3", len(rec.Reasons), len(rec.Spawns))
	}
	if rec.Reasons[1].Text != "a new reason" || rec.Reasons[1].Job != "job-c" {
		t.Fatalf("second reason %+v", rec.Reasons[1])
	}
}

// Acceptance 3: an hk write that fails leaves the spawn submitted and prints
// exactly one stderr line.
func TestSplitReasonPutFailureFailsOpen(t *testing.T) {
	a, s, hub, hk := splitReasonFixture(t)
	hk.Handle(hkFails("PUT /v1/documents/spawn-split-reason%2F42", http.StatusInternalServerError, `{"error":"internal"}`))
	s.SplitReason = "x"
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatalf("spawn failed on an hk write error: %v", err)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	errOut, ok := a.Err.(*bytes.Buffer)
	if !ok {
		t.Fatalf("a.Err is %T, want *bytes.Buffer", a.Err)
	}
	lines := strings.Split(strings.TrimSuffix(errOut.String(), "\n"), "\n")
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "split-reason not recorded for task 42: ") {
		t.Fatalf("stderr %q, want exactly one split-reason line", errOut.String())
	}
}

// Acceptance 4: a dry run writes nothing and names the task, and a spawn
// without --split-reason makes no document call at all.
func TestSplitReasonDryRunAndAbsentFlagWriteNothing(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	out := &bytes.Buffer{}
	a.Out = out
	s.SplitReason = "x"
	if err := a.previewSplitReason(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); got != "split-reason: would record for task 42" {
		t.Fatalf("dry-run line %q", got)
	}
	s.SplitReason = ""
	a.recordSplitReason(t.Context(), s, "req-1", splitReasonCheck{})
	for _, r := range hk.Requests() {
		if strings.HasPrefix(r.Path, "/v1/documents/") {
			t.Fatalf("document request without a reason: %s", r.Route())
		}
	}
}

// Acceptance 5: the hub request never carries the reason or its flag.
func TestSplitReasonStaysOffTheHubRequest(t *testing.T) {
	a, s, hub, _ := splitReasonFixture(t)
	const reason = "reason-kept-in-hk-9190"
	s.SplitReason = reason
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	for _, arg := range hub.got[0].Args {
		if arg == "--split-reason" || arg == reason {
			t.Fatalf("hub args carry the split reason: %q", hub.got[0].Args)
		}
	}
	wire, err := json.Marshal(hub.got[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), reason) {
		t.Fatalf("hub request carries the split reason: %s", wire)
	}
}

// `panewire split-reasons` is routed by Run; a bad --since is a usage error
// that is refused before any hk call.
func TestSplitReasonsRoutesThroughRun(t *testing.T) {
	a, _, _, hk := splitReasonFixture(t)
	err := a.Run(t.Context(), []string{"split-reasons", "--since", "soon"})
	if ErrorCode(err) != exitUsage {
		t.Fatalf("exit %d, want %d (err %v)", ErrorCode(err), exitUsage, err)
	}
	if n := len(hk.Requests()); n != 0 {
		t.Fatalf("hk calls before a usage error: %d", n)
	}
}

// The flag grammar reads --split-reason for spawn and for work, which shares
// the table.
func TestSplitReasonFlagParses(t *testing.T) {
	s, err := parseSpawn([]string{"-c", "/tmp/unused", "-p", "brief", "-l", "job-a", "--job", "job-a", "--t", "T1", "--task", "42", "--split-reason", "why not"})
	if err != nil {
		t.Fatal(err)
	}
	if s.SplitReason != "why not" {
		t.Fatalf("SplitReason %q", s.SplitReason)
	}
}

// splitReasonListing answers the document list with keys, and each key's body
// comes from SetDoc.
func splitReasonListing(hk *spawnHK, keys ...string) {
	var docs []string
	for _, k := range keys {
		docs = append(docs, `{"key":"`+k+`"}`)
	}
	body := `{"documents":[` + strings.Join(docs, ",") + `]}`
	hk.Handle(func(r hkRequest) (int, string, bool) {
		if r.Method != http.MethodGet || r.Path != "/v1/documents" {
			return 0, "", false
		}
		return http.StatusOK, body, true
	})
}

// Acceptance 6: the weekly count excludes an old spawn, lists the unreadable
// body, ignores the nested key, and --json carries the same numbers.
func TestSplitReasonsCountsTheWindow(t *testing.T) {
	a, _, _, hk := splitReasonFixture(t)
	now := a.Now()
	ago := func(d time.Duration) string { return now.Add(-d).UTC().Format(time.RFC3339) }
	day := 24 * time.Hour
	hk.SetDoc("spawn-split-reason/42", `{"schema":"spawn-split-reason/v1","task":42,"project":"alpha","expected":"24h0m0s",`+
		`"reasons":[{"text":"too coupled\nto split","at":"`+ago(3*day)+`","job":"j1"}],`+
		`"spawns":[{"job":"j1","at":"`+ago(time.Hour)+`","role":"implementer"},{"job":"j0","at":"`+ago(10*day)+`","role":"implementer"}]}`)
	hk.SetDoc("spawn-split-reason/43", `{"schema":"spawn-split-reason/v1","task":43,"project":"alpha","expected":null,`+
		`"reasons":[{"text":"x","at":"`+ago(day)+`","job":"j2"}],`+
		`"spawns":[{"job":"j2","at":"`+ago(2*time.Hour)+`","role":"implementer"},{"job":"j3","at":"`+ago(3*time.Hour)+`","role":"implementer"}]}`)
	hk.SetDoc("spawn-split-reason/44", `{"schema":"spawn-split-reason/v1","task":44,"project":"alpha","expected":null,`+
		`"reasons":[{"text":"old","at":"`+ago(10*day)+`","job":"j4"}],`+
		`"spawns":[{"job":"j4","at":"`+ago(10*day)+`","role":"implementer"}]}`)
	hk.SetDoc("spawn-split-reason/50", `{"schema":"spawn-split-reason/v1","task":50,"project":"","expected":null,`+
		`"reasons":[{"text":"no slot yet","at":"`+ago(day)+`","job":"j5"}],`+
		`"spawns":[{"job":"j5","at":"`+ago(day)+`","role":"implementer"}]}`)
	hk.SetDoc("spawn-split-reason/60", `not json`)
	hk.SetDoc("spawn-split-reason/12/x", `{"schema":"spawn-split-reason/v1"}`)
	splitReasonListing(hk, "spawn-split-reason/42", "spawn-split-reason/43", "spawn-split-reason/44",
		"spawn-split-reason/50", "spawn-split-reason/60", "spawn-split-reason/12/x")

	out := &bytes.Buffer{}
	a.Out = out
	if err := a.splitReasonsCmd(t.Context(), []string{"--since", "168h"}); err != nil {
		t.Fatal(err)
	}
	want := "project (none): 1 spawns, 1 tasks\n" +
		"  task 50 expected - spawns 1 reason: no slot yet\n" +
		"project alpha: 3 spawns, 2 tasks\n" +
		"  task 42 expected 24h0m0s spawns 1 reason: too coupled to split\n" +
		"  task 43 expected - spawns 2 reason: x\n" +
		"unreadable: spawn-split-reason/60\n"
	if out.String() != want {
		t.Fatalf("text output:\n%s\nwant:\n%s", out.String(), want)
	}
	for _, r := range hk.Requests() {
		if strings.Contains(r.Path, "12%2Fx") || strings.Contains(r.Path, "12/x") {
			t.Fatalf("the nested key was read: %s", r.Route())
		}
	}

	jsonOut := &bytes.Buffer{}
	a.Out = jsonOut
	if err := a.splitReasonsCmd(t.Context(), []string{"--since", "168h", "--json"}); err != nil {
		t.Fatal(err)
	}
	var got splitReasonCount
	if err := json.Unmarshal(jsonOut.Bytes(), &got); err != nil {
		t.Fatalf("--json output does not parse: %v\n%s", err, jsonOut.String())
	}
	if len(got.Projects) != 2 || got.Projects[0].Project != "" || got.Projects[0].Spawns != 1 ||
		got.Projects[1].Project != "alpha" || got.Projects[1].Spawns != 3 || len(got.Projects[1].Tasks) != 2 {
		t.Fatalf("--json projects %+v", got.Projects)
	}
	if len(got.Unreadable) != 1 || got.Unreadable[0] != "spawn-split-reason/60" {
		t.Fatalf("--json unreadable %v", got.Unreadable)
	}
}

// hk unreachable: the count fails with the config exit code.
func TestSplitReasonsFailsWhenHKIsUnreachable(t *testing.T) {
	t.Run("unreachable", func(t *testing.T) {
		a, _, _, hk := splitReasonFixture(t)
		hk.Close()
		err := a.splitReasonsCmd(t.Context(), nil)
		if ErrorCode(err) != exitConfig {
			t.Fatalf("exit %d, want %d (err %v)", ErrorCode(err), exitConfig, err)
		}
	})
}

// A stored document that is not a v1 record is never overwritten: the record
// path fails open and names the refusal.
func TestSplitReasonRefusesToOverwriteAnotherRecord(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	hk.SetDoc("spawn-split-reason/42", `{"schema":"something-else"}`)
	errOut := &bytes.Buffer{}
	a.Err = errOut
	s.SplitReason = "x"
	a.recordSplitReason(t.Context(), s, "req-1", splitReasonCheck{})
	if n := len(splitReasonPuts(hk, "spawn-split-reason/42")); n != 0 {
		t.Fatalf("document written over another record: %d puts", n)
	}
	want := "split-reason not recorded for task 42: stored document is not a spawn-split-reason/v1 record\n"
	if errOut.String() != want {
		t.Fatalf("stderr %q, want %q", errOut.String(), want)
	}
}

// Acceptance 7 on the record path: the reason hk stores is the bounded one.
func TestSplitReasonStoredTextIsBounded(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	s.SplitReason = strings.Repeat("é", 600)
	a.recordSplitReason(t.Context(), s, "req-1", splitReasonCheck{})
	rec := storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(rec.Reasons) != 1 {
		t.Fatalf("reasons %d, want 1", len(rec.Reasons))
	}
	if n := utf8.RuneCountInString(rec.Reasons[0].Text); n != 500 {
		t.Fatalf("stored reason has %d runes, want 500", n)
	}
}

// Acceptance 7: a long reason is cut at a rune boundary by the named bound.
func TestSplitReasonTextCutsAtRuneBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, in string
		runes    int
	}{
		{"short", "short reason", 12},
		{"two-byte", strings.Repeat("é", 600), 500},
		{"four-byte", strings.Repeat("😀", 501), 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := splitReasonText(tc.in)
			if !utf8.ValidString(got) {
				t.Fatalf("cut is not valid UTF-8")
			}
			if n := utf8.RuneCountInString(got); n != tc.runes {
				t.Fatalf("runes %d, want %d", n, tc.runes)
			}
		})
	}
}

// A replay of the same request id records its spawn once: the second submit of
// one hub operation adds no entry and no put.
func TestSplitReasonReplayRecordsOnce(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	s.SplitReason = "replayed"
	a.recordSplitReason(t.Context(), s, "req-replay", splitReasonCheck{})
	a.recordSplitReason(t.Context(), s, "req-replay", splitReasonCheck{})
	rec := storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(rec.Spawns) != 1 || len(rec.Reasons) != 1 {
		t.Fatalf("after a replay: spawns %d reasons %d, want 1 and 1", len(rec.Spawns), len(rec.Reasons))
	}
	if n := len(splitReasonPuts(hk, "spawn-split-reason/42")); n != 1 {
		t.Fatalf("puts after a replay: %d, want 1", n)
	}
}

// The read-back repairs a write another writer replaced. The first put is
// followed by a concurrent write that drops this spawn; the next cycle reads
// that document, appends the spawn again, and keeps the other writer's spawn.
func TestSplitReasonReadBackRepairsLostWrite(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	const key = "spawn-split-reason/42"
	puts, clobbered := 0, false
	hk.Handle(func(r hkRequest) (int, string, bool) {
		if r.Method == http.MethodPut && r.Path == "/v1/documents/spawn-split-reason%2F42" {
			puts++
		}
		if r.Method == http.MethodGet && r.Path == "/v1/documents/spawn-split-reason%2F42" && puts == 1 && !clobbered {
			clobbered = true
			hk.SetDoc(key, `{"schema":"spawn-split-reason/v1","task":42,"project":"panewire","expected":null,`+
				`"reasons":[],"spawns":[{"job":"other","at":"2026-01-01T00:00:00Z","role":"implementer","request":"req-other"}]}`)
		}
		return 0, "", false
	})
	errOut := &bytes.Buffer{}
	a.Err = errOut
	s.SplitReason = "x"
	a.recordSplitReason(t.Context(), s, "req-mine", splitReasonCheck{})
	rec := storedSplitReason(t, hk, key)
	seen := map[string]bool{}
	for _, sp := range rec.Spawns {
		seen[sp.Request] = true
	}
	if !seen["req-mine"] || !seen["req-other"] {
		t.Fatalf("spawns %+v, want both req-mine and req-other", rec.Spawns)
	}
	if puts != 2 {
		t.Fatalf("puts %d, want 2 (the lost write and its repair)", puts)
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr %q, want none", errOut.String())
	}
}

// A count whose list fills the page cannot be complete: the command refuses
// before it prints anything.
func TestSplitReasonsRefusesAFullPage(t *testing.T) {
	a, _, _, hk := splitReasonFixture(t)
	keys := make([]string, 0, splitReasonListLimit)
	for i := 1; i <= splitReasonListLimit; i++ {
		keys = append(keys, fmt.Sprintf("spawn-split-reason/%d", i))
	}
	splitReasonListing(hk, keys...)
	out := &bytes.Buffer{}
	a.Out = out
	err := a.splitReasonsCmd(t.Context(), []string{"--since", "168h"})
	if ErrorCode(err) != exitConfig {
		t.Fatalf("exit %d, want %d (err %v)", ErrorCode(err), exitConfig, err)
	}
	if out.Len() != 0 {
		t.Fatalf("a refused count printed %q", out.String())
	}
}

// A spawn time keeps its fractional second. The spawn is recorded at
// 00:00:00.9; the window starts at 00:00:00.5, after the whole second 00:00:00,
// so a whole-second timestamp would fall outside it.
func TestSplitReasonsKeepsFractionalSeconds(t *testing.T) {
	a, s, _, hk := splitReasonFixture(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 900_000_000, time.UTC)
	a.Now = func() time.Time { return at }
	s.SplitReason = "fractional"
	a.recordSplitReason(t.Context(), s, "req-frac", splitReasonCheck{})
	splitReasonListing(hk, "spawn-split-reason/42")
	out := &bytes.Buffer{}
	a.Out = out
	if err := a.splitReasonsCmd(t.Context(), []string{"--since", "400ms"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "project panewire: 1 spawns, 1 tasks") {
		t.Fatalf("fractional spawn not counted:\n%s", out.String())
	}
}

// split-reasons runs before the placement flush: a spooled placement is neither
// delivered nor warned about by the weekly count.
func TestSplitReasonsSkipsPlacementFlush(t *testing.T) {
	a, _, _, hk := splitReasonFixture(t)
	splitReasonListing(hk)
	dir := filepath.Join(a.stateDir(), "placements")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	spool := filepath.Join(dir, "job-x.1.json")
	if err := os.WriteFile(spool, []byte(`{"job":"job-x"}`), 0600); err != nil {
		t.Fatal(err)
	}
	errOut := &bytes.Buffer{}
	a.Err = errOut
	if err := a.Run(t.Context(), []string{"split-reasons", "--since", "168h"}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(errOut.String(), "placement") {
		t.Fatalf("the weekly count flushed placements: %q", errOut.String())
	}
	if _, err := os.Stat(spool); err != nil {
		t.Fatalf("spooled placement moved: %v", err)
	}
}
