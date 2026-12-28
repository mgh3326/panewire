package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func workDoc(entry string) string {
	return routingDoc(strings.Replace(routingBlockV1, `"version": 1`, `"version": 1, "work":{"drawing":`+entry+`}`, 1))
}

func worksDoc(works string) string {
	return routingDoc(strings.Replace(routingBlockV1, `"version": 1`, `"version": 1, "work":`+works, 1))
}

// escalationFixture is consultFixture with the sonnet and codex-sol rungs
// behind the escalation gate.
func escalationFixture(t *testing.T) (*App, Spawn, *fakeQuota) {
	t.Helper()
	a, s, q := consultFixture(t)
	for i, row := range q.CatalogRows {
		if row.Profile == "sonnet" || row.Profile == "codex-sol" {
			q.CatalogRows[i].Gate = escalationGate
		}
	}
	return a, s, q
}

func workRecord(t *testing.T, p *selPlan) string {
	t.Helper()
	b, err := json.Marshal(p.record()["work"])
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestWorkCatalogEfforts(t *testing.T) {
	for _, effort := range catalogEfforts {
		if effort == "" {
			continue
		}
		entry := fmt.Sprintf(`{"seats":["omp-argon4@%s"]}`, effort)
		if _, err := parseRoutingDoc(workDoc(entry)); err != nil {
			t.Errorf("%s: %v", entry, err)
		}
	}
}

func TestWorkEntryDecodeError(t *testing.T) {
	for _, entry := range []string{`{"seats":"opus@high"}`, `{"seats":[7]}`, `{"on_unavailable":true}`} {
		if _, err := parseRoutingDoc(workDoc(entry)); err == nil || !strings.Contains(err.Error(), "drawing") {
			t.Errorf("%s: %v", entry, err)
		}
	}
}

func TestWorkRoutingValidationAndCache(t *testing.T) {
	for _, entry := range []string{
		`{"seats":["opus"]}`, `{"seats":["@high"]}`, `{"seats":["opus@"]}`,
		`{"seats":["opus@other"]}`, `{"seats":["opus@high","opus@high"]}`,
		`{"on_unavailable":"other"}`,
	} {
		if _, err := parseRoutingDoc(workDoc(entry)); err == nil || !strings.Contains(err.Error(), "drawing") {
			t.Errorf("%s: %v", entry, err)
		}
	}
	doc := workDoc(`{"seats":["opus@high"],"on_unavailable":"grade"}`)
	for _, name := range []string{"x", "2d", "bad_name", "Upper", strings.Repeat("a", 33)} {
		if _, err := parseRoutingDoc(strings.Replace(doc, "drawing", name, 1)); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%q: %v", name, err)
		}
	}
	a := testApp(t)
	serveRouting(t, doc)
	p, _, err := a.routingPolicy(t.Context())
	if err != nil || p.Work["drawing"].OnUnavailable != "grade" {
		t.Fatalf("read: %v %v", p.Work, err)
	}
	cached, err := a.readRoutingCache()
	if err != nil || !reflect.DeepEqual(cached.Work, p.Work) {
		t.Fatalf("cache: %v %v", cached.Work, err)
	}
}

func workTitle(t *testing.T, title string) {
	t.Helper()
	useFakeHK(t).SetTask("42", fmt.Sprintf(`{"id":42,"title":%q,"state":"ready","refs":{}}`, title))
}

func TestWorkMarker(t *testing.T) {
	for _, tc := range []struct {
		title, name string
		ambiguous   bool
	}{
		{"(work Drawing-2) (grade A, T1)", "drawing-2", false},
		{"(GRADE A, T1) (WORK DRAWING) (work drawing)", "drawing", false},
		{"(grade A, T1)", "", false},
		{"(grade A, T1) (work 3d) (work x) (work bad_name)", "", false},
		{"(work other) (grade A, T1) (work drawing)", "", true},
	} {
		a, s, _ := consultFixture(t)
		workTitle(t, tc.title)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		name := ""
		if p.req.work != nil {
			name = p.req.work.Name
		}
		if name != tc.name || slices.Contains(p.degraded, "work_marker_ambiguous") != tc.ambiguous || p.req.grade != "A" || p.req.t != "T1" {
			t.Fatalf("%s: %v %v", tc.title, p.req, p.degraded)
		}
	}
}

func TestWorkIgnoredLists(t *testing.T) {
	for _, entry := range []string{"", `{}`, `{"seats":[]}`, `{"seats":["sonnet@high","opus@high"]}`, `{"seats":["absent@high"]}`, `{"seats":["builder-opus@high"]}`} {
		a, s, _ := consultFixture(t)
		if entry != "" {
			serveRouting(t, workDoc(entry))
		}
		base, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		workTitle(t, "(work drawing) (grade A, T1)")
		var warnings bytes.Buffer
		a.Err = &warnings
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		invalid := strings.Contains(entry, "@")
		if p.req.work == nil || p.req.work.Used || slices.Contains(p.degraded, "work_seats_invalid") != invalid || strings.Contains(warnings.String(), "work_seats_invalid") != invalid {
			t.Fatalf("%s: %+v %v %s", entry, p.req.work, p.degraded, warnings.String())
		}
		if p.chosen.row.Profile != base.chosen.row.Profile || !reflect.DeepEqual(p.record()["candidates"], base.record()["candidates"]) {
			t.Fatalf("%s changed selection", entry)
		}
	}
}

const drawingRule = `{"seats":["sonnet@high","codex-sol@high"]}`

func TestWorkSeatRoomAndGrade(t *testing.T) {
	a, s, q := consultFixture(t)
	serveRouting(t, workDoc(drawingRule))
	workTitle(t, "(grade A, T1) (work drawing)")
	for _, tc := range []struct {
		left, right float64
		want        string
	}{
		{20, 35, "sonnet"}, {35, 20, "codex-sol"}, {100, 35, "codex-sol"}, {35, 100, "sonnet"},
	} {
		q.PoolViews["claude"] = riskPool(tc.left, 8)
		q.PoolViews["codex"] = riskPool(tc.right, 8)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		if p.chosen.row.Profile != tc.want || !p.req.work.Used || candOutcome(p.record(), "opus", "high")["reason"] != "not_work_seat" {
			t.Fatalf("%+v: %v", tc, p.record())
		}
	}
	s.Grade = "S"
	q.PoolViews["codex"] = riskPool(35, 8)
	p, err := a.selectProfile(t.Context(), s)
	if err != nil || candOutcome(p.record(), "sonnet", "high")["reason"] != "grade_insufficient" {
		t.Fatalf("grade: %v %v", err, p)
	}
}

func TestWorkSeatUnavailable(t *testing.T) {
	for _, mode := range []string{"wait", "grade"} {
		a, s, q := consultFixture(t)
		serveRouting(t, workDoc(fmt.Sprintf(`{"seats":["opus@high","codex-sol@high"],"on_unavailable":%q}`, mode)))
		q.GateDo = exhaustedGatePools(nil)
		_, baseErr := a.selectProfile(t.Context(), s)
		q.GateDo = exhaustedGatePools(map[string]string{"sonnet": "claude"})
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if mode == "wait" {
			if err == nil || exitCode(err) != exitCode(baseErr) || p.chosen != nil || !strings.Contains(err.Error(), reasonRoleExhaustWait) {
				t.Fatalf("wait: %v vs %v", err, baseErr)
			}
		} else if err != nil || p.chosen.row.Profile != "sonnet" || !p.req.work.Fallback {
			t.Fatalf("grade: %v %+v", err, p)
		}
		b, _ := json.Marshal(p.record()["work"])
		if strings.Contains(string(b), `"fallback":true`) != (mode == "grade") {
			t.Fatal(string(b))
		}
	}
}

func TestWorkSeatPending(t *testing.T) {
	a, s, _ := refreshWaitFixture5480(t)
	serveRouting(t, workDoc(`{"seats":["codex-sol@high"],"on_unavailable":"grade"}`))
	workTitle(t, "(work drawing) (grade B, T1)")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	p, err := a.selectProfile(ctx, s)
	if !errors.Is(err, ErrQuotaRefreshPending) || p.req.work.Fallback {
		t.Fatalf("refresh: %v %+v", err, p)
	}
}

func TestWorkOtherRoles(t *testing.T) {
	for _, role := range []string{"reviewer", "consult"} {
		a, s, _ := consultFixture(t)
		s.Role, s.ParentFamily = role, "other"
		serveRouting(t, workDoc(`{"seats":["absent@high"]}`))
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if err != nil || p.req.work != nil || slices.Contains(p.degraded, "work_seats_invalid") {
			t.Fatalf("%s: %v %+v", role, err, p)
		}
	}
}

func TestWorkExplicitProfile(t *testing.T) {
	a, s, _, _ := cmdFixture(t)
	workTitle(t, "(work drawing) (grade B, T1)")
	serveRouting(t, workDoc(`{"seats":["sonnet@high"]}`))
	if err := a.Spawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	events, _ := a.events(s.Job)
	for _, event := range events {
		if event.Kind == "job.placement" {
			rec, _ := event.Payload["selection"].(map[string]any)
			if rec["mode"] != "override" || rec["profile"] != s.Profile || rec["work"] != nil {
				t.Fatal(rec)
			}
			return
		}
	}
	t.Fatal("missing placement")
}

func TestPlanWork(t *testing.T) {
	a, _, _, _, out := planFixture(t)
	serveRouting(t, workDoc(`{"seats":["sonnet@high"]}`))
	args := []string{"--grade", "A", "--t", "T1"}
	for _, extra := range [][]string{nil, {"--work", "Drawing"}} {
		out.Reset()
		if err := a.planCmd(t.Context(), append(args, extra...)); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		if strings.Contains(out.String(), "\nwork ") != (extra != nil) || extra != nil && !strings.Contains(out.String(), "work drawing seats=sonnet@high on_unavailable=wait used=true") {
			t.Fatal(out.String())
		}
	}
	for _, extra := range [][]string{{"--work", ""}, {"--work", "bad_name"}, {"--work", "drawing", "--role", "consult"}, {"--work", "drawing", "--role", "reviewer", "--author-family", "other"}} {
		if err := a.planCmd(t.Context(), append(args, extra...)); exitCode(err) != exitUsage {
			t.Fatalf("%v: %v", extra, err)
		}
	}
}

func TestWorkOpensEscalationGate(t *testing.T) {
	a, s, q := escalationFixture(t)
	serveRouting(t, workDoc(drawingRule))
	workTitle(t, "(grade A, T1) (work drawing)")
	for _, tc := range []struct {
		left, right float64
		want        string
	}{{20, 35, "sonnet"}, {35, 20, "codex-sol"}} {
		q.PoolViews["claude"] = riskPool(tc.left, 8)
		q.PoolViews["codex"] = riskPool(tc.right, 8)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatalf("%+v: %v", tc, err)
		}
		rec := p.record()
		if p.chosen.row.Profile != tc.want || p.chosen.row.Gate != escalationGate || p.req.allowEscalation {
			t.Fatalf("%+v: %v", tc, rec)
		}
		for _, profile := range []string{"sonnet", "codex-sol"} {
			if reason := candOutcome(rec, profile, "high")["reason"]; reason == "gate_class" {
				t.Fatalf("%+v: %s stayed closed: %v", tc, profile, rec)
			}
		}
	}
}

// The gate opens for an active list alone: every other case chooses and records
// what a document without work entries does.
func TestWorkEscalationGateStaysClosed(t *testing.T) {
	for _, tc := range []struct{ name, entry, title, role string }{
		{"no mark", drawingRule, "(grade A, T1)", "implementer"},
		{"empty list", `{"seats":[]}`, "(work drawing) (grade A, T1)", "implementer"},
		{"void list", `{"seats":["sonnet@high","opus@high"]}`, "(work drawing) (grade A, T1)", "implementer"},
		{"other role", drawingRule, "(work drawing) (grade A, T1)", "reviewer"},
	} {
		a, s, _ := escalationFixture(t)
		s.Role, s.ParentFamily = tc.role, "other"
		workTitle(t, "(grade A, T1)")
		base, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatalf("%s: base: %v", tc.name, err)
		}
		serveRouting(t, workDoc(tc.entry))
		workTitle(t, tc.title)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if p.chosen.row.Profile != base.chosen.row.Profile || !reflect.DeepEqual(p.record()["candidates"], base.record()["candidates"]) {
			t.Fatalf("%s changed selection: %v", tc.name, p.record())
		}
		for _, profile := range []string{"sonnet", "codex-sol"} {
			if reason := candOutcome(p.record(), profile, "high")["reason"]; reason != "gate_class" {
				t.Fatalf("%s: %s reads %v", tc.name, profile, reason)
			}
		}
	}
}

func TestWorkGateFallbackClosesEscalation(t *testing.T) {
	a, s, q := escalationFixture(t)
	serveRouting(t, workDoc(`{"seats":["codex-sol@high"],"on_unavailable":"grade"}`))
	q.GateDo = exhaustedGatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
	workTitle(t, "(work drawing) (grade A, T1)")
	p, err := a.selectProfile(t.Context(), s)
	if err != nil || p.chosen.row.Profile != "opus" || !p.req.work.Fallback {
		t.Fatalf("%v %+v", err, p)
	}
	for _, profile := range []string{"sonnet", "codex-sol"} {
		if reason := candOutcome(p.record(), profile, "high")["reason"]; reason != "gate_class" {
			t.Fatalf("%s reads %v in the grade fallback", profile, reason)
		}
	}
}

// A listed rung the launch check would refuse, and a consult_only rung, stay
// closed beside an escalation rung of the same list that opens.
func TestWorkKeepsGatesClosed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*App, *fakeQuota)
	}{
		{"consult_only", func(_ *App, q *fakeQuota) { q.CatalogRows[3].Gate = consultOnlyGate }},
		{"own gate name", func(a *App, _ *fakeQuota) {
			seat := a.Policy.Profiles["codex-sol"]
			seat.Gate = "own-gate"
			a.Policy.Profiles["codex-sol"] = seat
		}},
		{"agy", func(a *App, _ *fakeQuota) {
			seat := a.Policy.Profiles["codex-sol"]
			seat.Kind = "agy"
			a.Policy.Profiles["codex-sol"] = seat
		}},
	} {
		a, s, q := escalationFixture(t)
		a.Policy.Profiles = maps.Clone(a.Policy.Profiles)
		tc.change(a, q)
		// The closed rung has the most room, so it would win if it opened.
		q.PoolViews["codex"] = riskPool(1, 8)
		serveRouting(t, workDoc(drawingRule))
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if p.chosen.row.Profile != "sonnet" || candOutcome(p.record(), "codex-sol", "high")["reason"] != "gate_class" {
			t.Fatalf("%s: %v", tc.name, p.record())
		}
	}
}

func TestWorkAliasWithOwnGateStaysClosed(t *testing.T) {
	a, s, _ := escalationFixture(t)
	seats := maps.Clone(a.Policy.Profiles)
	canon := seats["sonnet"]
	maps.DeleteFunc(seats, func(_ string, seat Seat) bool { return seat.Canon == "sonnet" })
	alias := canon
	alias.Gate = "own-gate"
	canon.Roles = []string{"reviewer"}
	seats["sonnet"], seats["sonnet-gated"] = canon, alias
	a.Policy.Profiles = seats
	serveRouting(t, workDoc(`{"seats":["sonnet@high"]}`))
	workTitle(t, "(work drawing) (grade A, T1)")
	p, err := a.selectProfile(t.Context(), s)
	if err == nil || p.chosen != nil {
		t.Fatalf("%v %+v", err, p)
	}
	// The row reports its canonical seat's reason; the alias must add no seat.
	if reason := candOutcome(p.record(), "sonnet", "high")["reason"]; reason != "seat_role" {
		t.Fatalf("%v", p.record())
	}
	for _, c := range p.cands {
		if c.seatName == "sonnet-gated" {
			t.Fatalf("the gated alias was seated: %v", p.record())
		}
	}
}

// rowLaunchQuota answers a launch with the catalog rung the request names, as
// the native launch does, gate included.
type rowLaunchQuota struct{ *fakeQuota }

func (q rowLaunchQuota) Launch(_ context.Context, r QuotaRequest) (Launch, error) {
	q.mu.Lock()
	q.Calls = append(q.Calls, r)
	q.mu.Unlock()
	for _, row := range q.CatalogRows {
		if row.Profile == r.Profile && row.Effort == r.Effort {
			return Launch{Profile: row.Profile, ModelID: row.ModelID, Effort: row.Effort, Grade: row.Grade, Gate: row.Gate, Pool: row.Pool}, nil
		}
	}
	return Launch{}, fail(exitConfig, "no rung %s@%s", r.Profile, r.Effort)
}

func TestWorkEscalationSpawnThroughHub(t *testing.T) {
	a, s, _, hub, _ := hubFixture(t, gitState{pushed: true}, "wk/feat", hubHosts())
	rows := []CatalogRow{
		{Profile: "sonnet", Effort: "high", Grade: "A", Pool: "claude", Gate: escalationGate, ModelID: "sonnet-m"},
		{Profile: "codex-sol", Effort: "high", Grade: "S", Pool: "codex", Gate: escalationGate, ModelID: "sol-m"},
	}
	q := &fakeQuota{CatalogRows: rows, GateDo: gatePools(map[string]string{"sonnet": "claude", "codex-sol": "codex"}),
		PoolViews: map[string]PoolView{"claude": riskPool(35, 8), "codex": riskPool(20, 8)}}
	a.Quota = rowLaunchQuota{q}
	source, ok := a.Source.(*fakePlacementSource)
	if !ok {
		t.Fatalf("unexpected placement source %T", a.Source)
	}
	keys := map[string]string{"claude": "claude:0123456789abcdef", "codex": "codex:0123456789abcdef"}
	for _, key := range keys {
		source.accounts[key] = SharedAccount{Key: key, Observed: true, Fresh: true, MeasuredAt: a.Now()}
	}
	source.presenceDo = func() (records []PresenceRecord) {
		for _, host := range []string{"h1", "h2"} {
			for _, key := range keys {
				records = append(records, PresenceRecord{HostID: host, AccountKey: key, LastSeen: a.Now()})
			}
		}
		return records
	}
	source.quotaDo = func(key string) *PoolView {
		pool, _, _ := strings.Cut(key, ":")
		view := q.PoolViews[pool]
		view.Blocking = ptrF(0)
		return &view
	}
	serveRouting(t, workDoc(drawingRule))
	useFakeHK(t).SetTask("42", `{"id":42,"title":"(work drawing) (grade A, T1)","state":"ready","refs":{},"created_at":"2026-01-01T00:00:00Z"}`)
	brief := a.Home + "/brief.md"
	if err := os.WriteFile(brief, []byte("Implement the change.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Profile, s.Prompt, s.Label, s.T, s.Owner, s.Containment = "auto", brief, "job-a", "T1", "parent", "hk:12"
	if err := a.Spawn(t.Context(), s); err != nil {
		t.Fatalf("%v: %s", err, a.Out)
	}
	if len(hub.spawns) != 1 {
		t.Fatalf("hub spawns: %+v", hub.spawns)
	}
	args := hub.spawns[0].Args
	profile, effort := indexArg(args, "-m"), indexArg(args, "--effort")
	if profile < 0 || args[profile+1] != "codex-sol" || effort < 0 || args[effort+1] != "high" || slices.Contains(args, "--allow-escalation") {
		t.Fatalf("args: %v", args)
	}

	// The node's side of the same request (ExecuteNode): parse the arguments,
	// bind them to its directory and run Spawn's launch check.
	sent, err := parseSpawn(args)
	if err != nil {
		t.Fatal(err)
	}
	dir := a.Home + "/node"
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	node := testApp(t)
	node.Quota, node.Runner = rowLaunchQuota{q}, &fakeRunner{}
	bound := bindNodeSpawn(sent, LaunchDir{Path: dir}, brief, "workspace")
	bound.DryRun = true
	q.Calls = nil
	if err := node.Spawn(t.Context(), bound); err != nil {
		t.Fatalf("node refused the chosen rung: %v", err)
	}
	if len(q.Calls) == 0 || q.Calls[0].Profile != "codex-sol" || q.Calls[0].Effort != "high" || bound.AllowEscalation {
		t.Fatalf("the node's launch check did not run: %+v", q.Calls)
	}
}

const nextRules = `{"drawing":{"seats":["codex-sol@high"],"on_unavailable":"backup"},"backup":{"seats":["sonnet@high"],"on_unavailable":%q}}`

func TestWorkNextList(t *testing.T) {
	const second = `"name":"drawing","next":"backup","on_unavailable":%q,"seats":["sonnet@high"],"used":true`
	for _, tc := range []struct {
		name, mode, chosen, record string
		admitted                   map[string]string
		escalation                 bool
	}{
		{"first list serves", "wait", "codex-sol", `{"name":"drawing","on_unavailable":"backup","seats":["codex-sol@high"],"used":true}`,
			map[string]string{"codex-sol": "codex", "sonnet": "claude"}, false},
		{"second list serves", "wait", "sonnet", "{" + fmt.Sprintf(second, "wait") + "}",
			map[string]string{"sonnet": "claude", "opus": "claude"}, false},
		{"second list opens escalation", "wait", "sonnet", "{" + fmt.Sprintf(second, "wait") + "}",
			map[string]string{"sonnet": "claude", "opus": "claude"}, true},
		{"both exhausted, wait", "wait", "", "{" + fmt.Sprintf(second, "wait") + "}",
			map[string]string{"opus": "claude"}, false},
		{"both exhausted, grade", "grade", "opus", `{"fallback":true,` + fmt.Sprintf(second, "grade") + "}",
			map[string]string{"opus": "claude"}, false},
	} {
		a, s, q := consultFixture(t)
		if tc.escalation {
			q.CatalogRows[0].Gate = escalationGate
		}
		if tc.chosen == "" || tc.chosen == "opus" {
			// Sonnet draws on the codex account, so codex-sol's refusal
			// exhausts the second list too and leaves opus admitted.
			q.CatalogRows[0].Pool = "codex"
		}
		serveRouting(t, worksDoc(fmt.Sprintf(nextRules, tc.mode)))
		q.GateDo = exhaustedGatePools(nil)
		_, baseErr := a.selectProfile(t.Context(), s)
		q.GateDo = exhaustedGatePools(tc.admitted)
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if tc.chosen == "" {
			if err == nil || exitCode(err) != exitCode(baseErr) || p.chosen != nil || !strings.Contains(err.Error(), reasonRoleExhaustWait) {
				t.Fatalf("%s: %v vs %v", tc.name, err, baseErr)
			}
		} else if err != nil || p.chosen.row.Profile != tc.chosen {
			t.Fatalf("%s: %v %+v", tc.name, err, p)
		}
		if got := workRecord(t, p); got != tc.record {
			t.Fatalf("%s: record %s, want %s", tc.name, got, tc.record)
		}
	}
}

func TestWorkNextListKeepsExclusions(t *testing.T) {
	a, s, _ := consultFixture(t)
	serveRouting(t, worksDoc(`{"drawing":{"seats":["sonnet@high"],"on_unavailable":"backup"},"backup":{"seats":["opus@high","codex-sol@high"]}}`))
	workTitle(t, "(work drawing) (grade A, T1)")
	s.failedHarnesses = []string{"claude"}
	p, err := a.selectProfile(t.Context(), s)
	if err != nil || p.chosen.row.Profile != "codex-sol" || p.req.work.Next != "backup" || candOutcome(p.record(), "opus", "high")["reason"] != "harness_launch_proof_failed" {
		t.Fatalf("%v %+v", err, p)
	}
}

// A seat of the first list set aside as quota unread marks the refusal of the
// pass that follows, which does not judge it.
func TestWorkRetryKeepsUnreadSeats(t *testing.T) {
	for _, entry := range []string{
		fmt.Sprintf(nextRules, "wait"),
		`{"drawing":{"seats":["codex-sol@high"],"on_unavailable":"grade"}}`,
	} {
		a, s, q := escalationFixture(t)
		serveRouting(t, worksDoc(entry))
		q.GateDo = exhaustedGatePools(nil)
		a.SpawnSeatExcluded = func(_, profile, _ string) bool { return profile == "codex-sol" }
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if !errors.Is(err, ErrQuotaUnreadSeats) || p.chosen != nil || strings.Count(err.Error(), ErrQuotaUnreadSeats.Error()+":") != 1 {
			t.Fatalf("%s: %v", entry, err)
		}
	}
}

func TestWorkNextListVoid(t *testing.T) {
	for _, seats := range []string{`["absent@high"]`, `["builder-opus@high"]`, `["sonnet@high","opus@high"]`} {
		a, s, q := consultFixture(t)
		serveRouting(t, worksDoc(`{"drawing":{"seats":["codex-sol@high"],"on_unavailable":"backup"},"backup":{"seats":`+seats+`,"on_unavailable":"grade"}}`))
		q.GateDo = exhaustedGatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
		workTitle(t, "(work drawing) (grade A, T1)")
		var warnings bytes.Buffer
		a.Err = &warnings
		p, err := a.selectProfile(t.Context(), s)
		if err == nil || p.chosen != nil || !strings.Contains(err.Error(), reasonRoleExhaustWait) {
			t.Fatalf("%s: %v %+v", seats, err, p)
		}
		if !slices.Contains(p.degraded, "work_seats_invalid") || !strings.Contains(warnings.String(), "work_seats_invalid: work backup") {
			t.Fatalf("%s: %v %s", seats, p.degraded, warnings.String())
		}
		if got := workRecord(t, p); got != `{"name":"drawing","on_unavailable":"backup","seats":["codex-sol@high"],"used":true}` {
			t.Fatalf("%s: record %s", seats, got)
		}
	}
}

func TestWorkNextListValidation(t *testing.T) {
	for _, tc := range []struct{ name, works, want string }{
		{"missing entry", `{"drawing":{"on_unavailable":"backup"}}`, `routing work "drawing": unknown on_unavailable "backup"`},
		{"no seats", `{"drawing":{"on_unavailable":"backup"},"backup":{}}`, `routing work "drawing": on_unavailable "backup" has no seats`},
		{"empty seats", `{"drawing":{"on_unavailable":"backup"},"backup":{"seats":[]}}`, `routing work "drawing": on_unavailable "backup" has no seats`},
		{"chain", `{"drawing":{"on_unavailable":"backup"},"backup":{"seats":["opus@high"],"on_unavailable":"third"},"third":{"seats":["opus@high"]}}`, `routing work "drawing": on_unavailable "backup" names a further entry`},
		{"self reference", `{"drawing":{"seats":["opus@high"],"on_unavailable":"drawing"}}`, `routing work "drawing": on_unavailable "drawing" names a further entry`},
		{"entry named wait", `{"wait":{"seats":["opus@high"]}}`, `routing work "wait": reserved name`},
		{"entry named grade", `{"grade":{"seats":["opus@high"]}}`, `routing work "grade": reserved name`},
	} {
		_, err := parseRoutingDoc(worksDoc(tc.works))
		// Entries are checked in map order, so a chain can be reported for
		// either of its links.
		if err == nil || !strings.Contains(err.Error(), tc.want) && (tc.name != "chain" || !strings.Contains(err.Error(), `routing work "backup"`)) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	for _, next := range []string{"", "wait", "grade"} {
		works := fmt.Sprintf(`{"drawing":{"on_unavailable":"backup"},"backup":{"seats":["opus@high"],"on_unavailable":%q}}`, next)
		if _, err := parseRoutingDoc(worksDoc(works)); err != nil {
			t.Errorf("%q: %v", next, err)
		}
	}
}

func TestWorkNextListWaitsForRefresh(t *testing.T) {
	rows := []CatalogRow{
		{Profile: "codex-sol", Effort: "high", Grade: "B", Pool: "codex", Gate: "default", ModelID: "m"},
		{Profile: "sonnet", Effort: "high", Grade: "B", Pool: "claude", Gate: "default", ModelID: "m"},
	}
	a, s, q := selFixture(t, "B", rows, map[string]PoolView{"claude": riskPool(30, 8)}, []string{"codex", "claude"})
	q.GateDo = gatePools(map[string]string{"codex-sol": "codex", "sonnet": "claude"})
	source, ok := a.Source.(*fakePlacementSource)
	if !ok {
		t.Fatalf("unexpected placement source %T", a.Source)
	}
	key := "codex:0000000000000001"
	source.accounts[key] = SharedAccount{Key: key, Observed: true, Fresh: false, MeasuredAt: a.Now().Add(-time.Hour)}
	a.ScheduleQuotaRefresh = func(string, string, time.Duration) bool { return true }
	serveRouting(t, worksDoc(fmt.Sprintf(nextRules, "wait")))
	workTitle(t, "(work drawing) (grade B, T1)")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	p, err := a.selectProfile(ctx, s)
	if !errors.Is(err, ErrQuotaRefreshPending) || p.chosen != nil || p.req.work.Next != "" {
		t.Fatalf("refresh: %v %+v", err, p)
	}
}

func TestPlanWorkNextList(t *testing.T) {
	a, q, _, _, out := planFixture(t)
	serveRouting(t, worksDoc(`{"drawing":{"seats":["opus@high"],"on_unavailable":"backup"},"backup":{"seats":["sonnet@high"]}}`))
	if err := a.planCmd(t.Context(), []string{"--grade", "A", "--t", "T1", "--work", "drawing"}); err != nil {
		t.Fatalf("%v %s %v", err, out, q.CatalogRows)
	}
	if want := "work drawing seats=sonnet@high on_unavailable=wait used=true fallback=false next=backup\n"; !strings.Contains(out.String(), want) {
		t.Fatal(out.String())
	}
}
