package fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// raiseEntry is the unused_raise value the tests turn on.
const raiseEntry = `[{"pool":"claude","grades":["A","A+"],"row":"opus@medium","min_unused_pct":50,"horizon_hours":24}]`

func raiseRows() []CatalogRow {
	return []CatalogRow{
		{Profile: "sonnet", Effort: "medium", Grade: "A", Pool: "claude", Gate: "default", ModelID: "sonnet-m"},
		{Profile: "opus", Effort: "medium", Grade: "S", Pool: "claude", Gate: "default", ModelID: "opus-m"},
	}
}

// raisePolicyFile writes the built-in pool order with unused_raise set to
// entries; "" leaves the key out.
func raisePolicyFile(t *testing.T, entries string) string {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(defaultPoolOrder, &doc); err != nil {
		t.Fatal(err)
	}
	if entries != "" {
		doc["unused_raise"] = json.RawMessage(entries)
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "pool-order.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func raiseFixture(t *testing.T, grade string, claude PoolView, entries string) (*App, Spawn, *fakeQuota) {
	t.Helper()
	a, s, q := selFixture(t, grade, raiseRows(), map[string]PoolView{"claude": claude}, []string{"claude"})
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
	a.Config.Local["pool_policy"] = raisePolicyFile(t, entries)
	return a, s, q
}

func raiseSelect(t *testing.T, a *App, s Spawn) (*selPlan, map[string]any) {
	t.Helper()
	sel, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	return sel, sel.record()["chosen"].(map[string]any)
}

// wantUnraised checks the choice an unraised request makes in these fixtures:
// the lowest fitting row, with no mark.
func wantUnraised(t *testing.T, chosen map[string]any, seat string) {
	t.Helper()
	if chosen["seat"] != seat || chosen["raised_from"] != nil {
		t.Fatalf("chosen = %v raised_from=%v, want an unmarked %s", chosen["seat"], chosen["raised_from"], seat)
	}
}

func TestUnusedRaiseMarksTheNamedRow(t *testing.T) {
	for _, grade := range []string{"A"} {
		a, s, _ := raiseFixture(t, grade, riskPool(30, 8), raiseEntry)
		sel, chosen := raiseSelect(t, a, s)
		rec := sel.record()
		if chosen["seat"] != "opus" || chosen["effort"] != "medium" || chosen["grade"] != "S" {
			t.Fatalf("chosen %v, want opus@medium", chosen)
		}
		from, _ := chosen["raised_from"].(map[string]any)
		if from["row"] != "sonnet@medium" || from["grade"] != "A" || from["unused_at_reset_pct"] != 70.0 || from["reset_hours"] != 8.0 {
			t.Fatalf("raised_from = %v", from)
		}
		// The task keeps its grade.
		if got := rec["requested"].(map[string]any)["grade"]; got != grade {
			t.Fatalf("requested grade %v, want %s", got, grade)
		}
		if got := candOutcome(rec, "sonnet", "medium")["outcome"]; got != "below_choice" {
			t.Fatalf("sonnet outcome %v", got)
		}
		job := jobSelection(Spawn{Sel: rec}, "local")["chosen"].(map[string]any)
		if job["raised_from"] == nil || job["grade"] != "S" {
			t.Fatalf("job selection loses the mark: %v", job)
		}
		if got := raisedReason(rec, "opus"); got != "raised from sonnet@medium: 70 % unused, reset in 8 h" {
			t.Fatalf("reason = %q", got)
		}
		if got := raisedReason(rec, "sonnet"); got != "" {
			t.Fatalf("another seat carries the mark: %q", got)
		}
	}
}

// Without the key the decision is the one made before the key existed, and an
// empty list is no key.
func TestUnusedRaiseAbsentChangesNothing(t *testing.T) {
	a, s, _ := raiseFixture(t, "A", riskPool(30, 8), "")
	path := a.Config.Local["pool_policy"].(string)
	sel, chosen := raiseSelect(t, a, s)
	wantUnraised(t, chosen, "sonnet")
	if got := candOutcome(sel.record(), "opus", "medium")["outcome"]; got != "below_choice" {
		t.Fatalf("opus outcome %v", got)
	}
	want, err := json.Marshal(sel.record())
	if err != nil {
		t.Fatal(err)
	}
	empty, err := os.ReadFile(raisePolicyFile(t, "[]"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, empty, 0o600); err != nil {
		t.Fatal(err)
	}
	sel, _ = raiseSelect(t, a, s)
	if got, _ := json.Marshal(sel.record()); string(got) != string(want) {
		t.Fatalf("an empty list changed the record:\n%s\n%s", got, want)
	}
	builtin, err := loadPoolPolicyNamedBy("", "")
	if err != nil || builtin.UnusedRaise != nil {
		t.Fatalf("built-in order carries unused_raise: %v %v", builtin.UnusedRaise, err)
	}
	named, err := LoadPoolPolicy(path)
	if err != nil || len(named.DiffersFromBuiltin) != 0 {
		t.Fatalf("an empty list differs from the built-in order: %v %v", named.DiffersFromBuiltin, err)
	}
}

func TestUnusedRaiseRefusesAnInvalidEntry(t *testing.T) {
	entry := func(pool, grades, row, rest string) string {
		return fmt.Sprintf(`[{"pool":%q,"grades":%s,"row":%q%s}]`, pool, grades, row, rest)
	}
	const ok = `,"min_unused_pct":50,"horizon_hours":24`
	for name, entries := range map[string]string{
		"pool name":        entry("cl aude", `["A"]`, "opus@medium", ok),
		"no grade":         entry("claude", `[]`, "opus@medium", ok),
		"unknown grade":    entry("claude", `["A","Z"]`, "opus@medium", ok),
		"row without @":    entry("claude", `["A"]`, "opus", ok),
		"row empty effort": entry("claude", `["A"]`, "opus@", ok),
		"unknown effort":   entry("claude", `["A"]`, "opus@huge", ok),
		"percent below 0":  entry("claude", `["A"]`, "opus@medium", `,"min_unused_pct":-1,"horizon_hours":24`),
		"percent over 100": entry("claude", `["A"]`, "opus@medium", `,"min_unused_pct":100.1,"horizon_hours":24`),
		"no percent":       entry("claude", `["A"]`, "opus@medium", `,"horizon_hours":24`),
		"hours 0":          entry("claude", `["A"]`, "opus@medium", `,"min_unused_pct":50,"horizon_hours":0`),
		"no hours":         entry("claude", `["A"]`, "opus@medium", `,"min_unused_pct":50`),
		"twice in one":     entry("claude", `["A","A"]`, "opus@medium", ok),
		"two for one pool and grade": `[{"pool":"claude","grades":["A"],"row":"opus@medium"` + ok + `},
			{"pool":"claude","grades":["A+","A"],"row":"sonnet@high"` + ok + `}]`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadPoolPolicy(raisePolicyFile(t, entries)); exitCode(err) != exitConfig {
				t.Fatalf("policy loaded: %v", err)
			}
		})
	}
	both := `[{"pool":"claude","grades":["A"],"row":"opus@medium"` + ok + `},{"pool":"codex","grades":["A"],"row":"codex-sol@high","min_unused_pct":0,"horizon_hours":0.5}]`
	if _, err := LoadPoolPolicy(raisePolicyFile(t, both)); err != nil {
		t.Fatalf("one entry per pool and grade is refused: %v", err)
	}
}

func TestUnusedRaiseOnlyAutomaticImplementers(t *testing.T) {
	for name, change := range map[string]func(*Spawn){
		"reviewer":         func(s *Spawn) { s.Role, s.ParentFamily = "reviewer", "openai" },
		"pinned effort":    func(s *Spawn) { s.Effort = "medium" },
		"allow escalation": func(s *Spawn) { s.AllowEscalation = true },
		"ladder step":      func(s *Spawn) { s.ParentJob, s.OverrideReason = "job-old", "ladder step 1, round 2" },
	} {
		t.Run(name, func(t *testing.T) {
			a, s, _ := raiseFixture(t, "A", riskPool(30, 8), raiseEntry)
			change(&s)
			_, chosen := raiseSelect(t, a, s)
			wantUnraised(t, chosen, "sonnet")
		})
	}
	policy, err := LoadPoolPolicy(raisePolicyFile(t, raiseEntry))
	if err != nil {
		t.Fatal(err)
	}
	opus := raiseRows()[1]
	auto := selReq{grade: "A", automaticImplementer: true}
	if policy.raiseFor(opus, auto) == nil {
		t.Fatal("an automatic implementer request is not raised")
	}
	work := auto
	work.work = &workSelection{}
	if policy.raiseFor(opus, work) != nil || policy.raiseFor(opus, selReq{grade: "A"}) != nil {
		t.Fatal("a work list or another kind of request is raised")
	}
}

func TestUnusedRaiseGradesNotNamed(t *testing.T) {
	for grade, seat := range map[string]string{"B": "sonnet", "S": "opus", "A+": "opus"} {
		t.Run(grade, func(t *testing.T) {
			a, s, _ := raiseFixture(t, grade, riskPool(30, 8), raiseEntry)
			_, chosen := raiseSelect(t, a, s)
			// At A+ and S only opus covers the grade: it is first without a
			// raise, so it is unmarked too.
			wantUnraised(t, chosen, seat)
		})
	}
}

func TestUnusedRaiseCondition(t *testing.T) {
	for name, tc := range map[string]struct {
		reading PoolView
		raised  bool
	}{
		"50 unused, 24 h": {riskPool(50, 24), true},
		"49.9 unused":     {riskPool(50.1, 24), false},
		"24 h 1 min":      {riskPool(30, 24+1.0/60), false},
		"no reset read":   {PoolView{Status: "ok", Class: "spend", Blocking: ptrF(10)}, false},
	} {
		t.Run(name, func(t *testing.T) {
			a, s, _ := raiseFixture(t, "A", tc.reading, raiseEntry)
			_, chosen := raiseSelect(t, a, s)
			if tc.raised != (chosen["raised_from"] != nil) || tc.raised != (chosen["seat"] == "opus") {
				t.Fatalf("raised = %v, want %v: %v", chosen["raised_from"], tc.raised, chosen)
			}
		})
	}
	entry := &UnusedRaise{MinUnusedPct: ptrF(50), HorizonHours: ptrF(24)}
	c := &selCand{raise: entry, risk: true, unused: ptrF(70), resetHrs: ptrF(8)}
	if !c.raiseMet() {
		t.Fatal("a fresh reading inside the condition is not met")
	}
	c.stale = true
	if c.raiseMet() {
		t.Fatal("a stale account reading raises")
	}
}

// ranking lists the ranked candidates as account:seat.
func ranking(p *selPlan) []string {
	out := []string{}
	for _, c := range p.ranked {
		out = append(out, c.accountKey+":"+c.seatName)
	}
	return out
}

// The row moves only ahead of its own account's first row: a second account
// outside the condition, and another pool, keep their places. A host holds one
// account of a pool, so the accounts sit on different hosts.
func TestUnusedRaiseMovesOnlyTheNamedRow(t *testing.T) {
	const soon, other, codex = testClaudeA, testClaudeB, "codex:000000000000000c"
	// soon meets the condition. other resets sooner, so it ranks first, with
	// only 40 % unused.
	readings := map[string]PoolView{soon: riskPool(30, 8), other: riskPool(60, 2), codex: riskPool(40, 100)}
	fixture := func(t *testing.T, entries string) (*App, Spawn, *fakeQuota) {
		a, s, q := threeHostWasteFixture(t, map[string]string{"mac-b": other, "cloud-small": soon, "cloud-tiny": codex}, readings)
		q.CatalogRows = append(raiseRows(), CatalogRow{Profile: "codex-sol", Effort: "medium", Grade: "A", Pool: "codex", Gate: "default", ModelID: "sol-m"})
		q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude", "codex-sol": "codex"})
		a.Config.Local["pool_policy"] = raisePolicyFile(t, strings.Replace(entries, `"A","A+"`, `"B"`, 1))
		return a, s, q
	}
	order := func(t *testing.T, entries string) []string {
		a, s, _ := fixture(t, entries)
		sel, chosen := raiseSelect(t, a, s)
		// The top host holds the account outside the condition.
		wantUnraised(t, chosen, "sonnet")
		return ranking(sel)
	}
	before := order(t, "")
	want := []string{other + ":sonnet", other + ":opus", soon + ":sonnet", soon + ":opus", codex + ":codex-sol"}
	if !slices.Equal(before, want) {
		t.Fatalf("order without the key = %v, want %v", before, want)
	}
	after := order(t, raiseEntry)
	want = []string{other + ":sonnet", other + ":opus", soon + ":opus", soon + ":sonnet", codex + ":codex-sol"}
	if !slices.Equal(after, want) {
		t.Fatalf("order with the key = %v, want %v", after, want)
	}
	// Each host keeps its own mark: with the top host's account refused, the
	// raised row of the second host is chosen, marked.
	a, s, q := fixture(t, raiseEntry)
	gate := q.GateDo
	q.GateDo = func(r QuotaRequest) (string, error) {
		if r.AccountKey == other {
			return "", fail(3, "quota exhausted")
		}
		return gate(r)
	}
	sel, chosen := raiseSelect(t, a, s)
	if chosen["seat"] != "opus" || chosen["raised_from"] == nil || sel.chosen.host != "cloud-small" {
		t.Fatalf("second host choice %v on %s", chosen, sel.chosen.host)
	}
}

// A host that does not offer the row that would be first raises nothing there,
// though a later host with both rows would.
func TestUnusedRaiseMarkIsPerHost(t *testing.T) {
	a, s, q := threeHostWasteFixture(t, map[string]string{"mac-b": testClaudeA, "cloud-small": testClaudeA}, map[string]PoolView{testClaudeA: riskPool(30, 8)})
	q.CatalogRows = raiseRows()
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
	a.Config.Local["pool_policy"] = raisePolicyFile(t, strings.Replace(raiseEntry, `"A","A+"`, `"B"`, 1))
	a.SpawnSeatExcluded = func(host, profile, _ string) bool { return host == "mac-b" && profile == "sonnet" }
	sel, chosen := raiseSelect(t, a, s)
	if sel.chosen.host != "mac-b" {
		t.Fatalf("host %s", sel.chosen.host)
	}
	wantUnraised(t, chosen, "opus")
}

func TestUnusedRaiseAlreadyFirstIsUnmarked(t *testing.T) {
	a, s, _ := raiseFixture(t, "A", riskPool(30, 8), `[{"pool":"claude","grades":["A"],"row":"sonnet@medium","min_unused_pct":50,"horizon_hours":24}]`)
	_, chosen := raiseSelect(t, a, s)
	wantUnraised(t, chosen, "sonnet")
}

// A named row that a gate drops or refuses leaves the choice made without the
// key, unmarked.
func TestUnusedRaiseNamedRowNotAdmitted(t *testing.T) {
	t.Run("catalog gate", func(t *testing.T) {
		a, s, q := raiseFixture(t, "A", riskPool(30, 8), raiseEntry)
		q.CatalogRows[1].Gate = "escalation"
		sel, chosen := raiseSelect(t, a, s)
		wantUnraised(t, chosen, "sonnet")
		if got := candOutcome(sel.record(), "opus", "medium")["outcome"]; got != "dropped:gate_class" {
			t.Fatalf("opus outcome %v", got)
		}
	})
	// Quota exhaustion is cached per account for the rows after it; a raised
	// row's is not, or the row it moved ahead of would be skipped.
	for name, refusal := range map[string]error{
		"quota exhausted":  fail(3, "quota exhausted"),
		"role refused":     fail(exitSeatRefused, "refused"),
		"host unreachable": fail(exitUnreachable, "unreachable"),
	} {
		t.Run(name, func(t *testing.T) {
			a, s, q := raiseFixture(t, "A", riskPool(30, 8), raiseEntry)
			gate := q.GateDo
			asked := 0
			q.GateDo = func(r QuotaRequest) (string, error) {
				if r.Profile == "opus" {
					asked++
					return "", refusal
				}
				return gate(r)
			}
			_, chosen := raiseSelect(t, a, s)
			wantUnraised(t, chosen, "sonnet")
			if asked != 1 {
				t.Fatalf("opus asked %d times", asked)
			}
		})
	}
}

// A seat the raise moved behind keeps the mark the pool policy gave it.
func TestUnusedRaiseKeepsThePolicySeatMark(t *testing.T) {
	a, s, _ := raiseFixture(t, "A", riskPool(30, 8), raiseEntry)
	var doc map[string]any
	b, err := os.ReadFile(a.Config.Local["pool_policy"].(string))
	if err != nil || json.Unmarshal(b, &doc) != nil {
		t.Fatal(err)
	}
	doc["seats"] = map[string]any{"claude": map[string]any{"A": "sonnet@medium"}}
	b, _ = json.Marshal(doc)
	if err := os.WriteFile(a.Config.Local["pool_policy"].(string), b, 0o600); err != nil {
		t.Fatal(err)
	}
	sel, chosen := raiseSelect(t, a, s)
	if chosen["seat"] != "opus" {
		t.Fatalf("chosen %v", chosen)
	}
	if got := candOutcome(sel.record(), "sonnet", "medium")["seat_source"]; got != "policy" {
		t.Fatalf("sonnet seat_source %v", got)
	}
}

func TestUnusedRaiseShadowAgrees(t *testing.T) {
	a, s, q := threeHostWasteFixture(t, map[string]string{"mac-b": testClaudeA, "cloud-tiny": testClaudeB}, map[string]PoolView{
		testClaudeA: riskPool(30, 8),
		testClaudeB: {Status: "ok", Class: "spend", Blocking: ptrF(40)},
	})
	q.CatalogRows = raiseRows()
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
	a.Config.Local["pool_policy"] = raisePolicyFile(t, strings.Replace(raiseEntry, `"A","A+"`, `"B"`, 1))
	events := shadowEvents(a)
	sel, chosen := raiseSelect(t, a, s)
	if chosen["seat"] != "opus" || chosen["raised_from"] == nil || sel.chosen.host != "mac-b" {
		t.Fatalf("live choice %v", chosen)
	}
	w := shadowEventOf(t, *events).Shadow.WasteFirst
	if w == nil || w.Outcome != "agree" || w.Choice == nil || w.Choice.Seat != "opus" || w.Choice.AccountKey != testClaudeA {
		t.Fatalf("waste_first arm %+v", w)
	}
}

func TestSimulateUnusedRaise(t *testing.T) {
	doc := filepath.Join(t.TempDir(), "selection.json")
	body := `{"now":"2026-10-31T08:50:00Z","grade":"A","role":"implementer",
	  "pools":[{"id":"claude","class":"spend","used_pct":31,"resets_at":"2026-10-31T16:50:00Z","window":"7d"}],
	  "candidates":[{"profile":"sonnet","effort":"medium","grade":"A","pool":"claude","gate":"default","model_id":"sonnet-m"},
	    {"profile":"opus","effort":"medium","grade":"S","pool":"claude","gate":"default","model_id":"opus-m"}]}`
	if err := os.WriteFile(doc, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	rec, _, err := runSimulate(t, "--selection", doc, "--policy", raisePolicyFile(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	wantUnraised(t, rec["chosen"].(map[string]any), "sonnet")
	rec, _, err = runSimulate(t, "--selection", doc, "--policy", raisePolicyFile(t, raiseEntry))
	if err != nil {
		t.Fatal(err)
	}
	chosen := rec["chosen"].(map[string]any)
	from, _ := chosen["raised_from"].(map[string]any)
	if chosen["seat"] != "opus" || from["row"] != "sonnet@medium" || from["reset_hours"] != 8.0 {
		t.Fatalf("simulate chosen %v", chosen)
	}
}

// The placement record of a raised job carries the mark as its reason; an
// unraised job's carries none.
func TestUnusedRaisePlacementReason(t *testing.T) {
	for name, tc := range map[string]struct {
		entries, want string
	}{
		"raised":   {`[{"pool":"example","grades":["B"],"row":"cmd-dsflash41@high","min_unused_pct":50,"horizon_hours":24}]`, "raised from cmd-dsflash41@medium: 70 % unused, reset in 8 h"},
		"unraised": {"", ""},
	} {
		t.Run(name, func(t *testing.T) {
			a, s, _, _ := cmdFixture(t)
			h := placementServer(t, a)
			s.Profile = "auto"
			q := a.Quota.(*fakeQuota)
			q.CatalogRows = []CatalogRow{
				{Profile: "cmd-dsflash41", Effort: "medium", Grade: "B", Pool: "example", Gate: "default", ModelID: "provider/example-model"},
				{Profile: "cmd-dsflash41", Effort: "high", Grade: "A+", Pool: "example", Gate: "default", ModelID: "provider/example-model"},
			}
			if tc.entries == "" {
				q.CatalogRows = q.CatalogRows[1:]
			}
			q.GateDo = gatePools(map[string]string{"cmd-dsflash41": "example"})
			a.Config.Local["pool_policy"] = raisePolicyFile(t, tc.entries)
			key := "example:0123456789abcdef"
			reading := riskPool(30, 8)
			q.PoolViews = map[string]PoolView{"example": reading}
			a.Source = &fakePlacementSource{
				presence: []PresenceRecord{{HostID: "local", AccountKey: key, LastSeen: a.Now()}},
				accounts: map[string]SharedAccount{key: {Key: key, Observed: true, Fresh: true, Quota: &reading}},
			}
			if err := a.Spawn(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			if r := onePlacement(t, h); r.Outcome != "placed" || r.Reason != tc.want {
				t.Fatalf("placement outcome=%s reason=%q, want placed %q", r.Outcome, r.Reason, tc.want)
			}
		})
	}
}

// The trace the hub keeps carries the mark, and a placed reason keeps the
// state reason ahead of it.
func TestUnusedRaiseTraceAndPlacedReason(t *testing.T) {
	a := testApp(t)
	sel := map[string]any{"chosen": map[string]any{"seat": "opus", "raised_from": map[string]any{"row": "sonnet@medium", "unused_at_reset_pct": 62.44, "reset_hours": 5.26}}}
	const mark = "raised from sonnet@medium: 62.4 % unused, reset in 5.3 h"
	s := Spawn{Profile: "opus", Sel: sel, placement: &placementDecision{}}
	if got := a.buildPlacementTrace(s, "").Raised; got != mark {
		t.Fatalf("trace raised = %q", got)
	}
	// A launch-proof fallback's selection replaces the spawn's own.
	s.placement.selection = map[string]any{"chosen": map[string]any{"seat": "codex-sol"}}
	if got := s.placement.raised(s, "codex-sol"); got != "" {
		t.Fatalf("the replaced seat's mark follows the fallback: %q", got)
	}
	for _, tc := range [][3]string{{"", mark, mark}, {"hub_down", "", "hub_down"}, {"hub_down", mark, "hub_down; " + mark}, {"", "", ""}} {
		if got := PlacedReason(tc[0], tc[1]); got != tc[2] {
			t.Errorf("PlacedReason(%q, %q) = %q, want %q", tc[0], tc[1], got, tc[2])
		}
	}
}
