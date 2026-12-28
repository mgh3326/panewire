package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleetevent"
)

// hk 11294: a pool over its line under a standing announced reset waits for
// pass 2 of the host walk, on every host (docs/placement.md).

// overLineFixture puts pool codex on mac-b, ranked first, and pool claude on
// cloud-small, with the 7d readings read through the production reader.
func overLineFixture(t *testing.T, codexUsed, claudeUsed float64) *annFixture {
	t.Helper()
	f := newAnnFixture(t, []string{"codex", "claude"}, map[string][]annBucket{"codex": {{"7d", codexUsed, hoursD(156)}}, "claude": {{"7d", claudeUsed, hoursD(30)}}})
	src := f.a.Source.(annSource)
	src.hosts = []HostView{{Name: "mac-b", Connected: true, LoadRatio: ptrF(0.1)}, {Name: "cloud-small", Connected: true, LoadRatio: ptrF(0.5)}}
	src.presence = []PresenceRecord{{HostID: "mac-b", AccountKey: f.keys["codex"], LastSeen: f.now}, {HostID: "cloud-small", AccountKey: f.keys["claude"], LastSeen: f.now}}
	f.a.Config.Hosts = map[string]map[string]any{"mac-b": {"tags": []any{"macos"}}, "cloud-small": {"tags": []any{"linux"}}}
	f.a.Config.HostOrder = []string{"mac-b", "cloud-small"}
	f.a.Config.Local["spawn"] = false
	return f
}

// overLineEntry is halfway from set to reset with a baseline of 0% used, so
// the line now reads 49.5%.
func overLineEntry(f *annFixture) AnnouncedResetEntry {
	e := f.entry("codex", 10*time.Hour, annBucket{"7d", 0, hoursD(156)})
	e.SetAt = e.At.Add(-20 * time.Hour)
	return e
}

// wantWalk checks the choice, its host and the ranked host rows as host/pass.
func wantWalk(t *testing.T, sel *selPlan, pool, host string, passes ...string) {
	t.Helper()
	if sel.chosen == nil || sel.chosen.row.Pool != pool || sel.chosen.host != host {
		t.Fatalf("chosen %+v, want pool %s on %s", sel.chosen, pool, host)
	}
	if got := hostPasses(sel); !slices.Equal(got, passes) {
		t.Fatalf("host rows %v, want %v", got, passes)
	}
}

func wasteOf(t *testing.T, events []fleetevent.Event) *fleetevent.WasteFirst {
	t.Helper()
	w := shadowEventOf(t, events).Shadow.WasteFirst
	if w == nil {
		t.Fatal("no waste_first arm")
	}
	return w
}

func TestHostFirstAnnouncedPaceAcrossHosts_T11294(t *testing.T) {
	cleared := func(f *annFixture) AnnouncedResetEntry {
		e := overLineEntry(f)
		at := f.now
		e.ClearedAt, e.ClearedBy, e.ClearReason = &at, "fixture", "not coming"
		return e
	}
	for _, tc := range []struct {
		name       string
		used       float64
		entry      func(*annFixture) AnnouncedResetEntry
		pool, host string
	}{
		{"over the line waits for pass 2", 75, overLineEntry, "claude", "cloud-small"},
		{"under the line", 40, overLineEntry, "codex", "mac-b"},
		{"on the line", 49.5, overLineEntry, "codex", "mac-b"},
		{"no entry", 75, nil, "codex", "mac-b"},
		{"cleared entry", 75, cleared, "codex", "mac-b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := overLineFixture(t, tc.used, 10)
			if tc.entry != nil {
				f.setDoc(t, tc.entry(f))
			}
			events := shadowEvents(f.a)
			sel := f.selectNow(t)
			wantWalk(t, sel, tc.pool, tc.host, "mac-b/1", "cloud-small/1")
			if tc.pool == "codex" {
				return
			}
			row := hostRow(t, sel, "mac-b")
			if row["outcome"] != "no_candidate_present" || len(row["tried"].([]any)) != 0 {
				t.Fatalf("mac-b holds no pass 1 candidate: %v", row)
			}
			if got := outcomeOf(t, sel, "codex-luna"); got != "below_choice" {
				t.Fatalf("over-line outcome = %q, want below_choice", got)
			}
			if w := wasteOf(t, *events); w.Choice == nil || w.Choice.AccountKey != f.keys["claude"] || w.LeftUnspent != nil {
				t.Fatalf("waste_first must not name the over-line account: %+v", w)
			}
		})
	}
}

// Pass 2 refuses and delays nothing: when the other pool cannot do the work,
// the over-line pool does.
func TestHostFirstAnnouncedOverLineTakesTheWorkNobodyElseCan_T11294(t *testing.T) {
	refuse := func(*testing.T, *annFixture) func(QuotaRequest) error {
		return func(QuotaRequest) error { return fail(3, "quota exhausted") }
	}
	// The production verdict refuses a pool at its admission cutoff.
	cutoff := func(t *testing.T, f *annFixture) func(QuotaRequest) error {
		f.a.BenchCatalog = func(context.Context) ([]CatalogRow, error) { return f.q.CatalogRows, nil }
		return func(r QuotaRequest) error {
			res := f.a.nativeGate(context.Background(), r, false)
			if res.Code != quotaGateBlocked {
				t.Errorf("admission at the cutoff = %+v, want blocked", res)
			}
			return fail(res.Code, "blocked")
		}
	}
	for _, tc := range []struct {
		name       string
		claudeUsed float64
		gate       func(*testing.T, *annFixture) func(QuotaRequest) error
		// claudeRow is cloud-small's pass 1 outcome.
		claudeRow string
	}{
		{"refused by its gate", 10, refuse, "all_refused"},
		{"spent", 100, nil, "all_refused"},
		{"at its admission cutoff", 99, cutoff, "all_refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := overLineFixture(t, 75, tc.claudeUsed)
			f.setDoc(t, overLineEntry(f))
			if tc.gate != nil {
				gate, refusal := f.q.GateDo, tc.gate(t, f)
				f.q.GateDo = func(r QuotaRequest) (string, error) {
					if r.AccountKey == f.keys["claude"] {
						return "", refusal(r)
					}
					return gate(r)
				}
			}
			events := shadowEvents(f.a)
			sel := f.selectNow(t)
			wantWalk(t, sel, "codex", "mac-b", "mac-b/1", "cloud-small/1", "mac-b/2")
			var rows []string
			for _, h := range sel.record()["hosts"].([]any) {
				if row := h.(map[string]any); row["rank"] != nil {
					rows = append(rows, row["outcome"].(string))
				}
			}
			if want := []string{"no_candidate_present", tc.claudeRow, "chosen"}; !slices.Equal(rows, want) {
				t.Fatalf("host outcomes %v, want %v", rows, want)
			}
			w := wasteOf(t, *events)
			if w.Live == nil || w.Live.Pass != 2 || w.Live.AccountKey != f.keys["codex"] {
				t.Fatalf("live choice must be recorded with pass 2: %+v", w.Live)
			}
			if w.Outcome != shadowNoChoice || w.Choice != nil || w.LeftUnspent != nil {
				t.Fatalf("waste_first must not name the over-line account: %+v", w)
			}
		})
	}
}

// A free rung draws on no paid window, so its pool's line does not make it
// wait; the pool's paid rung still does.
func TestHostFirstAnnouncedOverLineFreeRungStaysInPassOne_T11294(t *testing.T) {
	for _, tc := range []struct {
		name          string
		freeRefused   bool
		profile, host string
	}{
		{"the free rung is admitted", false, "devin-swe2-medium", "mac-b"},
		{"the free rung is refused", true, "codex-luna", "cloud-small"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAnnFixture(t, []string{"devin", "codex"}, map[string][]annBucket{"devin": {{"7d", 75, hoursD(156)}}, "codex": {{"7d", 10, hoursD(30)}}})
			free := CatalogRow{Profile: "devin-swe2-medium", Effort: "medium", Grade: "A", Pool: "devin", Gate: "default", ModelID: "swe-2-medium"}
			f.q.CatalogRows = append(f.q.CatalogRows, free)
			src := f.a.Source.(annSource)
			src.hosts = []HostView{{Name: "mac-b", Connected: true, LoadRatio: ptrF(0.1)}, {Name: "cloud-small", Connected: true, LoadRatio: ptrF(0.5)}}
			src.presence = []PresenceRecord{{HostID: "mac-b", AccountKey: f.keys["devin"], LastSeen: f.now}, {HostID: "cloud-small", AccountKey: f.keys["codex"], LastSeen: f.now}}
			f.a.Config.Hosts = map[string]map[string]any{"mac-b": {"tags": []any{"macos"}}, "cloud-small": {"tags": []any{"linux"}}}
			f.a.Config.HostOrder = []string{"mac-b", "cloud-small"}
			f.a.Config.Local["spawn"] = false
			e := f.entry("devin", 10*time.Hour, annBucket{"7d", 0, hoursD(156)})
			e.SetAt = e.At.Add(-20 * time.Hour)
			f.setDoc(t, e)
			// The free rung is admitted on its free bucket, whatever the paid
			// window projects to.
			gate := f.q.GateDo
			f.q.GateDo = func(r QuotaRequest) (string, error) {
				if r.Profile != free.Profile {
					return gate(r)
				}
				if tc.freeRefused {
					return "", fail(3, "quota exhausted")
				}
				receipt, _ := json.Marshal(map[string]any{"schema": "scopefuel.gate.v1", "provider_id": "devin", "account_key": r.AccountKey, "profile": free.Profile, "ok": true, "exit_code": 0, "gate_basis": freeBasisPrefix + free.ModelID})
				return string(receipt), nil
			}
			sel := f.selectNow(t)
			if sel.chosen.row.Profile != tc.profile || sel.chosen.host != tc.host {
				t.Fatalf("chosen %s on %s, want %s on %s", sel.chosen.row.Profile, sel.chosen.host, tc.profile, tc.host)
			}
			if got := hostPasses(sel); !slices.Equal(got, []string{"mac-b/1", "cloud-small/1"}) {
				t.Fatalf("host rows %v", got)
			}
			if got := outcomeOf(t, sel, "devin-swe2"); got != "below_choice" {
				t.Fatalf("paid over-line rung = %q, want below_choice", got)
			}
		})
	}
}

// On the over-line host a credit pool with a balance is chosen in pass 1. With
// it refused, pass 2 orders the over-line pool and the pool paced behind that
// credit by the comparator, whichever way round.
func TestHostFirstAnnouncedOverLineAndPacedBehindCredit_T11294(t *testing.T) {
	// behind is a pool over its projection, hours before its reset: the fewer
	// hours, the larger the overrun per hour and the later it ranks.
	behind := func(projected, hours float64) PoolView {
		v := riskPool(projected, hours)
		v.Blocking, v.ShortUsed = ptrF(75), ptrF(40)
		return v
	}
	for _, tc := range []struct {
		name        string
		over, paced PoolView
		want        string
	}{
		{"paced pool ranks first", behind(150, 10), behind(120, 100), "sonnet"},
		{"over-line pool ranks first", behind(105, 100), behind(200, 10), "codex-sol"},
	} {
		for _, refused := range []bool{false, true} {
			name := tc.name
			if refused {
				name += ", credit refused"
			}
			t.Run(name, func(t *testing.T) {
				a, s, q, src := creditBandFixture(t, []CatalogRow{creditRow, sonnetRow, codexRow}, map[string]string{"mac-b": testCreditA}, balance(80, 100*time.Hour))
				over, paced := tc.over, tc.paced
				over.Announced = &AnnouncedResetRef{ID: "ar-codex", At: a.Now().Add(10 * time.Hour), Window: "7d", LinePct: 49.5, Pace: "over", OverPct: *over.Projected}
				for key, view := range map[string]*PoolView{testCodexA: &over, testClaudeA: &paced} {
					src.presence = append(src.presence, PresenceRecord{HostID: "mac-b", AccountKey: key, LastSeen: a.Now()})
					src.accounts[key] = SharedAccount{Key: key, Observed: true, Fresh: true, MeasuredAt: a.Now(), Quota: view}
				}
				if refused {
					gate := q.GateDo
					q.GateDo = func(r QuotaRequest) (string, error) {
						if r.AccountKey == testCreditA {
							return "", fail(3, "quota exhausted")
						}
						return gate(r)
					}
				}
				sel, err := a.selectProfile(context.Background(), s)
				if err != nil {
					t.Fatal(err)
				}
				if !refused {
					wantWalk(t, sel, "anthropic-api", "mac-b", "mac-b/1", "cloud-small/1", "cloud-tiny/1")
					return
				}
				i := slices.IndexFunc(sel.ranked, func(c *selCand) bool { return !c.creditPool })
				if sel.ranked[i].row.Profile != tc.want || sel.chosen != sel.ranked[i] {
					t.Fatalf("pass 2 chose %s, comparator put %s first, want %s", sel.chosen.row.Profile, sel.ranked[i].row.Profile, tc.want)
				}
				if got := hostPasses(sel); !slices.Equal(got, []string{"mac-b/1", "cloud-small/1", "cloud-tiny/1", "mac-b/2"}) {
					t.Fatalf("host rows %v", got)
				}
			})
		}
	}
}

// A pin leaves one candidate pool, and pass 2 chooses it.
func TestHostFirstAnnouncedOverLinePinned_T11294(t *testing.T) {
	t.Run("only its rungs", func(t *testing.T) {
		f := overLineFixture(t, 75, 10)
		f.setDoc(t, overLineEntry(f))
		f.q.CatalogRows = slices.DeleteFunc(f.q.CatalogRows, func(r CatalogRow) bool { return r.Pool != "codex" })
		wantWalk(t, f.selectNow(t), "codex", "mac-b", "mac-b/1", "cloud-small/1", "mac-b/2")
	})
	t.Run("host", func(t *testing.T) {
		f := overLineFixture(t, 75, 10)
		f.setDoc(t, overLineEntry(f))
		f.s.Host, f.s.OverrideReason = "mac-b", "fixture"
		wantWalk(t, f.selectNow(t), "codex", "mac-b", "mac-b/1", "mac-b/2")
	})
	t.Run("profile", func(t *testing.T) {
		f := overLineFixture(t, 75, 10)
		f.setDoc(t, overLineEntry(f))
		f.a.Config.Local["spawn"] = true
		f.q.LaunchValue = Launch{Profile: "codex-luna", ModelID: "m", Effort: "high", Grade: "A", Gate: "default", Pool: "codex"}
		if err := os.MkdirAll(f.s.CWD, 0o700); err != nil {
			t.Fatal(err)
		}
		brief := filepath.Join(f.a.Home, "brief.md")
		if err := os.WriteFile(brief, []byte("Implement the fixture change."), 0o600); err != nil {
			t.Fatal(err)
		}
		s := f.s
		s.Profile, s.Effort, s.Host, s.DryRun, s.OverrideReason = "codex-luna", "high", "local", true, "fixture"
		s.Prompt, s.Label, s.Workspace, s.Containment = brief, "worker-a", "workers", "hk:12"
		out := f.a.Out.(*bytes.Buffer)
		out.Reset()
		if err := f.a.Spawn(context.Background(), s); err != nil {
			t.Fatalf("a pinned over-line profile: %v", err)
		}
		// An explicit profile walks no hosts, so the line never applies to it.
		if got := out.String(); !strings.Contains(got, "dry-run host=local profile=codex-luna ") || strings.Contains(got, "selection=") {
			t.Fatalf("pinned dry run:\n%s", got)
		}
	})
}
