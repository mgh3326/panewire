package fleet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestAgyGeminiSeats(t *testing.T) {
	families, err := LoadFamilies()
	if err != nil {
		t.Fatal(err)
	}
	agy := families.Families["agy"]
	efforts := []string{"low", "medium", "high", "xhigh"}
	if !slices.Equal(agy.Models, []string{"agy-flash38", "agy-helium", "agy-hydrogen"}) || !slices.Equal(agy.Efforts, efforts) || agy.LadderCap != "high" {
		t.Fatalf("unexpected agy family: %+v", agy)
	}

	for _, model := range []struct{ profile, id string }{
		{"agy-hydrogen", "gemini-4-hydrogen"},
		{"agy-helium", "gemini-helium"},
	} {
		for _, effort := range efforts {
			row := CatalogRow{Profile: model.profile + "-" + effort, ModelID: model.id + "-" + effort, Effort: effort, Grade: "A+", Pool: "agy", Gate: defaultGate}
			t.Run(row.Profile, func(t *testing.T) {
				if got := row.meteringGroup(); got != "gemini" {
					t.Fatalf("metering group = %q, want gemini", got)
				}
				rows := []CatalogRow{row}
				a, s, q := agyReadingFixture(t, agyUsed(10, 100, 100), rows, []string{"agy"})
				q.GateDo = gatePools(map[string]string{row.Profile: "agy"})
				s.Grade = row.Grade
				plan, err := a.selectProfile(context.Background(), s)
				if err != nil {
					t.Fatal(err)
				}
				if plan.chosen.seatName != row.Profile {
					t.Fatalf("selected %s, want %s", plan.chosen.seatName, row.Profile)
				}
				seat := a.Policy.Profiles[row.Profile]
				if !slices.Equal(seat.Roles, []string{"implementer"}) {
					t.Errorf("roles = %v, want only implementer", seat.Roles)
				}
				req := admissionRequest{Profile: row.Profile, Effort: effort, Role: s.Role}
				used := 10.0
				reset := a.Now().Add(4 * time.Hour).Format(time.RFC3339)
				in := admissionInputs{Now: a.Now(), Seats: a.Policy.Profiles, Rows: admissionRows(rows),
					Readings: map[string]admissionReading{"agy": {Buckets: []admissionBucket{
						{Window: "5h", Used: &used, Reset: reset, ScopeKind: "group", ScopeName: "gemini"},
						{Window: "7d", Used: &used, Reset: reset, ScopeKind: "group", ScopeName: "gemini"},
					}}},
				}
				if got := in.judge(req); !got.OK {
					t.Fatalf("implementer refused: %s", got.Reason)
				}
				used = 100
				if got := in.judge(req); got.Exit != gateBlocked {
					t.Fatalf("exhausted gemini verdict: %+v", got)
				}

				launch, why := overlayLaunchCatalog(rows, false).resolve(admissionPolicy{}, a.Policy.Profiles, req)
				if why != "" {
					t.Fatal(why)
				}
				if err := seat.Check(launch, s.Role, s.Grade, "", "", false); err != nil {
					t.Fatal(err)
				}
				if err := seat.Check(launch, "reviewer", s.Grade, "anthropic", "", false); exitCode(err) != exitSeatRefused || err.Error() != "seat does not allow role reviewer" {
					t.Fatalf("reviewer pin refusal = %v", err)
				}
				for _, role := range []string{"reviewer", "consult"} {
					t.Run(role, func(t *testing.T) {
						checkAgyWorkerSelection(t, row, role)
					})
				}
				args, _, err := a.launchArgs(seat, launch)
				if err != nil || !slices.Equal(args, []string{"--model", row.ModelID, "--dangerously-skip-permissions"}) {
					t.Fatalf("launch args = %v, err = %v", args, err)
				}

				// Keep a third-party seat available so selection records the refusal.
				other := agyBothGroupsRows()[1]
				rec, _ := agySelect(t, agyUsed(100, 10, 10), []CatalogRow{row, other})
				outcome := candOutcome(rec, row.Profile, effort)["outcome"]
				if reason, _ := outcome.(string); !strings.HasPrefix(reason, "dropped:window_exhausted") {
					t.Fatalf("exhausted gemini outcome = %v", outcome)
				}
				rec, plan = agySelect(t, agyUsed(10, 10, 10), []CatalogRow{other})
				if plan.chosen.seatName != other.Profile || candOutcome(rec, row.Profile, effort) != nil {
					t.Fatalf("uncataloged seat entered selection: %v", rec)
				}
			})
		}
	}
}

func checkAgyWorkerSelection(t *testing.T, row CatalogRow, role string) {
	t.Helper()
	other := CatalogRow{Profile: "opus", Effort: "high", Grade: "S", Pool: "claude", Gate: defaultGate, ModelID: "opus"}
	for _, used := range []float64{10, 100} {
		pools := map[string]PoolView{
			"agy":    {Status: "ok", Class: "spend", Blocking: ptrF(10)},
			"claude": {Status: "ok", Class: "spend", Blocking: ptrF(used)},
		}
		a, s, q := selFixture(t, row.Grade, []CatalogRow{row, other}, pools, []string{"agy", "claude"})
		serveRouting(t, routingDocV1)
		s.Role, s.ParentFamily = role, "openai"
		q.GateDo = gatePools(map[string]string{row.Profile: "agy", other.Profile: "claude"})
		plan, err := a.selectProfile(context.Background(), s)
		if plan == nil {
			t.Fatalf("missing %s selection plan: %v", role, err)
		}
		rec := plan.record()
		want := "dropped:seat_role"
		if role == "consult" {
			// Top-model routing filters agy before selection checks seat roles.
			want = "dropped:role_filtered"
		}
		if got := candOutcome(rec, row.Profile, row.Effort)["outcome"]; got != want {
			t.Fatalf("%s at %g%% use: %v, err=%v", role, used, rec, err)
		}
		if used == 100 {
			if err == nil || plan.chosen != nil {
				t.Fatalf("%s selected with every other pool exhausted: %v", role, rec)
			}
		} else if err != nil || plan.chosen.seatName != other.Profile {
			t.Fatalf("%s selection: %v, err=%v", role, rec, err)
		}
	}
}
