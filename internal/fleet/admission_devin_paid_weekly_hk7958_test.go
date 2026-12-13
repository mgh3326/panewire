package fleet

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota/shared"
)

func devinPaidWeeklyInputs(weekly *float64, free *admissionFree) admissionInputs {
	devinBuckets := []admissionBucket{}
	if weekly != nil {
		devinBuckets = append(devinBuckets, admissionBucket{Window: "7d", Used: weekly, ScopeKind: "account"})
	}
	return admissionInputs{
		Now:           switchNow,
		AccountScoped: true,
		Rows: []admissionRow{
			{Profile: "devin-swe2-medium", Effort: "medium", Pool: "devin", Grade: "A", Gate: defaultGate, Placed: true},
			{Profile: "devin-swe21", Effort: "high", Pool: "devin", Grade: "A+", Gate: defaultGate, Placed: true},
			{Profile: "devin-ds41", Effort: "high", Pool: "devin", Grade: "A+", Gate: defaultGate, Placed: true},
			{Profile: "sonnet", Effort: "high", Pool: "claude", Grade: "A", Gate: defaultGate, Placed: true},
		},
		Readings: map[string]admissionReading{
			"devin":  {Buckets: devinBuckets, Free: free},
			"claude": {Buckets: []admissionBucket{{Window: "5h", Used: admissionPct(10), ScopeKind: "account"}, {Window: "7d", Used: admissionPct(10), ScopeKind: "account"}}},
		},
	}
}

func TestDevinSWE21FreeRungUsesFreeBucketAndPaidWeeklyRefusal_hk8950(t *testing.T) {
	if !IsFreeRung("devin-swe21-medium") || !IsFreeRung("devin-swe21") || !IsFreeRung("devin-swe21-max") {
		t.Fatal("all SWE-2.1 profiles must be free rungs")
	}
	if isPaidDevinRung("devin", "devin-swe21") {
		t.Fatal("devin-swe21 must not be classified as a paid Devin rung")
	}

	available := devinPaidWeeklyInputs(admissionPct(50), &admissionFree{State: "available"})
	d := available.judge(admissionRequest{Profile: "devin-swe21", Effort: "high", Role: "implementer"})
	if !d.OK || d.Exit != gateAdmitted || d.Basis != freeBasisPrefix+"swe-2-1-high" {
		t.Fatalf("available SWE-2.1 free bucket must admit on its free basis: %+v", d)
	}

	exhausted := devinPaidWeeklyInputs(admissionPct(100), &admissionFree{State: "available"})
	d = exhausted.judge(admissionRequest{Profile: "devin-swe21", Effort: "high", Role: "implementer"})
	if d.OK || d.Exit != gateBlocked || !strings.Contains(d.Reason, "quota exhausted window=7d cutoff=99") {
		t.Fatalf("SWE-2.1 free rung at exhausted paid weekly window must be refused like SWE-2: %+v", d)
	}
}

func TestDevinPaidWeeklyExhaustionRefusesEveryRungAndMovesOn_hk7958(t *testing.T) {
	in := devinPaidWeeklyInputs(admissionPct(100), &admissionFree{State: "available"})
	for _, profile := range []string{"devin-swe2-medium", "devin-ds41"} {
		d := in.judge(admissionRequest{Profile: profile, Effort: map[string]string{"devin-swe2-medium": "medium", "devin-ds41": "high"}[profile], Role: "implementer"})
		if d.OK || d.Exit != gateBlocked || !strings.Contains(d.Reason, "quota exhausted window=7d cutoff=99") {
			t.Errorf("%s at exhausted paid weekly window: want quota-exhausted refusal, got %+v", profile, d)
		}
	}

	next := in.judge(admissionRequest{Profile: "sonnet", Effort: "high", Role: "implementer"})
	if !next.OK || next.Exit != gateAdmitted {
		t.Fatalf("next non-Devin candidate must remain admitted: %+v", next)
	}
}

func TestDevinFreeRungAdmitsBelowPaidWeeklyCutoff_hk7958(t *testing.T) {
	in := devinPaidWeeklyInputs(admissionPct(98), &admissionFree{State: "available"})
	d := in.judge(admissionRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer"})
	if !d.OK || d.Exit != gateAdmitted {
		t.Fatalf("free rung below the paid cutoff must be admitted: %+v", d)
	}
}

func TestDevinFreeRungIgnoresMissingPaidWeeklyBucket_hk7958(t *testing.T) {
	in := devinPaidWeeklyInputs(nil, &admissionFree{State: "available"})
	d := in.judge(admissionRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer"})
	if !d.OK || d.Exit != gateAdmitted {
		t.Fatalf("free rung with a missing paid weekly bucket must retain today's admission: %+v", d)
	}

	reset := switchNow.Add(2 * time.Hour)
	in = devinPaidWeeklyInputs(nil, &admissionFree{State: "exhausted", Reset: &reset})
	d = in.judge(admissionRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer"})
	if d.OK || d.Exit != gateBlocked || !strings.HasPrefix(d.Reason, "free limit exceeded until ") {
		t.Fatalf("free bucket exhaustion must still refuse the free rung: %+v", d)
	}
}

func devinAccountGate(t *testing.T, observation *shared.Observation) *App {
	t.Helper()
	a, _, _ := switchApp(t, gateModeNative, observation, Result{Code: 99})
	a.BenchCatalog = func(context.Context) ([]CatalogRow, error) {
		return []CatalogRow{
			{Profile: "devin-swe2-medium", Effort: "medium", ModelID: "swe-2-medium", Pool: "devin", Grade: "A", Gate: defaultGate},
			{Profile: "devin-ds41", Effort: "high", ModelID: "deepseek-v4-1-flash-high", Pool: "devin", Grade: "A+", Gate: defaultGate},
		}, nil
	}
	return a
}

func TestDevinAccountGateUsesPerWindowFreshness_hk7958(t *testing.T) {
	request := QuotaRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer", AccountKey: "devin:0123456789abcdef"}
	free := &shared.FreeBucket{State: shared.FreeAvailable}

	t.Run("expired weekly bucket leaves free bucket available", func(t *testing.T) {
		reset := switchNow.Add(-time.Minute)
		observation := &shared.Observation{
			Kind: shared.KindAuto, MeasuredAt: switchNow.Add(-time.Minute), FreeBucket: free,
			Buckets: []shared.Bucket{{Window: "7d", UsedPct: 100, Scope: "account", ResetsAt: &reset}},
		}
		a := devinAccountGate(t, observation)
		if _, err := a.Quota.Gate(context.Background(), request); err != nil {
			t.Fatalf("stale paid weekly value must not block the available free bucket: %v", err)
		}
	})

	t.Run("expired short window does not mask exhausted weekly bucket", func(t *testing.T) {
		staleReset, weeklyReset := switchNow.Add(-time.Minute), switchNow.Add(5*24*time.Hour)
		observation := &shared.Observation{
			Kind: shared.KindAuto, MeasuredAt: switchNow.Add(-time.Minute), FreeBucket: free,
			Buckets: []shared.Bucket{
				{Window: "5h", UsedPct: 10, Scope: "account", ResetsAt: &staleReset},
				{Window: "7d", UsedPct: 100, Scope: "account", ResetsAt: &weeklyReset},
			},
		}
		a := devinAccountGate(t, observation)
		_, err := a.Quota.Gate(context.Background(), request)
		if err == nil || !strings.Contains(err.Error(), "quota exhausted window=7d cutoff=99") {
			t.Fatalf("fresh exhausted paid weekly bucket must refuse despite an expired short window: %v", err)
		}
	})
}

// TestDevinStaleWeeklyBucketJudgesFreeRungOnFreeBucket_hk7964: a stored Devin
// observation whose 7d bucket reads 100% but whose reset has passed carries a
// stale paid value. Through account-bound admission the free rung is judged on
// its free bucket alone: admitted with the free-bucket basis.
func TestDevinStaleWeeklyBucketJudgesFreeRungOnFreeBucket_hk7964(t *testing.T) {
	request := QuotaRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer", AccountKey: "devin:0123456789abcdef"}
	weeklyReset := switchNow.Add(-time.Minute)
	observation := &shared.Observation{
		Kind: shared.KindAuto, MeasuredAt: switchNow.Add(-time.Minute), FreeBucket: &shared.FreeBucket{State: shared.FreeAvailable},
		Buckets: []shared.Bucket{{Window: "7d", UsedPct: 100, Scope: "account", ResetsAt: &weeklyReset}},
	}
	a := devinAccountGate(t, observation)
	d, _ := a.nativeVerdict(context.Background(), request, true)
	if !d.OK || d.Exit != gateAdmitted || d.Basis != freeBasisPrefix+"swe-2-medium" {
		t.Fatalf("stale paid weekly value must leave the free rung on its free bucket: %+v", d)
	}
}
