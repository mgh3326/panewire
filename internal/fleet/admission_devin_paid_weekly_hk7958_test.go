package fleet

import (
	"strings"
	"testing"
	"time"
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
			{Profile: "devin-ds41", Effort: "high", Pool: "devin", Grade: "A+", Gate: defaultGate, Placed: true},
			{Profile: "sonnet", Effort: "high", Pool: "claude", Grade: "A", Gate: defaultGate, Placed: true},
		},
		Readings: map[string]admissionReading{
			"devin":  {Buckets: devinBuckets, Free: free},
			"claude": {Buckets: []admissionBucket{{Window: "5h", Used: admissionPct(10), ScopeKind: "account"}, {Window: "7d", Used: admissionPct(10), ScopeKind: "account"}}},
		},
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

func TestDevinFreeRungIgnoresMissingOrStalePaidWeeklyBucket_hk7958(t *testing.T) {
	for _, tc := range []struct {
		name   string
		weekly *float64
	}{
		{name: "missing"},
		// Stale paid observations are omitted from admission inputs by the
		// freshness boundary; the current free-bucket state remains available.
		{name: "stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := devinPaidWeeklyInputs(tc.weekly, &admissionFree{State: "available"})
			d := in.judge(admissionRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer"})
			if !d.OK || d.Exit != gateAdmitted {
				t.Fatalf("free rung with %s paid weekly reading must retain today's admission: %+v", tc.name, d)
			}
		})
	}

	reset := switchNow.Add(2 * time.Hour)
	in := devinPaidWeeklyInputs(nil, &admissionFree{State: "exhausted", Reset: &reset})
	d := in.judge(admissionRequest{Profile: "devin-swe2-medium", Effort: "medium", Role: "implementer"})
	if d.OK || d.Exit != gateBlocked || !strings.HasPrefix(d.Reason, "free limit exceeded until ") {
		t.Fatalf("free bucket exhaustion must still refuse the free rung: %+v", d)
	}
}
