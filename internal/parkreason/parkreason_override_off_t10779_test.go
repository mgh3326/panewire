package parkreason

import (
	"strings"
	"testing"
	"time"
)

// hk 10779: the accepting override is off by a person's own decision, so a
// park on it asks nobody for anything: it is self-clearing at every age and is
// never listed for a person.
func TestOverrideOffIsSelfClearingAtEveryAgeT10779(t *testing.T) {
	code := HostNotAcceptingCode(OverrideOff)
	for _, age := range []time.Duration{0, 24 * time.Hour} {
		if got := ClassOf(code, age); got != SelfClearing {
			t.Errorf("ClassOf(%q, %v) = %s, want self_clearing", code, age, got)
		}
		for _, reason := range []string{code, Quota + "," + code} {
			if got := Listed(reason, age); got != "" {
				t.Errorf("Listed(%q, %v) = %q, want none", reason, age, got)
			}
		}
	}
}

// An override-off code in a set never hides the cause that does need a person:
// the set lists its needs-person code, whichever order the codes are in.
func TestListedKeepsTheNeedsPersonCodeT10779(t *testing.T) {
	off := HostNotAcceptingCode(OverrideOff)
	battery := HostNotAcceptingCode(OnBattery)
	for _, tc := range []struct {
		reason string
		want   string
	}{
		{Quota + "," + battery, battery},
		{off + "," + battery, battery},
		{battery + "," + off, battery},
		{Quota + "," + off, ""},
	} {
		if got := Listed(tc.reason, time.Minute); got != tc.want {
			t.Errorf("Listed(%q) = %q, want %q", tc.reason, got, tc.want)
		}
	}
}

// The LIKE fragments the store reads with and ClassOf agree on every code of
// the vocabulary: a code is listed exactly when a fragment matches it. node_disconnected
// is left out because its class depends on age, which the store reads with
// NodeDownGrace (see NeedsPersonPatterns).
func TestNeedsPersonPatternsAgreeWithClassOfT10779(t *testing.T) {
	codes := []string{
		HostNotAccepting, HostNotAcceptingCode(OnBattery), HostNotAcceptingCode(PowerUnknown),
		HostNotAcceptingCode(OverrideOff), HostNotAcceptingCode(MemoryPressure), HostNotAcceptingCode("frobnicated"),
		LoginMissing, LoginMissingCode("claude"), BranchInUse, LaunchFault, LaunchFaultCode("ssh_refused"),
		Quota, QuotaReset, QuotaUnread, PoolCap, HostFull, LaunchBackoff, NoEligibleHost,
	}
	patterns := NeedsPersonPatterns()
	for _, code := range codes {
		listed := ClassOf(code, NodeDownGrace) == NeedsPerson
		matched := false
		for _, pattern := range patterns {
			if strings.Contains(code, pattern) {
				matched = true
			}
		}
		if listed != matched {
			t.Errorf("%q: ClassOf needs person = %v, but a LIKE fragment matches = %v", code, listed, matched)
		}
	}
	for _, pattern := range patterns {
		if strings.Contains(pattern, OverrideOff) {
			t.Errorf("fragment %q reads the self-clearing override_off park", pattern)
		}
	}
}
