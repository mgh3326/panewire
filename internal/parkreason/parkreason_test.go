package parkreason

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// hk 7319: the class of each park code, and which code a stored set shows.
// A code that needs a person is listed; one that clears itself never is.
func TestClassOfNamesWhoClearsEachCodeT7319(t *testing.T) {
	young := time.Minute
	old := NodeDownGrace
	for _, tc := range []struct {
		code string
		age  time.Duration
		want Class
	}{
		{HostNotAcceptingCode(OnBattery), young, NeedsPerson},
		{HostNotAcceptingCode(PowerUnknown), young, NeedsPerson},
		// hk 10779: a person turned the accepting override off on purpose.
		{HostNotAcceptingCode(OverrideOff), young, SelfClearing},
		{HostNotAcceptingCode(MemoryPressure), old, SelfClearing},
		// A sub-reason outside the closed set is not a label the page has.
		{HostNotAcceptingCode("frobnicated"), old, SelfClearing},
		{HostNotAccepting, old, SelfClearing},
		{LoginMissingCode("claude"), young, NeedsPerson},
		{LoginMissing, old, SelfClearing},
		{BranchInUse, young, NeedsPerson},
		{LaunchFaultCode("ssh_refused"), young, NeedsPerson},
		{NodeDisconnected, young, SelfClearing},
		{NodeDisconnected, old, NeedsPerson},
		{Quota, old, SelfClearing},
		{QuotaReset, old, SelfClearing},
		{QuotaUnread, old, SelfClearing},
		{PoolCap, old, SelfClearing},
		{HostFull, old, SelfClearing},
		{LaunchBackoff, old, SelfClearing},
		{NoEligibleHost, old, SelfClearing},
		{"something_new", old, SelfClearing},
	} {
		if got := ClassOf(tc.code, tc.age); got != tc.want {
			t.Errorf("ClassOf(%q, %v) = %s, want %s", tc.code, tc.age, got, tc.want)
		}
	}
}

// The listed code is the first needs_person code of the set; a set with none
// lists nothing, whatever its age.
func TestListedShowsTheFirstNeedsPersonCodeT7319(t *testing.T) {
	young, old := time.Minute, NodeDownGrace
	for _, tc := range []struct {
		reason string
		age    time.Duration
		want   string
	}{
		{HostNotAcceptingCode(OnBattery), young, "host_not_accepting(on_battery)"},
		{Quota + "," + HostNotAcceptingCode(OnBattery), young, "host_not_accepting(on_battery)"},
		{HostNotAcceptingCode(OnBattery) + ", quota", young, "host_not_accepting(on_battery)"},
		{Quota + "," + HostFull, old, ""},
		{NodeDisconnected, young, ""},
		{NodeDisconnected, old, NodeDisconnected},
		{Quota + "," + NodeDisconnected, old, NodeDisconnected},
		{HostNotAcceptingCode(MemoryPressure), old, ""},
	} {
		if got := Listed(tc.reason, tc.age); got != tc.want {
			t.Errorf("Listed(%q, %v) = %q, want %q", tc.reason, tc.age, got, tc.want)
		}
	}
}

func TestSplitBaseAndDetailT7319(t *testing.T) {
	if got, want := Split(" quota , host_not_accepting(on_battery) ,"), []string{"quota", "host_not_accepting(on_battery)"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Split = %q, want %q", got, want)
	}
	if got := Base("login_missing(claude)"); got != LoginMissing {
		t.Fatalf("Base = %q", got)
	}
	if got := Detail("host_not_accepting(override_off)"); got != OverrideOff {
		t.Fatalf("Detail = %q", got)
	}
	if got := Detail("quota"); got != "" {
		t.Fatalf("Detail of a bare code = %q, want empty", got)
	}
}

// Every needs_person code with a detail has a LIKE fragment, so the store's
// scan reads it; a self-clearing code has none.
func TestNeedsPersonPatternsCoverTheListedCodesT7319(t *testing.T) {
	patterns := NeedsPersonPatterns()
	for _, code := range []string{
		HostNotAcceptingCode(OnBattery), HostNotAcceptingCode(PowerUnknown),
		LoginMissingCode("claude"), BranchInUse, LaunchFaultCode("x"),
	} {
		found := false
		for _, pattern := range patterns {
			if strings.HasPrefix(code, pattern) {
				found = true
			}
		}
		if !found {
			t.Errorf("no LIKE fragment reads %q", code)
		}
	}
	for _, pattern := range patterns {
		if pattern == HostNotAcceptingCode(MemoryPressure) || pattern == Quota {
			t.Errorf("self-clearing code %q has a fragment", pattern)
		}
	}
}
