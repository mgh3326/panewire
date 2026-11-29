package parkreason

import "testing"

func TestNeedsPersonClearsVocabulary_t7320(t *testing.T) {
	for _, code := range []string{
		HostNotAcceptingCode(OnBattery),
		HostNotAcceptingCode(PowerUnknown),
		HostNotAcceptingCode(OverrideOff),
		LoginMissingCode("claude"),
		NodeDisconnected,
		BranchInUse,
		LaunchFaultCode("launch"),
	} {
		if got := Clears(code); got == "" || got == "person_unparks" {
			t.Errorf("Clears(%q)=%q, want a specific clearing action", code, got)
		}
	}
}
