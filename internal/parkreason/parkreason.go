// Package parkreason is the closed vocabulary of hub spawn park reasons: the
// code a parked request stores, the class that says who can clear it, and the
// SQL form of the codes that need a person (hk 7319, decision 554 A).
//
// A stored park reason is a comma-separated set, first primary, because a
// refusal with several blockers names each (docs/hub-spawn-operations.md
// "Parked"). The set is closed: a new code is added here and to the page that
// renders it together, never on one side alone.
package parkreason

import (
	"strings"
	"time"
)

// Class says who can clear a park.
type Class string

const (
	// SelfClearing parks end by themselves: a quota window resets, a slot
	// frees, a node reconnects. They are never listed for a person.
	SelfClearing Class = "self_clearing"
	// NeedsPerson parks stay until a person or a host change clears them.
	NeedsPerson Class = "needs_person"
)

// The self-clearing park codes.
const (
	Quota          = "quota"
	QuotaReset     = "quota_reset"
	QuotaUnread    = "quota_unread"
	PoolCap        = "pool_cap"
	HostFull       = "host_full"
	LaunchBackoff  = "launch_backoff"
	NoEligibleHost = "no_eligible_host"
)

// The park codes that can need a person. HostNotAccepting, LoginMissing and
// LaunchFault carry a parenthesized detail; see their *Code constructors.
const (
	HostNotAccepting = "host_not_accepting"
	LoginMissing     = "login_missing"
	NodeDisconnected = "node_disconnected"
	BranchInUse      = "branch_in_use"
	// LaunchFault is defined here and produced by hk 7321 only.
	LaunchFault = "launch_fault"
)

// The sub-reasons a host can be not_accepting for. on_battery and
// power_unknown need a person; memory_pressure clears by itself. override_off
// is self-clearing (hk 10779): the accepting override is turned off by a
// person's own decision, so the park asks nobody for anything. It stays a named
// code, so the stored reason, the status answer and the owner's SPAWN_PARKED
// line still show it, but it is never listed as needing a person.
const (
	OnBattery      = "on_battery"
	PowerUnknown   = "power_unknown"
	OverrideOff    = "override_off"
	MemoryPressure = "memory_pressure"
)

// NodeDownGrace is how long a node_disconnected park stays self-clearing: a
// node down for ten minutes or more needs a person, a shorter outage is the
// reconnect the queue already waits for.
const NodeDownGrace = 10 * time.Minute

// HostNotAcceptingCode is host_not_accepting(<sub>).
func HostNotAcceptingCode(sub string) string { return HostNotAccepting + "(" + sub + ")" }

// LoginMissingCode is login_missing(<pool>).
func LoginMissingCode(pool string) string { return LoginMissing + "(" + pool + ")" }

// LaunchFaultCode is launch_fault(<reason>).
func LaunchFaultCode(reason string) string { return LaunchFault + "(" + reason + ")" }

// Split splits a stored reason set into its codes, first primary. Spaces
// around a code are dropped and empty entries are skipped.
func Split(reason string) []string {
	parts := strings.Split(reason, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if code := strings.TrimSpace(part); code != "" {
			out = append(out, code)
		}
	}
	return out
}

// Base is a code without its parenthesized detail: host_not_accepting for
// host_not_accepting(on_battery), login_missing for login_missing(claude).
func Base(code string) string {
	base, _, _ := strings.Cut(code, "(")
	return strings.TrimSpace(base)
}

// Detail is a code's parenthesized detail: on_battery for
// host_not_accepting(on_battery), "" when the code has none.
func Detail(code string) string {
	_, detail, ok := strings.Cut(code, "(")
	if !ok {
		return ""
	}
	detail, _, _ = strings.Cut(detail, ")")
	return strings.TrimSpace(detail)
}

// Clears describes the action or event that clears a needs-person code. The
// text is a single-line field value for the operator-desk notice.
func Clears(code string) string {
	switch Base(code) {
	case HostNotAccepting:
		switch Detail(code) {
		case OnBattery:
			return "power_connected_or_battery_switch_on"
		case PowerUnknown:
			return "node_reports_power"
		}
	case LoginMissing:
		if pool := Detail(code); pool != "" {
			return "pool_agent_signs_in"
		}
	case NodeDisconnected:
		return "node_reconnects_or_person_unparks"
	case BranchInUse:
		return "holding_worktree_ends_or_person_unparks"
	case LaunchFault:
		if Detail(code) != "" {
			return "host_repaired_or_person_unparks"
		}
	}
	return "person_unparks"
}

// ClassOf answers the class of one code that has held for age (the time since
// its reason set started). A code outside the closed set, or a known code
// without the detail its page label needs, is self-clearing: a park the page
// cannot label is never listed as needing a person.
func ClassOf(code string, age time.Duration) Class {
	detail := Detail(code)
	switch Base(code) {
	case HostNotAccepting:
		// override_off is self-clearing: a person turned it off (see OverrideOff).
		switch detail {
		case OnBattery, PowerUnknown:
			return NeedsPerson
		}
	case LoginMissing:
		if detail != "" {
			return NeedsPerson
		}
	case LaunchFault:
		if detail != "" {
			return NeedsPerson
		}
	case BranchInUse:
		if detail == "" {
			return NeedsPerson
		}
	case NodeDisconnected:
		if detail == "" && age >= NodeDownGrace {
			return NeedsPerson
		}
	}
	return SelfClearing
}

// Listed answers the one code to show for a stored reason set at age: the
// first needs_person code, or "" when none needs a person.
func Listed(reason string, age time.Duration) string {
	for _, code := range Split(reason) {
		if ClassOf(code, age) == NeedsPerson {
			return code
		}
	}
	return ""
}

// needsPersonPatterns are the LIKE fragments that match a needs_person code
// inside a stored reason set, each wrapped in '%' on both sides by the store.
// The store's scan uses them so a large self-clearing backlog cannot fill the
// read. node_disconnected is not here: its class depends on age, so the store
// reads it with NodeDownGrace. A code added to ClassOf's needs_person set is
// added here in the same change.
var needsPersonPatterns = []string{
	HostNotAcceptingCode(OnBattery),
	HostNotAcceptingCode(PowerUnknown),
	LoginMissing + "(",
	BranchInUse,
	LaunchFault + "(",
}

// NeedsPersonPatterns answers the LIKE fragments above.
func NeedsPersonPatterns() []string {
	return append([]string(nil), needsPersonPatterns...)
}
