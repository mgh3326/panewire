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
	PoolCap        = "pool_cap"
	HostFull       = "host_full"
	LaunchBackoff  = "launch_backoff"
	NoEligibleHost = "no_eligible_host"
)

// The needs_person park codes. HostNotAccepting, LoginMissing and LaunchFault
// carry a parenthesized detail; see their *Code constructors.
const (
	HostNotAccepting = "host_not_accepting"
	LoginMissing     = "login_missing"
	NodeDisconnected = "node_disconnected"
	BranchInUse      = "branch_in_use"
	LaunchFault      = "launch_fault"
)

// The sub-reasons a host can be not_accepting for. on_battery, power_unknown
// and override_off need a person; memory_pressure clears by itself.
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

// LaunchFaultCode is launch_fault(<reason>). hk 7321 produces it; the code and
// its class are defined here so both sides share them.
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

// ClassOf answers the class of one code that has held for age (the time since
// its reason set started). Every code outside the closed set is self-clearing:
// a park the page cannot label is never listed as needing a person.
func ClassOf(code string, age time.Duration) Class {
	switch Base(code) {
	case Quota, QuotaReset, PoolCap, HostFull, LaunchBackoff, NoEligibleHost:
		return SelfClearing
	case HostNotAccepting:
		// A host refused for memory pressure recovers by itself. Every other
		// sub-reason, a new one included, is a host change a person makes.
		if Detail(code) == MemoryPressure {
			return SelfClearing
		}
		if Detail(code) == "" {
			// The node's own acceptance, which it clears itself.
			return SelfClearing
		}
		return NeedsPerson
	case LoginMissing, BranchInUse, LaunchFault:
		return NeedsPerson
	case NodeDisconnected:
		if age >= NodeDownGrace {
			return NeedsPerson
		}
		return SelfClearing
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

// NeedsPerson reports whether any code in the stored set needs a person at
// age.
func NeedsPerson(reason string, age time.Duration) bool {
	return Listed(reason, age) != ""
}

// needsPersonPatterns are the LIKE fragments that match a needs_person code
// inside a stored reason set: an exact code, or a code's opening parenthesis
// for the codes that carry a detail. The store's scan uses them so a large
// self-clearing backlog cannot fill the read. A code added to ClassOf's
// needs_person set is added here in the same change.
var needsPersonPatterns = []string{
	HostNotAcceptingCode(OnBattery),
	HostNotAcceptingCode(PowerUnknown),
	HostNotAcceptingCode(OverrideOff),
	LoginMissing + "(",
	NodeDisconnected,
	BranchInUse,
	LaunchFault + "(",
}

// NeedsPersonPatterns answers the LIKE fragments above, each to be wrapped in
// '%' on both sides.
func NeedsPersonPatterns() []string {
	return append([]string(nil), needsPersonPatterns...)
}
