package fleet

import (
	"math"
	"slices"
	"strconv"
	"strings"
)

// Unused raise: while a large share of an account's window would be lost soon,
// a named stronger row of that account takes its first place for the named
// task grades. The order between accounts and pools, the gates and the task's
// grade are unchanged. docs/config.md, "Unused raise".

// UnusedRaise is one unused_raise entry of the pool order policy.
type UnusedRaise struct {
	Pool   string   `json:"pool"`
	Grades []string `json:"grades"`
	// Row is the catalog row put first, as "profile@effort".
	Row string `json:"row"`
	// MinUnusedPct is the smallest projected unused share at reset, and
	// HorizonHours the latest reset, that raise the row.
	MinUnusedPct *float64 `json:"min_unused_pct"`
	HorizonHours *float64 `json:"horizon_hours"`
}

// validateUnusedRaise refuses the unused_raise entries a selection could not
// act on as written.
func (p *PoolPolicy) validateUnusedRaise() error {
	named := map[[2]string]bool{}
	for _, u := range p.UnusedRaise {
		if !validID(u.Pool) {
			return fail(exitConfig, "invalid unused_raise pool name %q", u.Pool)
		}
		if len(u.Grades) == 0 {
			return fail(exitConfig, "unused_raise for pool %q names no grade", u.Pool)
		}
		for _, g := range u.Grades {
			if _, ok := gradeOrder[g]; !ok {
				return fail(exitConfig, "unused_raise for pool %q names unknown grade %q", u.Pool, g)
			}
			if named[[2]string{u.Pool, g}] {
				return fail(exitConfig, "unused_raise names pool %q grade %s twice", u.Pool, g)
			}
			named[[2]string{u.Pool, g}] = true
		}
		profile, effort, hasEffort := strings.Cut(u.Row, "@")
		if !hasEffort || !validID(profile) || effort == "" || rankEffort(effort) == len(effortRank) {
			return fail(exitConfig, "unused_raise for pool %q: row %q is not profile@effort with a known effort", u.Pool, u.Row)
		}
		if m := u.MinUnusedPct; m == nil || !finite(*m) || *m < 0 || *m > 100 {
			return fail(exitConfig, "unused_raise for pool %q needs min_unused_pct from 0 to 100", u.Pool)
		}
		if h := u.HorizonHours; h == nil || !finite(*h) || *h <= 0 {
			return fail(exitConfig, "unused_raise for pool %q needs horizon_hours above 0", u.Pool)
		}
	}
	return nil
}

// raiseFor is the entry that names row for a task of this grade, or nil when
// none does or the request is not one a raise applies to.
func (p PoolPolicy) raiseFor(row CatalogRow, req selReq) *UnusedRaise {
	// Only an automatic implementer choice is raised: a pinned effort,
	// --allow-escalation and a work list each state what the asker wants.
	if !req.automaticImplementer || req.effort != "" || req.allowEscalation || req.work != nil {
		return nil
	}
	for i, u := range p.UnusedRaise {
		if u.Pool == row.Pool && u.Row == row.Profile+"@"+row.Effort && slices.Contains(u.Grades, req.grade) {
			return &p.UnusedRaise[i]
		}
	}
	return nil
}

// raiseMet reports whether the candidate is a named row whose reading meets its
// entry's condition. A missing or stale reading never does.
func (c *selCand) raiseMet() bool {
	u := c.raise
	return u != nil && c.risk && !c.stale && c.unused != nil && c.resetHrs != nil &&
		*c.unused >= *u.MinUnusedPct && *c.resetHrs <= *u.HorizonHours
}

// raisedFrom is what a raise records: the row that would have been first for
// the account, and the raised row's reading at the time.
type raisedFrom struct {
	row, grade      string
	unused, resetHr float64
}

func (r *raisedFrom) record() map[string]any {
	return map[string]any{"row": r.row, "grade": r.grade, "unused_at_reset_pct": r.unused, "reset_hours": r.resetHr}
}

// raiseUnused moves each named row that meets its condition to directly ahead
// of the first row of its own account in its band, and marks it with that row.
// No other candidate moves. It runs after every other ordering rule, so the
// order it starts from is the one the raise replaces.
func raiseUnused(pending []*selCand) {
	for _, c := range pending {
		c.raisedOver = nil
	}
	for i, c := range pending {
		if !c.raiseMet() {
			continue
		}
		band := c.seatBand()
		first := slices.IndexFunc(pending[:i], func(o *selCand) bool { return o.accountKey == c.accountKey && o.seatBand() == band })
		// A first row that is the named row itself leaves nothing to raise over.
		if first < 0 || pending[first].raise != nil {
			continue
		}
		over := pending[first]
		name := over.row.Profile
		if over.row.Effort != "" {
			name += "@" + over.row.Effort
		}
		c.raisedOver = &raisedFrom{row: name, grade: over.row.Grade, unused: *c.unused, resetHr: *c.resetHrs}
		copy(pending[first+1:i+1], pending[first:i])
		pending[first] = c
	}
}

// raisedReason is the one-line mark a placed job's placement record carries
// when selection raised the seat it launched on, and "" otherwise.
func raisedReason(sel map[string]any, seat string) string {
	chosen, _ := sel["chosen"].(map[string]any)
	from, _ := chosen["raised_from"].(map[string]any)
	if from == nil || str(chosen, "seat") != seat {
		return ""
	}
	unused, okUnused := number(from, "unused_at_reset_pct")
	hours, okHours := number(from, "reset_hours")
	if !okUnused || !okHours {
		return ""
	}
	tenth := func(v float64) string { return strconv.FormatFloat(math.Round(v*10)/10, 'f', -1, 64) }
	return "raised from " + str(from, "row") + ": " + tenth(unused) + " % unused, reset in " + tenth(hours) + " h"
}

// PlacedReason is the reason a placed job's placement record carries: why a hub
// value was not used, then the raise mark; either may be absent.
func PlacedReason(stateReason, raised string) string {
	switch {
	case raised == "":
		return stateReason
	case stateReason == "":
		return raised
	}
	return stateReason + "; " + raised
}
