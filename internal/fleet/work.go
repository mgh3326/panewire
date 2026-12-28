package fleet

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const workPattern = "[a-zA-Z][a-zA-Z0-9-]{1,31}"

var (
	workName   = regexp.MustCompile("^" + workPattern + "$")
	workMarker = regexp.MustCompile(`\((?i:work) (` + workPattern + `)\)`)
)

func titleWork(title string) (string, bool) {
	name := ""
	for _, match := range workMarker.FindAllStringSubmatch(title, -1) {
		next := strings.ToLower(match[1])
		if name != "" && name != next {
			return "", true
		}
		name = next
	}
	return name, false
}

// WorkRule restricts automatic implementer selection to exact catalog rungs.
type WorkRule struct {
	Seats         []string `json:"seats"`
	OnUnavailable string   `json:"on_unavailable,omitempty"`
}

// The two fixed on_unavailable words. Any other value names another work entry.
const (
	workWait  = "wait"
	workGrade = "grade"
)

func fixedOnUnavailable(value string) bool {
	return value == "" || value == workWait || value == workGrade
}

func (r WorkRule) validate(name string, work map[string]WorkRule) error {
	if !workName.MatchString(name) || name != strings.ToLower(name) {
		return fmt.Errorf("routing work %q: invalid name", name)
	}
	if name == workWait || name == workGrade {
		return fmt.Errorf("routing work %q: reserved name", name)
	}
	if !fixedOnUnavailable(r.OnUnavailable) {
		next, ok := work[r.OnUnavailable]
		switch {
		case !ok:
			return fmt.Errorf("routing work %q: unknown on_unavailable %q", name, r.OnUnavailable)
		case len(next.Seats) == 0:
			return fmt.Errorf("routing work %q: on_unavailable %q has no seats", name, r.OnUnavailable)
		case !fixedOnUnavailable(next.OnUnavailable):
			return fmt.Errorf("routing work %q: on_unavailable %q names a further entry", name, r.OnUnavailable)
		}
	}
	seen := make(map[string]bool)
	for _, seat := range r.Seats {
		profile, effort, _ := strings.Cut(seat, "@")
		if !validID(profile) || effort == "" || !slices.Contains(catalogEfforts, effort) {
			return fmt.Errorf("routing work %q: invalid seat %q (want profile@effort)", name, seat)
		}
		if seen[seat] {
			return fmt.Errorf("routing work %q: repeated seat %q", name, seat)
		}
		seen[seat] = true
	}
	return nil
}

type workSelection struct {
	Name string
	WorkRule
	// Next names the entry that gave the seats, when the marked entry's
	// on_unavailable sent selection to it; "" while the marked entry's apply.
	Next     string
	Used     bool
	Fallback bool
	invalid  bool
}

func (w *workSelection) record() map[string]any {
	rec := map[string]any{"name": w.Name, "seats": w.Seats, "on_unavailable": w.OnUnavailable, "used": w.Used}
	if w.Fallback {
		rec["fallback"] = true
	}
	if w.Next != "" {
		rec["next"] = w.Next
	}
	return rec
}

func (w *workSelection) active() bool {
	return w != nil && w.Used && !w.Fallback
}

func (a *App) resolveWork(name string, route *routing) *workSelection {
	if name == "" {
		return nil
	}
	w := &workSelection{Name: name, WorkRule: route.work[name]}
	if w.OnUnavailable == "" {
		w.OnUnavailable = workWait
	}
	if w.Seats == nil {
		w.Seats = []string{}
	}
	kinds := make(map[string]bool)
	for _, seat := range w.Seats {
		profile, _, _ := strings.Cut(seat, "@")
		s, ok := a.Policy.Profiles[profile]
		if !ok || profile != s.Canon || kinds[s.Kind] {
			a.warn("work_seats_invalid: work %s has an unknown profile, launch alias or repeated harness at %s", name, seat)
			w.invalid = true
			return w
		}
		kinds[s.Kind] = true
	}
	w.Used = len(w.Seats) > 0
	return w
}

// nextWork is the selection state for the entry w's on_unavailable names. It
// is nil when on_unavailable is a fixed word, or when the named entry's seats
// are void, which leaves the refusal of w's own seats standing.
func (a *App) nextWork(w *workSelection, route *routing) (*workSelection, bool) {
	if fixedOnUnavailable(w.OnUnavailable) {
		return nil, false
	}
	next := a.resolveWork(w.OnUnavailable, route)
	if !next.Used {
		return nil, next.invalid
	}
	next.Name, next.Next = w.Name, w.OnUnavailable
	return next, false
}

// opensGate reports whether the list lets row past the escalation gate. The
// caller has already matched row against the list. A seat the launch check
// still closes is not opened, so selection never chooses a rung that the
// launch refuses.
func (w *workSelection) opensGate(row CatalogRow, seat Seat) bool {
	return w.active() && row.Gate == escalationGate && !seat.closesGate(row.Gate)
}
