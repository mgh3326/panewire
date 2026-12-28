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

func (r WorkRule) validate(name string) error {
	if !workName.MatchString(name) || name != strings.ToLower(name) {
		return fmt.Errorf("routing work %q: invalid name", name)
	}
	switch r.OnUnavailable {
	case "", "wait", "grade":
	default:
		return fmt.Errorf("routing work %q: unknown on_unavailable %q", name, r.OnUnavailable)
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
	Used     bool
	Fallback bool
	invalid  bool
}

func (w *workSelection) record() map[string]any {
	rec := map[string]any{"name": w.Name, "seats": w.Seats, "on_unavailable": w.OnUnavailable, "used": w.Used}
	if w.Fallback {
		rec["fallback"] = true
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
		w.OnUnavailable = "wait"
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
