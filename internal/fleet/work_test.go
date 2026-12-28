package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func workDoc(entry string) string {
	return routingDoc(strings.Replace(routingBlockV1, `"version": 1`, `"version": 1, "work":{"drawing":`+entry+`}`, 1))
}

func TestWorkCatalogEfforts(t *testing.T) {
	for _, effort := range catalogEfforts {
		if effort == "" {
			continue
		}
		entry := fmt.Sprintf(`{"seats":["omp-argon4@%s"]}`, effort)
		if _, err := parseRoutingDoc(workDoc(entry)); err != nil {
			t.Errorf("%s: %v", entry, err)
		}
	}
}

func TestWorkEntryDecodeError(t *testing.T) {
	for _, entry := range []string{`{"seats":"opus@high"}`, `{"seats":[7]}`, `{"on_unavailable":true}`} {
		if _, err := parseRoutingDoc(workDoc(entry)); err == nil || !strings.Contains(err.Error(), "drawing") {
			t.Errorf("%s: %v", entry, err)
		}
	}
}

func TestWorkRoutingValidationAndCache(t *testing.T) {
	for _, entry := range []string{
		`{"seats":["opus"]}`, `{"seats":["@high"]}`, `{"seats":["opus@"]}`,
		`{"seats":["opus@other"]}`, `{"seats":["opus@high","opus@high"]}`,
		`{"on_unavailable":"other"}`,
	} {
		if _, err := parseRoutingDoc(workDoc(entry)); err == nil || !strings.Contains(err.Error(), "drawing") {
			t.Errorf("%s: %v", entry, err)
		}
	}
	doc := workDoc(`{"seats":["opus@high"],"on_unavailable":"grade"}`)
	for _, name := range []string{"x", "2d", "bad_name", "Upper", strings.Repeat("a", 33)} {
		if _, err := parseRoutingDoc(strings.Replace(doc, "drawing", name, 1)); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%q: %v", name, err)
		}
	}
	a := testApp(t)
	serveRouting(t, doc)
	p, _, err := a.routingPolicy(t.Context())
	if err != nil || p.Work["drawing"].OnUnavailable != "grade" {
		t.Fatalf("read: %v %v", p.Work, err)
	}
	cached, err := a.readRoutingCache()
	if err != nil || !reflect.DeepEqual(cached.Work, p.Work) {
		t.Fatalf("cache: %v %v", cached.Work, err)
	}
}

func workTitle(t *testing.T, title string) {
	t.Helper()
	useFakeHK(t).SetTask("42", fmt.Sprintf(`{"id":42,"title":%q,"state":"ready","refs":{}}`, title))
}

func TestWorkMarker(t *testing.T) {
	for _, tc := range []struct {
		title, name string
		ambiguous   bool
	}{
		{"(work Drawing-2) (grade A, T1)", "drawing-2", false},
		{"(GRADE A, T1) (WORK DRAWING) (work drawing)", "drawing", false},
		{"(grade A, T1)", "", false},
		{"(grade A, T1) (work 3d) (work x) (work bad_name)", "", false},
		{"(work other) (grade A, T1) (work drawing)", "", true},
	} {
		a, s, _ := consultFixture(t)
		workTitle(t, tc.title)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		name := ""
		if p.req.work != nil {
			name = p.req.work.Name
		}
		if name != tc.name || slices.Contains(p.degraded, "work_marker_ambiguous") != tc.ambiguous || p.req.grade != "A" || p.req.t != "T1" {
			t.Fatalf("%s: %v %v", tc.title, p.req, p.degraded)
		}
	}
}

func TestWorkIgnoredLists(t *testing.T) {
	for _, entry := range []string{"", `{}`, `{"seats":[]}`, `{"seats":["sonnet@high","opus@high"]}`, `{"seats":["absent@high"]}`, `{"seats":["builder-opus@high"]}`} {
		a, s, _ := consultFixture(t)
		if entry != "" {
			serveRouting(t, workDoc(entry))
		}
		base, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		workTitle(t, "(work drawing) (grade A, T1)")
		var warnings bytes.Buffer
		a.Err = &warnings
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		invalid := strings.Contains(entry, "@")
		if p.req.work == nil || p.req.work.Used || slices.Contains(p.degraded, "work_seats_invalid") != invalid || strings.Contains(warnings.String(), "work_seats_invalid") != invalid {
			t.Fatalf("%s: %+v %v %s", entry, p.req.work, p.degraded, warnings.String())
		}
		if p.chosen.row.Profile != base.chosen.row.Profile || !reflect.DeepEqual(p.record()["candidates"], base.record()["candidates"]) {
			t.Fatalf("%s changed selection", entry)
		}
	}
}

const drawingRule = `{"seats":["sonnet@high","codex-sol@high"]}`

func TestWorkSeatRoomAndGrade(t *testing.T) {
	a, s, q := consultFixture(t)
	serveRouting(t, workDoc(drawingRule))
	workTitle(t, "(grade A, T1) (work drawing)")
	for _, tc := range []struct {
		left, right float64
		want        string
	}{
		{20, 35, "sonnet"}, {35, 20, "codex-sol"}, {100, 35, "codex-sol"}, {35, 100, "sonnet"},
	} {
		q.PoolViews["claude"] = riskPool(tc.left, 8)
		q.PoolViews["codex"] = riskPool(tc.right, 8)
		p, err := a.selectProfile(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		if p.chosen.row.Profile != tc.want || !p.req.work.Used || candOutcome(p.record(), "opus", "high")["reason"] != "not_work_seat" {
			t.Fatalf("%+v: %v", tc, p.record())
		}
	}
	s.Grade = "S"
	q.PoolViews["codex"] = riskPool(35, 8)
	p, err := a.selectProfile(t.Context(), s)
	if err != nil || candOutcome(p.record(), "sonnet", "high")["reason"] != "grade_insufficient" {
		t.Fatalf("grade: %v %v", err, p)
	}
}

func TestWorkSeatUnavailable(t *testing.T) {
	for _, mode := range []string{"wait", "grade"} {
		a, s, q := consultFixture(t)
		serveRouting(t, workDoc(fmt.Sprintf(`{"seats":["opus@high","codex-sol@high"],"on_unavailable":%q}`, mode)))
		q.GateDo = exhaustedGatePools(nil)
		_, baseErr := a.selectProfile(t.Context(), s)
		q.GateDo = exhaustedGatePools(map[string]string{"sonnet": "claude"})
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if mode == "wait" {
			if err == nil || exitCode(err) != exitCode(baseErr) || p.chosen != nil || !strings.Contains(err.Error(), reasonRoleExhaustWait) {
				t.Fatalf("wait: %v vs %v", err, baseErr)
			}
		} else if err != nil || p.chosen.row.Profile != "sonnet" || !p.req.work.Fallback {
			t.Fatalf("grade: %v %+v", err, p)
		}
		b, _ := json.Marshal(p.record()["work"])
		if strings.Contains(string(b), `"fallback":true`) != (mode == "grade") {
			t.Fatal(string(b))
		}
	}
}

func TestWorkSeatPending(t *testing.T) {
	a, s, _ := refreshWaitFixture5480(t)
	serveRouting(t, workDoc(`{"seats":["codex-sol@high"],"on_unavailable":"grade"}`))
	workTitle(t, "(work drawing) (grade B, T1)")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	p, err := a.selectProfile(ctx, s)
	if !errors.Is(err, ErrQuotaRefreshPending) || p.req.work.Fallback {
		t.Fatalf("refresh: %v %+v", err, p)
	}
}

func TestWorkOtherRoles(t *testing.T) {
	for _, role := range []string{"reviewer", "consult"} {
		a, s, _ := consultFixture(t)
		s.Role, s.ParentFamily = role, "other"
		serveRouting(t, workDoc(`{"seats":["absent@high"]}`))
		workTitle(t, "(work drawing) (grade A, T1)")
		p, err := a.selectProfile(t.Context(), s)
		if err != nil || p.req.work != nil || slices.Contains(p.degraded, "work_seats_invalid") {
			t.Fatalf("%s: %v %+v", role, err, p)
		}
	}
}

func TestWorkExplicitProfile(t *testing.T) {
	a, s, _, _ := cmdFixture(t)
	workTitle(t, "(work drawing) (grade B, T1)")
	serveRouting(t, workDoc(`{"seats":["sonnet@high"]}`))
	if err := a.Spawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	events, _ := a.events(s.Job)
	for _, event := range events {
		if event.Kind == "job.placement" {
			rec, _ := event.Payload["selection"].(map[string]any)
			if rec["mode"] != "override" || rec["profile"] != s.Profile || rec["work"] != nil {
				t.Fatal(rec)
			}
			return
		}
	}
	t.Fatal("missing placement")
}

func TestPlanWork(t *testing.T) {
	a, _, _, _, out := planFixture(t)
	serveRouting(t, workDoc(`{"seats":["sonnet@high"]}`))
	args := []string{"--grade", "A", "--t", "T1"}
	for _, extra := range [][]string{nil, {"--work", "Drawing"}} {
		out.Reset()
		if err := a.planCmd(t.Context(), append(args, extra...)); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		if strings.Contains(out.String(), "\nwork ") != (extra != nil) || extra != nil && !strings.Contains(out.String(), "work drawing seats=sonnet@high on_unavailable=wait used=true") {
			t.Fatal(out.String())
		}
	}
	for _, extra := range [][]string{{"--work", ""}, {"--work", "bad_name"}, {"--work", "drawing", "--role", "consult"}, {"--work", "drawing", "--role", "reviewer", "--author-family", "other"}} {
		if err := a.planCmd(t.Context(), append(args, extra...)); exitCode(err) != exitUsage {
			t.Fatalf("%v: %v", extra, err)
		}
	}
}
