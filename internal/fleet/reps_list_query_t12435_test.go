package fleet

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// repsQueryFake is hk's GET /v1/bench/reps as docs/reps.md describes it. Rows
// are kept in insertion order, and a read with honor on applies profile, grade,
// effort and limit the way hk does: newest first by id, cut to limit (1000 when
// absent). With honor off it ignores the query and returns every row, which is
// the old full read followed by the client's filters.
type repsQueryFake struct {
	mu      sync.Mutex
	honor   bool
	rows    []Rep
	tasks   map[string]string
	queries []string
}

func (f *repsQueryFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/bench/reps":
		f.queries = append(f.queries, r.URL.RawQuery)
		rows := f.rows
		if f.honor {
			rows = f.window(r.URL.Query())
		}
		writeJSONBody(w, http.StatusOK, map[string]any{"reps": rows})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/tasks/"):
		area, ok := f.tasks[strings.TrimPrefix(r.URL.Path, "/v1/tasks/")]
		if !ok {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		writeJSONBody(w, http.StatusOK, map[string]any{"area": area})
	default:
		http.Error(w, `{"error":"unexpected"}`, http.StatusNotImplemented)
	}
}

func (f *repsQueryFake) window(query url.Values) []Rep {
	limit := 1000
	if raw := query.Get("limit"); raw != "" {
		limit, _ = strconv.Atoi(raw)
	}
	out := []Rep{}
	for i := len(f.rows) - 1; i >= 0 && len(out) < limit; i-- {
		r := f.rows[i]
		if p := query.Get("profile"); p != "" && r.Profile != p {
			continue
		}
		if g := query.Get("grade"); g != "" && r.Grade != g {
			continue
		}
		if e := query.Get("effort"); e != "" && r.Effort != e {
			continue
		}
		out = append(out, r)
	}
	return out
}

func (f *repsQueryFake) setHonor(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.honor = on
}

func (f *repsQueryFake) takeQueries() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := f.queries
	f.queries = nil
	return got
}

var repsQueryBase = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

// repsQueryRow is an hk row: ids rise with recorded_at, as hk's insertion order
// and the client's sort agree on in the fixture.
func repsQueryRow(id int64, profile, effort, grade, notes string) Rep {
	completed := int(id % 2)
	return Rep{
		ID: id, OriginID: 1000 + id, Profile: profile, ModelID: "anthropic/claude-opus-5-5",
		TaskRef: "hk" + strconv.FormatInt(100+id%4, 10), Tier: "T1", Role: "impl",
		Rounds: int(id % 3), BlockersFound: int(id % 2), Completed: &completed,
		Notes: notes, RecordedAt: repsQueryBase.Add(time.Duration(id) * time.Hour).Format(time.RFC3339Nano),
		Effort: effort, Grade: grade, TableGrade: grade,
	}
}

// repsQueryFixture has several profiles, replaced efforts (including none),
// several grades, and one row whose notes fail to hydrate (it prints pending).
func repsQueryFixture() []Rep {
	profiles := []string{"omp-opus", "omp-sonnet", "pi-fast"}
	efforts := []string{"high", "", "low"}
	grades := []string{"A", "B", "SS"}
	var rows []Rep
	for id := int64(1); id <= 12; id++ {
		notes := ""
		if id == 5 {
			notes = `{"first_ci_green":true}`
		}
		if id == 11 {
			notes = `{"first_ci_green":"maybe"}`
		}
		i := int(id)
		rows = append(rows, repsQueryRow(id, profiles[i%3], efforts[i%3], grades[i%3], notes))
	}
	return rows
}

// repsQueryLocal adds local state the reads must merge the way they always
// have: copies of hk rows (duplicates, dropped by id), pending intents with no
// id, and a row whose hk copy is gone.
func repsQueryLocal(t *testing.T, a *App, hk []Rep) {
	t.Helper()
	store := a.BenchStore
	pending := func(origin int64, profile string, hours int) Rep {
		return Rep{
			OriginID: origin, Profile: profile, ModelID: "anthropic/claude-opus-5-5", TaskRef: "hk7",
			Tier: "T1", Role: "impl", Completed: new(int), Grade: "B", TableGrade: "B", Effort: "high",
			RecordedAt: repsQueryBase.Add(time.Duration(hours) * time.Hour).Format(time.RFC3339Nano),
			Pending:    true,
		}
	}
	for _, r := range []Rep{hk[2], hk[6], pending(9001, "omp-opus", 20), pending(9002, "pi-fast", 5), repsQueryRow(999, "omp-sonnet", "high", "B", "")} {
		if err := store.saveRep(r); err != nil {
			t.Fatal(err)
		}
	}
}

func runRepsQuery(t *testing.T, a *App, command string, args []string) (string, string) {
	t.Helper()
	var out, errOut strings.Builder
	if err := a.repsList(context.Background(), command, args, &out, &errOut); err != nil {
		t.Fatalf("reps %s %v: %v", command, args, err)
	}
	return out.String(), errOut.String()
}

func TestRepsListAsksHKOnlyForTheRowsTheFlagsAllow(t *testing.T) {
	fake := &repsQueryFake{honor: true, rows: repsQueryFixture(), tasks: map[string]string{"101": "ops"}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	a := benchFakeApp(t, srv)
	cases := []struct {
		name    string
		command string
		args    []string
		want    string
	}{
		{"no flags", "list", nil, "limit=5000"},
		{"profile", "list", []string{"--profile", "omp-opus"}, "limit=5000&profile=omp-opus"},
		{"profile and limit", "list", []string{"--profile", "omp-opus", "--limit", "2"}, "limit=2&profile=omp-opus"},
		{"limit", "list", []string{"--limit", "2"}, "limit=2"},
		{"limit at the window", "list", []string{"--limit", "5000"}, "limit=5000"},
		{"limit above the window", "list", []string{"--limit", "5001"}, "limit=5000"},
		{"limit zero", "list", []string{"--limit", "0"}, "limit=5000"},
		{"limit with grade", "list", []string{"--limit", "2", "--grade", "B"}, "limit=5000"},
		{"limit with effort", "list", []string{"--limit", "2", "--effort", "high"}, "limit=5000"},
		{"limit with area", "list", []string{"--limit", "2", "--area", "ops"}, "limit=5000"},
		{"compare", "compare", nil, "limit=5000"},
		{"compare with profile", "compare", []string{"--profile", "omp-opus"}, "limit=5000&profile=omp-opus"},
		{"compare ignores limit", "compare", []string{"--limit", "2"}, "limit=5000"},
	}
	for _, tc := range cases {
		fake.takeQueries()
		runRepsQuery(t, a, tc.command, tc.args)
		got := fake.takeQueries()
		if len(got) != 1 || got[0] != tc.want {
			t.Fatalf("%s: hk queries = %q, want one %q", tc.name, got, tc.want)
		}
	}
}

func TestRepsListFlagsPrintTheSameBytesAsTheFullRead(t *testing.T) {
	fake := &repsQueryFake{rows: repsQueryFixture(), tasks: map[string]string{"101": "ops", "102": ""}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	a := benchFakeApp(t, srv)
	repsQueryLocal(t, a, fake.rows)
	flagSets := [][]string{
		nil,
		{"--profile", "omp-opus"},
		{"--profile", "omp-sonnet", "--effort", "high"},
		{"--profile", "omp-opus", "--limit", "2"},
		{"--limit", "1"},
		{"--limit", "3"},
		{"--limit", "5", "--grade", "B"},
		{"--limit", "5", "--effort", "high"},
		{"--limit", "4", "--area", "ops"},
		{"--limit", "20"},
		{"--grade", "SS"},
		{"--area", "unlinked"},
	}
	for _, command := range []string{"list", "compare"} {
		for _, flags := range flagSets {
			for _, args := range [][]string{flags, append(append([]string(nil), flags...), "--json")} {
				fake.setHonor(false)
				wantOut, wantErr := runRepsQuery(t, a, command, args)
				fake.setHonor(true)
				gotOut, gotErr := runRepsQuery(t, a, command, args)
				if gotOut != wantOut || gotErr != wantErr {
					t.Fatalf("reps %s %v\n got out %s\n got err %q\nwant out %s\nwant err %q", command, args, gotOut, gotErr, wantOut, wantErr)
				}
				if command == "list" && wantOut == "" {
					t.Fatalf("reps list %v printed nothing; the case proves nothing", args)
				}
			}
		}
	}
}

func TestRepsListTruncatedMarkIsNotSetForAMetLimit(t *testing.T) {
	rows := make([]Rep, 0, repsWindow)
	for id := int64(1); id <= repsWindow; id++ {
		rows = append(rows, repsQueryRow(id, "omp-opus", "high", "B", ""))
	}
	fake := &repsQueryFake{honor: true, rows: rows}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	a := benchFakeApp(t, srv)
	source := func(args ...string) string {
		t.Helper()
		out, _ := runRepsQuery(t, a, "list", append(args, "--json"))
		var got struct {
			Source string `json:"source"`
		}
		if err := json.Unmarshal([]byte(out), &got); err != nil {
			t.Fatal(err)
		}
		return got.Source
	}
	if got := source(); got != "handoffkeep-truncated" {
		t.Fatalf("full window source = %q, want handoffkeep-truncated", got)
	}
	if _, errOut := runRepsQuery(t, a, "list", nil); !strings.Contains(errOut, "warning: rep window is truncated") {
		t.Fatalf("full window printed no truncation warning: %q", errOut)
	}
	if got := source("--limit", "5000"); got != "handoffkeep" {
		t.Fatalf("met --limit 5000 source = %q, want handoffkeep", got)
	}
	if got := source("--limit", "3"); got != "handoffkeep" {
		t.Fatalf("met --limit 3 source = %q, want handoffkeep", got)
	}
	if _, errOut := runRepsQuery(t, a, "list", []string{"--limit", "3"}); strings.Contains(errOut, "truncated") {
		t.Fatalf("met --limit 3 printed a truncation warning: %q", errOut)
	}
}
