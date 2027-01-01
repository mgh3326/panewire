package fleet

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// compareRow is a stored rep of sonnet@high at grade A, tier T2, with the
// fields over sets.
func compareRow(id int, over map[string]any) map[string]any {
	row := map[string]any{
		"id": float64(id), "origin_id": float64(id + 100), "profile": "sonnet", "model_id": "m",
		"task_ref": "hk1", "tier": "T2", "role": "impl", "rounds": float64(1),
		"blockers_found": float64(0), "completed": float64(1), "recorded_at": "2026-01-01T00:00:00Z",
		"effort": "high", "grade": "A", "table_grade": "A", "notes": "",
	}
	maps.Copy(row, over)
	return row
}

func TestRepsCompareGroupsAndFigures(t *testing.T) {
	// The two writers: the merge tool names the repository under outcome,
	// panewire's own rows at the top level.
	const merge = `{"source":"mergewake","findings_by_severity":{"high":1},"time_to_merge_s":100,"outcome":{"repo":"example/app"}}`
	const own = `{"source":"panewire","findings_by_severity":{"low":2},"time_to_merge_s":300,"repo":"Example/App"}`
	const third = `{"source":"panewire","findings_by_severity":{},"time_to_merge_s":1000,"repo":"example/app"}`
	fake := &hkBenchFake{reps: []map[string]any{
		compareRow(1, map[string]any{"notes": merge, "rounds": float64(3)}),
		compareRow(2, map[string]any{"notes": own}),
		compareRow(3, map[string]any{"notes": third}),
		// A failed job's row: no findings, no merge time, and no rounds.
		compareRow(4, map[string]any{"notes": `{"repo":"example/app"}`, "rounds": nil, "completed": float64(0)}),
		// A stronger seat on the same work, then rows that are not above it.
		compareRow(5, map[string]any{"table_grade": "S", "notes": `{"outcome":{"repo":"example/app"},"repo":"other/app"}`, "rounds": float64(2), "critical_findings": float64(1)}),
		compareRow(6, map[string]any{"table_grade": "", "notes": own, "profile": "opus"}),
		compareRow(7, map[string]any{"table_grade": gradeUnrated, "notes": own, "profile": "opus"}),
		compareRow(8, map[string]any{"table_grade": "B", "notes": own, "profile": "opus"}),
		// Filtered out by --repo and by --tier.
		compareRow(9, map[string]any{"notes": `{"outcome":{"repo":"other/app"},"repo":"example/app","time_to_merge_s":5}`}),
		compareRow(10, map[string]any{"notes": "free text"}),
		compareRow(11, map[string]any{"notes": own, "tier": "T3"}),
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	a := benchFakeApp(t, srv)
	out := &strings.Builder{}
	if err := a.repsList(context.Background(), "compare", []string{"--repo", "example/app", "--tier", "T2"}, out, io.Discard); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Profiles map[string]map[string]any `json:"profiles"`
		Source   string                    `json:"source"`
	}
	if err := json.Unmarshal([]byte(out.String()), &got); err != nil || got.Source != "handoffkeep" {
		t.Fatalf("compare = %s (%v)", out.String(), err)
	}
	keys := slices.Sorted(maps.Keys(got.Profiles))
	if want := []string{"opus@high", "sonnet@high", "sonnet@high+above_grade"}; !slices.Equal(keys, want) {
		t.Fatalf("groups = %v, want %v", keys, want)
	}
	for key, want := range map[string]map[string]any{
		// Rows 1 to 4: the median and the shares leave row 4 out.
		"sonnet@high": {
			"count": 4.0, "completed": 3.0, "rounds": 5.0, "blockers": 0.0, "above_grade": false,
			"time_to_merge_s_median": 300.0, "time_to_merge_s_rows": 3.0,
			"mean_rounds": 5.0 / 3, "mean_rounds_rows": 3.0,
			"high_critical_share": 1.0 / 3, "high_critical_rows": 3.0,
		},
		// No merge time read: no median, and no zero in its place.
		"sonnet@high+above_grade": {
			"count": 1.0, "completed": 1.0, "rounds": 2.0, "blockers": 0.0, "above_grade": true,
			"time_to_merge_s_rows": 0.0, "mean_rounds": 2.0, "mean_rounds_rows": 1.0,
			"high_critical_share": 1.0, "high_critical_rows": 1.0,
		},
		// A missing, unrated or lower table grade is not above the task.
		"opus@high": {
			"count": 3.0, "completed": 3.0, "rounds": 3.0, "blockers": 0.0, "above_grade": false,
			"time_to_merge_s_median": 300.0, "time_to_merge_s_rows": 3.0,
			"mean_rounds": 1.0, "mean_rounds_rows": 3.0,
			"high_critical_share": 0.0, "high_critical_rows": 3.0,
		},
	} {
		if !maps.Equal(got.Profiles[key], want) {
			t.Errorf("%s = %v, want %v", key, got.Profiles[key], want)
		}
	}
	// --repo is compare's filter alone.
	if err := a.repsList(context.Background(), "list", []string{"--repo", "example/app"}, io.Discard, io.Discard); exitCode(err) != exitUsage {
		t.Fatalf("list takes --repo: %v", err)
	}
}

func TestRepsCompareMedianOfAnEvenCount(t *testing.T) {
	seconds := func(v float64) *float64 { return &v }
	got := compareReps([]Rep{{Profile: "p", TimeToMergeS: seconds(400)}, {Profile: "p", TimeToMergeS: seconds(100)}})
	if got["p@"]["time_to_merge_s_median"] != 250.0 {
		t.Fatalf("median = %v", got["p@"])
	}
}
