package fleet

// hk 12561: a hub placement uses the pool-order file its configuration names.

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// catalogLaunchQuota answers Launch with the catalog row of the chosen
// profile, so the admitted launch follows the selection.
type catalogLaunchQuota struct{ *fakeQuota }

func (q catalogLaunchQuota) Launch(_ context.Context, r QuotaRequest) (Launch, error) {
	for _, row := range q.CatalogRows {
		if row.Profile == r.Profile {
			return Launch{Profile: row.Profile, ModelID: row.ModelID, Effort: row.Effort, Grade: row.Grade, Gate: row.Gate, Pool: row.Pool}, nil
		}
	}
	return Launch{}, fail(exitConfig, "no catalog row for %s", r.Profile)
}

// hubPolicyFixture is a hub with two connected nodes, each holding one claude
// account at waste risk, and a submitted automatic implementer request of
// grade B. Without a pool-order file the placement is sonnet@medium.
func hubPolicyFixture(t *testing.T) (*App, Submission) {
	t.Helper()
	a, _, q := threeHostWasteFixture(t, map[string]string{"mac-b": testClaudeA, "cloud-small": testClaudeB}, map[string]PoolView{
		testClaudeA: riskPool(30, 8),
		testClaudeB: riskPool(30, 8),
	})
	q.CatalogRows = raiseRows()
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude"})
	a.Quota = catalogLaunchQuota{q}
	a.Hub = &fakeHub{t: t, events: &[]string{}}
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	return a, Submission{
		RequestID: "00000000-0000-4000-8000-000000000001",
		Args: []string{"-c", "/work/project", "-p", "/work/brief.md", "-m", "auto", "-l", "job-a", "--job", "job-a", "--t", "T1", "--task", "42",
			"--owner", "parent", "--role", "implementer", "--override-reason", "fixture", "--containment", "hk:12"},
		Brief: "task",
		Repository: Repository{Name: "project", Origin: "https://github.com/example/project.git", LocalRoot: "/work/project", Worktree: "project.wt",
			Checkout: &HubCheckout{Origin: "https://github.com/example/project.git", Mode: "branch", Branch: "wk/x", Sha: strings.Repeat("a", 40), Dir: "project.wt"}},
		OriginMachine: "machine-a", DeadlineSeconds: 600,
	}
}

// hubPolicyRaise is raiseEntry for the fixture's grade.
var hubPolicyRaise = strings.Replace(raiseEntry, `"A","A+"`, `"B"`, 1)

// hubPolicySeatFile is the built-in order with opus@medium as claude's seat
// for grade B.
func hubPolicySeatFile(t *testing.T) string {
	t.Helper()
	path := raisePolicyFile(t, "")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	doc["seats"] = map[string]any{"claude": map[string]any{"B": "opus@medium"}}
	if b, err = json.Marshal(doc); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// hubPlacement plans the submission the way the hub places it and returns the
// plan with the selection record the dry run prints.
func hubPlacement(t *testing.T, a *App, request Submission) (SpawnPlan, map[string]any) {
	t.Helper()
	plan, err := a.PlanSubmission(context.Background(), request)
	if err != nil {
		t.Fatalf("hub placement: %v", err)
	}
	for line := range strings.Lines(a.Out.(*bytes.Buffer).String()) {
		if body, ok := strings.CutPrefix(line, "selection="); ok {
			var rec map[string]any
			if err := json.Unmarshal([]byte(body), &rec); err != nil {
				t.Fatal(err)
			}
			return plan, rec
		}
	}
	t.Fatal("the dry run printed no selection record")
	return plan, nil
}

// wantHubChoice checks the launched profile, whether the record marks it
// raised, and the source of the pool order the record names.
func wantHubChoice(t *testing.T, a *App, request Submission, profile string, raised bool, source string) {
	t.Helper()
	plan, rec := hubPlacement(t, a, request)
	chosen := rec["chosen"].(map[string]any)
	if plan.Profile != profile || chosen["seat"] != profile || (chosen["raised_from"] != nil) != raised {
		t.Fatalf("placed %s, chosen %v raised_from=%v; want %s raised=%v", plan.Profile, chosen["seat"], chosen["raised_from"], profile, raised)
	}
	if got := rec["pool_policy"].(map[string]any)["source"]; got != source {
		t.Fatalf("pool order source %v, want %s", got, source)
	}
}

func TestHubPlacementRaisesTheNamedRow_t12561(t *testing.T) {
	a, request := hubPolicyFixture(t)
	path := raisePolicyFile(t, hubPolicyRaise)
	a.Config.Local["pool_policy"] = path
	wantHubChoice(t, a, request, "opus", true, path)
}

func TestHubPlacementUsesThePolicySeat_t12561(t *testing.T) {
	a, request := hubPolicyFixture(t)
	path := hubPolicySeatFile(t)
	a.Config.Local["pool_policy"] = path
	wantHubChoice(t, a, request, "opus", false, path)
}

func TestHubPlacementWithoutTheKey_t12561(t *testing.T) {
	t.Run("built-in order", func(t *testing.T) {
		a, request := hubPolicyFixture(t)
		wantHubChoice(t, a, request, "sonnet", false, "built-in pool order")
	})
	t.Run("PANEWIRE_POOL_POLICY", func(t *testing.T) {
		a, request := hubPolicyFixture(t)
		path := raisePolicyFile(t, hubPolicyRaise)
		t.Setenv("PANEWIRE_POOL_POLICY", path)
		wantHubChoice(t, a, request, "opus", true, path)
	})
	t.Run("the key comes before PANEWIRE_POOL_POLICY", func(t *testing.T) {
		a, request := hubPolicyFixture(t)
		path := raisePolicyFile(t, "")
		a.Config.Local["pool_policy"] = path
		t.Setenv("PANEWIRE_POOL_POLICY", raisePolicyFile(t, hubPolicyRaise))
		wantHubChoice(t, a, request, "sonnet", false, path)
	})
}

// A named file that is missing refuses the placement on both hub paths.
func TestHubPlacementRefusesAMissingPolicyFile_t12561(t *testing.T) {
	for name, place := range map[string]func(*App, Submission) error{
		"plan": func(a *App, r Submission) error {
			_, err := a.PlanSubmission(context.Background(), r)
			return err
		},
		"execute": func(a *App, r Submission) error { return a.ExecuteSubmission(context.Background(), r) },
	} {
		t.Run(name, func(t *testing.T) {
			a, request := hubPolicyFixture(t)
			a.Config.Local["pool_policy"] = filepath.Join(t.TempDir(), "absent.json")
			err := place(a, request)
			if exitCode(err) != exitConfig || !strings.Contains(err.Error(), "[local].pool_policy") {
				t.Fatalf("err = %v, want a configuration refusal that names [local].pool_policy", err)
			}
			if spawns := a.Hub.(*fakeHub).spawns; len(spawns) != 0 {
				t.Fatalf("a refused placement was dispatched: %v", spawns)
			}
		})
	}
}

func TestHubSpawnLocalTable_t12561(t *testing.T) {
	for name, tc := range map[string]struct{ local, want map[string]any }{
		"set": {
			map[string]any{"machine_id": "hub-host", "pool_policy": "/etc/pool-order.json", "tags": []any{"linux"}, "max_active": int64(2), "workspace": "w"},
			map[string]any{"machine_id": "hub-coordinator", "spawn": false, "pool_policy": "/etc/pool-order.json"},
		},
		"unset": {
			map[string]any{"machine_id": "hub-host", "tags": []any{"linux"}},
			map[string]any{"machine_id": "hub-coordinator", "spawn": false},
		},
		"empty": {
			map[string]any{"pool_policy": ""},
			map[string]any{"machine_id": "hub-coordinator", "spawn": false},
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, request := hubPolicyFixture(t)
			a.Config.Local = tc.local
			_, cleanup, err := a.hubSpawn(request)
			if err != nil {
				t.Fatal(err)
			}
			cleanup()
			if !reflect.DeepEqual(a.Config.Local, tc.want) {
				t.Fatalf("[local] = %v, want %v", a.Config.Local, tc.want)
			}
		})
	}
}
