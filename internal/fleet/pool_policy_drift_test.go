package fleet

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

// builtinPoolOrderObject decodes the embedded pool order into a generic
// object, so a test can reformat it or change one key.
func builtinPoolOrderObject(t *testing.T) map[string]any {
	t.Helper()
	var m map[string]any
	if e := json.Unmarshal(defaultPoolOrder, &m); e != nil {
		t.Fatal(e)
	}
	return m
}

// writePoolPolicyFile writes m as a pool-order file. MarshalIndent sorts the
// keys and reindents, so the file differs from the embedded text in layout.
func writePoolPolicyFile(t *testing.T, m map[string]any) string {
	t.Helper()
	b, e := json.MarshalIndent(m, "", "    ")
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "pool-order.json")
	if e := os.WriteFile(path, b, 0o600); e != nil {
		t.Fatal(e)
	}
	return path
}

// withoutSWE21High drops swe-2-1-high from the free devin models: the stale
// copy two hosts ran before hk 8950 (hk 8949 comment 51074).
func withoutSWE21High(m map[string]any) {
	devin := m["free"].([]any)[0].(map[string]any)
	var kept []any
	for _, id := range devin["models"].([]any) {
		if id != "swe-2-1-high" {
			kept = append(kept, id)
		}
	}
	devin["models"] = kept
}

// A file equal to the built-in order in value, reformatted with other key
// order, does not differ.
func TestPoolPolicyReformattedFileDoesNotDiffer(t *testing.T) {
	path := writePoolPolicyFile(t, builtinPoolOrderObject(t))
	p, e := LoadPoolPolicy(path)
	if e != nil {
		t.Fatal(e)
	}
	if len(p.DiffersFromBuiltin) != 0 {
		t.Fatalf("reformatted built-in order reported differences: %v", p.DiffersFromBuiltin)
	}
	if p.Source != path {
		t.Fatalf("source = %q, want the file path %q", p.Source, path)
	}
}

// A file whose devin free models lack swe-2-1-high differs in "free" only.
func TestPoolPolicyStaleFreeModelsDifferInFree(t *testing.T) {
	m := builtinPoolOrderObject(t)
	withoutSWE21High(m)
	p, e := LoadPoolPolicy(writePoolPolicyFile(t, m))
	if e != nil {
		t.Fatal(e)
	}
	if !reflect.DeepEqual(p.DiffersFromBuiltin, []string{"free"}) {
		t.Fatalf("differs = %v, want [free]", p.DiffersFromBuiltin)
	}
}

// With no file named, the source is the built-in order and nothing differs.
func TestPoolPolicyNoFileIsBuiltin(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	p, e := LoadPoolPolicy("")
	if e != nil {
		t.Fatal(e)
	}
	if p.Source != "built-in pool order" {
		t.Fatalf("source = %q", p.Source)
	}
	if len(p.DiffersFromBuiltin) != 0 {
		t.Fatalf("built-in order reported differences: %v", p.DiffersFromBuiltin)
	}
}

// The plan's selection record names the file and the differing key, and the
// key is listed as an empty array when nothing differs.
func TestPoolPolicyDriftRecordedInPlanSelection(t *testing.T) {
	m := builtinPoolOrderObject(t)
	withoutSWE21High(m)
	path := writePoolPolicyFile(t, m)
	a, _, _, _, out := planFixture(t)
	a.Config.Local["pool_policy"] = path
	if e := a.planCmd(context.Background(), []string{"--grade", "A", "--t", "T1", "--json"}); e != nil {
		t.Fatalf("plan: %v\n%s", e, out.String())
	}
	var doc map[string]any
	if e := json.Unmarshal(out.Bytes(), &doc); e != nil {
		t.Fatalf("--json output: %v\n%s", e, out.String())
	}
	sel := doc["selection"].(map[string]any)
	pp, _ := sel["pool_policy"].(map[string]any)
	if pp["source"] != path || !reflect.DeepEqual(pp["differs_from_builtin"], []any{"free"}) {
		t.Fatalf("selection.pool_policy = %v, want source %q and [free]", pp, path)
	}
}

func TestPoolPolicyBuiltinRecordedAsEmptyArrayInPlanSelection(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	a, _, _, _, out := planFixture(t)
	delete(a.Config.Local, "pool_policy")
	if e := a.planCmd(context.Background(), []string{"--grade", "A", "--t", "T1", "--json"}); e != nil {
		t.Fatalf("plan: %v\n%s", e, out.String())
	}
	var doc map[string]any
	if e := json.Unmarshal(out.Bytes(), &doc); e != nil {
		t.Fatalf("--json output: %v\n%s", e, out.String())
	}
	sel, _ := doc["selection"].(map[string]any)
	pp, _ := sel["pool_policy"].(map[string]any)
	if pp["source"] != "built-in pool order" {
		t.Fatalf("selection.pool_policy.source = %v, want built-in pool order", pp["source"])
	}
	if !reflect.DeepEqual(pp["differs_from_builtin"], []any{}) {
		t.Fatalf("selection.pool_policy.differs_from_builtin = %#v, want empty array", pp["differs_from_builtin"])
	}
	if !strings.Contains(out.String(), `"differs_from_builtin": []`) {
		t.Fatalf("--json output does not contain an empty array:\n%s", out.String())
	}
}

// Selection calls poolPolicy several times; the drift warning appears once.
func TestPoolPolicyDriftWarnsOncePerApp(t *testing.T) {
	m := builtinPoolOrderObject(t)
	withoutSWE21High(m)
	path := writePoolPolicyFile(t, m)
	a := testApp(t)
	errOut := &bytes.Buffer{}
	a.Err = errOut
	a.Config.Local = map[string]any{"pool_policy": path}
	for i := 0; i < 2; i++ {
		if _, e := a.poolPolicy(); e != nil {
			t.Fatal(e)
		}
	}
	want := "pool policy file " + path + " differs from the built-in pool order in: free; unset [local].pool_policy (or PANEWIRE_POOL_POLICY) to use the built-in order"
	if n := strings.Count(errOut.String(), want); n != 1 {
		t.Fatalf("warning appeared %d times, want once:\n%s", n, errOut.String())
	}
}
