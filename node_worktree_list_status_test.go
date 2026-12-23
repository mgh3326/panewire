package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// statusFalseListing is a fake `git worktree list --porcelain -z` answer naming
// total detached worktrees that need not exist on disk: a status:false page
// runs no per-row check that could stat them.
func statusFalseListing(root string, total int) (string, []string) {
	var listing strings.Builder
	paths := make([]string, 0, total)
	for i := 0; i < total; i++ {
		p := filepath.Join(root, fmt.Sprintf("wt-%03d", i))
		paths = append(paths, p)
		listing.WriteString("worktree " + p + "\x00HEAD " + strings.Repeat("a", 40) + "\x00detached\x00\x00")
	}
	return listing.String(), paths
}

// TestNodeWorktreeListStatusFalsePagesWithoutProbes: each status:false page is
// exactly one git call — the enumeration — and following cursors returns every
// row once, in path order, with the right total.
func TestNodeWorktreeListStatusFalsePagesWithoutProbes(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, ".git"), 0755); err != nil {
		t.Fatal(err)
	}
	const total = 400
	listing, want := statusFalseListing(root, total)
	calls := 0
	runner := func(_ context.Context, args ...string) ([]byte, error) {
		calls++
		if !slices.Contains(args, "worktree") || !slices.Contains(args, "list") {
			t.Errorf("git %v ran on a status:false page", args)
		}
		return []byte(listing), nil
	}
	status := false
	limit := 100
	ctx, cancel := context.WithTimeout(t.Context(), nodeCommandRunBudget(nodeCommandWorktreeList))
	defer cancel()
	var got []string
	cursor := ""
	pages := 0
	for {
		pages++
		before := calls
		result, code := nodeWorktreeList(ctx, runner, nodeWorktreeListArgs{Common: root, Limit: &limit, Cursor: cursor, Status: &status})
		if code != "" {
			t.Fatalf("page %d: %s", pages, code)
		}
		if calls-before != 1 {
			t.Fatalf("page %d ran %d git calls, want the enumeration alone", pages, calls-before)
		}
		page := result.(nodeWorktreeListResult)
		if page.Total != total {
			t.Fatalf("page %d total=%d, want %d", pages, page.Total, total)
		}
		for _, row := range page.Worktrees {
			if row.Status != nil {
				t.Fatalf("page %d row %s carries a status", pages, row.Path)
			}
			got = append(got, row.Path)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if pages < 2 {
		t.Fatalf("limit %d over %d rows made %d page", limit, total, pages)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %d rows, want %d in path order", len(got), len(want))
	}
}

// TestNodeWorktreeListStatusFalseOmitsStatus: a status:false row encodes
// without a status key, the hub-side strict decoder accepts the result, and
// status:true still probes every row.
func TestNodeWorktreeListStatusFalseOmitsStatus(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, ".git"), 0755); err != nil {
		t.Fatal(err)
	}
	wt := filepath.Join(root, "wt")
	if err := os.Mkdir(wt, 0755); err != nil {
		t.Fatal(err)
	}
	listing := "worktree " + wt + "\x00HEAD " + strings.Repeat("b", 40) + "\x00detached\x00\x00"
	calls := 0
	runner := func(_ context.Context, args ...string) ([]byte, error) {
		calls++
		switch {
		case slices.Contains(args, "list"):
			return []byte(listing), nil
		case slices.Contains(args, "status"), slices.Contains(args, "ls-files"):
			return nil, nil
		}
		return nil, os.ErrInvalid
	}
	client := &HubClient{nodeGit: runner}
	result, code := nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": root, "status": false})
	if code != "" {
		t.Fatal(code)
	}
	if calls != 1 {
		t.Fatalf("status:false ran %d git calls, want the enumeration alone", calls)
	}
	rows := result["worktrees"].([]any)
	if len(rows) != 1 {
		t.Fatalf("rows=%v", rows)
	}
	row := rows[0].(map[string]any)
	if _, present := row["status"]; present {
		t.Fatalf("status:false row carries status: %v", row)
	}

	calls = 0
	result, code = nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": root, "status": true})
	if code != "" {
		t.Fatal(code)
	}
	if calls != 3 {
		t.Fatalf("status:true ran %d git calls, want enumeration plus two probes", calls)
	}
	row = result["worktrees"].([]any)[0].(map[string]any)
	if status, present := row["status"].(map[string]any); !present || status["dirty"] != false {
		t.Fatalf("status:true row lost its status: %v", row)
	}
}

// TestNodeWorktreeListStatusDefaultEncoding: without the arg and with
// status:true the encoded result is byte-identical to the documented shape.
func TestNodeWorktreeListStatusDefaultEncoding(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	main := filepath.Join(root, "main")
	if err := os.Mkdir(main, 0755); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", main)
	git("-C", main, "config", "user.email", "fixture@example.invalid")
	git("-C", main, "config", "user.name", "fixture")
	if err := os.WriteFile(filepath.Join(main, "tracked"), []byte("base"), 0644); err != nil {
		t.Fatal(err)
	}
	git("-C", main, "add", ".")
	git("-C", main, "commit", "-m", "fixture")
	dirty := filepath.Join(root, "dirty")
	git("-C", main, "worktree", "add", "--detach", dirty)
	if err := os.WriteFile(filepath.Join(dirty, "tracked"), []byte("changed"), 0644); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(root, "missing")
	git("-C", main, "worktree", "add", "--detach", missing)
	if err := os.RemoveAll(missing); err != nil {
		t.Fatal(err)
	}
	head := git("-C", main, "rev-parse", "HEAD")
	branch := git("-C", main, "rev-parse", "--abbrev-ref", "HEAD")
	quote := func(s string) string {
		encoded, _ := json.Marshal(s)
		return string(encoded)
	}
	want := fmt.Sprintf(`{"worktrees":[`+
		`{"path":%s,"branch":"","head":%s,"detached":true,"status":{"dirty":true,"untracked":0,"ignored":0}},`+
		`{"path":%s,"branch":%s,"head":%s,"detached":false,"status":{"dirty":false,"untracked":0,"ignored":0}},`+
		`{"path":%s,"branch":"","head":%s,"detached":true,"status":{"dirty":false,"untracked":0,"ignored":0,"error":"worktree unavailable or symlinked"}}`+
		`],"next_cursor":"","total":3}`,
		quote(dirty), quote(head), quote(main), quote(branch), quote(head), quote(missing), quote(head))

	truth := true
	runner := defaultNodeCommandRunner()
	for name, args := range map[string]nodeWorktreeListArgs{
		"arg absent":  {Common: main},
		"status true": {Common: main, Status: &truth},
	} {
		result, code := nodeWorktreeList(t.Context(), runner, args)
		if code != "" {
			t.Fatalf("%s: %s", name, code)
		}
		encoded, err := marshalNodeCommandJSON(result)
		if err != nil {
			t.Fatal(err)
		}
		if string(encoded) != want {
			t.Fatalf("%s encoded:\n got %s\nwant %s", name, encoded, want)
		}
	}
}

// TestNodeWorktreeListStatusArgValidation: status is an optional boolean;
// null and non-boolean values are invalid args.
func TestNodeWorktreeListStatusArgValidation(t *testing.T) {
	for _, raw := range []string{
		`{"common":"/tmp","status":null}`,
		`{"common":"/tmp","status":"yes"}`,
		`{"common":"/tmp","status":1}`,
		`{"common":"/tmp","status":{}}`,
	} {
		if _, ok := decodeNodeCommandArgs(nodeCommandWorktreeList, json.RawMessage(raw)); ok {
			t.Fatal(raw)
		}
	}
	for raw, want := range map[string]bool{
		`{"common":"/tmp","status":false}`: false,
		`{"common":"/tmp","status":true}`:  true,
	} {
		decoded, ok := decodeNodeCommandArgs(nodeCommandWorktreeList, json.RawMessage(raw))
		args, isArgs := decoded.(nodeWorktreeListArgs)
		if !ok || !isArgs || args.Status == nil || *args.Status != want {
			t.Fatalf("%s: ok=%v args=%+v", raw, ok, decoded)
		}
	}
}

// TestNodeWorktreeListStatusFalseCommonDirMissing: a missing common dir still
// answers invalid_args with detail common_dir_missing under status:false, and
// no git runs.
func TestNodeWorktreeListStatusFalseCommonDirMissing(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	runner := func(context.Context, ...string) ([]byte, error) {
		calls++
		return nil, os.ErrInvalid
	}
	status := false
	result, code := nodeWorktreeList(t.Context(), runner, nodeWorktreeListArgs{Common: filepath.Join(root, "missing"), Status: &status})
	if code != "invalid_args" || result != nodeWorktreeListCommonDirMissing || calls != 0 {
		t.Fatalf("result=%v code=%q calls=%d", result, code, calls)
	}
}
