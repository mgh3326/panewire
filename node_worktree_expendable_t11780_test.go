package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

var expendableGlobs = []string{"*.meta", "ProjectSettings/"}

// expendableFixture is a worktree on a merged branch of a clone that tracks the
// files the cases change.
type expendableFixture struct {
	*nodeWorktreeFixture
	client    *HubClient
	dir, head string
}

// forbidForcedGit runs the client's git as usual and fails the test on a forced
// argument.
func forbidForcedGit(t *testing.T, client *HubClient) {
	t.Helper()
	run := defaultNodeCommandRunner()
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		for _, arg := range args {
			if arg == "--force" || arg == "-f" || arg == "-D" {
				t.Errorf("forced argv %v must never reach git", args)
			}
		}
		return run(ctx, args...)
	}
}

func writeWorktreeFile(t *testing.T, root, name, body string) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func newExpendableFixture(t *testing.T) *expendableFixture {
	t.Helper()
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	for _, name := range []string{"Assets/mod.meta", "Assets/del.meta", "a.meta", "code.cs", "Game/ProjectSettings/ProjectSettings.asset"} {
		// Distinct contents, so git pairs a rename with its own source.
		writeWorktreeFile(t, fixture.clone, name, strings.Repeat("committed "+name+"\n", 4))
	}
	nodeGit(t, fixture.clone, "add", ".")
	nodeGit(t, fixture.clone, "commit", "-qm", "tracked files")
	nodeGit(t, fixture.clone, "push", "-q", "origin", "main")
	dir, head := fixture.addWorktree(t, "engine")
	client := fixture.client()
	forbidForcedGit(t, client)
	return &expendableFixture{nodeWorktreeFixture: fixture, client: client, dir: dir, head: head}
}

// engineChanges leaves one change of each kind that the globs cover, and
// returns their paths in the order an answer lists them.
func (f *expendableFixture) engineChanges(t *testing.T) []any {
	t.Helper()
	writeWorktreeFile(t, f.dir, "Assets/mod.meta", "rewritten\n")
	if err := os.Remove(filepath.Join(f.dir, "Assets/del.meta")); err != nil {
		t.Fatal(err)
	}
	writeWorktreeFile(t, f.dir, "Assets/new.meta", "staged\n")
	nodeGit(t, f.dir, "add", "Assets/new.meta")
	// Its directory is untracked too: the files below it are listed one by one.
	writeWorktreeFile(t, f.dir, "Assets/Fresh/untracked.meta", "untracked\n")
	writeWorktreeFile(t, f.dir, "Game/ProjectSettings/ProjectSettings.asset", "rewritten\n")
	return []any{"Assets/Fresh/untracked.meta", "Assets/del.meta", "Assets/mod.meta", "Assets/new.meta", "Game/ProjectSettings/ProjectSettings.asset"}
}

func (f *expendableFixture) remove(t *testing.T, expendable []string) map[string]any {
	t.Helper()
	args := f.removeArgs(f.dir, f.head, nil)
	if expendable != nil {
		args["expendable"] = expendable
	}
	result, code := nodeRun(t, f.client, nodeCommandWorktreeRemove, args)
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	return result
}

func (f *expendableFixture) requireRemoved(t *testing.T, result map[string]any) {
	t.Helper()
	if result["outcome"] != nodeRemoveRemoved {
		t.Fatalf("result=%v", result)
	}
	if _, err := os.Lstat(f.dir); !os.IsNotExist(err) {
		t.Fatalf("original path still exists: %v", err)
	}
	if strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
		t.Fatal("git registration survived")
	}
}

// snapshot is every file below the worktree with its bytes, and what git status
// says of it.
func (f *expendableFixture) snapshot(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(f.dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := os.ReadFile(path)
		files[path] = string(body)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	files["git status"] = nodeGit(t, f.dir, "status", "--porcelain", "--untracked-files=all")
	return files
}

// requireDirty removes with the globs and requires the dirty answer to name
// exactly the files given, with the checkout left as it was.
func (f *expendableFixture) requireDirty(t *testing.T, globs []string, files ...any) {
	t.Helper()
	before := f.snapshot(t)
	want := map[string]any{"outcome": nodeOutcomeDirty, "worktree": nil, "files": files, "files_total": float64(len(files))}
	if result := f.remove(t, globs); !reflect.DeepEqual(result, want) {
		t.Fatalf("result=%v, want %v", result, want)
	}
	if after := f.snapshot(t); !reflect.DeepEqual(after, before) {
		t.Fatalf("checkout changed\nbefore: %v\nafter: %v", before, after)
	}
	if !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
		t.Fatal("registration lost")
	}
}

func TestNodeWorktreeRemoveExpendable(t *testing.T) {
	f := newExpendableFixture(t)
	changed := f.engineChanges(t)
	// Without the argument the answer is the one from before it existed.
	want := map[string]any{"outcome": nodeOutcomeDirty, "worktree": nil}
	if result := f.remove(t, nil); !reflect.DeepEqual(result, want) {
		t.Fatalf("without expendable: %v", result)
	}
	result := f.remove(t, expendableGlobs)
	f.requireRemoved(t, result)
	if !reflect.DeepEqual(result["changed"], changed) || result["changed_total"] != float64(5) {
		t.Fatalf("changed=%v total=%v, want %v", result["changed"], result["changed_total"], changed)
	}
}

func TestNodeWorktreeRemoveExpendableCleanAndDisposable(t *testing.T) {
	t.Run("clean", func(t *testing.T) {
		f := newExpendableFixture(t)
		result := f.remove(t, []string{})
		f.requireRemoved(t, result)
		if !reflect.DeepEqual(result["changed"], []any{}) || result["changed_total"] != float64(0) {
			t.Fatalf("result=%v", result)
		}
	})
	t.Run("disposable is a change too", func(t *testing.T) {
		f := newExpendableFixture(t)
		writeWorktreeFile(t, f.dir, "report.md", "report")
		args := f.removeArgs(f.dir, f.head, nil)
		args["expendable"], args["disposable"] = []string{}, []string{"report.md"}
		result, code := nodeRun(t, f.client, nodeCommandWorktreeRemove, args)
		if code != "" {
			t.Fatalf("code=%q", code)
		}
		f.requireRemoved(t, result)
		if !reflect.DeepEqual(result["changed"], []any{"report.md"}) || !reflect.DeepEqual(result["disposable"], []any{"report.md"}) {
			t.Fatalf("result=%v", result)
		}
	})
}

func TestNodeWorktreeRemoveExpendableRefusals(t *testing.T) {
	t.Run("a file the globs do not cover", func(t *testing.T) {
		f := newExpendableFixture(t)
		f.engineChanges(t)
		writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
		f.requireDirty(t, expendableGlobs, "code.cs")
	})
	// A rename counts by both of its paths.
	for _, rename := range []struct{ from, to, uncovered string }{
		{"a.meta", "a.cs", "a.cs"},
		{"code.cs", "code.meta", "code.cs"},
	} {
		t.Run("rename "+rename.from, func(t *testing.T) {
			f := newExpendableFixture(t)
			nodeGit(t, f.dir, "mv", rename.from, rename.to)
			if status := nodeGit(t, f.dir, "status", "--porcelain"); !strings.HasPrefix(status, "R ") {
				t.Fatalf("fixture is not a rename: %q", status)
			}
			f.requireDirty(t, expendableGlobs, rename.uncovered)
		})
	}
	t.Run("unmerged", func(t *testing.T) {
		f := newExpendableFixture(t)
		other := filepath.Join(f.workRoot, "repo.other")
		nodeGit(t, f.clone, "worktree", "add", "-q", "-b", "job/other", other, "main")
		writeWorktreeFile(t, other, "a.meta", "theirs\n")
		nodeGit(t, other, "commit", "-qam", "theirs")
		writeWorktreeFile(t, f.dir, "a.meta", "ours\n")
		nodeGit(t, f.dir, "commit", "-qam", "ours")
		f.head = nodeGit(t, f.dir, "rev-parse", "HEAD")
		merge := exec.Command("git", "-C", f.dir, "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "merge", "-q", "job/other")
		if out, err := merge.CombinedOutput(); err == nil {
			t.Fatalf("fixture merge did not conflict: %s", out)
		}
		f.requireDirty(t, expendableGlobs, "a.meta")
	})
	t.Run("untracked repository", func(t *testing.T) {
		f := newExpendableFixture(t)
		nested := filepath.Join(f.dir, "Game/ProjectSettings/nested")
		if err := os.MkdirAll(nested, 0700); err != nil {
			t.Fatal(err)
		}
		nodeGit(t, nested, "init", "-q")
		writeWorktreeFile(t, nested, "work.meta", "work")
		f.requireDirty(t, []string{"ProjectSettings/", "nested", "*.meta"}, "Game/ProjectSettings/nested/")
	})
	t.Run("unpushed commit", func(t *testing.T) {
		f := newExpendableFixture(t)
		nodeGit(t, f.dir, "commit", "-q", "--allow-empty", "-m", "wip")
		f.head = nodeGit(t, f.dir, "rev-parse", "HEAD")
		f.engineChanges(t)
		if result := f.remove(t, expendableGlobs); result["outcome"] != nodeRemoveUnmerged {
			t.Fatalf("result=%v", result)
		}
	})
	// The untracked directory must not hide the ignored file beside the
	// expendable one.
	for _, name := range []string{"keep.log", "Assets/Fresh/keep.log"} {
		t.Run("ignored "+name, func(t *testing.T) {
			f := newExpendableFixture(t)
			writeWorktreeFile(t, f.clone, ".git/info/exclude", "*.log\n")
			f.engineChanges(t)
			writeWorktreeFile(t, f.dir, name, "notes")
			result := f.remove(t, []string{"*.meta", "*.log", "ProjectSettings/"})
			if result["outcome"] != nodeRemoveIgnoredFiles || !reflect.DeepEqual(result["files"], []any{name}) || result["files_total"] != nil {
				t.Fatalf("result=%v", result)
			}
			if _, err := os.Stat(filepath.Join(f.dir, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// addSubmodule gives main a submodule and re-adds the fixture's worktree with
// it checked out.
func (f *expendableFixture) addSubmodule(t *testing.T) {
	t.Helper()
	nodeGit(t, f.clone, "-c", "protocol.file.allow=always", "submodule", "add", "-q", f.origin, "sub")
	nodeGit(t, f.clone, "commit", "-qm", "add submodule")
	nodeGit(t, f.clone, "push", "-q", "origin", "main")
	f.dir, f.head = f.addWorktree(t, "with-sub")
	nodeGit(t, f.dir, "-c", "protocol.file.allow=always", "submodule", "update", "-q", "--init")
}

func TestNodeWorktreeRemoveExpendableSubmodule(t *testing.T) {
	t.Run("changed submodule", func(t *testing.T) {
		f := newExpendableFixture(t)
		f.addSubmodule(t)
		nodeGit(t, filepath.Join(f.dir, "sub"), "commit", "-q", "--allow-empty", "-m", "moved")
		// No configuration hides the change.
		nodeGit(t, f.clone, "config", "submodule.sub.ignore", "all")
		f.requireDirty(t, []string{"sub", "*.meta"}, "sub")
	})
	// With the gitlink staged away and the submodule never initialized, the
	// worktree takes the held path: only the submodule rule keeps it.
	t.Run("removed gitlink", func(t *testing.T) {
		f := newExpendableFixture(t)
		f.addSubmodule(t)
		f.dir, f.head = f.addWorktree(t, "bare-sub")
		nodeGit(t, f.dir, "rm", "-q", "--cached", "sub")
		if submodules, err := nodeWorktreeHasSubmodules(t.Context(), defaultNodeCommandRunner(), f.dir); err != nil || submodules {
			t.Fatalf("fixture takes the in-place path: submodules=%v err=%v", submodules, err)
		}
		f.requireDirty(t, []string{"sub"}, "sub")
	})
	t.Run("expendable change on the in-place path", func(t *testing.T) {
		f := newExpendableFixture(t)
		f.addSubmodule(t)
		writeWorktreeFile(t, f.dir, "a.meta", "rewritten\n")
		f.requireDirty(t, expendableGlobs, "a.meta")
	})
}

func TestNodeWorktreeRemoveExpendableCrossDevice(t *testing.T) {
	f := newExpendableFixture(t)
	f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EXDEV }
	writeWorktreeFile(t, f.dir, "a.meta", "rewritten\n")
	f.requireDirty(t, expendableGlobs, "a.meta")

	nodeGit(t, f.dir, "checkout", "-q", "--", "a.meta")
	result := f.remove(t, expendableGlobs)
	f.requireRemoved(t, result)
	if !reflect.DeepEqual(result["changed"], []any{}) {
		t.Fatalf("result=%v", result)
	}
}

// lateWrite makes a file appear after the first look, as the checkout is moved.
func (f *expendableFixture) lateWrite(t *testing.T, name, body string) {
	f.client.nodeWorktreeHoldRename = func(from int, source string, to int, target string) error {
		if source == filepath.Base(f.dir) && strings.HasSuffix(target, nodeWorktreeHoldChecking) {
			writeWorktreeFile(t, f.dir, name, body)
		}
		return unix.Renameat(from, source, to, target)
	}
}

func TestNodeWorktreeRemoveExpendableHeld(t *testing.T) {
	t.Run("uncovered change restores", func(t *testing.T) {
		f := newExpendableFixture(t)
		f.engineChanges(t)
		f.lateWrite(t, "code.cs", "late\n")
		result := f.remove(t, expendableGlobs)
		if result["outcome"] != nodeOutcomeDirty || !reflect.DeepEqual(result["files"], []any{"code.cs"}) || result["files_total"] != float64(1) || result["changed"] != nil {
			t.Fatalf("result=%v", result)
		}
		if body, err := os.ReadFile(filepath.Join(f.dir, "code.cs")); err != nil || string(body) != "late\n" {
			t.Fatalf("restored file=%q err=%v", body, err)
		}
		if !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
			t.Fatal("registration lost")
		}
		names := nodeWorktreeHoldNames(t, filepath.Join(f.workRoot, nodeWorktreeHoldDir))
		if !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
			t.Fatalf("holding directory has %v", names)
		}
	})
	t.Run("changed is what the held look saw", func(t *testing.T) {
		f := newExpendableFixture(t)
		writeWorktreeFile(t, f.dir, "a.meta", "rewritten\n")
		f.lateWrite(t, "late.meta", "late\n")
		result := f.remove(t, expendableGlobs)
		f.requireRemoved(t, result)
		if !reflect.DeepEqual(result["changed"], []any{"a.meta", "late.meta"}) || result["changed_total"] != float64(2) {
			t.Fatalf("result=%v", result)
		}
	})
}

func TestNodeWorktreeRemoveExpendableListBounds(t *testing.T) {
	write := func(t *testing.T, f *expendableFixture, stem string) []any {
		var names []any
		for i := range 250 {
			name := fmt.Sprintf("%s%03d.meta", stem, i)
			writeWorktreeFile(t, f.dir, name, "x")
			names = append(names, name)
		}
		return names
	}
	t.Run("changed", func(t *testing.T) {
		f := newExpendableFixture(t)
		names := write(t, f, "f")
		result := f.remove(t, expendableGlobs)
		f.requireRemoved(t, result)
		if !reflect.DeepEqual(result["changed"], names[:200]) || result["changed_total"] != float64(250) {
			t.Fatalf("changed=%v total=%v", result["changed"], result["changed_total"])
		}
	})
	t.Run("files", func(t *testing.T) {
		f := newExpendableFixture(t)
		names := write(t, f, "f")
		result := f.remove(t, []string{})
		if result["outcome"] != nodeOutcomeDirty || !reflect.DeepEqual(result["files"], names[:200]) || result["files_total"] != float64(250) {
			t.Fatalf("result=%v", result)
		}
	})
	// Long names: the list is cut further, so that the answer of a removal that
	// happened still fits the reply.
	t.Run("reply size", func(t *testing.T) {
		f := newExpendableFixture(t)
		names := write(t, f, strings.Repeat("n", 200))
		result := f.remove(t, expendableGlobs)
		f.requireRemoved(t, result)
		changed := result["changed"].([]any)
		encoded, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		if len(changed) == 0 || len(changed) >= 200 || !reflect.DeepEqual(changed, names[:len(changed)]) ||
			result["changed_total"] != float64(250) || len(encoded) > nodeCommandMaxResultBytes {
			t.Fatalf("kept %d names, total=%v, %d bytes", len(changed), result["changed_total"], len(encoded))
		}
	})
}

func TestNodeExpendableGlobRules(t *testing.T) {
	for _, tc := range []struct {
		glob, name string
		want       bool
	}{
		{"*.meta", "a.meta", true},
		{"*.meta", "a/b/c.meta", true},
		{"*.meta", "a.meta/code.cs", false},
		{"ProjectSettings/", "ProjectSettings/a.asset", true},
		{"ProjectSettings/", "Game/ProjectSettings/sub/a.asset", true},
		{"ProjectSettings/", "Game/ProjectSettings", false},
		{"ProjectSettings/", "Game/ProjectSettingsX/a", false},
		{"Project*/", "Game/ProjectSettings/a", true},
		{"/a.meta", "a.meta", true},
		{"/a.meta", "b/a.meta", false},
		{"Game/*.asset", "Game/a.asset", true},
		{"Game/*.asset", "Game/sub/a.asset", false},
		{"Game/*.asset", "x/Game/a.asset", false},
		{"/Library/", "Library/a/b", true},
		{"/Library/", "x/Library/a", false},
		{"/Library/", "Library", false},
		{"Game/ProjectSettings/", "Game/ProjectSettings/a/b", true},
		{"Game/ProjectSettings/", "x/Game/ProjectSettings/a", false},
	} {
		if got := nodeExpendable([]string{tc.glob}, tc.name); got != tc.want {
			t.Errorf("nodeExpendable(%q, %q)=%v, want %v", tc.glob, tc.name, got, tc.want)
		}
	}
}

// removeNewArgCases are the requests with a new argument that hub and node
// refuse, and the boundary ones they take.
func removeNewArgCases() (refused, taken []map[string]any) {
	globs := func(n int) []string {
		return slices.Repeat([]string{"*.meta"}, n)
	}
	refused = []map[string]any{
		{"expendable": globs(1), "detached": true},
		{"expendable": []string{}, "detached": true},
		{"expendable": globs(33)},
		{"expendable": []string{"*"}},
		{"expendable": []string{"*/?"}},
		{"expendable": []string{"*.meta", ""}},
		{"expendable": []any{"*.meta", nil}},
		{"expendable": "*.meta"},
		{"expendable": nil},
		{"untouched_s": 86400},
		{"untouched_s": 86400, "detached": false},
		{"untouched_s": 86399, "detached": true},
		{"untouched_s": 31536001, "detached": true},
		{"untouched_s": 0, "detached": true},
		{"untouched_s": 86400.5, "detached": true},
		{"untouched_s": "86400", "detached": true},
		{"untouched_s": json.RawMessage("8.64e4"), "detached": true},
		{"untouched_s": nil, "detached": true},
	}
	taken = []map[string]any{
		{"expendable": []string{}},
		{"expendable": globs(32), "detached": false},
		{"untouched_s": 86400, "detached": true},
		{"untouched_s": 31536000, "detached": true},
	}
	return refused, taken
}

func removeRequest(extra map[string]any) map[string]any {
	args := map[string]any{"cwd": "/work/x", "expect_head": strings.Repeat("a", 40), "base": "main", "regenerable": []string{}}
	for key, value := range extra {
		args[key] = value
	}
	return args
}

func TestNodeWorktreeRemoveNewArgsValidation(t *testing.T) {
	refused, taken := removeNewArgCases()
	for _, extra := range refused {
		// A work root that is not set: a request that passed would not say invalid_args.
		if _, code := nodeRun(t, &HubClient{}, nodeCommandWorktreeRemove, removeRequest(extra)); code != "invalid_args" {
			t.Errorf("node took %v: code=%q", extra, code)
		}
	}
	for _, extra := range taken {
		raw, err := json.Marshal(removeRequest(extra))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := decodeNodeCommandArgs(nodeCommandWorktreeRemove, raw); !ok {
			t.Errorf("refused %s", raw)
		}
	}
}

func TestHubNodeCommandWorktreeRemoveNewArgs(t *testing.T) {
	hub, server := t14Hub(t)
	connection := t14Node(t, hub, server, true)
	body := func(extra map[string]any) map[string]any {
		return map[string]any{"op": nodeCommandWorktreeRemove, "args": removeRequest(extra)}
	}
	refused, _ := removeNewArgCases()
	for _, extra := range refused {
		if status, _, contents := t14HTTP(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken, body(extra)); status != http.StatusBadRequest {
			t.Errorf("hub took %v: status=%d response=%s", extra, status, contents)
		}
	}
	// Nothing refused reached the node: the next frame is this command, and its
	// answer comes back with the empty list kept.
	results := t14HTTPAsync(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken, body(map[string]any{"expendable": []string{}}))
	command := nodeCommandRead(t, connection)
	if !strings.Contains(string(command["args"]), `"expendable":[]`) {
		t.Fatalf("node received %s", command["args"])
	}
	worktree := map[string]any{"path": "/work/x", "branch": "job/x", "head": strings.Repeat("a", 40), "origin_url": "", "common": "/work/repo/.git"}
	nodeCommandReplyTo(t, connection, command, map[string]any{"result": map[string]any{"outcome": nodeRemoveRemoved, "worktree": worktree, "changed": []string{}, "changed_total": 0}})
	result := t14Result(t, results)
	if result.status != http.StatusOK || !strings.Contains(string(result.body), `"changed":[],"changed_total":0`) {
		t.Fatalf("status=%d body=%s", result.status, result.body)
	}
}

func TestNodeWorktreeRemoveResultShape(t *testing.T) {
	const tree = `"worktree":{"path":"/w/x","branch":"b","head":"h","origin_url":"","common":"/w/r/.git"}`
	long := `["a"` + strings.Repeat(`,"a"`, 200) + `]`
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{"outcome":"removed",` + tree + `,"changed":[],"changed_total":0}`, true},
		{`{"outcome":"removed",` + tree + `,"changed":["a"],"changed_total":250}`, true},
		{`{"outcome":"dirty","worktree":null,"files":["a"],"files_total":1}`, true},
		{`{"outcome":"dirty","worktree":null}`, true},
		{`{"outcome":"too-recent","worktree":null}`, true},
		{`{"outcome":"touched-unknown","worktree":null}`, true},
		{`{"outcome":"process-in-use","worktree":null}`, true},
		{`{"outcome":"process-scan-incomplete","worktree":null}`, true},
		{`{"outcome":"removed",` + tree + `,"changed":["a"]}`, false},
		{`{"outcome":"removed",` + tree + `,"changed_total":1}`, false},
		{`{"outcome":"removed",` + tree + `,"changed":["a"],"changed_total":0}`, false},
		{`{"outcome":"removed",` + tree + `,"changed":` + long + `,"changed_total":201}`, false},
		{`{"outcome":"removed",` + tree + `,"files_total":0}`, false},
		{`{"outcome":"dirty","worktree":null,"files":["a"]}`, false},
		{`{"outcome":"dirty","worktree":null,"files":` + long + `,"files_total":201}`, false},
		{`{"outcome":"dirty","worktree":null,"changed":[],"changed_total":0}`, false},
		{`{"outcome":"locked","worktree":null,"files_total":1}`, false},
	} {
		if _, ok := canonicalNodeCommandResult(nodeCommandWorktreeRemove, json.RawMessage(tc.body)); ok != tc.want {
			t.Errorf("valid=%v for %.120s", ok, tc.body)
		}
	}
}
