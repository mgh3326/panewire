package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestWorktreeRemoveSnapshotValidation(t *testing.T) {
	_, server := t14Hub(t)
	sha := strings.Repeat("a", 40)
	ref := handoverSnapshotRef("sample", sha)
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"null", "snapshot", nil},
		{"missing commit", "commit", nil},
		{"missing ref", "ref", nil},
		{"missing job", "job", nil},
		{"missing task", "task", nil},
		{"extra", "other", 1},
		{"uppercase", "commit", strings.ToUpper(sha)},
		{"short", "commit", "abc"},
		{"wrong job", "ref", handoverSnapshotRef("other", sha)},
		{"wrong commit", "ref", handoverSnapshotRef("sample", strings.Repeat("b", 40))},
		{"branch", "ref", "refs/heads/main"},
		{"bad pull", "ref", "refs/pull/1/merge"},
		{"bad job", "job", "../sample"},
		{"zero", "task", 0},
		{"fraction", "task", 1.5},
		{"detached", "detached", true},
		{"empty expendable", "expendable", []string{}},
		{"expendable", "expendable", []string{"*.meta"}},
		{"empty disposable", "disposable", []string{}},
		{"disposable", "disposable", []string{"scratch"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := map[string]any{"commit": sha, "ref": ref, "job": "sample", "task": 1}
			extra := map[string]any{"snapshot": snapshot}
			switch {
			case tc.key == "detached" || tc.key == "snapshot" || tc.key == "disposable" || tc.key == "expendable":
				extra[tc.key] = tc.value
			case tc.value == nil:
				delete(snapshot, tc.key)
			default:
				snapshot[tc.key] = tc.value
			}
			args := removeRequest(extra)
			if _, code := nodeRun(t, &HubClient{}, nodeCommandWorktreeRemove, args); code != "invalid_args" {
				t.Errorf("node code=%q", code)
			}
			body := map[string]any{"op": nodeCommandWorktreeRemove, "args": args}
			if status, _, _ := t14HTTP(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken, body); status != http.StatusBadRequest {
				t.Errorf("hub status=%d", status)
			}
		})
	}
	for _, valid := range []string{ref, "refs/pull/12/head"} {
		raw, err := json.Marshal(removeRequest(map[string]any{"snapshot": nodeRemoveSnapshot{sha, valid, "sample", 1}}))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := decodeNodeCommandArgs(nodeCommandWorktreeRemove, raw); !ok {
			t.Fatalf("shared validator refused %s", raw)
		}
	}
}

type snapshotRemovalFixture struct {
	*expendableFixture
	proof nodeRemoveSnapshot
}

func newSnapshotRemoval(t *testing.T) *snapshotRemovalFixture {
	t.Helper()
	f := newExpendableFixture(t)
	f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return false, true }
	writeWorktreeFile(t, f.dir, "code.cs", "saved\n")
	saved, err := handoverSnapshotPush(t.Context(), f.dir, t.TempDir(), "sample", nil)
	if err != nil {
		t.Fatal(err)
	}
	return &snapshotRemovalFixture{f, nodeRemoveSnapshot{saved.Commit, saved.Ref, "sample", 1}}
}

func (f *snapshotRemovalFixture) check(t *testing.T, want string, files ...any) map[string]any {
	t.Helper()
	args := f.removeArgs(f.dir, f.head, nil)
	args["snapshot"] = f.proof
	result, code := nodeRun(t, f.client, nodeCommandWorktreeRemove, args)
	if code != "" || result["outcome"] != want {
		t.Fatalf("got %v code=%q, want %s", result, code, want)
	}
	if want == nodeRemoveRemoved {
		f.requireRemoved(t, result)
		_, changed := result["changed"]
		_, total := result["changed_total"]
		if result["snapshot"] != f.proof.Commit || changed || total {
			t.Fatal(result)
		}
	} else {
		if _, err := os.Stat(f.dir); err != nil || !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
			t.Fatalf("lost checkout: %v", err)
		}
	}
	if len(files) > 0 && (!reflect.DeepEqual(result["files"], files) || result["files_total"] != float64(len(files))) {
		t.Fatalf("got %v, want files %v", result, files)
	}
	return result
}

func TestWorktreeRemoveSnapshotTracked(t *testing.T) {
	f := newSnapshotRemoval(t)
	if err := os.Remove(filepath.Join(f.dir, "Assets/del.meta")); err != nil {
		t.Fatal(err)
	}
	writeWorktreeFile(t, f.dir, "new", "staged")
	nodeGit(t, f.dir, "add", "new")
	if err := os.Chmod(filepath.Join(f.dir, "a.meta"), 0755); err != nil {
		t.Fatal(err)
	}
	saved, err := handoverSnapshotPush(t.Context(), f.dir, t.TempDir(), "sample", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.proof.Commit, f.proof.Ref = saved.Commit, saved.Ref
	writeWorktreeFile(t, f.dir, "code.cs", "older index")
	nodeGit(t, f.dir, "add", "code.cs")
	writeWorktreeFile(t, f.dir, "code.cs", "saved\n")
	if result := f.remove(t, nil); result["outcome"] != nodeOutcomeDirty {
		t.Fatal(result)
	}
	f.check(t, nodeRemoveRemoved)
}

func TestWorktreeRemoveSnapshotRequiresAdvertisement(t *testing.T) {
	f := newSnapshotRemoval(t)
	run := f.client.nodeGit
	f.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if slices.Contains(args, "ls-remote") {
			return nil, errors.New("cannot read advertised tip")
		}
		return run(ctx, args...)
	}
	f.check(t, nodeRemoveSnapshotUnavailable)
}

func TestWorktreeRemoveSnapshotOrigin(t *testing.T) {
	for _, name := range []string{"missing", "unreadable", "advanced", "merge", "unrelated pull", "descendant pull", "wrong tip"} {
		t.Run(name, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			git := func(args ...string) string { return nodeGit(t, f.dir, args...) }
			switch name {
			case "missing":
				git("push", "origin", ":"+f.proof.Ref)
			case "unreadable":
				git("remote", "set-url", "origin", filepath.Join(f.root, "missing"))
			case "advanced":
				git("commit", "--allow-empty", "-qm", "advance")
				f.head = git("rev-parse", "HEAD")
			case "merge":
				f.proof.Commit = git("commit-tree", "HEAD^{tree}", "-p", f.head, "-p", f.feat, "-m", "merge")
				f.proof.Ref = handoverSnapshotRef(f.proof.Job, f.proof.Commit)
				git("push", "origin", f.proof.Commit+":"+f.proof.Ref)
			case "unrelated pull":
				f.proof.Ref = "refs/pull/1/head"
			case "descendant pull":
				tip := git("commit-tree", "HEAD^{tree}", "-p", f.proof.Commit, "-m", "successor")
				f.proof.Ref = "refs/pull/2/head"
				git("push", "origin", tip+":"+f.proof.Ref)
				f.check(t, nodeRemoveRemoved)
				return
			case "wrong tip":
				nodeGit(t, f.origin, "update-ref", f.proof.Ref, f.head)
			}
			before := f.snapshot(t)
			f.check(t, nodeRemoveSnapshotUnavailable)
			if !reflect.DeepEqual(f.snapshot(t), before) {
				t.Fatal("refusal changed checkout")
			}
		})
	}
}

func TestWorktreeRemoveSnapshotCrossDeviceIgnored(t *testing.T) {
	f := newSnapshotRemoval(t)
	nodeGit(t, f.dir, "restore", "code.cs")
	saved, err := handoverSnapshotPush(t.Context(), f.dir, t.TempDir(), "sample", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.proof.Commit, f.proof.Ref = saved.Commit, saved.Ref
	nodeGit(t, f.dir, "config", "core.excludesFile", filepath.Join(f.root, "ignore"))
	writeWorktreeFile(t, f.root, "ignore", "*.ignored\n")
	f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
		writeWorktreeFile(t, f.dir, "late.ignored", "keep")
		return unix.EXDEV
	}
	f.check(t, nodeRemoveIgnoredFiles)
	if body, err := os.ReadFile(filepath.Join(f.dir, "late.ignored")); err != nil || string(body) != "keep" {
		t.Fatalf("ignored file lost: %q %v", body, err)
	}
}

func TestWorktreeRemoveSnapshotMatchingFlaggedEdit(t *testing.T) {
	f := newSnapshotRemoval(t)
	nodeGit(t, f.dir, "update-index", "--assume-unchanged", "code.cs")
	f.check(t, nodeRemoveRemoved)
}

func TestWorktreeRemoveSnapshotMismatch(t *testing.T) {
	for _, name := range []string{"ordinary", "hidden", "late", "glob", "untracked late", "cross-device"} {
		t.Run(name, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			moved := false
			f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
				if src == filepath.Base(f.dir) {
					moved = true
					switch name {
					case "late":
						writeWorktreeFile(t, f.dir, "code.cs", "later")
					case "untracked late":
						writeWorktreeFile(t, f.dir, "late", "later")
					case "cross-device":
						return unix.EXDEV
					}
				}
				return unix.Renameat(from, src, to, dst)
			}
			path := "code.cs"
			switch name {
			case "ordinary", "hidden", "glob":
				if name == "glob" || name == "hidden" {
					path = "a.meta"
				}
				if name == "hidden" {
					nodeGit(t, f.dir, "update-index", "--assume-unchanged", path)
				}
				writeWorktreeFile(t, f.dir, path, "later")
				if name != "hidden" {
					writeWorktreeFile(t, f.dir, "extra", "local")
				}
			}
			switch name {
			case "cross-device":
				f.check(t, nodeOutcomeDirty, "code.cs")
			case "untracked late":
				f.check(t, nodeRemoveUntrackedUnsaved, "late")
			default:
				f.check(t, nodeRemoveSnapshotMismatch, path)
				if moved != (name == "late" || name == "hidden") {
					t.Fatalf("move attempted=%v", moved)
				}
				body, err := os.ReadFile(filepath.Join(f.dir, path))
				if err != nil || string(body) != "later" {
					t.Fatalf("edit lost: %q %v", body, err)
				}
			}
		})
	}
}

func TestWorktreeRemoveSnapshotRecreatedIntent(t *testing.T) {
	f := newSnapshotRemoval(t)
	const name = "a.meta"
	nodeGit(t, f.dir, "rm", "-q", name)
	saved, err := handoverSnapshotPush(t.Context(), f.dir, t.TempDir(), "sample", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.proof.Commit, f.proof.Ref = saved.Commit, saved.Ref
	f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
		if src == filepath.Base(f.dir) {
			writeWorktreeFile(t, f.dir, name, "unsaved recreation")
			nodeGit(t, f.dir, "add", "-N", name)
		}
		return unix.Renameat(from, src, to, dst)
	}
	f.check(t, nodeRemoveUntrackedUnsaved, name)
	body, err := os.ReadFile(filepath.Join(f.dir, name))
	if err != nil || string(body) != "unsaved recreation" {
		t.Fatalf("recreated file lost: %q %v", body, err)
	}
}

func TestWorktreeRemoveSnapshotLocalOnly(t *testing.T) {
	for _, name := range []string{"note", "sub/note", "intent"} {
		t.Run(name, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			fakeSnapshotHK(t, f, "refused")
			writeWorktreeFile(t, f.dir, name, "local")
			if name == "intent" {
				nodeGit(t, f.dir, "add", "-N", name)
			}
			if got := f.check(t, nodeRemoveUntrackedUnsaved, name); got["reason"] != "save_failed" {
				t.Fatal(got)
			}
			if body, err := os.ReadFile(filepath.Join(f.dir, name)); err != nil || string(body) != "local" {
				t.Fatalf("local file lost: %q %v", body, err)
			}
		})
	}
	t.Run("ignored", func(t *testing.T) {
		f := newSnapshotRemoval(t)
		nodeGit(t, f.dir, "config", "core.excludesFile", filepath.Join(f.root, "ignore"))
		writeWorktreeFile(t, f.root, "ignore", "*.ignored\n")
		writeWorktreeFile(t, f.dir, "cache.ignored", "local")
		f.check(t, nodeRemoveIgnoredFiles)
	})
}

func TestWorktreeRemoveSnapshotUsage(t *testing.T) {
	f := newSnapshotRemoval(t)
	for _, tc := range []struct {
		want            string
		at              int
		inUse, complete bool
	}{
		{nodeRemoveProcessInUse, 1, true, true},
		{nodeRemoveProcessScanIncomplete, 1, false, false},
		{nodeRemoveProcessInUse, 2, true, true},
		{nodeRemoveProcessScanIncomplete, 2, false, false},
		{nodeRemovePaneInUse, 2, true, true},
	} {
		scans := 0
		f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) {
			scans++
			if scans == tc.at {
				return tc.inUse, tc.complete
			}
			return false, true
		}
		if tc.want == nodeRemovePaneInUse {
			f.herdr.panes = fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w1:p9","cwd":%q,"agent_status":"idle"}]}}`, f.dir)
		}
		f.check(t, tc.want)
	}
}
