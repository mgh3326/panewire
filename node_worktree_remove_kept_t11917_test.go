package panewire

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

const keptTestJob = "sample-job"

type keptFixture struct {
	*leftoversFixture
	hk *leftoversHK
}

func newKeptFixture(t *testing.T, fault string) *keptFixture {
	t.Helper()
	f := newLeftoversFixture(t)
	f.proof.KeepCommits = &nodeRemoveKeepCommits{Job: keptTestJob}
	return &keptFixture{leftoversFixture: f, hk: fakeLeftoversHK(t, f, fault)}
}

// commit records name in the checkout and returns the new HEAD. It is not pushed.
func (f *keptFixture) commit(t *testing.T, name, body string) string {
	t.Helper()
	writeWorktreeFile(t, f.dir, name, body)
	nodeGit(t, f.dir, "add", "-f", "--", name)
	return f.record(t, "change "+name)
}

func (f *keptFixture) record(t *testing.T, message string) string {
	t.Helper()
	nodeGit(t, f.dir, "commit", "-qm", message)
	f.head = nodeGit(t, f.dir, "rev-parse", "HEAD")
	return f.head
}

// remoteRefs is every ref of the bare remote with the object it names.
func (f *keptFixture) remoteRefs(t *testing.T) map[string]string {
	t.Helper()
	refs := map[string]string{}
	for line := range strings.SplitSeq(nodeGit(t, f.origin, "for-each-ref", "--format=%(refname) %(objectname)"), "\n") {
		name, oid, _ := strings.Cut(line, " ")
		refs[name] = oid
	}
	return refs
}

func (f *keptFixture) keptRef() string {
	return "refs/panewire/kept/" + keptTestJob + "/" + f.head
}

func (f *keptFixture) attachments() []string {
	f.hk.Lock()
	defer f.hk.Unlock()
	var bodies []string
	for _, body := range f.hk.attachments {
		bodies = append(bodies, string(body))
	}
	return bodies
}

// commitsPatch is the one stored attachment that holds commits.
func (f *keptFixture) commitsPatch(t *testing.T) string {
	t.Helper()
	var found []string
	for _, body := range f.attachments() {
		if !strings.HasPrefix(body, nodeLeftoversPreamble) {
			t.Fatal("an attachment does not start with the constant text")
		}
		if strings.HasPrefix(body[len(nodeLeftoversPreamble):], "commit ") {
			found = append(found, body)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d attachments of commits, want 1", len(found))
	}
	return found[0]
}

// refused asks for the removal and requires reason, an unchanged remote, no
// document and a checkout that is still there.
func (f *keptFixture) refused(t *testing.T, reason string, files ...any) map[string]any {
	t.Helper()
	before := f.remoteRefs(t)
	got := f.check(t, nodeRemoveLeftoversUnsaved, files...)
	if got["reason"] != reason || got["kept_ref"] != nil || got["kept_commits"] != nil {
		t.Fatalf("got %v, want %s and no kept ref", got, reason)
	}
	if after := f.remoteRefs(t); !maps.Equal(after, before) {
		t.Fatalf("remote refs changed: %v to %v", before, after)
	}
	f.hk.Lock()
	defer f.hk.Unlock()
	if len(f.hk.documents) != 0 {
		t.Fatalf("documents=%d, want none", len(f.hk.documents))
	}
	return got
}

// removedKept requires a removal that made exactly the one kept ref.
func (f *keptFixture) removedKept(t *testing.T, commits int) (map[string]any, nodeLeftoversDocument) {
	t.Helper()
	before := f.remoteRefs(t)
	got := f.check(t, nodeRemoveRemoved)
	want := maps.Clone(before)
	want[f.keptRef()] = f.head
	if after := f.remoteRefs(t); !maps.Equal(after, want) {
		t.Fatalf("remote refs=%v, want %v", after, want)
	}
	if got["kept_ref"] != f.keptRef() || got["kept_commits"] != float64(commits) {
		t.Fatalf("got %v, want kept_ref %s and %d commits", got, f.keptRef(), commits)
	}
	doc, _ := f.hk.removedDocument(t, got)
	if doc.KeptRef != f.keptRef() || doc.KeptCommits != commits || doc.Commit != f.head {
		t.Fatalf("document=%+v", doc)
	}
	return got, doc
}

// restoreAsDocumented runs the script of docs/node-commands.md on a fresh clone
// of the remote and returns the tree it then holds.
func (f *keptFixture) restoreAsDocumented(t *testing.T, result map[string]any) string {
	t.Helper()
	for _, tool := range []string{"sh", "jq", "shasum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("the documented steps need %s", tool)
		}
	}
	key, _ := result["leftovers_document"].(string)
	doc, patch := f.hk.removedDocument(t, result)
	f.hk.Lock()
	stored, err := json.Marshal(map[string]string{"key": key, "body": f.hk.documents[key]})
	f.hk.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	hk := t.TempDir()
	writeWorktreeFile(t, hk, "document.json", string(stored))
	if doc.Patch != nil {
		writeWorktreeFile(t, hk, doc.Patch.Attachment, string(patch))
	}
	writeWorktreeFile(t, hk, "handoffkeep", fmt.Sprintf("#!/bin/sh\ncase \"$1 $2 $4\" in\n'doc get ') cat %q;;\n'attach get -o') cp %q/\"$3\" \"$5\";;\n*) exit 2;;\nesac\n",
		filepath.Join(hk, "document.json"), hk))
	if err := os.Chmod(filepath.Join(hk, "handoffkeep"), 0700); err != nil {
		t.Fatal(err)
	}
	// Through a URL, so the clone holds only what refs reach.
	fresh := filepath.Join(t.TempDir(), "fresh")
	nodeGit(t, t.TempDir(), "clone", "-q", "file://"+f.origin, fresh)
	command := exec.Command("sh", "-c", strings.Replace(documentedRestore(t), "<leftovers_document>", key, 1))
	command.Dir = fresh
	command.Env = append(os.Environ(), "PATH="+hk+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("restore: %v\n%s", err, out)
	}
	tree := nodeGit(t, fresh, "write-tree")
	if tree != doc.Tree {
		t.Fatalf("restored tree=%q, want %q", tree, doc.Tree)
	}
	return tree
}

// hook installs a hook script in a repository's git directory.
func hook(t *testing.T, gitDir, name, script string) {
	t.Helper()
	writeWorktreeFile(t, gitDir, "hooks/"+name, "#!/bin/sh\n"+script+"\n")
	if err := os.Chmod(filepath.Join(gitDir, "hooks", name), 0700); err != nil {
		t.Fatal(err)
	}
}

func TestWorktreeRemoveKeptCommitsSaveAndRestore(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, "first.txt", "first commit\n")
	f.commit(t, "second.txt", "second commit\n")
	writeWorktreeFile(t, f.dir, "code.cs", "an uncommitted edit\n")
	// What a restore must give back: the worktree as one tree.
	nodeGit(t, f.dir, "add", "code.cs")
	want := nodeGit(t, f.dir, "write-tree")
	nodeGit(t, f.dir, "reset", "-q")

	logs := captureLeftoversLog(t)
	result, doc := f.removedKept(t, 2)
	if doc.Tree != want {
		t.Fatalf("document tree=%q, want %q", doc.Tree, want)
	}
	if got := f.restoreAsDocumented(t, result); got != want {
		t.Fatalf("restored tree=%q, want %q", got, want)
	}
	patch := f.commitsPatch(t)
	for _, text := range []string{"change first.txt", "change second.txt", "+first commit", "+second commit"} {
		if !strings.Contains(patch, text) {
			t.Errorf("the commits' attachment lacks %q", text)
		}
	}
	if strings.Contains(patch, "an uncommitted edit") || len(f.attachments()) != 2 {
		t.Fatalf("attachments=%d, want the commits and the leftovers apart", len(f.attachments()))
	}
	// The branch is not merged: git keeps it.
	if got := nodeGit(t, f.clone, "rev-parse", "job/engine"); got != f.head {
		t.Fatalf("local branch=%q", got)
	}
	if !strings.Contains(logs.String(), "kept_ref="+f.keptRef()) || strings.Contains(logs.String(), "first commit") {
		t.Fatalf("log=%s", logs.String())
	}
}

func TestWorktreeRemoveKeptCommitsFieldAbsent(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, "first.txt", "first commit\n")
	f.proof.KeepCommits = nil
	before := f.remoteRefs(t)
	f.check(t, nodeRemoveUnmerged)
	if !maps.Equal(f.remoteRefs(t), before) || f.hk.requests != 0 {
		t.Fatalf("remote or hk was written: requests=%d", f.hk.requests)
	}
}

func TestWorktreeRemoveKeptCommitsAlreadyOnRemote(t *testing.T) {
	for _, tc := range []struct {
		name string
		push func(*testing.T, *keptFixture)
	}{
		{"own branch", func(t *testing.T, f *keptFixture) { nodeGit(t, f.dir, "push", "-q", "origin", "job/engine") }},
		{"another branch", func(t *testing.T, f *keptFixture) { nodeGit(t, f.dir, "push", "-q", "origin", "HEAD:refs/heads/next") }},
		{"merged into the base", func(t *testing.T, f *keptFixture) { nodeGit(t, f.dir, "push", "-q", "origin", "HEAD:refs/heads/main") }},
		{"a tag", func(t *testing.T, f *keptFixture) {
			nodeGit(t, f.dir, "tag", "-a", "-m", "release", "v1")
			nodeGit(t, f.dir, "push", "-q", "origin", "refs/tags/v1")
			nodeGit(t, f.clone, "tag", "-d", "v1")
		}},
		{"the pull request of a deleted branch", func(t *testing.T, f *keptFixture) {
			// Another clone built on HEAD: the pull request's head is not here.
			other := filepath.Join(t.TempDir(), "other")
			nodeGit(t, t.TempDir(), "clone", "-q", f.origin, other)
			nodeGit(t, other, "fetch", "-q", f.clone, "job/engine")
			nodeGit(t, other, "checkout", "-q", "FETCH_HEAD")
			nodeGit(t, other, "commit", "-q", "--allow-empty", "-m", "on top")
			nodeGit(t, other, "push", "-q", "origin", "HEAD:refs/pull/42/head")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newKeptFixture(t, "")
			f.commit(t, "first.txt", "first commit\n")
			tc.push(t, f)
			before := f.remoteRefs(t)
			result := f.check(t, nodeRemoveRemoved)
			if result["kept_ref"] != nil || result["kept_commits"] != nil || !maps.Equal(f.remoteRefs(t), before) {
				t.Fatalf("got %v, refs %v", result, f.remoteRefs(t))
			}
			doc, _ := f.hk.removedDocument(t, result)
			if doc.KeptRef != "" || doc.KeptCommits != 0 || len(f.attachments()) != 0 {
				t.Fatalf("document=%+v attachments=%d", doc, len(f.attachments()))
			}
		})
	}
}

// A hand-over ref holds a snapshot whose parent is HEAD, and the sweep deletes
// it: it does not put HEAD on GitHub.
func TestWorktreeRemoveKeptCommitsIgnoresPanewireRefs(t *testing.T) {
	for _, ref := range []string{"refs/panewire/handover/sample-job/snapshot", "refs/panewire/kept/other-job/elsewhere"} {
		t.Run(ref, func(t *testing.T) {
			f := newKeptFixture(t, "")
			f.commit(t, "first.txt", "first commit\n")
			nodeGit(t, f.dir, "push", "-q", "origin", "HEAD:"+ref)
			f.removedKept(t, 1)
		})
	}
}

func TestWorktreeRemoveKeptCommitsRefusals(t *testing.T) {
	const token = "SAMPLE_TOKEN=abcdefghijklmnopqrstuvwxyz\n"
	remove := func(t *testing.T, f *keptFixture, name string) {
		t.Helper()
		nodeGit(t, f.dir, "rm", "-qf", "--", name)
		f.record(t, "remove "+name)
	}
	for _, tc := range []struct {
		name, fault, reason string
		files               []any
		setup               func(*testing.T, *keptFixture)
	}{
		{name: "credential name added then deleted", reason: "credential_name", files: []any{"conf/.env"},
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "conf/.env", "x\n")
				remove(t, f, "conf/.env")
			}},
		{name: "LFS pointer", reason: "filtered", files: []any{"asset.dat"},
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "asset.dat", "version https://git-lfs.github.com/spec/v1\noid sha256:"+strings.Repeat("a", 64)+"\nsize 12\n")
				remove(t, f, "asset.dat")
			}},
		{name: "token in an earlier commit", fault: "guard", reason: "secret_like_content",
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "note.txt", token)
				remove(t, f, "note.txt")
			}},
		{name: "token in a file marked binary", fault: "guard", reason: "secret_like_content",
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, ".gitattributes", "*.dat binary\n")
				f.commit(t, "note.dat", token)
				remove(t, f, "note.dat")
			}},
		{name: "token in a commit message", fault: "guard", reason: "secret_like_content",
			setup: func(t *testing.T, f *keptFixture) {
				nodeGit(t, f.dir, "commit", "-q", "--allow-empty", "-m", "note\n\n"+token)
				f.head = nodeGit(t, f.dir, "rev-parse", "HEAD")
			}},
		// git would show hk nothing after the NUL, and push all of it.
		{name: "NUL byte in a commit message", reason: "save_failed",
			setup: func(t *testing.T, f *keptFixture) {
				dir := t.TempDir()
				who := " sample <sample@example.invalid> 1798600000 +0000"
				writeWorktreeFile(t, dir, "commit", "tree "+nodeGit(t, f.dir, "rev-parse", "HEAD^{tree}")+"\nparent "+f.head+
					"\nauthor"+who+"\ncommitter"+who+"\n\nnote\x00"+token)
				oid := nodeGit(t, f.dir, "hash-object", "-t", "commit", "-w", "--literally", filepath.Join(dir, "commit"))
				nodeGit(t, f.dir, "reset", "-q", "--hard", oid)
				f.head = oid
			}},
		{name: "over the limit", reason: "too_large",
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "big.txt", strings.Repeat(strings.Repeat("a", 1023)+"\n", 48<<10))
				remove(t, f, "big.txt")
			}},
		{name: "hk refuses the upload", fault: "refused", reason: "save_failed",
			setup: func(t *testing.T, f *keptFixture) { f.commit(t, "note.txt", "note\n") }},
		{name: "uncommitted credential file", reason: "credential_name", files: []any{".env"},
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "note.txt", "note\n")
				writeWorktreeFile(t, f.dir, ".env", "x\n")
			}},
		{name: "uncommitted nested repository", reason: "submodule", files: []any{"nested"},
			setup: func(t *testing.T, f *keptFixture) {
				f.commit(t, "nested/tracked", "note\n")
				nodeGit(t, f.dir, "init", "-q", "nested")
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newKeptFixture(t, tc.fault)
			tc.setup(t, f)
			got := f.refused(t, tc.reason, tc.files...)
			if len(tc.files) == 0 && got["files_total"] != float64(0) {
				t.Fatalf("got %v, want no files", got)
			}
			if len(f.attachments()) != 0 {
				t.Fatalf("hk stored %d attachments", len(f.attachments()))
			}
		})
	}
}

// Only the NUL-free file is written as text; a file with a NUL stays a binary
// hunk, as in the leftovers patch.
func TestWorktreeRemoveKeptCommitsBinaryFiles(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, ".gitattributes", "*.dat binary\n")
	f.commit(t, "text.dat", "readable by the guard\n")
	f.commit(t, "nul.dat", "\x00not text\n")
	f.removedKept(t, 3)
	patch := f.commitsPatch(t)
	if !strings.Contains(patch, "+readable by the guard") || strings.Contains(patch, "not text") || strings.Count(patch, "GIT binary patch") != 1 {
		t.Fatalf("patch:\n%s", patch[len(nodeLeftoversPreamble):])
	}
}

// evilMerge leaves a merge whose added file no parent holds.
func (f *keptFixture) evilMerge(t *testing.T, name, body string) {
	t.Helper()
	nodeGit(t, f.dir, "branch", "side")
	f.commit(t, "main-line.txt", "main line\n")
	nodeGit(t, f.dir, "checkout", "-q", "side")
	f.commit(t, "side-line.txt", "side line\n")
	nodeGit(t, f.dir, "checkout", "-q", "job/engine")
	nodeGit(t, f.dir, "merge", "-q", "--no-ff", "--no-commit", "side")
	writeWorktreeFile(t, f.dir, name, body)
	nodeGit(t, f.dir, "add", "-f", "--", name)
	f.record(t, "merge side")
	nodeGit(t, f.dir, "branch", "-D", "side")
}

func TestWorktreeRemoveKeptCommitsMergeOnlyChange(t *testing.T) {
	t.Run("attached", func(t *testing.T) {
		f := newKeptFixture(t, "")
		f.evilMerge(t, "merge-only.txt", "only in the merge\n")
		f.removedKept(t, 3)
		if patch := f.commitsPatch(t); !strings.Contains(patch, "+only in the merge") {
			t.Fatalf("patch:\n%s", patch[len(nodeLeftoversPreamble):])
		}
	})
	t.Run("checked", func(t *testing.T) {
		f := newKeptFixture(t, "")
		f.evilMerge(t, "merge.pem", "x\n")
		f.refused(t, "credential_name", "merge.pem")
	})
}

func TestWorktreeRemoveKeptCommitsUnsaved(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *keptFixture)
	}{
		{"push fails", func(t *testing.T, f *keptFixture) { hook(t, f.origin, "pre-receive", "exit 1") }},
		{"read-back names another commit", func(t *testing.T, f *keptFixture) {
			hook(t, f.origin, "post-receive", "while read old new ref; do git update-ref \"$ref\" refs/heads/main; done")
		}},
		{"ref holds another commit", func(t *testing.T, f *keptFixture) {
			// An ancestor of HEAD: a plain push would move it forward.
			nodeGit(t, f.origin, "update-ref", f.keptRef(), "refs/heads/main")
		}},
		{"remote cannot be asked", func(t *testing.T, f *keptFixture) {
			nodeGit(t, f.clone, "remote", "set-url", "origin", filepath.Join(f.root, "gone"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newKeptFixture(t, "")
			f.commit(t, "first.txt", "first commit\n")
			tc.setup(t, f)
			before := f.remoteRefs(t)
			got := f.check(t, nodeRemoveLeftoversUnsaved)
			if got["reason"] != "commits_unsaved" || got["kept_ref"] != nil {
				t.Fatalf("got %v, want commits_unsaved", got)
			}
			after := f.remoteRefs(t)
			// The hook's own write is what the node must not take for HEAD.
			if tc.name == "read-back names another commit" {
				delete(after, f.keptRef())
			}
			if !maps.Equal(after, before) {
				t.Fatalf("remote refs changed: %v to %v", before, after)
			}
			f.hk.Lock()
			defer f.hk.Unlock()
			if len(f.hk.documents) != 0 {
				t.Fatal("a document was stored")
			}
		})
	}
}

// A push that worked and a later failure leaves the ref; the same request again
// sends no second push and finishes.
func TestWorktreeRemoveKeptCommitsRetry(t *testing.T) {
	f := newKeptFixture(t, "doc_secret")
	f.commit(t, "first.txt", "first commit\n")
	writeWorktreeFile(t, f.dir, "code.cs", "an uncommitted edit\n")
	before := f.remoteRefs(t)
	got := f.check(t, nodeRemoveLeftoversUnsaved, "code.cs")
	if got["reason"] != "secret_like_content" || got["kept_ref"] != f.keptRef() || got["kept_commits"] != float64(1) {
		t.Fatalf("got %v", got)
	}
	want := maps.Clone(before)
	want[f.keptRef()] = f.head
	if after := f.remoteRefs(t); !maps.Equal(after, want) {
		t.Fatalf("remote refs=%v, want %v", after, want)
	}

	f.hk = fakeLeftoversHK(t, f.leftoversFixture, "")
	hook(t, f.origin, "pre-receive", "exit 1") // any push would now fail
	result := f.check(t, nodeRemoveRemoved)
	if result["kept_ref"] != f.keptRef() || result["kept_commits"] != float64(1) || !maps.Equal(f.remoteRefs(t), want) {
		t.Fatalf("got %v, refs %v", result, f.remoteRefs(t))
	}
	f.restoreAsDocumented(t, result)
}

// A file that appears after the save restores the checkout; the ref stays.
func TestWorktreeRemoveKeptCommitsChangedAfterPush(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, "first.txt", "first commit\n")
	writeWorktreeFile(t, f.dir, "code.cs", "an uncommitted edit\n")
	uploads := 0
	f.hk.onUpload = func() {
		if uploads++; uploads == 2 {
			writeWorktreeFile(t, f.dir, "late.txt", "written after the save\n")
		}
	}
	got := f.check(t, nodeRemoveLeftoversUnsaved, "late.txt")
	if got["reason"] != "changed_after_save" || got["kept_ref"] != f.keptRef() || got["kept_commits"] != float64(1) {
		t.Fatalf("got %v", got)
	}
}

func TestWorktreeRemoveKeptCommitsTimeBound(t *testing.T) {
	f := newKeptFixture(t, "timeout")
	f.commit(t, "first.txt", "first commit\n")
	f.client.nodeLeftoversRunTimeout = 2 * time.Second
	f.refused(t, "save_failed")
}

func TestWorktreeRemoveKeptCommitsNoHooksNoTags(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, "first.txt", "first commit\n")
	ran := filepath.Join(t.TempDir(), "ran")
	hook(t, filepath.Join(f.clone, ".git"), "pre-push", fmt.Sprintf("touch %q", ran))
	nodeGit(t, f.dir, "tag", "-a", "-m", "local", "local-tag")
	nodeGit(t, f.clone, "config", "push.followTags", "true")
	f.removedKept(t, 1) // exactly the one new ref: no tag went with it
	if _, err := os.Stat(ran); !os.IsNotExist(err) {
		t.Fatalf("the pre-push hook ran: %v", err)
	}
}

func TestWorktreeRemoveKeptCommitsLocalRefsProveNothing(t *testing.T) {
	f := newKeptFixture(t, "")
	f.commit(t, "first.txt", "first commit\n")
	nodeGit(t, f.clone, "update-ref", "refs/remotes/origin/job/engine", f.head)
	nodeGit(t, f.clone, "update-ref", "refs/remotes/elsewhere/job/engine", f.head)
	// git reads "origin/main" as this local branch before the tracking ref.
	nodeGit(t, f.clone, "branch", "origin/main", f.head)
	f.removedKept(t, 1)
}

func TestWorktreeRemoveKeptCommitsValidation(t *testing.T) {
	_, server := t14Hub(t)
	for _, keep := range []any{
		nil, "sample-job", map[string]any{}, map[string]any{"job": nil}, map[string]any{"job": ""},
		map[string]any{"job": "../other"}, map[string]any{"job": "a/b"}, map[string]any{"job": "a..b"},
		map[string]any{"job": "a.lock"}, map[string]any{"job": "-a"},
		map[string]any{"job": "sample-job", "other": 1}, map[string]any{"Job": "sample-job"},
	} {
		args := removeRequest(map[string]any{"leftovers": map[string]any{"task": 1, "pull": 42, "keep_commits": keep}})
		if _, code := nodeRun(t, &HubClient{}, nodeCommandWorktreeRemove, args); code != "invalid_args" {
			t.Errorf("%v: node code=%q, want invalid_args", keep, code)
		}
		body := map[string]any{"op": nodeCommandWorktreeRemove, "args": args}
		if status, _, _ := t14HTTP(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken, body); status != http.StatusBadRequest {
			t.Errorf("%v: hub status=%d, want 400", keep, status)
		}
	}
	raw, err := json.Marshal(removeRequest(map[string]any{"leftovers": map[string]any{"task": 1, "pull": 42, "keep_commits": map[string]any{"job": keptTestJob}}}))
	if err != nil {
		t.Fatal(err)
	}
	decoded, ok := decodeNodeCommandArgs(nodeCommandWorktreeRemove, raw)
	if !ok {
		t.Fatalf("refused %s", raw)
	}
	if keep := decoded.(nodeWorktreeRemoveArgs).Leftovers.KeepCommits; keep == nil || keep.Job != keptTestJob {
		t.Fatalf("decoded keep_commits=%v", keep)
	}
}

func TestWorktreeRemoveKeptCommitsResultShape(t *testing.T) {
	head := strings.Repeat("a", 40)
	ref := "refs/panewire/kept/sample-job/" + head
	unsaved := func(extra map[string]any) map[string]any {
		result := map[string]any{"outcome": nodeRemoveLeftoversUnsaved, "worktree": nil, "reason": "commits_unsaved", "files_total": 0}
		maps.Copy(result, extra)
		return result
	}
	for name, tc := range map[string]struct {
		result map[string]any
		valid  bool
	}{
		"reason":            {unsaved(nil), true},
		"both fields":       {unsaved(map[string]any{"kept_ref": ref, "kept_commits": 2}), true},
		"ref alone":         {unsaved(map[string]any{"kept_ref": ref}), false},
		"count alone":       {unsaved(map[string]any{"kept_commits": 2}), false},
		"negative count":    {unsaved(map[string]any{"kept_ref": ref, "kept_commits": -1}), false},
		"another prefix":    {unsaved(map[string]any{"kept_ref": "refs/heads/sample-job/" + head, "kept_commits": 2}), false},
		"no commit":         {unsaved(map[string]any{"kept_ref": "refs/panewire/kept/sample-job", "kept_commits": 2}), false},
		"on another answer": {map[string]any{"outcome": nodeRemovePaneInUse, "worktree": nil, "kept_ref": ref, "kept_commits": 2}, false},
	} {
		raw, err := json.Marshal(tc.result)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := canonicalNodeCommandResult(nodeCommandWorktreeRemove, raw); ok != tc.valid {
			t.Errorf("%s: valid=%t, want %t", name, ok, tc.valid)
		}
	}
}

func TestWorktreeInspectEvidenceJob(t *testing.T) {
	f := newKeptFixture(t, "")
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	f.client.now = func() time.Time { return now }
	inspect := func(t *testing.T) (map[string]any, []string) {
		t.Helper()
		result, code := nodeRun(t, f.client, nodeCommandWorktreeInspect, map[string]any{"cwd": f.dir, "evidence": map[string]any{"base": "main"}})
		evidence, _ := result["evidence"].(map[string]any)
		if code != "" || evidence == nil {
			t.Fatalf("result=%v code=%q", result, code)
		}
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := canonicalNodeCommandResult(nodeCommandWorktreeInspect, raw); !ok {
			t.Fatalf("hub refuses %s", raw)
		}
		return evidence, slices.Sorted(maps.Keys(evidence))
	}
	_, without := inspect(t)
	if slices.Contains(without, "job") {
		t.Fatalf("unknown job named: %v", without)
	}
	for job, at := range map[string]time.Time{"job-old": now.Add(-2 * time.Hour), "job-new": now.Add(-time.Hour)} {
		event, err := json.Marshal(map[string]any{"kind": "job.spawned", "created_at": at.Format(time.RFC3339Nano), "payload": map[string]any{"cwd": f.dir}})
		if err != nil {
			t.Fatal(err)
		}
		writeWorktreeFile(t, f.client.jobsInboxRoot, filepath.Join("jobs", job, "events", "0001-job.spawned.json"), string(event))
	}
	evidence, with := inspect(t)
	if evidence["job"] != "job-new" || !reflect.DeepEqual(slices.DeleteFunc(with, func(key string) bool { return key == "job" }), without) {
		t.Fatalf("evidence=%v", evidence)
	}
}
