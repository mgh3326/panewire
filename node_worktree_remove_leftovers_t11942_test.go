package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

// damageLeftoversLiteral puts a git on PATH whose binary diff carries, as the
// forward literal, the bytes of other content. The index line keeps the right
// blob id, so only decoding the literal shows the damage.
func damageLeftoversLiteral(t *testing.T, other []byte) {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	nodeGit(t, dir, "init", "-q", source)
	nodeGit(t, source, "commit", "-q", "--allow-empty", "-m", "empty")
	if err := os.WriteFile(filepath.Join(source, "x.bin"), other, 0600); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, source, "add", "x.bin")
	out := nodeGit(t, source, "diff", "--cached", "--binary", "--full-index") + "\n"
	_, literal, found := strings.Cut(out, "GIT binary patch\n")
	literal, _, ok := strings.Cut(literal, "\n\n")
	if !found || !ok || !strings.HasPrefix(literal, "literal ") {
		t.Fatalf("no forward literal in %q", out)
	}
	block := filepath.Join(dir, "literal")
	if err := os.WriteFile(block, []byte(literal+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`#!/bin/sh
out=
for a in "$@"; do case "$a" in --output=*) out=${a#--output=};; esac; done
%q "$@" || exit $?
if [ -n "$out" ]; then
	awk -v block=%q 'skip { if ($0 == "") { skip = 0; print } next }
		!done && /^literal / { while ((getline line < block) > 0) print line; done = 1; skip = 1; next }
		{ print }' "$out" > "$out.damaged" && mv "$out.damaged" "$out"
fi
`, realGit, block)
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// The proof must rebuild a binary file from the patch alone, also when the
// repository already holds the blob the patch names.
func TestWorktreeRemoveLeftoversDamagedLiteral(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			f := newLeftoversFixture(t)
			h := fakeLeftoversHK(t, f, "")
			if err := os.WriteFile(filepath.Join(f.dir, "new.bin"), []byte("\x00the only copy\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if staged {
				nodeGit(t, f.dir, "add", "new.bin")
			}
			damageLeftoversLiteral(t, []byte("\x00some other text\n"))
			before := f.folderState(t)
			got := f.check(t, nodeRemoveLeftoversUnsaved, "new.bin")
			if got["reason"] != "patch_mismatch" {
				t.Fatalf("got %v, want patch_mismatch", got)
			}
			if after := f.folderState(t); !reflect.DeepEqual(after, before) {
				t.Fatal("refusal modified the folder or its index")
			}
			h.Lock()
			defer h.Unlock()
			if len(h.attachments) != 1 || len(h.documents) != 0 {
				t.Fatalf("attachments=%d documents=%d, want the damaged patch and no document", len(h.attachments), len(h.documents))
			}
			for _, patch := range h.attachments {
				if !strings.Contains(string(patch), "GIT binary patch") {
					t.Fatal("the saved patch holds no binary hunk")
				}
			}
		})
	}
}

// gitObjects lists every object in the store of the fixture's clone.
func (f *leftoversFixture) gitObjects(t *testing.T) string {
	t.Helper()
	return nodeGit(t, f.clone, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)", "--unordered")
}

// A removal and a refusal, before the move and after it, leave no object in the
// repository and no temporary directory.
func TestWorktreeRemoveLeftoversWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name, fault, want string
		late              bool
	}{
		{name: "removed", want: nodeRemoveRemoved},
		{name: "refused at the proof", fault: "damaged", want: nodeRemoveLeftoversUnsaved},
		{name: "refused in holding", late: true, want: nodeRemoveLeftoversUnsaved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLeftoversFixture(t)
			fakeLeftoversHK(t, f, "")
			writeWorktreeFile(t, f.dir, "code.cs", "edited, in no commit\n")
			writeWorktreeFile(t, f.dir, "new.bin", "\x00new, in no commit\n")
			if tc.fault == "damaged" {
				damageLeftoversLiteral(t, []byte("\x00some other text\n"))
			}
			if tc.late {
				f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
					if src == filepath.Base(f.dir) {
						writeWorktreeFile(t, f.dir, "late.txt", "written during the move\n")
					}
					return unix.Renameat(from, src, to, dst)
				}
			}
			before := f.gitObjects(t)
			temporary := t.TempDir()
			t.Setenv("TMPDIR", temporary)
			f.check(t, tc.want)
			if after := f.gitObjects(t); after != before {
				t.Fatalf("objects before:\n%s\nafter:\n%s", before, after)
			}
			if left, err := os.ReadDir(temporary); err != nil || len(left) != 0 {
				t.Fatalf("temporary entries left: %v err=%v", left, err)
			}
		})
	}
}

// Git removes a checkout in place for submodules and across file systems. A
// pane or process that enters while the tree is rebuilt there keeps the folder.
func TestWorktreeRemoveLeftoversInPlaceUsage(t *testing.T) {
	for _, way := range []string{"submodules", "cross device"} {
		for _, tc := range []struct {
			name, want string
			enter      func(f *leftoversFixture)
		}{
			{name: "nothing enters", want: nodeRemoveRemoved, enter: func(*leftoversFixture) {}},
			{name: "a process", want: nodeRemoveProcessInUse, enter: func(f *leftoversFixture) {
				f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return true, true }
			}},
			{name: "a failed process scan", want: nodeRemoveProcessScanIncomplete, enter: func(f *leftoversFixture) {
				f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return false, false }
			}},
			{name: "a pane", want: nodeRemovePaneInUse, enter: func(f *leftoversFixture) {
				f.herdr.mu.Lock()
				defer f.herdr.mu.Unlock()
				f.herdr.panes = `{"result":{"panes":[{"pane_id":"w1:p9","cwd":"` + f.dir + `","agent_status":"idle"}]}}`
			}},
			{name: "a failed pane scan", want: nodeRemovePaneScanFailed, enter: func(f *leftoversFixture) {
				f.herdr.mu.Lock()
				defer f.herdr.mu.Unlock()
				f.herdr.panesErr = errors.New("unreadable")
			}},
		} {
			t.Run(way+"/"+tc.name, func(t *testing.T) {
				f := newLeftoversFixture(t)
				fakeLeftoversHK(t, f, "")
				if way == "submodules" {
					// A submodule that was never cloned: an empty directory.
					nodeGit(t, f.dir, "update-index", "--add", "--cacheinfo", "160000,"+f.head+",vendor")
					writeWorktreeFile(t, f.dir, ".gitmodules", "[submodule \"vendor\"]\n\tpath = vendor\n\turl = ./vendor\n")
					nodeGit(t, f.dir, "add", ".gitmodules")
					nodeGit(t, f.dir, "commit", "-qm", "gitlink")
					if err := os.MkdirAll(filepath.Join(f.dir, "vendor"), 0700); err != nil {
						t.Fatal(err)
					}
					f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
					nodeGit(t, f.dir, "push", "-q", "origin", "job/engine")
				}
				renames := 0
				f.client.nodeWorktreeHoldRename = func(int, string, int, string) error {
					renames++
					return unix.EXDEV
				}
				// The second listing of ignored files is the one after the
				// rebuild in place.
				looks := 0
				f.wrapGit(func(ctx context.Context, run relayCommandRunner, args []string) ([]byte, error) {
					out, err := run(ctx, args...)
					if slices.Contains(args, "--ignored") {
						if looks++; looks == 2 {
							tc.enter(f)
						}
					}
					return out, err
				})
				f.check(t, tc.want)
				if looks != 2 || (way == "submodules") != (renames == 0) {
					t.Fatalf("looks=%d renames=%d: not the in-place way", looks, renames)
				}
			})
		}
	}
}

func (f *leftoversFixture) wrapGit(wrapper func(context.Context, relayCommandRunner, []string) ([]byte, error)) {
	run := f.client.nodeGit
	f.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		return wrapper(ctx, run, args)
	}
}

func TestWorktreeRemoveLeftoversSizeBound(t *testing.T) {
	sparse := func(t *testing.T, dir, name string, size int64) {
		t.Helper()
		writeWorktreeFile(t, dir, name, "")
		if err := os.Truncate(filepath.Join(dir, name), size); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("one byte over is refused before anything is hashed", func(t *testing.T) {
		f := newLeftoversFixture(t)
		h := fakeLeftoversHK(t, f, "")
		sparse(t, f.dir, "big.bin", 512<<20)
		sparse(t, f.dir, "one.bin", 1)
		calls := logLeftoversGit(t)
		got := f.check(t, nodeRemoveLeftoversUnsaved, "big.bin", "one.bin")
		if got["reason"] != "too_large" {
			t.Fatalf("got %v, want too_large", got)
		}
		log, err := os.ReadFile(calls)
		if err != nil || !strings.Contains(string(log), "status") {
			t.Fatalf("git was not logged: %v", err)
		}
		for line := range strings.Lines(string(log)) {
			fields := strings.Fields(line)
			if slices.Contains(fields, "add") || slices.Contains(fields, "hash-object") && slices.Contains(fields, "-w") {
				t.Fatalf("hashed before the refusal: %s", line)
			}
		}
		h.Lock()
		defer h.Unlock()
		if h.requests != 0 {
			t.Fatalf("sent %d hk requests", h.requests)
		}
	})

	t.Run("what counts", func(t *testing.T) {
		f := newLeftoversFixture(t)
		root, err := os.Open(f.dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		refused := func(paths ...string) []string {
			err := nodeLeftoversCheckSize(t.Context(), root, f.dir, paths)
			if err == nil {
				return nil
			}
			var refusal leftoversRefusal
			if !errors.As(err, &refusal) || refusal.reason != "too_large" {
				t.Fatal(err)
			}
			return refusal.paths
		}
		sparse(t, f.dir, "new.bin", 512<<20-1)
		sparse(t, f.dir, "code.cs", 1)
		if got := refused("new.bin", "code.cs", "gone"); got != nil {
			t.Fatalf("exactly 512 MiB refused: %v", got)
		}
		sparse(t, f.dir, "code.cs", 2)
		if got := refused("new.bin", "code.cs"); !slices.Equal(got, []string{"code.cs", "new.bin"}) {
			t.Fatalf("new and changed together: %v", got)
		}
		// status never shows an edit of an assume-unchanged file.
		if got := refused("new.bin"); got != nil {
			t.Fatalf("an unchanged file counted: %v", got)
		}
		nodeGit(t, f.dir, "update-index", "--assume-unchanged", "code.cs")
		if got := refused("new.bin"); !slices.Equal(got, []string{"code.cs", "new.bin"}) {
			t.Fatalf("hidden edit: %v", got)
		}
	})
}

// logLeftoversGit puts a git on PATH that records each command line.
func logLeftoversGit(t *testing.T) string {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	log := filepath.Join(dir, "calls")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$*\" >>%q\nexec %q \"$@\"\n", log, realGit)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return log
}

// The NUL check costs the node its buffer, not the blob.
func TestWorktreeRemoveLeftoversNULCheckStreams(t *testing.T) {
	f := newLeftoversFixture(t)
	big := filepath.Join(f.dir, "big.bin")
	writeWorktreeFile(t, f.dir, "big.bin", "\x00")
	if err := os.Truncate(big, 200<<20); err != nil {
		t.Fatal(err)
	}
	head := strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD^{tree}"))
	nodeGit(t, f.dir, "add", "big.bin")
	tree := strings.TrimSpace(nodeGit(t, f.dir, "write-tree"))
	// Both directions: the file as the new side and as the old one.
	for _, pair := range [][2]string{{head, tree}, {tree, head}} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		text, err := nodeLeftoversTextPaths(t.Context(), f.dir, pair[0], pair[1])
		runtime.ReadMemStats(&after)
		if err != nil || len(text) != 0 {
			t.Fatalf("text=%v err=%v", text, err)
		}
		if grown := after.TotalAlloc - before.TotalAlloc; grown > 16<<20 {
			t.Fatalf("the check allocated %d bytes", grown)
		}
	}

	// A NUL anywhere counts, and a blob that cannot be read is an error.
	for _, tc := range []struct {
		body string
		want bool
	}{
		{strings.Repeat("a", 100<<10) + "\x00", true},
		{strings.Repeat("a", 100<<10), false},
		{"", false},
	} {
		writeWorktreeFile(t, f.dir, "blob", tc.body)
		oid := strings.TrimSpace(nodeGit(t, f.dir, "hash-object", "-w", "blob"))
		if got, err := nodeLeftoversBlobHasNUL(t.Context(), f.dir, oid); err != nil || got != tc.want {
			t.Fatalf("%d bytes: got %t err=%v, want %t", len(tc.body), got, err, tc.want)
		}
	}
	if _, err := nodeLeftoversBlobHasNUL(t.Context(), f.dir, strings.Repeat("1", 40)); err == nil {
		t.Fatal("a missing blob read as text")
	}
}

// A check longer than the drop's budget takes none of it; a check that outlives
// the request puts the folder back.
func TestWorktreeRemoveLeftoversDropBudget(t *testing.T) {
	// held runs after the held check's last git command.
	setup := func(t *testing.T, held func()) *leftoversFixture {
		f := newLeftoversFixture(t)
		fakeLeftoversHK(t, f, "")
		writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
		looks := 0
		f.wrapGit(func(ctx context.Context, run relayCommandRunner, args []string) ([]byte, error) {
			out, err := run(ctx, args...)
			if slices.Contains(args, "--ignored") {
				if looks++; looks == 2 {
					held()
				}
			}
			return out, err
		})
		return f
	}

	t.Run("a slow check that passes", func(t *testing.T) {
		const budget = 3 * time.Second
		// Simulated latency: the check outlasts the whole budget.
		f := setup(t, func() { time.Sleep(budget + 200*time.Millisecond) })
		f.client.nodeWorktreeRemoveTimeout = budget
		var left time.Duration
		f.wrapGit(func(ctx context.Context, run relayCommandRunner, args []string) ([]byte, error) {
			if slices.Contains(args, "worktree") && slices.Contains(args, "remove") {
				if deadline, ok := ctx.Deadline(); ok {
					left = time.Until(deadline)
				}
			}
			return run(ctx, args...)
		})
		f.check(t, nodeRemoveRemoved)
		if left < budget-time.Second || left > budget {
			t.Fatalf("the drop had %s of %s", left, budget)
		}
	})

	t.Run("a check that outlives the request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f := setup(t, cancel)
		before := f.folderState(t)
		args := f.removeArgs(f.dir, f.head, nil)
		args["leftovers"] = f.proof
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		answer, code := f.client.runNodeCommand(ctx, nodeCommandWorktreeRemove, raw)
		result, _ := answer.(nodeWorktreeRemoveResult)
		if code != "" || result.Outcome != nodeRemoveLeftoversUnsaved || result.Reason != "save_failed" || ctx.Err() == nil {
			t.Fatalf("result=%+v code=%q", result, code)
		}
		if after := f.folderState(t); !reflect.DeepEqual(after, before) || !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
			t.Fatal("the folder is not back as it was")
		}
	})
}

// A node may answer at the end of its run bound plus the drop. The hub still
// takes an answer at 124 s; other removals keep their 60 s.
func TestWorktreeRemoveLeftoversHubTakesLateAnswer(t *testing.T) {
	leftovers := nodeWorktreeRemoveArgs{Leftovers: &nodeRemoveLeftovers{Task: 1, Pull: 2}}
	for _, tc := range []struct {
		args    nodeWorktreeRemoveArgs
		at      time.Duration
		timeout bool
	}{
		{leftovers, 124 * time.Second, false},
		{leftovers, 126 * time.Second, true},
		{nodeWorktreeRemoveArgs{}, 59 * time.Second, false},
		{nodeWorktreeRemoveArgs{}, 61 * time.Second, true},
	} {
		synctest.Test(t, func(t *testing.T) {
			hub := &HubServer{}
			pending := &hubNodeCommandPending{op: nodeCommandWorktreeRemove, done: make(chan hubNodeCommandResult, 1)}
			timer := time.NewTimer(hubNodeWait(hub.nodeCommandWait, hubNodeCommandWaitForArgs(pending.op, tc.args)))
			defer timer.Stop()
			go func() {
				time.Sleep(tc.at) // the node's latency, on the bubble's clock
				pending.done <- hubNodeCommandResult{Op: pending.op}
			}()
			request := httptest.NewRequest(http.MethodPost, "/", nil)
			got := hub.awaitNodeCommand(request, "id", pending, timer.C)
			if (got.Error == "node_timeout") != tc.timeout {
				t.Errorf("answer at %s: error=%q", tc.at, got.Error)
			}
			time.Sleep(tc.at) // lets the sender finish
		})
	}
}

// 10,000 changed paths do not fit hk's request bound: refused before any upload.
func TestWorktreeRemoveLeftoversDocumentTooLarge(t *testing.T) {
	f := newLeftoversFixture(t)
	h := fakeLeftoversHK(t, f, "")
	for i := range 10000 {
		writeWorktreeFile(t, f.dir, fmt.Sprintf("generated/a-file-with-a-long-enough-name-%05d.txt", i), "")
	}
	nodeGit(t, f.dir, "add", "generated")
	got := f.check(t, nodeRemoveLeftoversUnsaved)
	if got["reason"] != "too_large" || got["files_total"] != float64(10000) {
		t.Fatalf("reason=%v total=%v", got["reason"], got["files_total"])
	}
	h.Lock()
	defer h.Unlock()
	if h.requests != 0 {
		t.Fatalf("sent %d hk requests", h.requests)
	}
}

// Files whose first bytes hold control characters, and files with a NUL after a
// text file, are saved and restored byte for byte.
func TestWorktreeRemoveLeftoversControlBytes(t *testing.T) {
	f := newLeftoversFixture(t)
	h := fakeLeftoversHK(t, f, "")
	want := map[string]string{
		"0-control.txt": "\x01\x02\x0b\x1b first bytes\n",
		"a-text.txt":    "plain\n",
		"b-nul.bin":     "\x00\x01 binary\x00",
		// Past what git looks at to call a file binary: a text hunk with a NUL.
		"c-late-nul.txt": strings.Repeat("plain line\n", 900) + "\x00after\n",
		"code.cs":        "\x01edited\n",
	}
	for name, body := range want {
		writeWorktreeFile(t, f.dir, name, body)
	}
	result := f.check(t, nodeRemoveRemoved)
	doc, patch := h.removedDocument(t, result)
	if !bytes.HasPrefix(patch, []byte(nodeLeftoversPreamble)) || len(nodeLeftoversPreamble) < 8<<10 {
		t.Fatal("the patch does not start with the preamble")
	}
	for line := range strings.Lines(nodeLeftoversPreamble) {
		for _, prefix := range []string{"diff --git", "---", "+++"} {
			if strings.HasPrefix(line, prefix) {
				t.Fatalf("preamble line %q", line)
			}
		}
	}
	fresh, restored := f.restore(t, doc.Commit, patch)
	if restored != doc.Tree {
		t.Fatalf("restored tree=%q, want %q", restored, doc.Tree)
	}
	for name, body := range want {
		if got, err := os.ReadFile(filepath.Join(fresh, name)); err != nil || string(got) != body {
			t.Fatalf("%s restored as %q err=%v", name, got, err)
		}
	}
}

// documentedRestore is the shell block of docs/node-commands.md that restores a
// saved checkout.
func documentedRestore(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("docs", "node-commands.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(body), "\n#### leftovers\n")
	_, block, opened := strings.Cut(section, "\n```sh\n")
	block, _, closed := strings.Cut(block, "\n```\n")
	if !found || !opened || !closed || strings.Count(block, "<leftovers_document>") != 1 {
		t.Fatal("docs/node-commands.md lost the restore script")
	}
	return block + "\n"
}

// The documented steps, run as written on a fresh clone.
func TestWorktreeRemoveLeftoversDocumentedRestore(t *testing.T) {
	for _, tool := range []string{"sh", "jq", "shasum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("the documented steps need %s", tool)
		}
	}
	script := documentedRestore(t)
	for _, tc := range []struct {
		name, file    string
		branchDeleted bool
	}{
		{name: "branch deleted on the remote", file: "note.txt", branchDeleted: true},
		{name: "saved file named leftovers.patch", file: "leftovers.patch"},
		{name: "clean folder, branch deleted", branchDeleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLeftoversFixture(t)
			h := fakeLeftoversHK(t, f, "")
			// A commit that only this branch and the pull request hold.
			writeWorktreeFile(t, f.dir, "branch.txt", "on the branch\n")
			nodeGit(t, f.dir, "add", "branch.txt")
			nodeGit(t, f.dir, "commit", "-qm", "branch work")
			f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
			nodeGit(t, f.dir, "push", "-q", "origin", "job/engine", "job/engine:refs/pull/42/head")
			if tc.file != "" {
				writeWorktreeFile(t, f.dir, tc.file, "only in the folder\n")
			}
			result := f.check(t, nodeRemoveRemoved)
			doc, patch := h.removedDocument(t, result)
			if tc.branchDeleted {
				nodeGit(t, f.origin, "branch", "-D", "job/engine")
			}

			// handoffkeep answers from what the node stored.
			hk := t.TempDir()
			key, _ := result["leftovers_document"].(string)
			h.Lock()
			stored, err := json.Marshal(map[string]string{"key": key, "body": h.documents[key]})
			h.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			writeWorktreeFile(t, hk, "document.json", string(stored))
			if doc.Patch != nil {
				writeWorktreeFile(t, hk, doc.Patch.Attachment, string(patch))
			}
			cli := fmt.Sprintf("#!/bin/sh\ncase \"$1 $2 $4\" in\n'doc get ') [ \"$3\" = %q ] && cat %q;;\n'attach get -o') cp %q/\"$3\" \"$5\";;\n*) exit 2;;\nesac\n",
				key, filepath.Join(hk, "document.json"), hk)
			if err := os.WriteFile(filepath.Join(hk, "handoffkeep"), []byte(cli), 0700); err != nil {
				t.Fatal(err)
			}

			// Through a URL, so the clone holds only what refs reach.
			fresh := filepath.Join(t.TempDir(), "fresh")
			nodeGit(t, t.TempDir(), "clone", "-q", "file://"+f.origin, fresh)
			has := exec.Command("git", "-C", fresh, "cat-file", "-e", doc.Commit+"^{commit}").Run() == nil
			if has == tc.branchDeleted {
				t.Fatalf("fresh clone has the commit: %t", has)
			}
			command := exec.Command("sh", "-c", strings.Replace(script, "<leftovers_document>", key, 1))
			command.Dir = fresh
			command.Env = append(os.Environ(), "PATH="+hk+string(os.PathListSeparator)+os.Getenv("PATH"))
			if out, err := command.CombinedOutput(); err != nil {
				t.Fatalf("restore: %v\n%s", err, out)
			}
			if got := strings.TrimSpace(nodeGit(t, fresh, "write-tree")); got != doc.Tree {
				t.Fatalf("restored tree=%q, want %q", got, doc.Tree)
			}
			if tc.file != "" {
				if body, err := os.ReadFile(filepath.Join(fresh, tc.file)); err != nil || string(body) != "only in the folder\n" {
					t.Fatalf("restored %q err=%v", body, err)
				}
			}
		})
	}
}
