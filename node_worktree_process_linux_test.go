package panewire

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/fstest"
)

// The child has real procfs paths. Limit reads to its PID so unrelated
// host processes with unreadable resources do not affect fixture assertions.
func nodeWorktreeChildScanner(pid int) nodeWorktreeProcessScanner {
	return func(ctx context.Context, tree string) (bool, bool) {
		return nodeReadProcWorktree(ctx, os.DirFS("/proc"), strconv.Itoa(pid), os.Geteuid(), tree)
	}
}

type nodeProcFixture struct {
	fstest.MapFS
	deny   string
	onRead func(string)
}

func (f nodeProcFixture) ReadLink(name string) (string, error) {
	if f.onRead != nil {
		f.onRead(name)
	}
	if name == f.deny {
		return "", fs.ErrPermission
	}
	return f.MapFS.ReadLink(name)
}

func TestNodeWorktreeProcessProc(t *testing.T) {
	tree, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const ownStatus = "State:\tS (sleeping)\nUid:\t0\t42\t0\t0\nThreads:\t1\n"
	for _, tc := range []struct {
		name, code string
		arrange    func(nodeProcFixture, context.CancelFunc) nodeProcFixture
		use        bool
	}{
		{name: "positive despite denial", use: true, arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.MapFS["2/status"] = &fstest.MapFile{Data: []byte(ownStatus)}
			f.MapFS["2/cwd"] = &fstest.MapFile{Mode: fs.ModeSymlink, Data: []byte(tree + "/sub")}
			f.deny = "1/cwd"
			return f
		}},
		{name: "negative"},
		{name: "denied", code: nodeEvidenceProcessScanIncomplete, arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.deny = "1/exe"
			return f
		}},
		{name: "allowed name", arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.MapFS["1/comm"] = &fstest.MapFile{Data: []byte("(sd-pam)\n")}
			f.deny = "1/exe"
			return f
		}},
		{name: "process exited", arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.onRead = func(string) { delete(f.MapFS, "1/status") }
			f.deny = "1/cwd"
			return f
		}},
		{name: "other effective UID", arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.MapFS["1/status"] = &fstest.MapFile{Data: []byte("Uid:\t42\t0\t42\t42\n")}
			f.onRead = func(string) { t.Error("read a link of another effective UID") }
			return f
		}},
		{name: "unparseable UID", code: nodeEvidenceProcessScanIncomplete, arrange: func(f nodeProcFixture, _ context.CancelFunc) nodeProcFixture {
			f.MapFS["1/status"] = &fstest.MapFile{Data: []byte("Uid:\t42\t?\t42\t42\n")}
			return f
		}},
		{name: "deadline", code: nodeEvidenceTimeout, arrange: func(f nodeProcFixture, cancel context.CancelFunc) nodeProcFixture {
			f.onRead = func(string) { cancel() }
			return f
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			source := nodeProcFixture{MapFS: fstest.MapFS{
				"1/status": {Data: []byte(ownStatus)},
				"1/comm":   {Data: []byte("other\n")},
				"1/cwd":    {Mode: fs.ModeSymlink, Data: []byte(tree + "-sibling")},
				"1/exe":    {Mode: fs.ModeSymlink, Data: []byte("/bin/cat")},
				"1/fd/3":   {Mode: fs.ModeSymlink, Data: []byte("/other (deleted)")},
			}}
			if tc.arrange != nil {
				source = tc.arrange(source, cancel)
			}
			use, code := nodeWorktreeProcessEvidence(ctx, tree, func(ctx context.Context, path string) (bool, bool) {
				return nodeScanProcWorktree(ctx, source, 42, path)
			})
			if use != tc.use || code != tc.code {
				t.Fatalf("got (%t, %q), want (%t, %q)", use, code, tc.use, tc.code)
			}
		})
	}
}

func TestNodeWorktreeProcessLegacyKernelThread(t *testing.T) {
	tree := t.TempDir()
	proc := fstest.MapFS{
		"1/status": {Data: []byte("State:\tI (idle)\nUid:\t0\t0\t0\t0\n")},
		"1/stat":   {Data: []byte("1 (kernel ) thread) I 0 0 0 0 -1 2097152 0")},
	}
	use, complete := nodeScanProcWorktree(t.Context(), proc, 0, tree)
	if use || !complete {
		t.Fatalf("got (%t, %t), want a complete negative", use, complete)
	}
}

func TestNodeWorktreeProcessDeletedOutsideHardlink(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "tree")
	surviving := filepath.Join(dir, "hardlink")
	if err := os.WriteFile(original, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(original, surviving); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(original); err != nil {
		t.Fatal(err)
	}
	tree := original + " (deleted)"
	matches, err := nodeProcWorktreeLinkMatches(os.DirFS(dir), "hardlink", tree, tree)
	if err != nil || matches {
		t.Fatalf("deleted file outside the worktree matched: matches=%t err=%v", matches, err)
	}
}
