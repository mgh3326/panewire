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

func TestNodeWorktreeProcessProcCheckoutPin(t *testing.T) {
	ctx := context.WithValue(t.Context(), nodeWorktreePinKey{}, "7")
	source := nodeProcFixture{MapFS: fstest.MapFS{
		"1/status": {Data: []byte("State:\tS (sleeping)\nUid:\t42\t42\t42\t42\nThreads:\t1\n")},
		"1/cwd":    {Mode: fs.ModeSymlink, Data: []byte("/")},
		"1/exe":    {Mode: fs.ModeSymlink, Data: []byte("/bin/cat")},
		"1/fd/7":   {Mode: fs.ModeSymlink, Data: []byte("/tree")},
	}}
	if used, complete := nodeReadProcWorktree(ctx, source, "1", 42, "/tree"); !used || !complete {
		t.Fatal("pin exempted another process with the same descriptor number")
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

func TestNodeWorktreeProcessUserManager(t *testing.T) {
	const (
		status  = "Uid:\t0\t42\t0\t0\n"
		parent  = "PPid:\t1\n"
		scope   = "/user.slice/user-42.slice/user@42.service/init.scope"
		unified = "0::" + scope + "\n"
	)
	fixture := func(comm, ppid, cgroup string) nodeProcFixture {
		proc := nodeProcFixture{deny: "2/cwd", MapFS: fstest.MapFS{
			"2/status": {Data: []byte(status + ppid)},
			"2/comm":   {Data: []byte(comm + "\n")},
			"2/cwd":    {Mode: fs.ModeSymlink, Data: []byte("/")},
			"2/exe":    {Mode: fs.ModeSymlink, Data: []byte("/bin/systemd")},
			"2/fd/3":   {Mode: fs.ModeSymlink, Data: []byte("/dev/null")},
		}}
		if cgroup != "" {
			proc.MapFS["2/cgroup"] = &fstest.MapFile{Data: []byte(cgroup)}
		}
		return proc
	}
	for _, tc := range []struct {
		name, comm, ppid, cgroup string
		complete                 bool
	}{
		{"user manager", "systemd", parent, unified, true},
		{"v1", "systemd", parent, "5:cpu:/other\n3:name=systemd:" + scope + "\n1:memory:/other\n", true},
		{"other name", "other", parent, unified, false},
		{"other parent", "systemd", "PPid:\t11\n", unified, false},
		{"missing parent", "systemd", "", unified, false},
		{"application", "systemd", parent, "0::/user@42.service/app.slice/x.service\n", false},
		{"other uid", "systemd", parent, "0::/user@43.service/init.scope\n", false},
		{"system scope", "systemd", parent, "0::/init.scope\n", false},
		{"unreadable cgroup", "systemd", parent, "", false},
		{"missing path field", "systemd", parent, scope, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := fixture(tc.comm, tc.ppid, tc.cgroup)
			use, complete := nodeScanProcWorktree(t.Context(), proc, 42, "/tree")
			if use || complete != tc.complete {
				t.Fatalf("got (%t, %t), want (false, %t)", use, complete, tc.complete)
			}
		})
	}
	for _, link := range []string{"2/cwd", "2/exe", "2/fd/3"} {
		t.Run(link, func(t *testing.T) {
			proc := fixture("systemd", parent, unified)
			if link == "2/cwd" {
				proc.deny = "2/exe"
			}
			proc.MapFS[link].Data = []byte("/tree/file")
			use, complete := nodeScanProcWorktree(t.Context(), proc, 42, "/tree")
			if !use || !complete {
				t.Fatalf("got (%t, %t), want (true, true)", use, complete)
			}
		})
	}
	t.Run("missing executable despite denial", func(t *testing.T) {
		proc := fixture("systemd", parent, unified)
		delete(proc.MapFS, "2/exe")
		use, complete := nodeScanProcWorktree(t.Context(), proc, 42, "/tree")
		if use || complete {
			t.Fatalf("got (%t, %t), want (false, false)", use, complete)
		}
	})
}
