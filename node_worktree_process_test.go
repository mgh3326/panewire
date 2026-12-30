//go:build linux || darwin

package panewire

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNodeWorktreeProcessEvidence(t *testing.T) {
	f := newEvidenceFixture(t)
	for _, tc := range []struct {
		name                   string
		use, complete, timeout bool
		base, code             string
	}{
		{name: "readable use wins over incomplete", use: true},
		{name: "complete negative", complete: true},
		{name: "unreadable process", code: nodeEvidenceProcessScanIncomplete},
		{name: "deadline", timeout: true, code: nodeEvidenceTimeout},
		{name: "first error wins", base: "missing", code: nodeEvidenceBaseUnreadable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := tc.base
			if base == "" {
				base = "main"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := &HubClient{nodeWorktreeProcessScan: func(ctx context.Context, tree string) (bool, bool) {
				if tree != f.tree {
					t.Errorf("scanner got %q, want %q", tree, f.tree)
				}
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > nodeWorktreeEvidenceBudget {
					t.Error("scan did not inherit the evidence budget")
				}
				if tc.timeout {
					cancel()
					<-ctx.Done()
				}
				return tc.use, tc.complete
			}}
			encoded, result := inspectWith(t, ctx, client, map[string]any{"cwd": f.tree, "evidence": map[string]any{"base": base}})
			checkNodeProcessEvidence(t, result.Evidence, tc.use, tc.code)
			if !strings.Contains(string(encoded), fmt.Sprintf(`"process_in_use":%t`, tc.use)) {
				t.Fatalf("missing boolean in evidence: %s", encoded)
			}
		})
	}
}

func TestNodeWorktreeProcessChildren(t *testing.T) {
	for _, name := range []string{"cwd", "file", "deleted file", "executable", "sibling", "sibling with deleted suffix", "symlink"} {
		t.Run(name, func(t *testing.T) {
			f := newEvidenceFixture(t)
			const marker = "process-fixture-secret"
			cwd, dir, executable := f.tree, "/", "/bin/cat"
			var files []*os.File
			switch name {
			case "cwd", "symlink":
				dir = filepath.Join(f.tree, marker)
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if name == "symlink" {
					cwd = filepath.Join(f.root, "alias")
					if err := os.Symlink(f.tree, cwd); err != nil {
						t.Fatal(err)
					}
				}
			case "file", "deleted file":
				filePath := filepath.Join(f.tree, marker)
				file, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDONLY, 0600)
				if err != nil {
					t.Fatal(err)
				}
				defer file.Close()
				files = append(files, file)
				if name == "deleted file" {
					if err := os.Remove(filePath); err != nil {
						t.Fatal(err)
					}
				}
			case "executable":
				dir := filepath.Join(f.tree, marker)
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				// Multicall coreutils dispatches using the executable basename.
				executable = filepath.Join(dir, "cat")
				copyNodeProcessExecutable(t, executable)
			case "sibling", "sibling with deleted suffix":
				dir = f.tree + "." + marker
				if name == "sibling with deleted suffix" {
					dir = f.tree + " (deleted)"
				}
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command(executable)
			cmd.Dir, cmd.ExtraFiles = dir, files
			stop := startNodeProcessFixture(t, cmd)
			for _, file := range files {
				if err := file.Close(); err != nil {
					t.Fatal(err)
				}
			}

			args := map[string]any{"cwd": cwd, "evidence": map[string]any{"base": "main"}}
			client := &HubClient{nodeWorktreeProcessScan: nodeWorktreeChildScanner(cmd.Process.Pid)}
			encoded, result := inspectWith(t, t.Context(), client, args)
			checkNodeProcessEvidence(t, result.Evidence, !strings.HasPrefix(name, "sibling"), "")
			if strings.Contains(string(encoded), marker) || strings.Contains(string(encoded), "\"pid\"") ||
				strings.Contains(string(encoded), ":"+strconv.Itoa(cmd.Process.Pid)+",") {
				t.Fatalf("reply contains process details: %s", encoded)
			}
			stop()
			_, result = inspectWith(t, t.Context(), client, args)
			checkNodeProcessEvidence(t, result.Evidence, false, "")
		})
	}
}

func copyNodeProcessExecutable(t *testing.T, executable string) {
	t.Helper()
	binary, err := os.ReadFile("/bin/cat")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(executable, binary, 0700); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "darwin" {
		// The system signature on /bin/cat is tied to the original binary.
		if out, err := exec.CommandContext(t.Context(), "/usr/bin/codesign", "--force", "--sign", "-", executable).CombinedOutput(); err != nil {
			t.Fatalf("sign test executable: %v: %s", err, out)
		}
	}
}

// cat echoes one byte once exec has completed, then blocks on the input pipe.
func startNodeProcessFixture(t *testing.T, cmd *exec.Cmd) func() {
	t.Helper()
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		in.Close()
		out.Close()
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	t.Cleanup(stop)
	if _, err := io.WriteString(in, "x"); err != nil {
		t.Fatal(err)
	}
	ready := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := io.ReadFull(out, b[:])
		ready <- err
	}()
	select {
	case err := <-ready:
		if err != nil {
			t.Fatalf("child did not start: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child did not echo its readiness byte")
	}
	return stop
}

func checkNodeProcessEvidence(t *testing.T, evidence *nodeWorktreeEvidence, inUse bool, code string) {
	t.Helper()
	if evidence == nil || evidence.ProcessInUse == nil || *evidence.ProcessInUse != inUse || evidence.Error != code {
		t.Fatalf("evidence=%+v, want process_in_use=%t error=%q", evidence, inUse, code)
	}
}

func TestWorktreeRemoveSnapshotOwnDescriptors(t *testing.T) {
	for _, tc := range []string{"clean", "saved", "another descriptor"} {
		t.Run(tc, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			if tc != "clean" {
				fakeSnapshotHK(t, f, "")
				writeWorktreeFile(t, f.dir, "note", "local")
			}
			scan := nodeWorktreeChildScanner(os.Getpid())
			scans := 0
			f.client.nodeWorktreeProcessScan = func(ctx context.Context, tree string) (bool, bool) {
				scans++
				if scans == 2 && tc == "another descriptor" {
					other, err := os.Open(tree)
					if err != nil {
						t.Fatal(err)
					}
					defer other.Close()
				}
				return scan(ctx, tree)
			}
			want := nodeRemoveRemoved
			if tc == "another descriptor" {
				want = nodeRemoveProcessInUse
			}
			f.check(t, want)
			if scans != 2 {
				t.Fatalf("got %d process scans, want 2", scans)
			}
		})
	}
}
