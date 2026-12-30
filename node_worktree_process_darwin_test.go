package panewire

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// lsof supplies the process set as well as the resource paths on Darwin.
func nodeWorktreeChildScanner(int) nodeWorktreeProcessScanner {
	return nodeScanWorktreeProcesses
}

func TestNodeWorktreeProcessLsof(t *testing.T) {
	tree, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const first = "10 42 S\n11 42 S\n12 42 Z\n13 0 S\n14 42 R\n"
	const cwdElsewhere = "p10\x00\nfcwd\x00n/elsewhere\x00\n"
	const bothRead = cwdElsewhere + "p11\x00\nfcwd\x00n/\x00\n"
	const fdFailure = "f err\x00nFD info error: Operation not permitted\x00\n"
	for _, tc := range []struct {
		name, out, after, code string
		use                    bool
		err                    error
	}{
		{name: "matching file despite missing cwd", out: cwdElsewhere + "f3\x00n" + tree + "/file\x00\n", use: true},
		{name: "new process holds file", out: cwdElsewhere + "p17\x00\nf3\x00n" + tree + "/file\x00\n", use: true},
		{name: "complete", out: cwdElsewhere + "p11\x00\nfcwd\x00n" + tree + ".sibling\x00\n"},
		{name: "live omission", out: cwdElsewhere, after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "ended omission", out: cwdElsewhere, after: "10 42 S\n11 42 Z\n"},
		{name: "scan processes excluded", out: bothRead + "p14\x00\nfcwd\x00n" + tree + "\x00\np16\x00\nfcwd\x00n" + tree + "\x00\n"},
		{name: "process changed effective UID", out: bothRead + "p13\x00\nfcwd\x00n" + tree + "\x00\n", use: true},
		{name: "live FD enumeration failure", out: bothRead + fdFailure, after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "live vnode denial", out: bothRead + "f3\x00nno more information\x00\n", after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "closed descriptor", out: bothRead + "f3\x00nvnode: FD unavailable\x00\n"},
		{name: "revoked descriptor", out: bothRead + "f3\x00n(revoked)\x00\n"},
		{name: "thread cwd inside worktree", out: bothRead + "ftwd\x00n" + tree + "/thread\x00\n", use: true},
		{name: "live thread cwd failure", out: bothRead + "ftwd\x00nthread info error: Operation not permitted\x00\n", after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "live socket lookup failure", out: bothRead + "f3\x00nsocket: Operation not permitted\x00\n", after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "closed socket", out: bothRead + "f3\x00nsocket: FD unavailable\x00\n"},
		{name: "live text failure", out: bothRead + "ftxt\x00nregion info error: Operation not permitted\x00\n", after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "ended after FD failure", out: bothRead + fdFailure, after: "10 42 S\n11 42 Z\n"},
		{name: "readable use despite FD failure", out: bothRead + fdFailure + "f3\x00n" + tree + "/file\x00\n", use: true},
		{name: "unreadable cwd", out: cwdElsewhere + "p11\x00\nfcwd\x00nPermission denied\x00\n", after: first, code: nodeEvidenceProcessScanIncomplete},
		{name: "malformed", out: cwdElsewhere + "p11\x00\nfcwd\x00n/other", code: nodeEvidenceProcessScanIncomplete},
		{name: "over bound", out: strings.Repeat("x", nodeWorktreeLsofLimit+1), code: nodeEvidenceProcessScanIncomplete},
		{name: "nonzero exit", out: cwdElsewhere + "f3\x00n" + tree + "\x00\n", err: errors.New("exit status 1"), code: nodeEvidenceProcessScanIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			psCalls := 0
			run := func(_ context.Context, limit int64, binary string, args ...string) (string, int, error) {
				switch binary {
				case "/bin/ps":
					psCalls++
					if psCalls == 1 {
						return first, 14, nil
					}
					return tc.after, 15, nil
				case "/usr/sbin/lsof":
					if psCalls != 1 || limit != nodeWorktreeLsofLimit || strings.Join(args, " ") != "-nP -w -u 42 -F0pfn" {
						t.Fatalf("unexpected lsof call after %d ps calls, limit=%d args=%v", psCalls, limit, args)
					}
					return tc.out, 16, tc.err
				default:
					t.Fatalf("unexpected command %s", binary)
					return "", 0, nil
				}
			}
			use, code := nodeWorktreeProcessEvidence(t.Context(), tree, func(ctx context.Context, path string) (bool, bool) {
				return nodeScanLsofWorktree(ctx, run, 42, path)
			})
			if use != tc.use || code != tc.code {
				t.Fatalf("got (%t, %q), want (%t, %q)", use, code, tc.use, tc.code)
			}
		})
	}
}

func TestNodeWorktreeProcessLsofCheckoutPin(t *testing.T) {
	ctx := context.WithValue(t.Context(), nodeWorktreePinKey{}, "7")
	own := "p" + strconv.Itoa(os.Getpid()) + "\x00\nfcwd\x00n/elsewhere\x00\nf7\x00n/tree\x00\n"
	for _, tc := range []struct {
		name, extra string
		want        bool
	}{
		{"pin alone", "", false},
		{"another file", "f8\x00n/tree/note\x00\n", true},
		{"other process", "p1\x00\nf7\x00n/tree\x00\n", true},
		{"working directory", "fcwd\x00n/tree\x00\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, used, ok := nodeParseWorktreeLsof(ctx, own+tc.extra, 10, 11, "/tree")
			if !ok || used != tc.want {
				t.Fatalf("used=%v parsed=%v", used, ok)
			}
		})
	}
}

func TestNodeWorktreeProcessLsofEscapedRoot(t *testing.T) {
	use, complete := nodeScanLsofWorktree(t.Context(), func(context.Context, int64, string, ...string) (string, int, error) {
		t.Fatal("ambiguous worktree name must give an incomplete scan")
		return "", 0, nil
	}, 42, "/work/new\nline")
	if use || complete {
		t.Fatalf("got (%t, %t), want an incomplete scan", use, complete)
	}
}

func TestNodeWorktreeProcessCommandKeepsStdoutAHelperCloses(t *testing.T) {
	// The child exits 0 and a helper holds stdout for half a second: the
	// output arrives within the bound, so the run succeeds (hk 10180).
	binary := standInExecutable(t, "lsof", "printf 'p1\\n'\nsleep 0.5 &\nexit 0")
	out, pid, err := runNodeProcessCommand(t.Context(), 1<<20, binary)
	if err != nil || out != "p1\n" || pid <= 0 {
		t.Fatalf("out=%q pid=%d err=%v", out, pid, err)
	}
}
