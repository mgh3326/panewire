package panewire

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestNodeWorktreeProcessLsof(t *testing.T) {
	tree, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const first = "10 42 S\n11 42 S\n12 42 Z\n13 0 S\n14 42 R\n"
	const cwdElsewhere = "p10\x00\nfcwd\x00n/elsewhere\x00\n"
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
		{name: "excluded processes", out: cwdElsewhere + "p11\x00\nfcwd\x00n/\x00\np13\x00\nfcwd\x00n" + tree + "\x00\np14\x00\nfcwd\x00n" + tree + "\x00\n"},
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

func TestNodeWorktreeProcessLsofEscapedRoot(t *testing.T) {
	use, complete := nodeScanLsofWorktree(t.Context(), func(context.Context, int64, string, ...string) (string, int, error) {
		t.Fatal("ambiguous worktree name must give an incomplete scan")
		return "", 0, nil
	}, 42, "/work/new\nline")
	if use || complete {
		t.Fatalf("got (%t, %t), want an incomplete scan", use, complete)
	}
}
