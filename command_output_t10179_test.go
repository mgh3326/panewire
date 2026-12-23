package panewire

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// The node git runners read their child's output from files (hk 10179): a
// pipe copied by this process loses output when the process gets no CPU, and
// an empty status reads as a clean worktree.

// standInGit puts a shell script named git first on PATH.
func standInGit(t *testing.T, script string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

type namedNodeGitRunner struct {
	name string
	run  relayCommandRunner
}

// nodeOutputRunners are the four node git runners in one shape.
func nodeOutputRunners() []namedNodeGitRunner {
	stdin := defaultNodeGitStdinRunner()
	return []namedNodeGitRunner{
		{"command", defaultNodeCommandRunner()},
		{"stdin", func(ctx context.Context, args ...string) ([]byte, error) { return stdin(ctx, "", args...) }},
		{"evidence", defaultNodeEvidenceCommandRunner()},
		{"strict status", nodeWorktreeStrictStatus},
	}
}

func TestCommandOutputNodeRunnersGiveGitFiles(t *testing.T) {
	standInGit(t, `if test -f /dev/fd/1 && test -f /dev/fd/2; then echo regular; else echo pipe; fi`)
	for _, runner := range nodeOutputRunners() {
		t.Run(runner.name, func(t *testing.T) {
			out, err := runner.run(t.Context(), "status")
			if err != nil || string(out) != "regular\n" {
				t.Fatalf("git's stdout and stderr: %q, err=%v", out, err)
			}
		})
	}
}

func TestCommandOutputNodeRunnersFailWithoutATemporaryDirectory(t *testing.T) {
	// Every temporary directory is made before TMPDIR moves.
	dir := t.TempDir()
	marker := filepath.Join(dir, "started")
	standInGit(t, `: > '`+marker+`'`)
	t.Setenv("TMPDIR", filepath.Join(dir, "missing"))
	for _, runner := range nodeOutputRunners() {
		t.Run(runner.name, func(t *testing.T) {
			if out, err := runner.run(t.Context(), "status"); err == nil {
				t.Fatalf("out=%q with no error", out)
			}
			if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("git started: %v", err)
			}
		})
	}
}

func TestCommandOutputNodeRunnersReadDirtyAndClean(t *testing.T) {
	f := newEvidenceFixture(t)
	for _, state := range []struct {
		name  string
		clean bool
	}{{"clean", true}, {"dirty", false}} {
		if !state.clean {
			writeEvidenceFile(t, filepath.Join(f.tree, "tracked"), "uncommitted\n")
		}
		for _, runner := range nodeOutputRunners() {
			t.Run(state.name+"/"+runner.name, func(t *testing.T) {
				clean, _, err := nodeWorktreeRemovalCleanliness(t.Context(), runner.run, f.tree, nil)
				if err != nil || clean != state.clean {
					t.Fatalf("clean=%t err=%v, want clean=%t", clean, err, state.clean)
				}
			})
		}
	}
}

func TestCommandOutputStderrRulesStay(t *testing.T) {
	standInGit(t, `echo "warning: could not open directory 'x/'" >&2`)
	if _, err := defaultNodeEvidenceCommandRunner()(t.Context(), "status"); !errors.Is(err, errNodeGitIncomplete) {
		t.Fatalf("evidence err=%v", err)
	}
	if _, err := nodeWorktreeStrictStatus(t.Context(), "status"); err == nil || err.Error() != "held status emitted diagnostics" {
		t.Fatalf("strict status err=%v", err)
	}
}
