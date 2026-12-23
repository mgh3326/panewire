package panewire

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A child that exits 0 while a helper still holds its stdout is not a failure
// (hk 10180). The three runs that read their output from files, which have no
// buffer to drain, return the child's whole output at once. The three bounded
// runs keep their buffer; a helper that closes stdout within their WaitDelay
// is a success too.

// movedRunTest is one of the runs that read their output from files. run
// returns the text it hands back to its caller.
type movedRunTest struct {
	name string
	run  func(ctx context.Context, dir string) (string, error)
}

func movedRunTests() []movedRunTest {
	return []movedRunTest{
		{"artifact git output", func(ctx context.Context, dir string) (string, error) {
			return artifactGit(ctx, dir, "status")
		}},
		{"checkout git", func(ctx context.Context, dir string) (string, error) {
			out, err := runNodeCheckoutGit(ctx, dir, time.Minute, "status")
			return strings.TrimSuffix(string(out), "\n"), err
		}},
		{"artifact git has output", func(ctx context.Context, dir string) (string, error) {
			ok, err := artifactGitHasOutput(newArtifactGitCommand(ctx, dir, "status"))
			if !ok {
				return "", err
			}
			return "present", err
		}},
	}
}

// outputFixture returns a file of n bytes of 'a' with no trailing newline.
func outputFixture(t *testing.T, n int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "output")
	if err := os.WriteFile(path, bytes.Repeat([]byte("a"), n), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// standInExecutable writes a shell script named name and returns its path.
func standInExecutable(t *testing.T, name, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// helperPID reads the pid a stand-in wrote for its background helper. The
// helper is killed when the test ends, whatever happens before that.
func helperPID(t *testing.T, pidFile string) int {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		t.Fatalf("helper pid file %q: %v", raw, err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

func TestExecOutputMovedRunsGetWholeRegularFileStdout(t *testing.T) {
	const size = 256 << 10
	fixture := outputFixture(t, size)
	standInGit(t, `if ! test -f /dev/fd/1; then echo "stdout is a pipe" >&2; exit 3; fi
cat '`+fixture+`'`)
	for _, r := range movedRunTests() {
		t.Run(r.name, func(t *testing.T) {
			out, err := r.run(t.Context(), t.TempDir())
			if err != nil {
				t.Fatalf("err=%v", err)
			}
			want := strings.Repeat("a", size)
			if r.name == "artifact git has output" {
				want = "present"
			}
			if out != want {
				t.Fatalf("got %d bytes, want %d", len(out), len(want))
			}
		})
	}
}

func TestExecOutputMovedRunsKeepOutputOfAChildHoldingStdout(t *testing.T) {
	for _, r := range movedRunTests() {
		t.Run(r.name, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "helper.pid")
			// The helper keeps stdout open for 20 s after git exits 0. The
			// test ends it by its pid once the run has returned.
			standInGit(t, "echo line\nsleep 20 &\necho $! > '"+pidFile+"'\nexit 0")
			start := time.Now()
			out, err := r.run(t.Context(), t.TempDir())
			elapsed := time.Since(start)
			pid := helperPID(t, pidFile)
			want := "line"
			if r.name == "artifact git has output" {
				want = "present"
			}
			if err != nil || out != want {
				t.Fatalf("out=%q err=%v, want %q", out, err, want)
			}
			if elapsed > 10*time.Second {
				t.Fatalf("run waited %v for a helper that lives 20 s", elapsed)
			}
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
				t.Fatalf("end helper %d: %v", pid, err)
			}
		})
	}
}

func TestExecOutputArtifactGitCommandOutputComesBackWhole(t *testing.T) {
	const limit = 1 << 20
	dir := t.TempDir()
	run := func() (string, error) {
		return artifactGitCommandOutput(newArtifactGitCommand(t.Context(), dir, "cat-file"))
	}

	standInGit(t, `cat '`+outputFixture(t, limit+1)+`'`)
	if out, err := run(); err != nil || len(out) != limit+1 {
		t.Fatalf("1 MiB and one byte: len=%d err=%v", len(out), err)
	}

	standInGit(t, `echo oops >&2; exit 2`)
	if _, err := run(); err == nil {
		t.Fatal("a git that exits 2 gave no error")
	}
}

func TestExecOutputArtifactGitHasOutputSaysWhetherAnyOutputCame(t *testing.T) {
	dir := t.TempDir()
	check := func(want bool) {
		t.Helper()
		got, err := artifactGitHasOutput(newArtifactGitCommand(t.Context(), dir, "status"))
		if err != nil || got != want {
			t.Fatalf("has output=%t err=%v, want %t", got, err, want)
		}
	}
	standInGit(t, `printf x`)
	check(true)
	standInGit(t, `exit 0`)
	check(false)
}

// The bounded runs: the lsof run is in node_worktree_process_darwin_test.go,
// because its function exists only on darwin.
func TestExecOutputBoundedRunsKeepStdoutAHelperCloses(t *testing.T) {
	// Each stand-in exits 0 and leaves a helper holding stdout for half a
	// second: the output arrives within the bound, so the run succeeds.
	const script = "printf '%s\\n' '{\"ok\":true}'\nsleep 0.5 &\nexit 0"
	t.Run("pr status gh", func(t *testing.T) {
		previous := prStatusGHExecutable
		prStatusGHExecutable = standInExecutable(t, "gh", script)
		t.Cleanup(func() { prStatusGHExecutable = previous })
		out, err := runPRStatusGH("pr", "view")
		if err != nil || string(out) != "{\"ok\":true}\n" {
			t.Fatalf("out=%q err=%v", out, err)
		}
	})
	t.Run("mergewake pr status", func(t *testing.T) {
		installFakeMergewake(t, "cat '"+fixtureFile(t, prStatusFixture)+"'\nsleep 0.5 &")
		result := readNodePRStatusMergewake(t.Context(), nodePRStatusArgs{Repo: "owner/name", PR: 152})
		if result.Outcome != prStatusOK {
			t.Fatalf("outcome=%v reason=%v", result.Outcome, result.Reason)
		}
	})
}
