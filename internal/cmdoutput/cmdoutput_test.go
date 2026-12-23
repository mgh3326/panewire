package cmdoutput

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func shell(ctx context.Context, script string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "sh", append([]string{"-c", script, "sh"}, args...)...)
	cmd.WaitDelay = 100 * time.Millisecond
	return cmd
}

// helperPID reads the pid a script recorded for the background child it left
// behind, and ends that child when the test does.
func helperPID(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 1 {
		t.Fatalf("helper pid %q: %v", data, err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

func TestRunReturnsLargeOutputByteForByte(t *testing.T) {
	dir := t.TempDir()
	want := make([][]byte, 2)
	paths := make([]string, 2)
	for i := range want {
		want[i] = make([]byte, 1<<20)
		if _, err := rand.Read(want[i]); err != nil {
			t.Fatal(err)
		}
		paths[i] = filepath.Join(dir, strconv.Itoa(i))
		if err := os.WriteFile(paths[i], want[i], 0o600); err != nil {
			t.Fatal(err)
		}
	}
	stdout, stderr, err := Run(shell(t.Context(), `cat "$1"; cat "$2" >&2`, paths...))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stdout, want[0]) || !bytes.Equal(stderr, want[1]) {
		t.Fatalf("stdout %d bytes (equal=%t), stderr %d bytes (equal=%t)", len(stdout), bytes.Equal(stdout, want[0]), len(stderr), bytes.Equal(stderr, want[1]))
	}
}

func TestRunDoesNotWaitForAHelperHoldingTheOutput(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	stdout, stderr, err := Run(shell(t.Context(), `sleep 30 & echo $! > "$1"; echo line; echo note >&2`, pidFile))
	pid := helperPID(t, pidFile)
	if err != nil || string(stdout) != "line\n" || string(stderr) != "note\n" {
		t.Fatalf("stdout=%q stderr=%q err=%v", stdout, stderr, err)
	}
	// Still alive, so Run returned before it ended.
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("the background child ended before Run returned: %v", err)
	}
}

func TestRunForgivesAStdinCopyAHelperHolds(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	// The helper holds the read end of stdin and never reads, and the input is
	// larger than a pipe holds, so only WaitDelay ends the copy.
	cmd := shell(t.Context(), `exec 3<&0; sleep 30 <&3 >/dev/null 2>&1 & echo $! > "$1"; echo line`, pidFile)
	cmd.Stdin = strings.NewReader(strings.Repeat("x", 4<<20))
	stdout, _, err := Run(cmd)
	helperPID(t, pidFile)
	if err != nil || string(stdout) != "line\n" {
		t.Fatalf("stdout=%q err=%v", stdout, err)
	}
}

func TestRunReturnsBothOutputsOfAFailedChild(t *testing.T) {
	stdout, stderr, err := Run(shell(t.Context(), `echo out; echo why >&2; exit 3`))
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("err=%v", err)
	}
	if string(stdout) != "out\n" || string(stderr) != "why\n" || string(exit.Stderr) != "why\n" {
		t.Fatalf("stdout=%q stderr=%q exit.Stderr=%q", stdout, stderr, exit.Stderr)
	}
}

func TestRunReturnsWhatAKilledChildWrote(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready, child, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	cmd := shell(ctx, `echo out; echo why >&2; echo ready >&3; exec sleep 30`)
	cmd.ExtraFiles = []*os.File{child}
	canceled := make(chan struct{})
	// The context ends once the child has written, not after a guessed delay.
	go func() {
		defer close(canceled)
		_, _ = bufio.NewReader(ready).ReadString('\n')
		cancel()
	}()
	stdout, stderr, err := Run(cmd)
	_ = child.Close()
	<-canceled
	if err == nil || string(stdout) != "out\n" || string(stderr) != "why\n" {
		t.Fatalf("stdout=%q stderr=%q err=%v", stdout, stderr, err)
	}
}

func TestRunRefusesWithoutStartingTheChild(t *testing.T) {
	// Every temporary directory is made before TMPDIR moves.
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		set  func(t *testing.T, cmd *exec.Cmd)
	}{
		{"stdout already set", func(_ *testing.T, cmd *exec.Cmd) { cmd.Stdout = &bytes.Buffer{} }},
		{"stderr already set", func(_ *testing.T, cmd *exec.Cmd) { cmd.Stderr = &bytes.Buffer{} }},
		{"no temporary directory", func(t *testing.T, _ *exec.Cmd) { t.Setenv("TMPDIR", filepath.Join(dir, "missing")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-"))
			cmd := shell(t.Context(), `: > "$1"`, marker)
			tc.set(t, cmd)
			if _, _, err := Run(cmd); err == nil {
				t.Fatal("Run returned no error")
			}
			if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the child started: %v", err)
			}
		})
	}
}

func TestRunLeavesNoFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	empty := func(t *testing.T) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("temporary directory holds %v: %v", entries, err)
		}
	}
	for _, tc := range []struct {
		name, script string
		timeout      time.Duration
		fails        bool
	}{
		// The child lists the directory itself: its files have no name already
		// while it runs.
		{"success", `ls -A "$1"`, time.Minute, false},
		{"failure", `ls -A "$1"; exit 1`, time.Minute, true},
		{"timeout", `exec sleep 30`, 50 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			stdout, _, err := Run(shell(ctx, tc.script, dir))
			if (err != nil) != tc.fails || len(stdout) != 0 {
				t.Fatalf("stdout=%q err=%v", stdout, err)
			}
			empty(t)
		})
	}
}

func TestReadBackRefusesAFileItCannotRead(t *testing.T) {
	f, err := capture()
	if err != nil {
		t.Fatal(err)
	}
	info, err := f.Stat()
	if err != nil || info.Mode().Perm()&^0o600 != 0 {
		t.Fatalf("mode=%v err=%v", info.Mode(), err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if data, err := readBack(f); err == nil {
		t.Fatalf("data=%q with no error", data)
	}
}
