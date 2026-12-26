package panewire

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Tests for node_log_bound.go. Every file lives under t.TempDir(); none
// touches the test process's real descriptor 2, and the loop test injects
// its ticks and pass.

// nodeLogBoundLines returns n lines of fixed width, so a limit can cut inside
// one.
func nodeLogBoundLines(n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "line %03d payload-abcdefghijklmnopqrstuvwxyz\n", i)
	}
	return b.String()
}

// nodeLogBoundWant is the tail the rotation must keep: from the first line
// start at or after size-limit, to the end. A byte at size-limit-1 that is a
// newline makes size-limit itself a line start.
func nodeLogBoundWant(content string, limit int64) string {
	cut := len(content) - int(limit)
	if cut > 0 && content[cut-1] == '\n' {
		return content[cut:]
	}
	return content[cut+strings.IndexByte(content[cut:], '\n')+1:]
}

// nodeLogBoundFile opens path with flags and mode, writes content through it
// and returns the handle, which the caller closes.
func nodeLogBoundFile(t *testing.T, path string, flags int, mode os.FileMode, content string) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, flags|os.O_RDWR|os.O_CREATE, mode)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	return f
}

// nodeLogBoundChecker returns a checker with the given limit and a logger
// that writes to the returned buffer.
func nodeLogBoundChecker(limit int64) (*nodeStderrBound, *bytes.Buffer) {
	var logs bytes.Buffer
	return &nodeStderrBound{limit: limit, logger: slog.New(slog.NewTextHandler(&logs, nil))}, &logs
}

// nodeLogBoundEntries lists dir's names, so a test can show that nothing
// else appeared.
func nodeLogBoundEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func readNodeLogBoundFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestNodeLogBoundKeepsTailFromLineStart(t *testing.T) {
	const limit = 500
	cases := []struct {
		name  string
		lines int
		// limit is set per case so the cut falls mid-line, then on a line start.
		limit int64
	}{
		{name: "cut inside a line", lines: 40, limit: limit},
		{name: "cut on a line start", lines: 40, limit: 528},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "panewired.error.log")
			content := nodeLogBoundLines(tc.lines)
			f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, content)
			// A second handle with O_APPEND, opened before the call, writes after it.
			second, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer second.Close()

			bound, logs := nodeLogBoundChecker(tc.limit)
			bound.check(f, path)

			want := nodeLogBoundWant(content, tc.limit)
			if got := readNodeLogBoundFile(t, path+".1"); got != want {
				t.Fatalf("kept part = %d bytes starting %q, want %d bytes starting %q",
					len(got), got[:min(len(got), 20)], len(want), want[:min(len(want), 20)])
			}
			if int64(len(want)) > tc.limit {
				t.Fatalf("kept part %d bytes exceeds limit %d", len(want), tc.limit)
			}
			live := readNodeLogBoundFile(t, path)
			if strings.Count(live, "\n") != 1 || !strings.Contains(live, "level=INFO msg=\"node log rotated\"") {
				t.Fatalf("live file after rotation = %q, want only the INFO line", live)
			}
			wantInfo := fmt.Sprintf("bytes_before=%d bytes_kept=%d name=panewired.error.log.1", len(content), len(want))
			if !strings.Contains(live, wantInfo) {
				t.Fatalf("INFO line %q lacks %q", live, wantInfo)
			}
			if logs.Len() != 0 {
				t.Fatalf("a rotation logged %q, want no WARN", logs.String())
			}

			late := "late line after rotation\n"
			if _, err := second.WriteString(late); err != nil {
				t.Fatal(err)
			}
			after := readNodeLogBoundFile(t, path)
			if !strings.HasSuffix(after, late) || strings.IndexByte(after, 0) >= 0 {
				t.Fatalf("live file after a late O_APPEND write = %q, want the INFO line then the late line", after)
			}
		})
	}
}

func TestNodeLogBoundLeavesFileAtOrUnderLimitAlone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "panewired.error.log")
	content := nodeLogBoundLines(4) // 4 lines, under the limit below
	f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, content)
	bound, _ := nodeLogBoundChecker(int64(len(content)))
	bound.check(f, path)
	if got := readNodeLogBoundFile(t, path); got != content {
		t.Fatalf("file at the limit changed: %d bytes, want %d", len(got), len(content))
	}
	if entries := nodeLogBoundEntries(t, dir); len(entries) != 1 {
		t.Fatalf("entries = %v, want only the log", entries)
	}
}

func TestNodeLogBoundSkipsNonAppendPipeAndReplacedPath(t *testing.T) {
	content := nodeLogBoundLines(40)

	t.Run("without O_APPEND warns once and leaves the file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "panewired.error.log")
		f := nodeLogBoundFile(t, path, 0, 0600, content)
		bound, logs := nodeLogBoundChecker(500)
		bound.check(f, path)
		bound.check(f, path)
		if got := readNodeLogBoundFile(t, path); got != content {
			t.Fatalf("file without O_APPEND changed: %d bytes, want %d", len(got), len(content))
		}
		if n := strings.Count(logs.String(), "not opened with O_APPEND"); n != 1 {
			t.Fatalf("WARN count = %d over two passes, want 1: %q", n, logs.String())
		}
		if entries := nodeLogBoundEntries(t, dir); len(entries) != 1 {
			t.Fatalf("entries = %v, want only the log", entries)
		}
	})

	t.Run("pipe is left alone", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "panewired.error.log")
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		defer writer.Close()
		bound, _ := nodeLogBoundChecker(4)
		bound.check(writer, path)
		if entries := nodeLogBoundEntries(t, dir); len(entries) != 0 {
			t.Fatalf("a pipe produced files %v", entries)
		}
	})

	t.Run("path naming another file is left alone", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "panewired.error.log")
		f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, content)
		moved := filepath.Join(dir, "moved.log")
		if err := os.Rename(path, moved); err != nil {
			t.Fatal(err)
		}
		other := "another file entirely\n"
		if err := os.WriteFile(path, []byte(other), 0600); err != nil {
			t.Fatal(err)
		}
		bound, logs := nodeLogBoundChecker(500)
		bound.check(f, path)
		if got := readNodeLogBoundFile(t, moved); got != content {
			t.Fatalf("moved log changed: %d bytes, want %d", len(got), len(content))
		}
		if got := readNodeLogBoundFile(t, path); got != other {
			t.Fatalf("other file at the path changed: %q", got)
		}
		if strings.Contains(strings.Join(nodeLogBoundEntries(t, dir), " "), "panewired.error.log.1") {
			t.Fatal("a .1 was written for a path that names another file")
		}
		if !strings.Contains(logs.String(), "does not name the open log") {
			t.Fatalf("no WARN for the replaced path: %q", logs.String())
		}
	})
}

func TestNodeLogBoundFailedCopyLeavesLogUnchanged(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes to a read-only directory, so the copy cannot be made to fail")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "panewired.error.log")
	content := nodeLogBoundLines(40)
	f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, content)
	before := nodeLogBoundEntries(t, dir)
	// The log stays writable; only the directory refuses a new temporary file.
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })

	bound, logs := nodeLogBoundChecker(500)
	bound.check(f, path)

	if got := readNodeLogBoundFile(t, path); got != content {
		t.Fatalf("log changed after a failed copy: %d bytes, want %d", len(got), len(content))
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if after := nodeLogBoundEntries(t, dir); strings.Join(after, " ") != strings.Join(before, " ") {
		t.Fatalf("entries after a failed copy = %v, want %v (no temporary file left)", after, before)
	}
	if !strings.Contains(logs.String(), "rotation failed") {
		t.Fatalf("no WARN for the failed copy: %q", logs.String())
	}
}

func TestNodeLogBoundSecondRotationReplacesPart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "panewired.error.log")
	f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, nodeLogBoundLines(40))
	bound, _ := nodeLogBoundChecker(500)
	bound.check(f, path)

	again := nodeLogBoundLines(60)
	if _, err := f.WriteString(again); err != nil {
		t.Fatal(err)
	}
	bound.check(f, path)

	// The cut lies inside the second batch (it is longer than the limit), so
	// the kept part is a suffix of that batch.
	entries := nodeLogBoundEntries(t, dir)
	if strings.Join(entries, " ") != "panewired.error.log panewired.error.log.1" {
		t.Fatalf("entries = %v, want the log and its single .1", entries)
	}
	part := readNodeLogBoundFile(t, path+".1")
	if !strings.HasSuffix(again, part) || int64(len(part)) > 500 {
		t.Fatalf("second .1 = %d bytes, want a tail of the second batch within the limit", len(part))
	}
}

func TestNodeLogBoundKeepsLogMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "panewired.error.log")
	f := nodeLogBoundFile(t, path, os.O_APPEND, 0600, nodeLogBoundLines(40))
	bound, _ := nodeLogBoundChecker(500)
	bound.check(f, path)
	for _, name := range []string{path, path + ".1"} {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0600 {
			t.Fatalf("%s mode = %o, want 0600", filepath.Base(name), got)
		}
	}
}

// A pipe over the ceiling is never measured by path: the resolver would fail
// on a pipe, so a WARN here would repeat every pass on a piped stderr.
func TestNodeLogBoundPipeNeverResolvesPath(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	resolved := 0
	resolve := func() (string, error) {
		resolved++
		return "", fmt.Errorf("F_GETPATH: bad file descriptor")
	}
	bound, logs := nodeLogBoundChecker(4)
	bound.checkDescriptor(writer, resolve)
	if resolved != 0 || logs.Len() != 0 {
		t.Fatalf("pipe: resolver calls = %d, log = %q; want none", resolved, logs.String())
	}
}

func TestNodeLogBoundLoopChecksAtStartAndPerTick(t *testing.T) {
	ticks := make(chan time.Time)
	var passes atomic.Int64
	daemon := &Daemon{
		nodeLogBoundTicks: ticks,
		nodeLogBoundPass: func(context.Context) {
			passes.Add(1)
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		daemon.runNodeLogBound(ctx)
		close(done)
	}()
	eventually(t, 2*time.Second, "the start pass", func() bool { return passes.Load() == 1 })
	ticks <- time.Now()
	eventually(t, 2*time.Second, "the first tick's pass", func() bool { return passes.Load() == 2 })
	ticks <- time.Now()
	eventually(t, 2*time.Second, "the second tick's pass", func() bool { return passes.Load() == 3 })
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("loop did not stop with its context")
	}
	if got := passes.Load(); got != 3 {
		t.Fatalf("passes = %d, want 3 (start and two ticks)", got)
	}
}

func TestNodeLogBoundLoopStopsBeforeStartWhenCanceled(t *testing.T) {
	var passes atomic.Int64
	daemon := &Daemon{
		nodeLogBoundTicks: make(chan time.Time),
		nodeLogBoundPass:  func(context.Context) { passes.Add(1) },
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	daemon.runNodeLogBound(ctx)
	if got := passes.Load(); got != 0 {
		t.Fatalf("passes = %d after a canceled context, want 0", got)
	}
}

// The loop runs from Daemon.Start with no hub configured, as the shipped plist
// runs it. On the base the loop sat under the hub client and this pass never
// ran.
func TestNodeLogBoundStartsWithoutHub(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	d := NewDaemon(Config{SocketPath: filepath.Join(root, "s.sock"), DBPath: filepath.Join(dbRoot, "panewire.sqlite3"), BoundNodeStderr: true})
	var passes atomic.Int64
	d.nodeLogBoundPass = func(context.Context) { passes.Add(1) }
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Stop(); err != nil {
			t.Errorf("stop daemon: %v", err)
		}
	})
	eventually(t, 2*time.Second, "the stderr pass at start without a hub", func() bool { return passes.Load() >= 1 })
}

// Without the daemon's opt-in, Daemon.Start runs no stderr pass: tests that
// start a daemon never reach the real descriptor 2.
func TestNodeLogBoundOffByDefault(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	d := NewDaemon(Config{SocketPath: filepath.Join(root, "s.sock"), DBPath: filepath.Join(dbRoot, "panewire.sqlite3")})
	var passes atomic.Int64
	d.nodeLogBoundPass = func(context.Context) { passes.Add(1) }
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Stop(); err != nil {
			t.Errorf("stop daemon: %v", err)
		}
	})
	time.Sleep(50 * time.Millisecond) // proves nothing more happens: the pass would have run at start, before this
	if got := passes.Load(); got != 0 {
		t.Fatalf("passes = %d without BoundNodeStderr, want 0", got)
	}
}
