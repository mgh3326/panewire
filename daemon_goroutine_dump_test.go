package panewire

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestGoroutineDumpWritesFileMode0600(t *testing.T) {
	dir := t.TempDir()
	d := NewDaemon(Config{DBPath: filepath.Join(dir, "panewire.sqlite3"), Logger: slog.New(slog.DiscardHandler)})
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	path, err := d.writeGoroutineDump(now)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "goroutine-dumps"); filepath.Dir(path) != want {
		t.Fatalf("dump path %q, want a file in %q", path, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("dump mode %#o, want 0600", mode)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"goroutine ", "TestGoroutineDumpWritesFileMode0600"} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("dump does not contain %q:\n%s", want, body)
		}
	}
}

func TestGoroutineDumpKeepsNewestFive(t *testing.T) {
	dir := t.TempDir()
	d := NewDaemon(Config{DBPath: filepath.Join(dir, "panewire.sqlite3"), Logger: slog.New(slog.DiscardHandler)})
	base := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	var newest []string
	for i := range 7 {
		path, err := d.writeGoroutineDump(base.Add(time.Duration(i) * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		newest = append(newest, filepath.Base(path))
	}
	dumps, err := filepath.Glob(filepath.Join(dir, "goroutine-dumps", "goroutines-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, dump := range dumps {
		names = append(names, filepath.Base(dump))
	}
	sort.Strings(names)
	want := append([]string(nil), newest[len(newest)-5:]...)
	sort.Strings(want)
	if strings.Join(names, "\n") != strings.Join(want, "\n") {
		t.Fatalf("dumps left %v, want the newest five %v", names, want)
	}
}

func TestGoroutineDumpPublishLeavesNoTemporary(t *testing.T) {
	dir := t.TempDir()
	d := NewDaemon(Config{DBPath: filepath.Join(dir, "panewire.sqlite3"), Logger: slog.New(slog.DiscardHandler)})
	path, err := d.writeGoroutineDump(time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	dumpFiles, err := filepath.Glob(filepath.Join(dir, "goroutine-dumps", "goroutines-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dumpFiles) != 1 || dumpFiles[0] != path {
		t.Fatalf("dump files %v, want only %q", dumpFiles, path)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() == 0 {
		t.Fatal("published dump is empty")
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("dump mode %#o, want 0600", mode)
	}
	temps, err := filepath.Glob(filepath.Join(dir, "goroutine-dumps", ".goroutines-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files remain: %v", temps)
	}

	failedDir := t.TempDir()
	failedPath := filepath.Join(failedDir, "goroutines-000000001-test-1.txt")
	if err := publishGoroutineDump(failedDir, failedPath, func(w io.Writer) error {
		_, _ = io.WriteString(w, "partial stack")
		return fmt.Errorf("injected render failure")
	}); err == nil {
		t.Fatal("publishGoroutineDump succeeded after a render failure")
	}
	failedFiles, err := filepath.Glob(filepath.Join(failedDir, "goroutines-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(failedFiles) != 0 {
		t.Fatalf("failed render left a published dump: %v", failedFiles)
	}
}

func TestGoroutineDumpLinkFailureLeavesNothing(t *testing.T) {
	dir := t.TempDir()
	dumpDir := filepath.Join(dir, "goroutine-dumps")
	if err := os.MkdirAll(dumpDir, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	collision := filepath.Join(dumpDir, fmt.Sprintf("goroutines-000000001-%s-%d.txt", now.UTC().Format("20060102T150405.000Z"), os.Getpid()))
	if err := os.Mkdir(collision, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(collision, "keep")
	const original = "pre-existing entry"
	if err := os.WriteFile(sentinel, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	d := NewDaemon(Config{DBPath: filepath.Join(dir, "panewire.sqlite3"), Logger: slog.New(slog.DiscardHandler)})
	if _, err := d.writeGoroutineDump(now); err == nil {
		t.Fatal("writeGoroutineDump succeeded despite final-name collision")
	}
	got, err := os.ReadFile(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != original {
		t.Fatalf("pre-existing entry changed to %q", got)
	}
	temps, err := filepath.Glob(filepath.Join(dumpDir, ".goroutines-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files remain after link failure: %v", temps)
	}

	fileCollision := filepath.Join(dumpDir, "existing.txt")
	if err := os.WriteFile(fileCollision, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := publishGoroutineDump(dumpDir, fileCollision, func(w io.Writer) error {
		_, err := io.WriteString(w, "replacement")
		return err
	}); err == nil {
		t.Fatal("publishGoroutineDump succeeded despite an existing file")
	}
	got, err = os.ReadFile(fileCollision)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != original {
		t.Fatalf("pre-existing file changed to %q", got)
	}
	temps, err = filepath.Glob(filepath.Join(dumpDir, ".goroutines-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files remain after file collision: %v", temps)
	}
}

func TestGoroutineDumpUsesOpenStoreDirectory(t *testing.T) {
	rootA, rootB := t.TempDir(), t.TempDir()
	storePath := filepath.Join(rootA, "x.sqlite3")
	store, err := OpenStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	d := NewDaemon(Config{
		DBPath: filepath.Join(rootB, "y.sqlite3"), Store: store,
		Logger: slog.New(slog.DiscardHandler),
	})
	path, err := d.writeGoroutineDump(time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if wantDir := filepath.Join(rootA, "goroutine-dumps"); filepath.Dir(path) != wantDir {
		t.Fatalf("dump path %q, want it under the open store directory %q", path, wantDir)
	}
}

func TestGoroutineDumpRetentionSurvivesClockStepBack(t *testing.T) {
	dir := t.TempDir()
	d := NewDaemon(Config{DBPath: filepath.Join(dir, "panewire.sqlite3"), Logger: slog.New(slog.DiscardHandler)})
	base := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	var lastPath string
	for i := range 7 {
		path, err := d.writeGoroutineDump(base.Add(-time.Duration(i) * time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		lastPath = path
	}
	dumps, err := filepath.Glob(filepath.Join(dir, "goroutine-dumps", "goroutines-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int
	for _, path := range dumps {
		seq, ok := goroutineDumpSequence(filepath.Base(path))
		if !ok {
			t.Fatalf("dump name %q has no sequence", filepath.Base(path))
		}
		seqs = append(seqs, seq)
	}
	sort.Ints(seqs)
	if got, want := fmt.Sprint(seqs), "[3 4 5 6 7]"; got != want {
		t.Fatalf("dump sequences %s, want %s", got, want)
	}
	if _, err := os.Stat(lastPath); err != nil {
		t.Fatalf("last dump path %q does not exist: %v", lastPath, err)
	}
}

// dumpDaemonRequest sends one request to a running daemon's socket and returns
// its reply, the way the daemon tests' client helpers do.
func dumpDaemonRequest(t *testing.T, socket string, req localRequest) localResponse {
	t.Helper()
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		t.Fatal(err)
	}
	var reply localResponse
	if err := json.NewDecoder(conn).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestGoroutineDumpOnSIGUSR1KeepsDaemonRunning(t *testing.T) {
	dir := t.TempDir()
	d := NewDaemon(Config{
		DBPath:        filepath.Join(dir, "panewire.sqlite3"),
		SocketPath:    filepath.Join(r20SocketRoot(t), "dump.sock"),
		SchemaCommand: []string{"false"},
		Logger:        slog.New(slog.DiscardHandler),
	})
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Stop() })
	if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	dumpDir := filepath.Join(dir, "goroutine-dumps")
	var dumps []string
	if !waitUntil(10*time.Second, func() bool {
		dumps, _ = filepath.Glob(filepath.Join(dumpDir, "goroutines-*.txt"))
		return len(dumps) == 1
	}) {
		t.Fatalf("dumps after SIGUSR1: %v", dumps)
	}
	reply := dumpDaemonRequest(t, d.SocketPath(), localRequest{Op: "decision.reply", Target: "pane-dump", SinceMS: 1, TimeoutMS: 2000})
	if !reply.OK {
		t.Fatalf("the daemon stopped serving after a dump: %+v", reply)
	}
	if got := fmt.Sprint(reply.Result); got != "false" {
		t.Fatalf("reply result %q, want false", got)
	}
}
