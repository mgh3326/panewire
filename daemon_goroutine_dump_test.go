package panewire

import (
	"encoding/json"
	"fmt"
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
