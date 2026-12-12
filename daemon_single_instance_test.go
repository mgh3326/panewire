package panewire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func daemonSingleInstancePaths(t *testing.T) (string, string) {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "pw-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root, t.TempDir()
}

func daemonSingleInstanceRequest(t *testing.T, socket, path string) {
	t.Helper()
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(localRequest{Op: "wait.file", Path: path, TimeoutMS: 1000}); err != nil {
		t.Fatal(err)
	}
	var answer localResponse
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&answer); err != nil {
		t.Fatal(err)
	}
	if !answer.OK {
		t.Fatalf("daemon request failed: code=%d error=%q", answer.Code, answer.Error)
	}
}

func daemonSingleInstanceStart(t *testing.T, socket, db string) *Daemon {
	t.Helper()
	d := NewDaemon(Config{SocketPath: socket, DBPath: db})
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Stop(); err != nil {
			t.Errorf("stop daemon: %v", err)
		}
	})
	return d
}

func TestDaemonCLIRejectsPositionalArgument(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	db := filepath.Join(dbRoot, "d.db")
	_, code, err := newDaemonForCLI([]string{"--socket", socket, "--db", db, "status"}, daemonCLIDeps{})
	if code != ExitUsage || err == nil || !strings.Contains(err.Error(), `unexpected argument "status"`) {
		t.Fatalf("newDaemonForCLI() = (_, %d, %v), want usage error for status", code, err)
	}
	for _, path := range []string{socket, db, socket + ".lock", db + ".lock"} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("refused positional argument created %q: %v", path, err)
		}
	}
}

func TestDaemonSecondStartSameSocketRefused(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	db1 := filepath.Join(dbRoot, "d1.db")
	db2 := filepath.Join(t.TempDir(), "d2.db")
	daemonSingleInstanceStart(t, socket, db1)
	b := NewDaemon(Config{SocketPath: socket, DBPath: db2})
	err := b.Start(context.Background())
	if err == nil {
		_ = b.Stop()
		t.Fatal("another daemon started after repeated Start() released the first daemon's locks")
	}
	if !errors.Is(err, errDaemonAlreadyRunning) {
		t.Fatalf("second Start() error = %v, want errDaemonAlreadyRunning", err)
	}
	if err := b.Stop(); err != nil {
		t.Fatalf("stop refused daemon: %v", err)
	}
	if _, err := os.Stat(socket); err != nil {
		t.Fatalf("running socket was changed: %v", err)
	}
	if _, err := os.Stat(db2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second database was opened: %v", err)
	}
	path := filepath.Join(dbRoot, "readable")
	if err := os.WriteFile(path, []byte("alive"), 0600); err != nil {
		t.Fatal(err)
	}
	daemonSingleInstanceRequest(t, socket, path)
}

func TestDaemonRepeatedStartKeepsFirstLocks(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	db1 := filepath.Join(dbRoot, "d1.db")
	db2 := filepath.Join(t.TempDir(), "d2.db")
	a := daemonSingleInstanceStart(t, socket, db1)
	if err := a.Start(context.Background()); err == nil {
		t.Fatal("repeated Start() unexpectedly succeeded")
	}
	b := NewDaemon(Config{SocketPath: socket, DBPath: db2})
	err := b.Start(context.Background())
	if err == nil {
		_ = b.Stop()
	}
	if !errors.Is(err, errDaemonAlreadyRunning) {
		t.Fatalf("another daemon Start() error after repeated Start() = %v, want errDaemonAlreadyRunning", err)
	}
	if err := b.Stop(); err != nil {
		t.Fatalf("stop refused daemon: %v", err)
	}
	if _, err := os.Stat(socket); err != nil {
		t.Fatalf("running socket was changed: %v", err)
	}
	path := filepath.Join(dbRoot, "readable")
	if err := os.WriteFile(path, []byte("alive"), 0600); err != nil {
		t.Fatal(err)
	}
	daemonSingleInstanceRequest(t, socket, path)
}

func TestDaemonSecondStartSameDatabaseRefused(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	db := filepath.Join(dbRoot, "d.db")
	socket1 := filepath.Join(root, "s1.sock")
	socket2 := filepath.Join(root, "s2.sock")
	daemonSingleInstanceStart(t, socket1, db)
	if err := NewDaemon(Config{SocketPath: socket2, DBPath: db}).Start(context.Background()); !errors.Is(err, errDaemonAlreadyRunning) {
		t.Fatalf("second Start() error = %v, want errDaemonAlreadyRunning", err)
	}
	if _, err := os.Lstat(socket2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused socket was created: %v", err)
	}
	path := filepath.Join(dbRoot, "readable")
	if err := os.WriteFile(path, []byte("alive"), 0600); err != nil {
		t.Fatal(err)
	}
	daemonSingleInstanceRequest(t, socket1, path)
}

func TestDaemonSecondStartSameDatabaseAliasRefused(t *testing.T) {
	for _, aliasKind := range []string{"SQLite query options", "symlink"} {
		t.Run(aliasKind, func(t *testing.T) {
			root, dbRoot := daemonSingleInstancePaths(t)
			db := filepath.Join(dbRoot, "d.db")
			alias := db + "?_pragma=busy_timeout(5000)"
			if aliasKind == "symlink" {
				alias = filepath.Join(dbRoot, "alias.db")
				if err := os.Symlink(db, alias); err != nil {
					t.Fatal(err)
				}
			}
			socket1 := filepath.Join(root, "s1.sock")
			socket2 := filepath.Join(root, "s2.sock")
			daemonSingleInstanceStart(t, socket1, db)
			b := NewDaemon(Config{SocketPath: socket2, DBPath: alias})
			if err := b.Start(context.Background()); !errors.Is(err, errDaemonAlreadyRunning) {
				t.Fatalf("second Start() with %s error = %v, want errDaemonAlreadyRunning", aliasKind, err)
			}
			if _, err := os.Lstat(socket2); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("refused socket was created: %v", err)
			}
			path := filepath.Join(dbRoot, "readable")
			if err := os.WriteFile(path, []byte("alive"), 0600); err != nil {
				t.Fatal(err)
			}
			daemonSingleInstanceRequest(t, socket1, path)
		})
	}
}

func TestDaemonSecondStartSameDatabaseDanglingSymlinkRefused(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	target := filepath.Join(dbRoot, "target.db")
	alias := filepath.Join(dbRoot, "alias.db")
	if err := os.Symlink(target, alias); err != nil {
		t.Fatal(err)
	}
	socket1 := filepath.Join(root, "s1.sock")
	socket2 := filepath.Join(root, "s2.sock")
	daemonSingleInstanceStart(t, socket1, alias)

	b := NewDaemon(Config{SocketPath: socket2, DBPath: target})
	if err := b.Start(context.Background()); !errors.Is(err, errDaemonAlreadyRunning) {
		t.Fatalf("second Start() with dangling database symlink error = %v, want errDaemonAlreadyRunning", err)
	}
	if _, err := os.Lstat(socket2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused socket was created: %v", err)
	}
	path := filepath.Join(dbRoot, "readable")
	if err := os.WriteFile(path, []byte("alive"), 0600); err != nil {
		t.Fatal(err)
	}
	daemonSingleInstanceRequest(t, socket1, path)
}

func TestResolvedSQLitePathRelativeURI(t *testing.T) {
	for _, path := range []string{"file:relative.db", "file:./relative.db?_pragma=busy_timeout(5000)"} {
		t.Run(path, func(t *testing.T) {
			got, err := resolvedSQLitePath(path)
			if err != nil {
				t.Fatalf("resolvedSQLitePath(%q): %v", path, err)
			}
			want, err := filepath.Abs(strings.TrimPrefix(strings.SplitN(path, "?", 2)[0], "file:"))
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("resolvedSQLitePath(%q) = %q, want %q", path, got, want)
			}
		})
	}
}

func TestDaemonRestartAfterStopTakesLock(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	db := filepath.Join(dbRoot, "d.db")
	a := NewDaemon(Config{SocketPath: socket, DBPath: db})
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("start daemon A: %v", err)
	}
	if err := a.Stop(); err != nil {
		t.Fatalf("stop daemon A: %v", err)
	}
	b := NewDaemon(Config{SocketPath: socket, DBPath: db})
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("start daemon B after A stopped: %v", err)
	}
	if err := b.Stop(); err != nil {
		t.Fatalf("stop daemon B: %v", err)
	}
}

func TestDaemonFailedStartReleasesLocks(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	if err := os.Mkdir(socket, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(socket, "keep"), []byte("block bind"), 0600); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(dbRoot, "d.db")
	a := NewDaemon(Config{SocketPath: socket, DBPath: db})
	if err := a.Start(context.Background()); err == nil {
		t.Fatal("Start() succeeded with a nonempty directory at the socket path")
	}
	if a.store != nil {
		t.Fatal("failed Start() retained the store it opened")
	}
	if err := os.RemoveAll(socket); err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("retry Start() after failed start: %v", err)
	}
	if err := a.Stop(); err != nil {
		t.Fatalf("stop daemon A after retry: %v", err)
	}
}
