package panewire

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDaemonFailedStartJoinsInboxWatcher(t *testing.T) {
	d, socket := inboxWatcherLifecycleDaemon(t)
	ctx := context.Background()

	if err := os.Mkdir(socket, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(socket, "occupied"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx); err == nil {
		t.Fatal("Start succeeded with a non-empty directory at the socket path")
	}
	if got := inboxWatchersRunning.Load(); got != 0 {
		t.Fatalf("inboxWatchersRunning after failed Start = %d, want 0", got)
	}
}

func TestDaemonRetryAfterFailedStartRunsOneWatcher(t *testing.T) {
	d, socket := inboxWatcherLifecycleDaemon(t)
	if err := os.Mkdir(socket, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(socket, "occupied"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(context.Background()); err == nil {
		t.Fatal("first Start succeeded with a non-empty directory at the socket path")
	}
	if err := os.Remove(filepath.Join(socket, "occupied")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(socket); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("retry Start: %v", err)
	}
	eventually(t, time.Second, "one inbox watcher after successful retry", func() bool {
		return inboxWatchersRunning.Load() == 1
	})
	d.store.mu.Lock()
	storeLocked := true
	defer func() {
		if storeLocked {
			d.store.mu.Unlock()
		}
	}()
	if err := os.WriteFile(filepath.Join(d.cfg.InboxRoot, "watcher-event"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "inbox watcher blocked on its event write", inboxWatcherBlockedOnStore)
	stopDone := make(chan error, 1)
	watchCanceled := make(chan struct{})
	watchCancel := d.inboxWatchCancel
	d.inboxWatchCancel = func() {
		watchCancel()
		close(watchCanceled)
	}
	go func() { stopDone <- d.Stop() }()
	select {
	case <-watchCanceled:
	case <-time.After(time.Second):
		t.Fatal("Stop did not cancel the inbox watcher")
	}
	// This window proves Stop stays blocked while Run is held inside its event write.
	select {
	case err := <-stopDone:
		d.store.mu.Unlock()
		storeLocked = false
		t.Fatalf("Stop returned before the inbox watcher exited: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	d.store.mu.Unlock()
	storeLocked = false
	if err := <-stopDone; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := inboxWatchersRunning.Load(); got != 0 {
		t.Fatalf("inboxWatchersRunning after Stop = %d, want 0", got)
	}
}

func inboxWatcherBlockedOnStore() bool {
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	stack := string(buf[:n])
	return strings.Contains(stack, "(*Store).RecordEvent") && strings.Contains(stack, "sync.(*Mutex).Lock")
}

func inboxWatcherLifecycleDaemon(t *testing.T) (*Daemon, string) {
	t.Helper()
	t.Setenv("PANEWIRE_INBOX_WATCH", inboxWatchPoll)
	t.Setenv("PANEWIRE_INBOX_POLL", "1ms")
	root, err := os.MkdirTemp("/tmp", "pw-watch-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	socket := filepath.Join(root, "daemon.sock")
	d := NewDaemon(Config{
		SocketPath: socket,
		DBPath:     filepath.Join(root, "panewire.sqlite3"),
		InboxRoot:  filepath.Join(root, "inbox"),
	})
	t.Cleanup(func() { _ = d.Stop() })
	return d, socket
}
