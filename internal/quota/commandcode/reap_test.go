package commandcode

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/zombies"
)

// TestRunReapsACancelledOmpWhoseHelperHoldsStdout: omp is killed when its
// context ends, but a helper it started still holds the stdout pipe. The
// call must stop reading at the deadline and wait on omp, so the killed omp
// is not left defunct as the daemon's child until the helper ends (hk 7992).
func TestRunReapsACancelledOmpWhoseHelperHoldsStdout(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "helper.pid")
	t.Setenv("OMP_HELPER_PIDFILE", pidFile)
	omp := filepath.Join(dir, "omp")
	// The helper outlives omp by seconds; the test kills it, by pid, when done.
	body := "#!/bin/sh\nsleep 8 &\necho $! > \"$OMP_HELPER_PIDFILE.tmp\"\nmv \"$OMP_HELPER_PIDFILE.tmp\" \"$OMP_HELPER_PIDFILE\"\nexec sleep 30\n"
	if err := os.WriteFile(omp, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	self := os.Getpid()
	base, err := zombies.Children(self)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Config{Binary: omp}.run(ctx, "usage", "--json")
		done <- err
	}()
	t.Cleanup(func() {
		if raw, err := os.ReadFile(pidFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		<-done
	})
	// Cancel only once the helper holds the pipe: a first exec on a loaded host
	// can take longer than any fixed deadline.
	giveUp := time.Now().Add(20 * time.Second)
	for {
		if _, err := os.Stat(pidFile); err == nil {
			break
		}
		if time.Now().After(giveUp) {
			t.Fatal("omp stand-in never started its helper")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	// A window that proves the call is done by the cancellation, not by the
	// helper's end: the helper lives for 8 s, the wait here is 3 s.
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("run returned no error after its cancellation")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run error = %v, want the cancellation", err)
		}
		done <- err
	case <-time.After(3 * time.Second):
		got, _ := zombies.Children(self)
		t.Fatalf("run still blocked 3 s after its cancellation; defunct children = %d, want %d", got, base)
	}
	if got, err := zombies.Children(self); err != nil || got > base {
		t.Fatalf("defunct children after the cancelled run = %d, %v; want %d", got, err, base)
	}
}
