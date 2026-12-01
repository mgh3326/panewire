package fleet

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/zombies"
)

// processExited reports whether pid is gone or defunct. A defunct process
// still answers signal 0, so the state column is the only proof it has exited.
func processExited(pid int) bool {
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	state := strings.TrimSpace(string(out))
	return err != nil || state == "" || state[0] == 'Z'
}

// TestStartWatchReapsEveryDetachedWatcher: the daemon starts a watcher for each
// job and for each re-arm, and keeps running after the watcher ends. A watcher
// that was started and released but never waited on stays defunct as the
// daemon's child until the daemon exits (hk 7992).
func TestStartWatchReapsEveryDetachedWatcher(t *testing.T) {
	dir := t.TempDir()
	jobs := filepath.Join(dir, "jobs")
	// The stand-in records its pid and exits at once; it is never the test binary (hk 5343).
	script := filepath.Join(dir, "watcher.sh")
	body := "#!/bin/sh\necho $$ > \"$ARBITER_INBOX_ROOT/$2.pid.tmp\"\nmv \"$ARBITER_INBOX_ROOT/$2.pid.tmp\" \"$ARBITER_INBOX_ROOT/$2.pid\"\nexit 0\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	restore := SetWatcherExecutable(func() (string, error) { return script, nil })
	defer restore()
	a := &App{Runner: ExecRunner{}, Jobs: jobs, HerdrSession: "s"}

	self := os.Getpid()
	base, err := zombies.Children(self)
	if err != nil {
		t.Fatal(err)
	}
	const runs = 6
	for i := range runs {
		if err := a.startWatch(fmt.Sprintf("job-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	// Wait for every stand-in to be gone or defunct first, so a count that is
	// still at the baseline cannot be a watcher that has not exited yet.
	for i := range runs {
		pidFile := filepath.Join(jobs, fmt.Sprintf("job-%d.pid", i))
		var pid int
		if !waitFor(10*time.Second, func() bool {
			raw, err := os.ReadFile(pidFile)
			if err != nil {
				return false
			}
			pid, err = strconv.Atoi(strings.TrimSpace(string(raw)))
			return err == nil && processExited(pid)
		}) {
			t.Fatalf("watcher %d did not exit", i)
		}
	}
	var got int
	if !waitFor(10*time.Second, func() bool {
		got, err = zombies.Children(self)
		return err == nil && got <= base
	}) {
		t.Fatalf("defunct children of the daemon = %d (err %v) after %d watchers exited, want %d", got, err, runs, base)
	}
}

func waitFor(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}
