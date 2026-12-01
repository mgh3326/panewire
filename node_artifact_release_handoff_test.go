package panewire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"
)

const releaseHandoffHelperEnv = "PANEWIRE_TEST_RELEASE_HANDOFF"

func TestReleaseSupervisorKeepsInheritedLockAfterDaemonExit(t *testing.T) {
	root := t.TempDir()
	wrapper := filepath.Join(root, "supervisor")
	const script = "#!/bin/sh\nPANEWIRE_TEST_RELEASE_HANDOFF=watcher exec \"$PANEWIRE_TEST_RELEASE_HANDOFF_BINARY\" -test.run='^TestReleaseHandoffChild$'\n"
	if err := os.WriteFile(wrapper, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	launcher := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseHandoffChild$")
	launcher.Env = append(launcher.Environ(), releaseHandoffHelperEnv+"=launcher",
		"PANEWIRE_TEST_RELEASE_HANDOFF_BINARY="+os.Args[0], "PANEWIRE_TEST_RELEASE_HANDOFF_ROOT="+root)
	var pid int
	t.Cleanup(func() {
		if pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGTERM)
		}
	})
	out, launchErr := launcher.CombinedOutput()
	raw, err := os.ReadFile(filepath.Join(root, "supervisor.pid"))
	if err == nil {
		pid, err = strconv.Atoi(string(raw))
	}
	if launchErr != nil || err != nil || pid <= 0 {
		t.Fatalf("supervisor failed to inherit launch state: launcher=%v pid=%d err=%v output=%s", launchErr, pid, err, out)
	}
	path := filepath.Join(root, releaseHostLockFile)
	if _, unlock, err := tryArtifactStoreLock(path); !errors.Is(err, errNodeGitOpBusy) {
		if unlock != nil {
			unlock()
		}
		t.Fatalf("host lock after launcher exit: %v, want busy", err)
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "inherited lock released after supervisor exits", func() bool {
		_, unlock, err := tryArtifactStoreLock(path)
		if err != nil {
			return false
		}
		unlock()
		return true
	})
	pid = 0
}

func TestReleaseHandoffChild(t *testing.T) {
	root, mode := os.Getenv("PANEWIRE_TEST_RELEASE_HANDOFF_ROOT"), os.Getenv(releaseHandoffHelperEnv)
	if mode == "" {
		t.Skip("release handoff helper runs in a child process")
	}
	path := filepath.Join(root, releaseHostLockFile)
	if mode == "launcher" {
		file, release, err := tryArtifactStoreLock(path)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := startReleaseSupervisor(ctx, filepath.Join(root, "supervisor"), file, releaseHandoff{
			Grant: testReleaseActivationPermit("machine-a", "attempt-a"),
		}); err != nil {
			t.Fatal(err)
		}
		return
	}
	file := os.NewFile(3, "release fixture inherited lock")
	defer file.Close()
	info, err := file.Stat()
	want, pathErr := os.Lstat(path)
	if err != nil || pathErr != nil || !os.SameFile(info, want) {
		t.Fatalf("inherited descriptor missing: %v %v", err, pathErr)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	if err := os.WriteFile(filepath.Join(root, "supervisor.pid"), []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
		t.Fatal(err)
	}
	fmt.Println("armed")
	<-ctx.Done()
}
