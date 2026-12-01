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

	"golang.org/x/sys/unix"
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
	if mode == "launcher" || mode == "launcher_lost_ack" {
		file, release, err := tryArtifactStoreLock(path)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if mode == "launcher_lost_ack" {
			cancel()
		}
		err = startReleaseSupervisor(ctx, filepath.Join(root, "supervisor"), file, releaseHandoff{
			Grant: testReleaseActivationPermit("machine-a", "attempt-a"),
		})
		if mode == "launcher_lost_ack" {
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handoff after cancellation: %v", err)
			}
			if err := os.WriteFile(filepath.Join(root, "parent-returned"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		} else if err != nil {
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
	var ackOutput io.Writer = os.Stdout
	flags, err := unix.FcntlInt(releaseHandoffAckFD, unix.F_GETFD, 0)
	dedicated := err == nil && flags&unix.FD_CLOEXEC == 0
	if dedicated {
		ack := os.NewFile(releaseHandoffAckFD, "release fixture ack")
		defer ack.Close()
		ackOutput = ack
	}
	if mode == "watcher_lost_ack" {
		eventually(t, 3*time.Second, "launcher to close the ACK reader", func() bool {
			_, err := os.Stat(filepath.Join(root, "parent-returned"))
			return err == nil
		})
		_, err := fmt.Fprintln(ackOutput, "armed")
		result := fmt.Sprintf("dedicated=%t broken_pipe=%t", dedicated, errors.Is(err, syscall.EPIPE))
		if err := os.WriteFile(filepath.Join(root, "supervision-continued"), []byte(result), 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	if err := os.WriteFile(filepath.Join(root, "supervisor.pid"), []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
		t.Fatal(err)
	}
	_, _ = fmt.Fprintln(ackOutput, "armed")
	<-ctx.Done()
}

func TestReleaseSupervisorSurvivesAbandonedACK(t *testing.T) {
	root := t.TempDir()
	const script = "#!/bin/sh\nPANEWIRE_TEST_RELEASE_HANDOFF=watcher_lost_ack exec \"$PANEWIRE_TEST_RELEASE_HANDOFF_BINARY\" -test.run='^TestReleaseHandoffChild$'\n"
	if err := os.WriteFile(filepath.Join(root, "supervisor"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	launcher := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseHandoffChild$")
	launcher.Env = append(launcher.Environ(), releaseHandoffHelperEnv+"=launcher_lost_ack",
		"PANEWIRE_TEST_RELEASE_HANDOFF_BINARY="+os.Args[0], "PANEWIRE_TEST_RELEASE_HANDOFF_ROOT="+root)
	if out, err := launcher.CombinedOutput(); err != nil {
		t.Fatalf("canceled launcher failed: %v %s", err, out)
	}
	eventually(t, 4*time.Second, "supervisor to continue after the ACK reader closed", func() bool {
		raw, err := os.ReadFile(filepath.Join(root, "supervision-continued"))
		return err == nil && len(raw) != 0
	})
	if raw, err := os.ReadFile(filepath.Join(root, "supervision-continued")); err != nil || string(raw) != "dedicated=true broken_pipe=true" {
		t.Fatalf("lost ACK did not use a dedicated broken pipe: %q %v", raw, err)
	}
}
