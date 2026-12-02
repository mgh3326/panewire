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

func writeReleaseLockWrapper(t *testing.T, root, role string) {
	t.Helper()
	script := "#!/bin/sh\nexec env " + releaseWorldRoleEnv + "=" + role + " \"$" + releaseWorldBinaryEnv + "\" -test.run='^TestReleaseHandoffChild$'\n"
	if err := os.WriteFile(filepath.Join(root, "supervisor"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
}

func startReleaseLockLauncher(t *testing.T, root, role string) ([]byte, error) {
	t.Helper()
	launcher := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseHandoffChild$")
	launcher.Env = append(launcher.Environ(), releaseWorldRoleEnv+"="+role, releaseWorldRootEnv+"="+root, releaseWorldBinaryEnv+"="+os.Args[0])
	return launcher.CombinedOutput()
}

// The supervisor inherits the host lock as descriptor 3, so the lock outlives
// the daemon that took it and ends only when the supervisor exits.
func TestReleaseSupervisorKeepsInheritedLockAfterDaemonExit(t *testing.T) {
	root := t.TempDir()
	writeReleaseLockWrapper(t, root, "watcher")
	var pid int
	t.Cleanup(func() {
		if pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGTERM)
		}
	})
	out, launchErr := startReleaseLockLauncher(t, root, "launcher")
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

// A daemon that gives up waiting for the acknowledgement does not undo the
// handoff: the supervisor keeps going and its late acknowledgement meets a
// closed pipe on a dedicated descriptor.
func TestReleaseSupervisorSurvivesAbandonedACK(t *testing.T) {
	root := t.TempDir()
	writeReleaseLockWrapper(t, root, "watcher_lost_ack")
	if out, err := startReleaseLockLauncher(t, root, "launcher_lost_ack"); err != nil {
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

// releaseLockChild is the launcher and watcher body for the two tests above.
func releaseLockChild(t *testing.T, role, root string) {
	t.Helper()
	path := filepath.Join(root, releaseHostLockFile)
	if role == "launcher" || role == "launcher_lost_ack" {
		file, release, err := tryArtifactStoreLock(path)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if role == "launcher_lost_ack" {
			cancel()
		}
		err = startReleaseSupervisor(ctx, filepath.Join(root, "supervisor"), file, releaseHandoff{
			Grant: testReleaseActivationPermit("machine-a", "attempt-a"),
		}, nil)
		if role == "launcher_lost_ack" {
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
	file := os.NewFile(releaseHandoffLockFD, "release fixture inherited lock")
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
	if role == "watcher_lost_ack" {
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
