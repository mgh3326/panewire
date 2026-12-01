package panewire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"time"
)

const artifactHookSupervisorCommand = "--internal-artifact-hook-supervisor"

func (a *nodeArtifact) postInstall(ctx context.Context, output string) int {
	dir := a.directory()
	env := append(os.Environ(), "PANEWIRE_ARTIFACT_DIR="+dir, "PANEWIRE_ARTIFACT_OUTPUT_DIR="+output)
	if a.hookLock == nil {
		return runArtifactHook(ctx, a.spec.Timeout, dir, env, a.spec.PostInstall)
	}
	binary, err := os.Executable()
	if err != nil {
		return -1
	}
	cmd := exec.CommandContext(ctx, binary, artifactHookSupervisorCommand, a.spec.Timeout.String(), a.spec.PostInstall)
	cmd.Dir, cmd.Env = dir, env
	cmd.ExtraFiles = []*os.File{a.hookLock}
	nodeSetProcessGroup(cmd)
	// A normal shutdown asks the supervisor to stop and reap the hook
	// before it releases the lock. A dead node is covered by its own timer.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	result, err := cmd.Output()
	if err != nil {
		return -1
	}
	rc, err := strconv.Atoi(strings.TrimSpace(string(result)))
	if err != nil {
		return -1
	}
	return rc
}

// The special entry point keeps the inherited store lock until the foreground
// hook exits. It also runs when the daemon that launched it no longer exists.
func artifactHookSupervisor(args []string, result io.Writer) (int, bool) {
	if rc, handled := runReleaseSupervisorCLI(args, os.Stdin, result); handled {
		return rc, true
	}
	if len(args) == 0 || args[0] != artifactHookSupervisorCommand {
		return 0, false
	}
	if len(args) != 3 || !prepareArtifactHookLock() {
		return ExitUsage, true
	}
	timeout, err := time.ParseDuration(args[1])
	if err != nil || timeout <= 0 {
		return ExitUsage, true
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	// Hook stdout and stderr are discarded by runArtifactHook. Only its
	// exit status, including -1 on timeout, goes to the node.
	rc := runArtifactHook(ctx, timeout, "", nil, args[2])
	if _, err := fmt.Fprintln(result, rc); err != nil {
		return ExitUsage, true
	}
	return ExitOK, true
}

func runArtifactHook(ctx context.Context, timeout time.Duration, dir string, env []string, script string) int {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", script)
	cmd.Dir, cmd.Env = dir, env
	nodeSetProcessGroup(cmd)
	if err := cmd.Run(); err != nil {
		var failure *exec.ExitError
		if errors.As(err, &failure) && ctx.Err() == nil {
			return failure.ExitCode()
		}
		return -1
	}
	return 0
}
