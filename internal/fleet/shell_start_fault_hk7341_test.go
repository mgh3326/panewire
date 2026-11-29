package fleet

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestShellStartFailedPreTypeReadTypesNothing: a pane read that fails before the
// readiness echo is typed is not an empty screen. Nothing is typed, and the
// launch fails as a shell-start fault that says the read failed (hk 7341).
func TestShellStartFailedPreTypeReadTypesNothing(t *testing.T) {
	sh := &rcShell{}
	a, s, fr := rcShellSpawn(t, sh)
	inner := fr.Do
	fr.Do = func(c Command) Result {
		if strings.HasPrefix(strings.Join(c.Args, " "), "pane read") {
			return Result{Code: 1, Err: "pane gone"}
		}
		return inner(c)
	}
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded though the pre-type read failed")
	}
	if len(sh.typed) != 0 {
		t.Fatalf("typed %q after a failed read, want nothing", sh.typed)
	}
	if !strings.Contains(err.Error(), "SHELL_START_FAULT:") || !strings.Contains(err.Error(), "read failed") {
		t.Fatalf("refusal %q, want SHELL_START_FAULT saying the read failed", err)
	}
	if code := SpawnRefusalCode(err.Error(), exitCode(err)); code != "shell_start_fault" {
		t.Fatalf("classified %q, want shell_start_fault", code)
	}
}

// TestShellStartPromptAfterFirstSampleIsRefusedBeforeTheDeadline: the question
// appears after the readiness echo was typed and after the first sample. The
// loop refuses it on the next sample, after one second of waiting, not at the
// window's deadline; the echo is the only input typed.
func TestShellStartPromptAfterFirstSampleIsRefusedBeforeTheDeadline(t *testing.T) {
	sh := &rcShell{}
	a, s, fr := rcShellSpawn(t, sh)
	sleeps := 0
	base := a.Sleep
	a.Sleep = func(ctx context.Context, d time.Duration) error {
		sleeps++
		return base(ctx, d)
	}
	typed, reads := false, 0
	inner := fr.Do
	fr.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "pane run") {
			typed = true
			return inner(c)
		}
		if typed && strings.HasPrefix(args, "pane read") {
			reads++
			if reads == 1 {
				return Result{Out: "$ \n"}
			}
			return Result{Out: ompUpdatePrompt + "\n"}
		}
		return inner(c)
	}
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded with a start-up prompt on the screen")
	}
	if len(sh.typed) != 1 || !strings.Contains(sh.typed[0], "panewire-ready-") {
		t.Fatalf("typed %q, want the readiness echo only", sh.typed)
	}
	if sleeps != 1 {
		t.Fatalf("slept %d times before the refusal, want 1 (the sample after the first)", sleeps)
	}
	assertShellStartFault(t, err, "[Y/n]")
}

// TestShellStartDeadlineCancelledReadKeepsLastGoodScreen: a read that fails
// after a good sample does not blank the reported tail. The tail is the last
// screen that was read, so the refusal still names the pane's last line.
func TestShellStartDeadlineCancelledReadKeepsLastGoodScreen(t *testing.T) {
	sh := &rcShell{}
	a, s, fr := rcShellSpawn(t, sh)
	const last = "last good pane line"
	sleeps := 0
	a.Sleep = func(context.Context, time.Duration) error {
		sleeps++
		if sleeps == 1 {
			return nil
		}
		return context.DeadlineExceeded
	}
	typed, reads := false, 0
	inner := fr.Do
	fr.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "pane run") {
			typed = true
			return inner(c)
		}
		if typed && strings.HasPrefix(args, "pane read") {
			reads++
			if reads == 1 {
				return Result{Out: "$ \n" + last + "\n"}
			}
			return Result{Code: 1, Err: "context deadline exceeded"}
		}
		return inner(c)
	}
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded through a deadline-cancelled readiness wait")
	}
	if !strings.Contains(err.Error(), "SHELL_START_FAULT:") || !strings.Contains(err.Error(), last) {
		t.Fatalf("refusal %q, want SHELL_START_FAULT naming the last good screen line %q", err, last)
	}
}
