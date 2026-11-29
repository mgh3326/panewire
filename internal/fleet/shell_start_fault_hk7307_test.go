package fleet

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// ompUpdatePrompt is the oh-my-zsh question that held a launch on m1 (hk 7274).
const ompUpdatePrompt = "[oh-my-zsh] Would you like to update? [Y/n] "

// rcShell models a pane's zsh for these tests. asks: the rc runs oh-my-zsh's
// update check, which asks [Y/n] and reads one key. gatedByEnv: the check
// honours DISABLE_AUTO_UPDATE from the pane's environment (oh-my-zsh.sh); when
// false the rc resets the variable, and the question shows whatever the env is.
// lateAsk: the question appears only after the first typed line, which the read
// takes. The fields after the config are the runtime state.
type rcShell struct {
	asks, gatedByEnv, lateAsk bool

	holding bool     // the question is on the screen; a typed line goes to its read
	raised  bool     // the late question has been shown
	started bool     // the agent has started, so reads belong to the agent
	echoed  string   // the readiness echo, once it printed
	typed   []string // every line typed into the pane after tab create
}

func (sh *rcShell) screen() string {
	switch {
	case sh.holding:
		return "$ \n" + ompUpdatePrompt + "\n"
	case sh.echoed != "":
		return "$ \n" + sh.echoed + "\n"
	}
	return "$ \n"
}

// rcShellSpawn is the omp fixture with the pane's shell modelled by sh and a
// fake clock, so a token that never prints ends at the readiness deadline.
func rcShellSpawn(t *testing.T, sh *rcShell) (*App, Spawn, *fakeRunner) {
	t.Helper()
	a, s, fr := ompSpawnFixture(t)
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	a.Now = func() time.Time { return clock }
	a.Sleep = func(_ context.Context, d time.Duration) error {
		clock = clock.Add(d)
		return nil
	}
	base := fr.Do
	fr.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "tab create"):
			envSet := slices.Contains(c.Args, shellStartEnv)
			sh.holding = sh.asks && !sh.lateAsk && !(sh.gatedByEnv && envSet)
		case sh.started:
			// The agent's own reads and commands go to the fixture.
		case strings.HasPrefix(args, "agent start"):
			sh.started = true
		case strings.HasPrefix(args, "pane run"):
			line := c.Args[len(c.Args)-1]
			sh.typed = append(sh.typed, line)
			switch {
			case sh.holding:
				// The question's read takes the line: no echo, the question stays.
				sh.holding = false
			case sh.lateAsk && sh.asks && !sh.raised:
				sh.raised = true
				sh.holding = true
			default:
				sh.echoed = line
			}
			return Result{}
		case strings.HasPrefix(args, "pane read"):
			return Result{Out: sh.screen()}
		}
		return base(c)
	}
	return a, s, fr
}

// TestShellStartEnvReachesTheShellWhenRCAsks is the success path with the
// prompt in the rc: the variable on tab create keeps the question off the
// screen, the readiness echo runs, and nothing is answered.
func TestShellStartEnvReachesTheShellWhenRCAsks(t *testing.T) {
	sh := &rcShell{asks: true, gatedByEnv: true}
	a, s, fr := rcShellSpawn(t, sh)
	if err := a.Spawn(context.Background(), s); err != nil {
		t.Fatalf("Spawn with the update check gated by the env: %v", err)
	}
	if len(sh.typed) != 1 || !strings.Contains(sh.typed[0], "panewire-ready-") {
		t.Fatalf("typed into the pane %q, want the readiness echo only", sh.typed)
	}
	var sawEnv bool
	for _, c := range fr.Calls {
		if strings.HasPrefix(strings.Join(c.Args, " "), "tab create") && slices.Contains(c.Args, "--env") && slices.Contains(c.Args, shellStartEnv) {
			sawEnv = true
		}
	}
	if !sawEnv {
		t.Fatalf("tab create carried no --env %s", shellStartEnv)
	}
}

// TestShellStartPlainShellIsUnchanged is the success path with no rc prompt.
func TestShellStartPlainShellIsUnchanged(t *testing.T) {
	sh := &rcShell{}
	a, s, _ := rcShellSpawn(t, sh)
	if err := a.Spawn(context.Background(), s); err != nil {
		t.Fatalf("Spawn with no rc prompt: %v", err)
	}
	if len(sh.typed) != 1 {
		t.Fatalf("typed %q, want the readiness echo only", sh.typed)
	}
}

// TestShellStartPromptOnScreenIsRefusedBeforeTyping covers an rc that resets
// the variable: the question is already on the screen, so panewire types
// nothing into it, answers nothing, and classifies the refusal as a shell-start
// fault that names the screen.
func TestShellStartPromptOnScreenIsRefusedBeforeTyping(t *testing.T) {
	sh := &rcShell{asks: true}
	a, s, _ := rcShellSpawn(t, sh)
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded with a start-up prompt on the screen")
	}
	if len(sh.typed) != 0 {
		t.Fatalf("typed %q into a pane showing a y/n prompt, want nothing", sh.typed)
	}
	assertShellStartFault(t, err, "[Y/n]")
}

// TestShellStartPromptAfterTypeFailsWithScreenTail covers the case the pre-type
// check cannot see: the question shows only once the echo is typed, the read
// takes the echo, and the token never prints. The first sample after the echo
// refuses the launch as a shell-start fault whose tail names the question
// (hk 7341: the readiness loop checks for the question on every sample).
func TestShellStartPromptAfterTypeFailsWithScreenTail(t *testing.T) {
	sh := &rcShell{asks: true, lateAsk: true}
	a, s, _ := rcShellSpawn(t, sh)
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded though the readiness echo was swallowed")
	}
	if len(sh.typed) != 1 || !strings.Contains(sh.typed[0], "panewire-ready-") {
		t.Fatalf("typed %q, want the readiness echo only, never an answer", sh.typed)
	}
	assertShellStartFault(t, err, "[Y/n]")
}

// assertShellStartFault checks the refusal's text and its spawn classification:
// the shell-start code, the screen tail, and no submit-window wording.
func assertShellStartFault(t *testing.T, err error, tail string) {
	t.Helper()
	text := err.Error()
	if !strings.Contains(text, "SHELL_START_FAULT:") || !strings.Contains(text, tail) {
		t.Fatalf("refusal %q, want SHELL_START_FAULT naming the screen tail %q", text, tail)
	}
	if strings.Contains(text, "SUBMIT_WINDOW") {
		t.Fatalf("refusal %q is worded as a submit window", text)
	}
	if code := SpawnRefusalCode(text, exitCode(err)); code != "shell_start_fault" {
		t.Fatalf("classified %q, want shell_start_fault", code)
	}
	if exitCode(err) != exitConfig {
		t.Fatalf("exit %d, want exitConfig %d", exitCode(err), exitConfig)
	}
}

// TestShellStartFaultKeepsItsClassificationWhenLaunchDeadlineEndsIt: a launch
// whose deadline passed while the readiness token was still missing is a
// shell-start fault, not a spent submit window.
func TestShellStartFaultKeepsItsClassificationWhenLaunchDeadlineEndsIt(t *testing.T) {
	a := &App{}
	launch, cancelLaunch := context.WithCancel(context.Background())
	cancelLaunch()
	err := a.launchBudgetSpent(launch, context.Background(), shellStartFaultCaused("$ \n", context.DeadlineExceeded))
	if got := SpawnRefusalCode(err.Error(), exitCode(err)); got != "shell_start_fault" {
		t.Fatalf("classified %q for %q, want shell_start_fault", got, err)
	}
	if strings.Contains(err.Error(), "SUBMIT_WINDOW_UNAVAILABLE") {
		t.Fatalf("shell-start fault rewritten as a submit window: %q", err)
	}
}

// TestShellStartCancelIsNotAShellFault: an operator cancel that lands while the
// readiness wait sleeps is the cancellation, not a shell that never started.
// Before this fix the wait's sleep error was replaced by SHELL_START_FAULT.
func TestShellStartCancelIsNotAShellFault(t *testing.T) {
	// The echo never prints and no question shows, so the wait reaches its sleep,
	// which is the cancel under test. (hk 7341: a question on a sample is refused
	// before any sleep, so the old fixture no longer reaches this sleep.)
	sh := &rcShell{}
	a, s, fr := rcShellSpawn(t, sh)
	inner := fr.Do
	fr.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "pane read") && len(sh.typed) > 0 {
			return Result{Out: "$ \n"}
		}
		return inner(c)
	}
	a.Sleep = func(context.Context, time.Duration) error { return context.Canceled }
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("Spawn succeeded through a canceled readiness wait")
	}
	if strings.Contains(err.Error(), "SHELL_START_FAULT") {
		t.Fatalf("cancel reported as a shell-start fault: %q", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel not returned as context.Canceled: %v", err)
	}
}

// TestShellStartNodeDeadlineKeepsTheNodeError: the readiness wait can end with
// the node's own deadline, because the launch context inherits it. Only the
// reserved launch deadline (node still live) is a shell-start fault; a node
// budget that ran out keeps its own error, as it did before this change.
func TestShellStartNodeDeadlineKeepsTheNodeError(t *testing.T) {
	a := &App{}
	node, cancelNode := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelNode()
	launch, cancelLaunch := context.WithCancel(node)
	cancelLaunch()
	err := a.launchBudgetSpent(launch, node, shellStartFaultCaused("$ \n", context.DeadlineExceeded))
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "SHELL_START_FAULT") {
		t.Fatalf("node deadline during the readiness wait reported as %q, want the node's own deadline error", err)
	}
}

// TestShellStartFaultTailIsBoundedAndOneLine pins the screen tail's contract:
// one line, control bytes blanked, valid UTF-8 cut from the end within the bound.
func TestShellStartFaultTailIsBoundedAndOneLine(t *testing.T) {
	long := strings.Repeat("가나다 brief trust\x1b[0m\t", 400) + "\n" + ompUpdatePrompt
	tail := shellScreenTail(long)
	if len(tail) > shellStartScreenTailBytes {
		t.Fatalf("tail is %d bytes, bound %d", len(tail), shellStartScreenTailBytes)
	}
	if !utf8.ValidString(tail) || strings.ContainsAny(tail, "\n\t\x1b") {
		t.Fatalf("tail %q is not one clean line", tail)
	}
	if !strings.HasSuffix(tail, "[Y/n]") {
		t.Fatalf("tail %q does not end with the last screen line", tail)
	}
	if got := shellScreenTail("\n\n"); got != "(the pane's screen is blank)" {
		t.Fatalf("blank screen tail %q", got)
	}
}

// TestShellPromptWaitingReadsOnlyTheLastLine: a question above the shell's
// prompt line is history, not a question the shell is waiting on.
func TestShellPromptWaitingReadsOnlyTheLastLine(t *testing.T) {
	for _, tc := range []struct {
		screen string
		want   bool
	}{
		{ompUpdatePrompt + "\n", true},
		{"[oh-my-zsh] Would you like to update? [Y/n] n\n$ \n", false},
		{"Continue? (y/n) ", true},
		{"$ \n", false},
		{"", false},
	} {
		if got := shellPromptWaiting(tc.screen); got != tc.want {
			t.Errorf("shellPromptWaiting(%q) = %v, want %v", tc.screen, got, tc.want)
		}
	}
}
