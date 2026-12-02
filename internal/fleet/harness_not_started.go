package fleet

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/textbound"
)

// A launch whose harness never starts in its pane (hk 8054). herdr's agent
// start blocks for its whole start timeout (two minutes) when the shell prints
// "claude: command not found" or "fork failed" instead of running the harness.
// The watch below reads the pane while that start runs, ends the start at the
// first screen that shows the failure, and relaunches once. Nothing was
// delivered in such a pane, so a second launch is safe. Docs: the refusal row
// HARNESS_NOT_STARTED in refusal.go; the hub's own retries are in
// hub_spawn_async.go (nextHostRefusals, spawnRefusalMovesOn).

// harnessNotStartedCode is the text the refusal row matches and the refusal
// code it names (refusal.go).
const harnessNotStartedCode = "HARNESS_NOT_STARTED"

// harnessStartPollInterval is the wall-clock gap between the pane reads of the
// watch. The watch ends the start within about one interval of the failure
// line. Elapsed time stays on the wall clock (AGENTS.md, Tests).
const harnessStartPollInterval = time.Second

// harnessStartRetryPause is the pause before the one relaunch.
const harnessStartRetryPause = 5 * time.Second

// harnessStartAttempts is how many herdr agent start calls one launch makes. A
// second attempt follows only a harness_not_started fault; a third is never made.
const harnessStartAttempts = 2

// harnessNotStartedLineBytes bounds the shell's failure line in the reason.
const harnessNotStartedLineBytes = 200

// harnessNotStartedError is a launch whose harness never started in its pane:
// the shell printed a launch failure and its prompt is back, with no harness
// process in the pane. The pane is the bare shell this launch created, so its
// cleanup may close the tab once the pane is proven (spawn.go).
type harnessNotStartedError struct{ err error }

func (e *harnessNotStartedError) Error() string { return e.err.Error() }
func (e *harnessNotStartedError) Unwrap() error { return e.err }

// shellPromptEnd matches a line that ends like a shell prompt. shellPromptPattern
// (shell_start_fault.go) already excludes the y/n questions.
var shellPromptEnd = regexp.MustCompile(`[%$#>❯]$`)

// shellPromptBack reports whether line is a bare shell prompt.
func shellPromptBack(line string) bool {
	t := strings.TrimSpace(line)
	return t != "" && shellPromptEnd.MatchString(t) && !shellPromptPattern.MatchString(t)
}

// harnessLaunchLine reports whether line shows the launch command typed at the
// prompt: the harness binary as a word, followed by its arguments or the end.
func harnessLaunchLine(line, cmd string) bool {
	return regexp.MustCompile(`(?:^|[\s%$#>❯])` + regexp.QuoteMeta(cmd) + `(?:\s|$)`).MatchString(line)
}

// harnessStartFailureLine reports whether line is one of the shell's own
// failures to start the harness: "<cmd>: command not found" (or zsh's
// "command not found: <cmd>"), "fork failed", "Resource temporarily
// unavailable", or "No such file or directory" naming the harness.
func harnessStartFailureLine(line, cmd string) bool {
	lower := strings.ToLower(line)
	name := regexp.QuoteMeta(strings.ToLower(cmd))
	if strings.Contains(lower, "fork failed") || strings.Contains(lower, "resource temporarily unavailable") {
		return true
	}
	if strings.Contains(lower, "no such file or directory") {
		return strings.Contains(lower, strings.ToLower(cmd))
	}
	return regexp.MustCompile(`(?:^|[\s/])`+name+`: command not found`).MatchString(lower) ||
		regexp.MustCompile(`command not found: `+name+`(?:\s|$)`).MatchString(lower)
}

// harnessNotStartedLine returns the shell's failure line that follows the typed
// launch line, when the screen ends with the shell prompt. A failure line before
// the launch line, or a screen whose last line is not a prompt, is no fault.
// Only the screen is read here; herdr's own process list decides in
// harnessNotStartedNow.
func harnessNotStartedLine(screen, cmd string) (string, bool) {
	if cmd == "" {
		return "", false
	}
	lines := cleanScreen(screen)
	last := len(lines) - 1
	if last < 0 || !shellPromptBack(lines[last]) {
		return "", false
	}
	// The anchor is the last launch line. A failure line can name the command too
	// ("claude: command not found" does), so failure lines never anchor.
	anchor := -1
	for i := 0; i < last; i++ {
		if !harnessStartFailureLine(lines[i], cmd) && harnessLaunchLine(lines[i], cmd) {
			anchor = i
		}
	}
	if anchor < 0 {
		return "", false
	}
	for i := anchor + 1; i < last; i++ {
		if harnessStartFailureLine(lines[i], cmd) {
			return strings.TrimSpace(lines[i]), true
		}
	}
	return "", false
}

// harnessNotStartedNow reads the pane once. It returns the fault when the screen
// shows the shell's failure after the launch line and the pane runs only its
// shell. The process check is what keeps agent output from matching: a started
// harness is a foreground process, whatever its screen quotes.
func (a *App) harnessNotStartedNow(ctx context.Context, pane, cmd string) *harnessNotStartedError {
	screen, err := a.visible(ctx, pane)
	if err != nil {
		return nil
	}
	line, ok := harnessNotStartedLine(screen, cmd)
	if !ok {
		return nil
	}
	p, err := a.pinfo(ctx, pane)
	if err != nil || p.ShellPID == 0 || len(p.Processes) != 1 || p.Processes[0].PID != p.ShellPID {
		return nil
	}
	return &harnessNotStartedError{err: fail(exitConfig, "%s: the harness never started in the pane: the shell printed %q and its prompt is back, with no harness process in the pane; no brief was sent; the pane's screen ends: %s", harnessNotStartedCode, textbound.PrefixWithin(line, harnessNotStartedLineBytes), shellScreenTail(screen))}
}

// watchHarnessStart polls the pane until the start finishes or a fault shows.
// On a fault it cancels the start, so herdr's own timeout is not waited out. It
// reads nothing before the first interval, and nothing once finished is closed,
// so a start that returns at once is never read concurrently.
func (a *App) watchHarnessStart(ctx context.Context, finished <-chan struct{}, cancelStart context.CancelFunc, pane, cmd string) *harnessNotStartedError {
	timer := time.NewTimer(harnessStartPollInterval)
	defer timer.Stop()
	for {
		select {
		case <-finished:
			return nil
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		select {
		case <-finished:
			return nil
		default:
		}
		if fault := a.harnessNotStartedNow(ctx, pane, cmd); fault != nil {
			cancelStart()
			return fault
		}
		timer.Reset(harnessStartPollInterval)
	}
}

// startAgentOnce runs one herdr agent start with the pane watched while it runs.
// A fault is returned with herdr's own answer appended when herdr answered an
// error. A start that failed for any other reason is left to the caller's check.
func (a *App) startAgentOnce(ctx context.Context, cmd, pane string, timeout time.Duration, args []string) (Result, *harnessNotStartedError) {
	startCtx, cancelStart := context.WithCancel(ctx)
	defer cancelStart()
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	result := make(chan Result, 1)
	finished := make(chan struct{})
	go func() {
		result <- a.callWithTimeout(startCtx, timeout, "herdr", args...)
		close(finished)
	}()
	found := make(chan *harnessNotStartedError, 1)
	go func() { found <- a.watchHarnessStart(watchCtx, finished, cancelStart, pane, cmd) }()
	r := <-result
	stopWatch()
	fault := <-found
	if fault == nil && r.Code != 0 {
		// The start failed and the watch saw no fault: read the pane once more
		// before the caller's error is the answer.
		fault = a.harnessNotStartedNow(ctx, pane, cmd)
	}
	if fault != nil && r.Code != 0 && strings.TrimSpace(r.Err) != "" {
		fault = &harnessNotStartedError{err: fmt.Errorf("%w; herdr: %s", fault.err, textbound.PrefixWithin(strings.TrimSpace(r.Err), harnessNotStartedLineBytes))}
	}
	return r, fault
}

// runAgentStart runs herdr agent start for a harness of kind in pane. A
// harness_not_started fault is retried once after a short pause. The second
// fault is returned as it is. Any other herdr answer is returned for the
// caller's check, as before.
func (a *App) runAgentStart(ctx context.Context, kind, pane string, timeout time.Duration, args []string) (Result, error) {
	cmd := executables(kind)[0]
	for attempt := 1; ; attempt++ {
		r, fault := a.startAgentOnce(ctx, cmd, pane, timeout, args)
		if fault == nil {
			return r, nil
		}
		if attempt >= harnessStartAttempts {
			return r, fault
		}
		if e := a.Sleep(ctx, harnessStartRetryPause); e != nil {
			return r, fault
		}
	}
}
