package fleet

import (
	"regexp"
	"strings"

	"github.com/mgh3326/panewire/internal/textbound"
)

// shellStartEnv is passed on tab create so the pane's shell starts without its
// update check. oh-my-zsh sources its update check only when DISABLE_AUTO_UPDATE
// is not true (oh-my-zsh.sh), so the y/n prompt that holds a launch never shows,
// whatever ':omz:update' mode the rc sets. The agent inherits the variable.
// DISABLE_UPDATE_PROMPT is not used: it would turn the prompt into an automatic
// update on the host.
const shellStartEnv = "DISABLE_AUTO_UPDATE=true"

// shellStartScreenTailBytes bounds the screen tail a shell-start fault names. It
// is the error text's contract for this refusal, so the bench reads a short,
// valid UTF-8 excerpt of the pane's last lines.
const shellStartScreenTailBytes = 512

// shellStartTailLines is how many of the pane's last non-empty lines the tail
// is built from before the byte bound applies.
const shellStartTailLines = 6

// shellPromptPattern matches the y/n questions a start-up file asks. A shell
// waiting on one of them reads the next key, so typed input never reaches the
// readiness echo.
var shellPromptPattern = regexp.MustCompile(`(?i)\[y/n\]|\(y/n\)|would you like to update`)

// shellPromptWaiting reports whether the pane's last line is a y/n question.
// cleanScreen drops trailing blank lines, so the last element is the line the
// cursor is on.
func shellPromptWaiting(screen string) bool {
	lines := cleanScreen(screen)
	return len(lines) > 0 && shellPromptPattern.MatchString(lines[len(lines)-1])
}

// shellScreenTail is the end of the pane's screen as one line: its last
// non-empty lines joined with " / ", control bytes blanked, and cut to
// shellStartScreenTailBytes from the end, on a rune boundary.
func shellScreenTail(screen string) string {
	lines := cleanScreen(screen)
	if len(lines) > shellStartTailLines {
		lines = lines[len(lines)-shellStartTailLines:]
	}
	text := strings.Map(func(r rune) rune {
		if r <= 0x1f || (r >= 0x7f && r <= 0x9f) {
			return ' '
		}
		return r
	}, strings.Join(lines, " / "))
	text = strings.TrimSpace(textbound.SuffixWithin(text, shellStartScreenTailBytes))
	if text == "" {
		return "(the pane's screen is blank)"
	}
	return text
}

// shellStartErr is the refusal for a pane whose shell never proved ready. It
// wraps the config ExitError, so the exit status is unchanged, and is typed so a
// launch whose deadline ended the wait is not rewritten as a submit-window
// refusal (launchBudgetSpent). cause is the wait's own error when the readiness
// wait ended by a context, else nil.
type shellStartErr struct {
	err   error
	cause error
}

func (e *shellStartErr) Error() string { return e.err.Error() }
func (e *shellStartErr) Unwrap() error { return e.err }

// shellStartFault names a launch that stopped before the readiness token showed,
// with the pane's screen tail. The text keeps "shell command execution not
// proven" for the cause the readiness check always named, and the
// SHELL_START_FAULT prefix classifies it in spawnRefusals. No brief was sent.
func shellStartFault(screen string) error { return shellStartFaultCaused(screen, nil) }

// shellStartFaultCaused is shellStartFault for a wait a context ended: cause is
// that context's error, which launchBudgetSpent returns unchanged when the node
// budget (not the reserved launch deadline) is what ended the wait.
func shellStartFaultCaused(screen string, cause error) error {
	return &shellStartErr{cause: cause, err: fail(exitConfig, "SHELL_START_FAULT: shell command execution not proven: the pane's shell never printed the readiness echo, so its start-up did not run the command; no brief was sent; the pane's screen ends: %s", shellScreenTail(screen))}
}

// shellStartPromptFault names a y/n prompt seen on the pane before the readiness
// echo was typed. The prompt is left unanswered and nothing is typed into it.
func shellStartPromptFault(screen string) error {
	return &shellStartErr{err: fail(exitConfig, "SHELL_START_FAULT: the pane's shell is waiting on a start-up prompt, so panewire did not type the readiness echo into it and did not answer it; no brief was sent; the pane's screen ends: %s", shellScreenTail(screen))}
}

// shellStartPromptAfterTypeFault names a y/n prompt that appeared once the
// readiness echo was typed. The echo was taken by the prompt, the prompt is left
// unanswered, and the launch is refused on the sample that shows it.
func shellStartPromptAfterTypeFault(screen string) error {
	return &shellStartErr{err: fail(exitConfig, "SHELL_START_FAULT: the pane's shell is waiting on a start-up prompt that appeared after the readiness echo was typed, so panewire did not answer it; no brief was sent; the pane's screen ends: %s", shellScreenTail(screen))}
}

// shellStartReadFault names a pre-type read of the pane that failed. Nothing is
// typed on a screen panewire could not read, and the shell-start classification
// is kept so the refusal is the same kind as the other pre-agent faults. ctxErr
// is the context's error when the context ended the read (nil otherwise), so
// launchBudgetSpent can return the node's own error as it does for the wait.
func shellStartReadFault(readErr, ctxErr error) error {
	return &shellStartErr{cause: ctxErr, err: fail(exitConfig, "SHELL_START_FAULT: panewire could not read the pane's screen before the readiness echo, so it did not type the echo and did not check for a start-up prompt; no brief was sent; the read failed: %v", readErr)}
}
