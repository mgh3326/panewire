package fleet

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The two failed launches of hk 8051 (desktop) and the mac-dev fork failure
// (evidence/2026-12-02/pw-8054-macdev-fork-failed-screen), with the home path
// replaced. The desktop screen is the one findings/2026-12-02/worker-start-failure-desktop
// describes: the launch line, "claude: command not found", then the prompt. Its
// prompt text is reconstructed.
const harnessDesktopScreen = "worker-checkout % claude --model claude-sonnet-5-5 --dangerously-skip-permissions --effort high --name job-a\nclaude: command not found\nworker-checkout %"

const harnessMacDevScreen = `/opt/homebrew/bin/brew: fork: Resource temporarily unavailable
/opt/homebrew/Library/Homebrew/cmd/shellenv.sh: fork: Resource temporarily unavailable
compdef:95: fork failed: resource temporarily unavailable
/Users/example/.zshrc:152: fork failed: resource temporarily unavailable
mwr-23-52fcbd5p1t3lzhge-checkout % echo panewire-ready-11267626259c77adbc457300
panewire-ready-11267626259c77adbc457300
mwr-23-52fcbd5p1t3lzhge-checkout % claude --model claude-sonnet-5-5 --dangerously-skip-permissions --effort high --name
 mwr-23-52fcbd5p1t3lzhge
zsh: fork failed: resource temporarily unavailable
mwr-23-52fcbd5p1t3lzhge-checkout %`

// harnessStartRig is claudeSpawnFixture whose first failStarts herdr agent start
// calls never start the harness. Each one blocks until the watch ends it, while
// the pane shows screen; then herdr answers as it does at its timeout. Later
// starts go to the fixture, which starts the harness. The counters are atomic:
// the watch reads from its own goroutine while the start is in flight.
type harnessStartRig struct {
	fake       *fakeRunner
	screen     string
	failStarts int32
	starts     atomic.Int32
	failing    atomic.Bool
	// paneList, tabList and agentList, when set, answer the reads a failed
	// launch's cleanup makes, so the test names the identity the cleanup proves.
	paneList, tabList, agentList string
}

func (r *harnessStartRig) Run(ctx context.Context, c Command) Result {
	args := strings.Join(c.Args, " ")
	switch {
	case strings.HasPrefix(args, "agent start"):
		if r.starts.Add(1) > r.failStarts {
			return r.fake.Run(ctx, c)
		}
		r.fake.mu.Lock()
		r.fake.Calls = append(r.fake.Calls, c)
		r.fake.mu.Unlock()
		r.failing.Store(true)
		select {
		case <-ctx.Done():
		case <-time.After(time.Minute):
			// The watch never ended this start: the test's assertions fail on the
			// attempt count and the error, not on this guard.
		}
		r.failing.Store(false)
		return Result{Code: 1, Err: "timed out waiting for agent startup"}
	case r.failing.Load() && strings.HasPrefix(args, "pane read"):
		return Result{Out: r.screen}
	case r.paneList != "" && args == "pane list":
		return Result{Out: r.paneList}
	case r.tabList != "" && args == "tab list":
		return Result{Out: r.tabList}
	case r.agentList != "" && args == "agent list":
		return Result{Out: r.agentList}
	}
	return r.fake.Run(ctx, c)
}

// harnessRig is a claude launch in a fixture whose first failStarts agent starts
// never start the harness. The pane and tab reads name the pane the create made
// (w:p1 in w:t1, labelled with the spawn's label, in its cwd); a test that needs
// the agent rows of a failed launch sets rig.agentList with agentListOf.
func harnessRig(t *testing.T, screen string, failStarts int32) (*App, Spawn, *fakeRunner, *harnessStartRig) {
	t.Helper()
	a, s, fr := claudeSpawnFixture(t)
	rig := &harnessStartRig{fake: fr, screen: screen, failStarts: failStarts}
	rig.paneList = fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w:p1","tab_id":"w:t1","agent":null,"agent_status":"unknown","cwd":%q}]}}`, s.CWD)
	rig.tabList = fmt.Sprintf(`{"result":{"tabs":[{"tab_id":"w:t1","label":%q}]}}`, s.Label)
	a.Runner = rig
	return a, s, fr, rig
}

// agentListOf is the agent list answer for one agent row (or none, when row is
// ""); CWD in the row stands for cwd.
func agentListOf(row, cwd string) string {
	return `{"result":{"agents":[` + strings.ReplaceAll(row, "CWD", cwd) + `]}}`
}

// callCount counts the recorded calls whose joined arguments start with prefix.
func callCount(calls []string, prefix string) int {
	n := 0
	for _, c := range calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

// A shell's launch failure, with its prompt back, is the harness never starting.
func TestHarnessNotStartedLineClassifiesTheRealScreens(t *testing.T) {
	line, ok := harnessNotStartedLine(harnessDesktopScreen, "claude")
	if !ok || line != "claude: command not found" {
		t.Fatalf("desktop screen: ok=%v line=%q", ok, line)
	}
	line, ok = harnessNotStartedLine(harnessMacDevScreen, "claude")
	if !ok || line != "zsh: fork failed: resource temporarily unavailable" {
		t.Fatalf("mac-dev screen: ok=%v line=%q", ok, line)
	}
}

// Text that is not a launch failure after the typed launch line is no fault:
// a failure before any launch line, a screen whose last line is not the prompt,
// and a failure line followed by an agent's own composer.
func TestHarnessNotStartedLineIgnoresNonLaunchText(t *testing.T) {
	for name, screen := range map[string]string{
		"quoted before any launch line": "worker-checkout % echo 'claude: command not found'\nclaude: command not found\nworker-checkout % echo done\nworker-checkout %",
		"prompt not back yet":           "worker-checkout % claude --model claude-sonnet-5-5 --name job-a\nclaude: command not found",
		"agent composer is last":        "worker-checkout % claude --model claude-sonnet-5-5 --name job-a\nclaude: command not found\n│ > │",
	} {
		if line, ok := harnessNotStartedLine(screen, "claude"); ok {
			t.Fatalf("%s: classified as a fault on %q", name, line)
		}
	}
}

// The process check is what keeps an agent's own output from matching. The
// same screen is a fault only while the pane runs nothing but its shell.
func TestHarnessNotStartedNowNeedsOnlyTheShellInThePane(t *testing.T) {
	for name, tc := range map[string]struct {
		info  string
		fault bool
	}{
		"shell only":      {`{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":1,"argv0":"zsh"}]}}`, true},
		"agent running":   {`{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":2,"argv0":"claude"}]}}`, false},
		"no process list": {`{"process_info":{"shell_pid":0,"foreground_processes":[]}}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			a := testApp(t)
			a.Runner = &fakeRunner{Do: func(c Command) Result {
				switch strings.Join(c.Args, " ") {
				case "pane read w:p1 --source visible --lines 80":
					return Result{Out: harnessDesktopScreen}
				case "pane process-info --pane w:p1":
					return Result{Out: tc.info}
				}
				return Result{}
			}}
			got := a.harnessNotStartedNow(t.Context(), "w:p1", "claude") != nil
			if got != tc.fault {
				t.Fatalf("fault=%v, want %v", got, tc.fault)
			}
		})
	}
}

// A desktop launch that never starts ends at once and the one relaunch starts
// the harness: the brief is delivered once, and the watch, not herdr's two-minute
// timeout, ended the first attempt.
func TestLandingFailsFastOnDesktopScreenAndRelaunchesOnce(t *testing.T) {
	a, s, fr, rig := harnessRig(t, harnessDesktopScreen, 1)
	began := time.Now()
	if err := a.Spawn(context.Background(), s); err != nil {
		t.Fatalf("the relaunch should start the harness: %v", err)
	}
	if elapsed := time.Since(began); elapsed > 10*time.Second {
		t.Fatalf("landing took %s, want about the watch's first poll", elapsed)
	}
	if n := rig.starts.Load(); n != 2 {
		t.Fatalf("agent starts = %d, want 2", n)
	}
	if n := callCount(callsOf(fr), "agent prompt"); n != 1 {
		t.Fatalf("brief sent %d times, want once", n)
	}
}

// A mac-dev fork failure that both attempts hit ends the spawn with the reason:
// the classification, the failing line and the screen's last lines. Exactly two
// launches are made, nothing is sent, and the pane is closed without a hold.
func TestLandingRetriesForkFailureOnceThenFailsWithScreenTail(t *testing.T) {
	a, s, fr, rig := harnessRig(t, harnessMacDevScreen, 3)
	rig.agentList = agentListOf("", s.CWD)
	err := a.Spawn(context.Background(), s)
	if err == nil {
		t.Fatal("both launches failed, the spawn must fail")
	}
	for _, want := range []string{harnessNotStartedCode, "zsh: fork failed: resource temporarily unavailable", "mwr-23-52fcbd5p1t3lzhge-checkout %"} {
		if !strings.Contains(errText(err), want) {
			t.Fatalf("reason lacks %q: %v", want, err)
		}
	}
	if n := rig.starts.Load(); n != 2 {
		t.Fatalf("agent starts = %d, want exactly 2", n)
	}
	calls := callsOf(fr)
	if callCount(calls, "agent prompt") != 0 {
		t.Fatalf("a brief was sent to a pane whose harness never started: %v", calls)
	}
	if !slices.Contains(calls, "tab close w:t1") {
		t.Fatalf("the tab this attempt created was not closed: %v", calls)
	}
	kinds := eventKindsOf(t, a, s.Job)
	if slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.cleanup_refused") {
		t.Fatalf("a shell that never started the harness must not be held: %v", kinds)
	}
}

// Cleanup closes a harness_not_started pane without the hold whenever the pane
// is provably this launch's: no agent row, or only a half-made row named after
// this job (hk 7409).
func TestSpawnClosesTabWhenHarnessNeverStartedAndProvablyOwn(t *testing.T) {
	for name, row := range map[string]string{
		"no agent row":       "",
		"own idle half-made": `{"pane_id":"w:p1","tab_id":"w:t1","name":"worker-a","agent_status":"idle","cwd":"CWD","state_change_seq":1}`,
		"own unknown row":    `{"pane_id":"w:p1","tab_id":"w:t1","name":"worker-a","agent_status":"unknown","cwd":"CWD"}`,
	} {
		t.Run(name, func(t *testing.T) {
			a, s, fr, rig := harnessRig(t, harnessDesktopScreen, 2)
			rig.agentList = agentListOf(row, s.CWD)
			err := a.Spawn(context.Background(), s)
			if err == nil || !strings.Contains(errText(err), harnessNotStartedCode) {
				t.Fatalf("err=%v", err)
			}
			calls := callsOf(fr)
			if !slices.Contains(calls, "tab close w:t1") {
				t.Fatalf("the tab this attempt created was not closed: %v", calls)
			}
			kinds := eventKindsOf(t, a, s.Job)
			if slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.cleanup_refused") {
				t.Fatalf("provably-owned pane should not be held: %v", kinds)
			}
		})
	}
}

// Any other unconfirmed pane keeps the hold: another job's row, a working row,
// a pane that moved tabs or changed cwd. The pane is kept and named.
func TestSpawnKeepsHarnessNotStartedPaneWhenNotProvablyOwn(t *testing.T) {
	cases := map[string]string{
		"other row":   `{"pane_id":"w:p1","tab_id":"w:t1","name":"someone-else","agent_status":"idle","cwd":"CWD","state_change_seq":1}`,
		"working row": `{"pane_id":"w:p1","tab_id":"w:t1","name":"worker-a","agent_status":"working","cwd":"CWD","state_change_seq":1}`,
	}
	for name, row := range cases {
		t.Run(name, func(t *testing.T) {
			a, s, fr, rig := harnessRig(t, harnessDesktopScreen, 2)
			rig.agentList = agentListOf(row, s.CWD)
			err := a.Spawn(context.Background(), s)
			if err == nil || !strings.Contains(errText(err), "pane w:p1 was kept open") {
				t.Fatalf("err=%v", err)
			}
			if slices.Contains(callsOf(fr), "tab close w:t1") {
				t.Fatalf("a pane the attempt did not provably create was closed: %v", callsOf(fr))
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.cleanup_pending") {
				t.Fatalf("an unconfirmed pane must keep the hold: %v", kinds)
			}
		})
	}
}

// The refusal names the harness_not_started class even when the screen tail
// quotes words that broader rows claim ("brief", "workspace").
func TestRefusalNamesHarnessNotStartedAheadOfBroadRows(t *testing.T) {
	text := "spawn failed: HARNESS_NOT_STARTED: the harness never started in the pane: the shell printed \"claude: command not found\"; no brief was sent; the pane's screen ends: workspace brief trust"
	if got := SpawnRefusalCode(text, exitConfig); got != "harness_not_started" {
		t.Fatalf("code = %q, want harness_not_started", got)
	}
}
