package fleet

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// unstartedRig turns cmdFixture's pane into one whose shell never proves ready,
// so the launch fails before any harness starts. The pane, tab and agent lists
// answer in herdr 0.9.5's shape for a bare shell: the pane row carries no label,
// and the create's label sits on the tab row. change names the state of the
// pane and tab the create made; "" keeps them as created.
func unstartedRig(t *testing.T, change string) (*App, Spawn, *fakeRunner) {
	t.Helper()
	a, s, f, _ := cmdFixture(t)
	label, cwd := s.Label, s.CWD
	agents := `{"result":{"agents":[]}}`
	paneTab, paneCWD := "w:t1", cwd
	tabLabel := label
	panes := ""
	switch change {
	case "other label":
		tabLabel = "someone-else"
	case "moved cwd":
		paneCWD = "/elsewhere"
	case "moved tab":
		paneTab = "w:t9"
	case "pane gone":
		panes = `{"result":{"panes":[]}}`
	case "agent running":
		agents = fmt.Sprintf(`{"result":{"agents":[{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent":"cmd","agent_status":"working","cwd":%q,"state_change_seq":1}]}}`, label, cwd)
	}
	if panes == "" {
		panes = fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w:p1","tab_id":%q,"agent":null,"agent_status":"unknown","cwd":%q}]}}`, paneTab, paneCWD)
	}
	tabs := fmt.Sprintf(`{"result":{"tabs":[{"tab_id":"w:t1","label":%q}]}}`, tabLabel)
	if change == "tab gone" {
		tabs = `{"result":{"tabs":[]}}`
	}
	original := f.Do
	f.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "pane read"):
			// The shell never echoes the readiness nonce.
			return Result{Out: "unrelated output\n"}
		case args == "agent list":
			return Result{Out: agents}
		case args == "pane list":
			return Result{Out: panes}
		case args == "tab list":
			return Result{Out: tabs}
		}
		return original(c)
	}
	return a, s, f
}

// A launch that fails before its harness starts closes the tab it created by
// the id the create returned, releases its pool and claim, and is retryable.
func TestSpawnClosesTabWhenShellNeverReadyBeforeAgentStart(t *testing.T) {
	a, s, f := unstartedRig(t, "")
	if e := a.Spawn(t.Context(), s); e == nil || !strings.Contains(errText(e), "shell command execution not proven") {
		t.Fatalf("err=%v", e)
	}
	calls := callsOf(f)
	if !slices.Contains(calls, "tab close w:t1") {
		t.Fatalf("the tab this attempt created was not closed: %v", calls)
	}
	for _, c := range calls {
		if strings.HasPrefix(c, "agent start") || strings.HasPrefix(c, "pane send-text") {
			t.Fatalf("harness or brief started before the shell was ready: %q", c)
		}
	}
	kinds := eventKindsOf(t, a, s.Job)
	if !slices.Contains(kinds, "job.spawn_retryable") || slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.cleanup_refused") {
		t.Fatalf("closed tab should leave a retryable attempt: %v", kinds)
	}
	pools, err := a.ledger().QuotaPools(t.Context(), s.Job)
	if err != nil || len(pools) != 0 {
		t.Fatalf("quota pool not released: %v %v", pools, err)
	}
	view, err := a.ledger().JobGet(t.Context(), s.Job)
	if err != nil || view.State == "leased" || view.State == "claimed" {
		t.Fatalf("claim still holds the job: state=%q err=%v", view.State, err)
	}
}

// When the pane id no longer names the shell the launch created, the attempt
// keeps the pane, its pool and its claim, and records the refusal.
func TestSpawnKeepsUnstartedPaneWhenItIsNotProvablyOwn(t *testing.T) {
	for _, change := range []string{"other label", "moved cwd", "moved tab", "pane gone", "tab gone", "agent running"} {
		t.Run(change, func(t *testing.T) {
			a, s, f := unstartedRig(t, change)
			if e := a.Spawn(t.Context(), s); e == nil {
				t.Fatal("expected the launch to fail")
			}
			calls := callsOf(f)
			if slices.Contains(calls, "tab close w:t1") || slices.Contains(calls, "pane close w:p1") {
				t.Fatalf("a pane the attempt did not provably create was closed: %v", calls)
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.cleanup_refused") || !slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("refusal should keep the attempt unretryable: %v", kinds)
			}
			pools, err := a.ledger().QuotaPools(t.Context(), s.Job)
			if err != nil || len(pools) != 1 {
				t.Fatalf("quota pool should stay held: %v %v", pools, err)
			}
		})
	}
}
