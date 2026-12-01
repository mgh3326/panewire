package fleet

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// cutMargin is how long the launch has after the spawn's earlier steps: the
// launch cutoff falls this long after the start begins. The steps before the
// start are in-memory fakes and take milliseconds; the margin only has to clear
// them under load.
const cutMargin = time.Second

// agentStartCutRunner makes herdr agent start the launch cutoff's victim: the
// start blocks until its context ends, which is the launch cutoff, and then
// fails the way herdr does when it is killed. The wait is that signal, not a
// sleep.
type agentStartCutRunner struct {
	f   *fakeRunner
	cut *bool
}

func (r agentStartCutRunner) Run(ctx context.Context, c Command) Result {
	if !strings.HasPrefix(strings.Join(c.Args, " "), "agent start") {
		return r.f.Run(ctx, c)
	}
	r.f.mu.Lock()
	r.f.Calls = append(r.f.Calls, c)
	r.f.mu.Unlock()
	*r.cut = true
	<-ctx.Done()
	return Result{Code: 1, Err: "signal: killed"}
}

// agentStartCutRig is a launch whose herdr agent start is killed at the launch
// cutoff. The pane and tab the create made are in place; once the start has
// been called, herdr shows the state change names: "" leaves no agent row (the
// start was killed before it registered one), otherwise one row for this job
// or the pane or tab changes.
func agentStartCutRig(t *testing.T, change string) (*App, Spawn, *fakeRunner) {
	t.Helper()
	a, s, f, _ := cmdFixture(t)
	// A claude seat starts its harness with `herdr agent start` (a cmd seat
	// uses `pane run`), as the reviewer that failed on mac-dev did.
	s.Profile = "sonnet"
	seat := a.Policy.Profiles[s.Profile]
	seat.Canon, seat.Family = "sonnet", "anthropic"
	a.Policy.Profiles[s.Profile] = seat
	q := a.Quota.(*fakeQuota)
	q.GateDo = func(QuotaRequest) (string, error) { return "pool=example profile=sonnet", nil }
	q.LaunchValue = Launch{Profile: "sonnet", ModelID: "claude-example", Effort: "high", Grade: "A+", Gate: "default"}
	label, cwd := s.Label, s.CWD
	cut := false
	paneTab, paneCWD, tabLabel := "w:t1", cwd, label
	agents := []string{}
	switch change {
	case "own idle row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent_status":"idle","cwd":%q,"state_change_seq":1}`, label, cwd)}
	case "own unknown row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent_status":"unknown","cwd":%q}`, label, cwd)}
	case "working row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent":"claude","agent_status":"working","cwd":%q,"state_change_seq":1,"agent_session":{"source":"herdr:claude","agent":"claude","kind":"id","value":"session-1"}}`, label, cwd)}
	case "blocked row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent_status":"blocked","cwd":%q,"state_change_seq":1}`, label, cwd)}
	case "focused row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":%q,"agent_status":"idle","cwd":%q,"state_change_seq":1,"focused":true}`, label, cwd)}
	case "other row":
		agents = []string{fmt.Sprintf(`{"pane_id":"w:p1","tab_id":"w:t1","name":"someone-else","agent_status":"idle","cwd":%q,"state_change_seq":1}`, cwd)}
	case "other label":
		tabLabel = "someone-else"
	case "moved cwd":
		paneCWD = "/elsewhere"
	case "moved tab":
		paneTab = "w:t9"
	}
	panesCut := fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w:p1","tab_id":%q,"agent":null,"agent_status":"unknown","cwd":%q}]}}`, paneTab, paneCWD)
	tabsCut := fmt.Sprintf(`{"result":{"tabs":[{"tab_id":"w:t1","label":%q}]}}`, tabLabel)
	if change == "pane gone" {
		panesCut = `{"result":{"panes":[]}}`
	}
	if change == "tab gone" {
		tabsCut = `{"result":{"tabs":[]}}`
	}
	panesBefore := fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w:p1","tab_id":"w:t1","agent":null,"agent_status":"unknown","cwd":%q}]}}`, cwd)
	tabsBefore := fmt.Sprintf(`{"result":{"tabs":[{"tab_id":"w:t1","label":%q}]}}`, label)
	original := f.Do
	f.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "agent start") {
			cut = true
			return Result{}
		}
		switch args {
		case "pane process-info --pane w:p1":
			if cut {
				return Result{Out: `{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":2,"argv0":"claude"}]}}}`}
			}
			return Result{Out: `{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":1,"argv0":"zsh"}]}}}`}
		case "agent list":
			if cut {
				return Result{Out: fmt.Sprintf(`{"result":{"agents":[%s]}}`, strings.Join(agents, ","))}
			}
			return Result{Out: `{"result":{"agents":[]}}`}
		case "pane list":
			if cut {
				return Result{Out: panesCut}
			}
			return Result{Out: panesBefore}
		case "tab list":
			if cut {
				return Result{Out: tabsCut}
			}
			return Result{Out: tabsBefore}
		}
		return original(c)
	}
	a.Runner = agentStartCutRunner{f: f, cut: &cut}
	return a, s, f
}

type readinessCutRunner struct{ f *fakeRunner }

func (r readinessCutRunner) Run(ctx context.Context, c Command) Result {
	if strings.HasPrefix(strings.Join(c.Args, " "), "agent wait") {
		<-ctx.Done()
		return Result{Code: exitTimeout, Err: "readiness wait interrupted"}
	}
	return r.f.Run(ctx, c)
}

// A launch cutoff during readiness (after agent start returned) follows the
// session-aware cleanup path and closes only the confirmed, pre-brief pane.
func TestSpawnClosesConfirmedPaneWhenLaunchCutoffExpiresDuringReadiness(t *testing.T) {
	a, s, f := agentStartCutRig(t, "working row")
	a.Runner = readinessCutRunner{f: f}
	ctx, cancel := context.WithTimeout(t.Context(), cutBudget())
	defer cancel()
	e := a.Spawn(ctx, s)
	if code(e) != exitConfig || !strings.Contains(errText(e), "SUBMIT_WINDOW_UNAVAILABLE") {
		t.Fatalf("err=%v", e)
	}
	if !slices.Contains(callsOf(f), "pane close w:p1") {
		t.Fatalf("confirmed pane was not closed after readiness cutoff: %v", callsOf(f))
	}
}

// cutBudget is the node budget that puts the launch cutoff cutMargin after the
// spawn starts: the launch ends a reserve and a submit window before the budget
// does.
func cutBudget() time.Duration {
	return briefSubmitReserve + defaultFloor + cutMargin
}

// A launch whose herdr agent start is killed at the cutoff closes the tab it
// created, by the id the create returned, when that tab still carries the
// create's label and cwd and no agent in it runs or works. The attempt is
// retryable and releases its pool and claim.
func TestSpawnClosesOwnTabWhenAgentStartKilledAtCutoff(t *testing.T) {
	for _, change := range []string{"", "own idle row", "own unknown row"} {
		t.Run(change, func(t *testing.T) {
			a, s, f := agentStartCutRig(t, change)
			ctx, cancel := context.WithTimeout(t.Context(), cutBudget())
			defer cancel()
			e := a.Spawn(ctx, s)
			if code(e) != exitConfig || !strings.Contains(errText(e), "SUBMIT_WINDOW_UNAVAILABLE") || strings.Contains(errText(e), "kept open") {
				t.Fatalf("err=%v", e)
			}
			calls := callsOf(f)
			if !slices.Contains(calls, "tab close w:t1") {
				t.Fatalf("the tab this attempt created was not closed: %v", calls)
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.spawn_retryable") || slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.cleanup_refused") {
				t.Fatalf("closed tab should leave a retryable attempt: %v", kinds)
			}
			if st, pools := ledgerState(t, a, s.Job); st != "released" || len(pools) != 0 {
				t.Fatalf("lease not released: %s %v", st, pools)
			}
		})
	}
}

// When the pane or tab is not provably this attempt's, or an agent in it runs
// or works, the pane is kept. The job is cleanup_pending with the pane's id, the
// refusal is recorded, and the failure text says the pane was kept.
func TestSpawnKeepsPaneWhenAgentStartKilledAndNotOwn(t *testing.T) {
	for _, change := range []string{"other label", "moved cwd", "moved tab", "pane gone", "tab gone", "working row", "blocked row", "focused row", "other row"} {
		t.Run(change, func(t *testing.T) {
			a, s, f := agentStartCutRig(t, change)
			ctx, cancel := context.WithTimeout(t.Context(), cutBudget())
			defer cancel()
			e := a.Spawn(ctx, s)
			if code(e) != exitConfig || !strings.Contains(errText(e), "SUBMIT_WINDOW_UNAVAILABLE") || !strings.Contains(errText(e), "pane w:p1 was kept open") {
				t.Fatalf("err=%v", e)
			}
			calls := callsOf(f)
			if slices.Contains(calls, "tab close w:t1") || slices.Contains(calls, "pane close w:p1") {
				t.Fatalf("a pane the attempt did not provably create was closed: %v", calls)
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.cleanup_refused") || !slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("refusal should keep the attempt unretryable: %v", kinds)
			}
			evs, err := a.events(s.Job)
			if err != nil {
				t.Fatal(err)
			}
			var pending []Event
			for _, ev := range evs {
				if ev.Kind == "job.cleanup_pending" {
					pending = append(pending, ev)
				}
			}
			if len(pending) != 1 || pending[0].Payload["pane_id"] != "w:p1" {
				t.Fatalf("cleanup_pending should name the kept pane: %+v", pending)
			}
			if _, pools := ledgerState(t, a, s.Job); len(pools) != 1 {
				t.Fatalf("quota pool should stay held: %v", pools)
			}
		})
	}
}
