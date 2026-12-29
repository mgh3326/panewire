package fleet

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"time"
)

// An ended job's agent can exit and leave its pane a bare shell that no agent
// row names, standing in the job's worktree. The ordinary close takes such a
// shell once it is proven the one the job's spawn opened (docs/pane-sweep.md,
// "Leftover shells", hk 11766).

// paneSweepLeftoverShellAge is how old a job's end must be for its leftover
// shell to close.
const paneSweepLeftoverShellAge = 24 * time.Hour

// leftoverShell is one read that proved a job's pane its own bare shell. Two
// reads give the same answer when they are equal.
type leftoverShell struct {
	tab      string
	shellPID int
}

// paneSweepLeftoverShellDue reports that a pane the ordinary close found no
// agent row for may be judged as a leftover shell. A --keep job keeps its
// shell, and a loss that waits for its pane to be gone is not widened. end.endAt
// is unset for the ends that close an idle row only.
func paneSweepLeftoverShellDue(j Job, end paneSweepEnd, now time.Time) bool {
	return !j.Keep && !paneSweepNonClosingLoss(j) && !end.endAt.IsZero() && now.Sub(end.endAt) >= paneSweepLeftoverShellAge
}

// paneSweepAgentClaims reports that an agent row has j's pane id or the job's
// label as its name, so the pane is no leftover shell.
func paneSweepAgentClaims(j Job, agents []Agent) bool {
	return slices.ContainsFunc(agents, func(ag Agent) bool { return ag.Pane == j.Pane || ag.Name == j.Label })
}

// readLeftoverShell reads herdr and reports that j's pane is a bare shell left
// in its own tab: no agent row has the pane or the job's name, the pane is
// listed once and alone in the tab job.pane_opened recorded, that tab carries
// the job's label, and the shell is the only foreground process. A read that
// fails or lacks a fact proves nothing, and neither do the lists of another
// herdr session than the job's records name.
func (a *App) readLeftoverShell(ctx context.Context, j Job) (leftoverShell, bool) {
	opened, session := paneOpened(j)
	if opened == "" || !a.paneSweepSameSession(session, str(j.Receipt, "herdr_session")) {
		return leftoverShell{}, false
	}
	agents, err := a.agents(ctx)
	if err != nil || paneSweepAgentClaims(j, agents) {
		return leftoverShell{}, false
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return leftoverShell{}, false
	}
	tabs, err := a.tabs(ctx)
	if err != nil {
		return leftoverShell{}, false
	}
	var listed []Pane
	for _, row := range panes {
		if row.Pane == j.Pane {
			listed = append(listed, row)
		}
	}
	tab, own := failedSpawn{label: j.Label, tab: opened}.ownTab(listed, tabs)
	if !own {
		return leftoverShell{}, false
	}
	if slices.ContainsFunc(panes, func(p Pane) bool { return p.Tab == tab && p.Pane != j.Pane }) {
		return leftoverShell{}, false
	}
	info, err := a.pinfo(ctx, j.Pane)
	if err != nil || info.ShellPID <= 0 || info.ForegroundGroup != info.ShellPID ||
		len(info.Processes) != 1 || info.Processes[0].PID != info.ShellPID {
		return leftoverShell{}, false
	}
	return leftoverShell{tab: tab, shellPID: info.ShellPID}, true
}

// paneOpened is the tab and herdr session the job's newest attempt recorded its
// pane opened in, "" tab when its ledger records none or records another pane.
func paneOpened(j Job) (tab, session string) {
	for _, ev := range slices.Backward(ledgerOrder(j.Events)) {
		switch ev.Kind {
		case eventPaneOpened:
			if str(ev.Payload, "pane_id") != j.Pane {
				return "", ""
			}
			return str(ev.Payload, "tab_id"), str(ev.Payload, "herdr_session")
		case "job.claim", "job.claimed", "job.reclaim":
			return "", ""
		}
	}
	return "", ""
}

// paneSweepSameSession reports that every herdr session the records name is the
// one the node reads: pane and tab ids are local to a session.
func (a *App) paneSweepSameSession(recorded ...string) bool {
	route := a.herdrSession()
	return !slices.ContainsFunc(recorded, func(session string) bool { return session != "" && session != route })
}

// paneSweepSameRecords reports that latest holds no record seen did not, but for
// the sweep's own stale-pane notices and close intents. A newer completion, a
// reprompt or a join changes the end a shell was judged on.
func paneSweepSameRecords(seen, latest Job) bool {
	records := func(j Job) []Event {
		return slices.DeleteFunc(ledgerOrder(j.Events), func(ev Event) bool {
			return ev.Kind == StalePaneToldKind || ev.Kind == paneSweepEndIntentKind
		})
	}
	return seen.OwnerEpoch == latest.OwnerEpoch && reflect.DeepEqual(records(seen), records(latest))
}

// paneSweepShellFence is the close's last proof of a leftover shell, made after
// everything that can wait: the end intent is recorded, so a node stopped after
// the close still reaps the job as this shell, the job's events lock is taken,
// and then the records and the shell are read once more. agents is the newest
// listing the caller holds. The caller closes the pane under closeCtx, which
// bounds the reads and the close while the lock is held, and then calls
// release. A non-empty reason keeps the pane, and then nothing is held.
func (s *TaskPaneSweeper) paneSweepShellFence(ctx, lockCtx context.Context, a *App, seen Job, end paneSweepEnd, shell leftoverShell, agents []Agent) (latest Job, closeCtx context.Context, release func(), reason string) {
	cancel := context.CancelFunc(func() {})
	latest, unlock, reason := s.paneSweepIntentFence(ctx, lockCtx, a, seen, end, func(latest Job) string {
		closeCtx, cancel = context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
		if !paneSweepSameRecords(seen, latest) || !a.sameJobOwnerEpoch(latest) {
			return "job_changed"
		}
		if end.noPR && !paneSweepNoPRPaneFree(a, latest, agents, a.Now()) {
			return "task_bound"
		}
		if paneSweepAgentClaims(latest, agents) {
			return "pane_unlisted"
		}
		if again, ok := a.readLeftoverShell(closeCtx, latest); !ok || again != shell {
			return "pane_unlisted"
		}
		return ""
	})
	if reason != "" {
		cancel()
		return Job{}, nil, nil, reason
	}
	return latest, closeCtx, sync.OnceFunc(func() { unlock(); cancel() }), ""
}

// finishLeftoverShell reaps a live job whose leftover shell was to be closed
// under an end that no longer holds: the node stopped before the reap and the
// task is open again. The pane must be gone from both listings. A pane still in
// the job's own tab was never closed, so the intent is withdrawn. Another pane
// under the same id, or an agent under the job's name, proves neither: the job
// and the intent stay until it is gone. The worktree stays for the reopened
// task, under a silent close's hold (silent_worktree_hold.go) that is written
// before anything ends the job; a refusal takes it away again, a reap that
// only waits for hk leaves it.
func (s *TaskPaneSweeper) finishLeftoverShell(ctx context.Context, a *App, j Job, task string, end paneSweepEnd) paneSweepClose {
	if s.Exclusive != nil {
		defer s.Exclusive()()
	}
	tryCtx, cancel := context.WithCancel(ctx)
	cancel()
	current, unlock, refusal := a.lockUnchangedEnd(tryCtx, j)
	if refusal != "" {
		return paneSweepKept(refusal)
	}
	defer unlock()
	if err := a.holdSilentWorktree(current, task); err != nil {
		a.warn("worktree of job %s cannot be marked to keep; not reaped: %v", current.ID, err)
		return paneSweepKept("worktree_hold_failed")
	}
	refused := true
	defer func() {
		if refused {
			a.releaseSilentWorktree(current)
		}
	}()
	opened, session := paneOpened(current)
	if !a.paneSweepSameSession(session, str(current.Receipt, "herdr_session")) {
		return paneSweepUnproven("pane_unlisted")
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	var listed []Pane
	for _, row := range panes {
		if row.Pane == current.Pane {
			listed = append(listed, row)
		}
	}
	if len(listed) > 0 {
		tabs, err := a.tabs(ctx)
		if err != nil {
			return paneSweepKept("herdr_unreadable")
		}
		if _, own := (failedSpawn{label: current.Label, tab: opened}).ownTab(listed, tabs); !own {
			return paneSweepUnproven("pane_unlisted")
		}
		a.cancelPaneSweepEndIntent(ctx, current)
		return paneSweepKept("job_changed")
	}
	if paneSweepAgentClaims(current, agents) {
		return paneSweepKept("job_changed")
	}
	if reason := a.paneSweepMovedLoss(ctx, current, panes); reason != "" {
		return paneSweepUnproven(reason)
	}
	if !a.sameJobOwnerEpoch(current) {
		return paneSweepKept("job_changed")
	}
	refused = false
	end.keepWorktree, end.awaitHK = true, true
	s.reapSweptPaneHeld(ctx, a, current, current, task, end, jobSession{}, false, a.Now())
	if after, err := a.job(j.ID); err != nil || !after.Reaped {
		return paneSweepKept("reap_unfinished")
	}
	return paneSweepClose{swept: SweptPane{Job: j.ID, Pane: j.Pane, Role: paneSweepRole(j), Reason: SweepPaneGone}, leftoverShell: true}
}
