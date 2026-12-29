package fleet

import (
	"context"
	"slices"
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

// readLeftoverShell reads herdr and reports that j's pane is a bare shell left
// in its own tab: no agent row has the pane or the job's name, the pane is
// listed once and alone in the tab job.pane_opened recorded, that tab carries
// the job's label, and the shell is the only foreground process. A read that
// fails or lacks a fact proves nothing.
func (a *App) readLeftoverShell(ctx context.Context, j Job) (leftoverShell, bool) {
	opened := paneOpenedTab(j)
	if opened == "" {
		return leftoverShell{}, false
	}
	agents, err := a.agents(ctx)
	if err != nil || slices.ContainsFunc(agents, func(ag Agent) bool { return ag.Pane == j.Pane || ag.Name == j.Label }) {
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

// paneOpenedTab is the tab the job's newest attempt recorded its pane opened
// in, "" when its ledger records none or records another pane.
func paneOpenedTab(j Job) string {
	for _, ev := range slices.Backward(ledgerOrder(j.Events)) {
		switch ev.Kind {
		case eventPaneOpened:
			if str(ev.Payload, "pane_id") != j.Pane {
				return ""
			}
			return str(ev.Payload, "tab_id")
		case "job.claim", "job.claimed", "job.reclaim":
			return ""
		}
	}
	return ""
}
