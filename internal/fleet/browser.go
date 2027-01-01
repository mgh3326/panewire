package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// BrowserShells needs positive evidence for every listed pane. A missing
// shell would make an open pane look abandoned (docs/browser-cleanup.md).
func (a *App) BrowserShells(ctx context.Context) (map[string]int, error) {
	panes, err := a.panes(ctx)
	if err != nil {
		return nil, err
	}
	shells := make(map[string]int, len(panes))
	for _, p := range panes {
		info, err := a.pinfo(ctx, p.Pane)
		if err != nil {
			return nil, err
		}
		if info.ShellPID <= 0 || shells[p.Pane] != 0 {
			return nil, errors.New("ambiguous pane shell")
		}
		shells[p.Pane] = info.ShellPID
	}
	return shells, nil
}

// BrowserJob contains only local ledger evidence needed for attribution.
type BrowserJob struct {
	ID, Dir, Worktree, Pane string
	Recorded, Ended         time.Time
}

func (a *App) BrowserJobs() ([]BrowserJob, error) {
	entries, err := os.ReadDir(a.Jobs)
	if err != nil {
		return nil, err
	}
	var jobs []BrowserJob
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !validID(id) {
			continue
		}
		row := BrowserJob{ID: id, Dir: filepath.Join(a.Jobs, id)}
		if !ledgerlessDir(a, id) {
			events, err := a.events(id)
			if err != nil {
				return nil, err
			}
			rec := stalePaneRecorded(events)
			row.Pane, row.Recorded = rec.pane, rec.at
			// The checkout is already in use before the final spawn receipt.
			// A new attempt supersedes an earlier terminal event.
			pending := false
			for _, ev := range ledgerOrder(events) {
				switch ev.Kind {
				case eventPaneOpened, eventBriefSubmitting, "job.spawned":
					pending = ev.Kind != "job.spawned"
					if cwd := str(ev.Payload, "cwd"); cwd != "" {
						row.Worktree = cwd
					}
				case "job.completed", "job.joined", "job.revoked", "job.handed_off", "job.lost":
					pending = false
				}
			}
			// A readable ledger without a judgeable attempt still protects its folders.
			if j, err := foldJob(id, events); err == nil && j.Terminal && !j.Reassigned && !pending {
				row.Ended = j.At
			}
		}
		jobs = append(jobs, row)
	}
	return jobs, nil
}
