package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A Linux boot epoch is a wall-clock estimate. Use only the boot ID
// and raw ticks there. Darwin supplies a kernel birth timeval directly.
func (p browserProc) matchesBirth(linuxStart string, nanos int64) bool {
	// A legacy owner predates the Linux key. Backfill it only from
	// the same pid and exact timestamp, never over a mismatched key.
	if linuxStart != "" {
		return p.LinuxStart == linuxStart
	}
	return p.Started.UnixNano() == nanos
}

// Replace the local snapshot in one transaction. A failed observation cannot
// prune an owner or advance the start of its absence.
func (s *Store) browserOwners(ctx context.Context, pass browserPass, procs map[int]browserProc, live map[browserID]string) (map[browserID]browserOwner, error) {
	if s == nil {
		return nil, errors.New("missing node store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS browser_owners (
 pid INTEGER PRIMARY KEY, started INTEGER NOT NULL, owner TEXT NOT NULL)`); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT pid, started, owner FROM browser_owners")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	owners := map[browserID]browserOwner{}
	for rows.Next() {
		var pid int
		var started int64
		var data string
		if err := rows.Scan(&pid, &started, &data); err != nil {
			return nil, err
		}
		var o browserOwner
		if json.Unmarshal([]byte(data), &o) != nil || o.Pane == "" || o.Shell.PID <= 0 || o.Shell.Started.IsZero() || o.Seen.IsZero() {
			return nil, errors.New("invalid browser owner")
		}
		p, ok := procs[pid]
		if !ok || !p.matchesBirth(o.LinuxStart, started) {
			continue
		}
		o.LinuxStart = p.LinuxStart
		// Refresh the display timestamp after a clock step, only when
		// the stable identity still names the recorded shell.
		if shell, ok := procs[o.Shell.PID]; ok && shell.matchesBirth(o.Shell.LinuxStart, o.Shell.Started.UnixNano()) {
			o.Shell = shell.browserID
		}
		if pass.shells[o.Shell] == o.Pane {
			o.Gone = time.Time{}
		} else if o.Gone.IsZero() {
			o.Gone = pass.now
		}
		owners[p.browserID] = o
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	latest := map[string]fleet.BrowserJob{}
	for _, job := range pass.jobs {
		if job.Pane != "" && (latest[job.Pane].ID == "" || job.Recorded.After(latest[job.Pane].Recorded)) {
			latest[job.Pane] = job
		}
	}
	shells := make(map[string]browserID, len(pass.shells))
	for shell, pane := range pass.shells {
		shells[pane] = shell
	}
	for id, pane := range live {
		if pane != "" {
			owners[id] = browserOwner{LinuxStart: id.LinuxStart, Pane: pane, Shell: shells[pane], Job: latest[pane].ID, Seen: pass.now}
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM browser_owners"); err != nil {
		return nil, err
	}
	for id, o := range owners {
		body, err := json.Marshal(o)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO browser_owners(pid,started,owner) VALUES (?,?,?)", id.PID, id.Started.UnixNano(), string(body)); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return owners, nil
}
