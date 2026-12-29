package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The idle stretch of a pane: one row from the first pass that lists the job's
// pane outside working until a return to work. It holds the foreground commands
// that keep the pane unexamined and the reasons already logged for it.
// Contract: docs/config.md, the stall examination paragraphs.

// The reasons of the INFO line a pane left unexamined gets.
const (
	stallReasonForegroundCommand = "foreground_command"
	stallReasonProcessUnreadable = "process_unreadable"
	stallReasonStateMismatch     = "state_mismatch"
	stallReasonJobUnreadable     = "job_unreadable"
)

// stallUnexaminedReasonBits marks, per reason, that a stretch has its line.
var stallUnexaminedReasonBits = map[string]int{
	stallReasonForegroundCommand: 1,
	stallReasonProcessUnreadable: 2,
	stallReasonStateMismatch:     4,
	stallReasonJobUnreadable:     8,
}

// stallCommandNamesLogged is the most process names one line carries.
const stallCommandNamesLogged = 4

// stallCommandStartSlack is how far two readings of one process's start may be
// apart: Linux derives it from a boot time that moves with clock corrections.
const stallCommandStartSlack = 2 * time.Second

// stallHeldCommand identifies one counted foreground process across passes.
type stallHeldCommand struct {
	PID     int   `json:"pid"`
	Started int64 `json:"started_ms"`
}

func ensureStallIdleTable(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS stall_safety_idle (pane TEXT PRIMARY KEY, job TEXT NOT NULL, idle_ms INTEGER NOT NULL, logged INTEGER NOT NULL DEFAULT 0, commands TEXT NOT NULL DEFAULT '', commands_ms INTEGER NOT NULL DEFAULT 0, released INTEGER NOT NULL DEFAULT 0)`)
	return err
}

// noteIdle opens pane's idle stretch for job, and keeps one already open for
// the same job.
func (s *stallSafetyState) noteIdle(ctx context.Context, pane, job string, now time.Time) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `INSERT INTO stall_safety_idle(pane,job,idle_ms) VALUES(?,?,?) ON CONFLICT(pane) DO UPDATE SET job=excluded.job,idle_ms=excluded.idle_ms,logged=0,commands='',commands_ms=0,released=0 WHERE stall_safety_idle.job<>excluded.job`, pane, job, now.UnixMilli())
	return err
}

func (s *stallSafetyState) clearIdle(ctx context.Context, pane string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_idle WHERE pane=?`, pane)
	return err
}

// dropCommands forgets the counted commands, so the next set starts its own
// time.
func (s *stallSafetyState) dropCommands(ctx context.Context, pane string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_idle SET commands='',commands_ms=0,released=0 WHERE pane=?`, pane)
	return err
}

// holdCommands applies the age limit to the counted commands of pane's idle
// stretch. It reports whether they still count as busy: they stop when the same
// set has been there for stallBackgroundShellLimit. The first pass that stops
// counting them also answers when the set was first seen. A set with a process
// that cannot be identified counts, and leaves the recorded set as it was.
func (s *stallSafetyState) holdCommands(ctx context.Context, pane string, commands []fleet.StallCommand, now time.Time) (bool, time.Time, error) {
	held := make([]stallHeldCommand, len(commands))
	for i, command := range commands {
		if command.Started.IsZero() {
			return true, time.Time{}, nil
		}
		held[i] = stallHeldCommand{PID: command.PID, Started: command.Started.UnixMilli()}
	}
	encoded, err := json.Marshal(held)
	if err != nil {
		return true, time.Time{}, err
	}
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	var previous string
	var since int64
	var released bool
	err = s.store.db.QueryRowContext(ctx, `SELECT commands,commands_ms,released FROM stall_safety_idle WHERE pane=?`, pane).Scan(&previous, &since, &released)
	if err == sql.ErrNoRows {
		return true, time.Time{}, nil
	}
	if err != nil {
		return true, time.Time{}, err
	}
	if !sameStallCommands(previous, held) {
		since, released = now.UnixMilli(), false
	}
	counted := now.Sub(time.UnixMilli(since)) < stallBackgroundShellLimit
	var first time.Time
	if !counted && !released {
		first, released = time.UnixMilli(since), true
	}
	_, err = s.store.db.ExecContext(ctx, `UPDATE stall_safety_idle SET commands=?,commands_ms=?,released=? WHERE pane=?`, string(encoded), since, released, pane)
	return counted, first, err
}

// sameStallCommands reports whether the recorded set names the same processes.
func sameStallCommands(recorded string, commands []stallHeldCommand) bool {
	var previous []stallHeldCommand
	if json.Unmarshal([]byte(recorded), &previous) != nil || len(previous) != len(commands) {
		return false
	}
	started := make(map[int]int64, len(previous))
	for _, command := range previous {
		started[command.PID] = command.Started
	}
	for _, command := range commands {
		at, ok := started[command.PID]
		if !ok || time.Duration(command.Started-at).Abs()*time.Millisecond > stallCommandStartSlack {
			return false
		}
	}
	return true
}

// backdateEpisode moves an unexamined episode's start back to since, when the
// commands that restarted it at every pass stopped counting: the pane was
// outside working all that time.
func (s *stallSafetyState) backdateEpisode(ctx context.Context, job, pane, attempt string, seq int64, since time.Time) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_episodes SET since_ms=?,attempt=?,state_seq=? WHERE job=? AND pane=? AND since_ms>? AND examined=0`, since.UnixMilli(), attempt, seq, job, pane, since.UnixMilli())
	return err
}

// setForeground keeps the commands a pane's busy read counted until the scan
// takes them.
func (m *stallSafetyManager) setForeground(pane string, commands []fleet.StallCommand) {
	m.confirmMu.Lock()
	defer m.confirmMu.Unlock()
	if m.foreground == nil {
		m.foreground = map[string][]fleet.StallCommand{}
	}
	m.foreground[pane] = commands
}

func (m *stallSafetyManager) takeForeground(pane string) []fleet.StallCommand {
	m.confirmMu.Lock()
	defer m.confirmMu.Unlock()
	commands := m.foreground[pane]
	delete(m.foreground, pane)
	return commands
}

// noteUnexamined writes the INFO line of a pane the scan leaves before an
// examination: once per pane, idle stretch and reason, and only once the pane
// has been outside working for the stall limit. meant, when set, reports that
// the pane is left alone on purpose, which logs nothing. A failure to read or
// record the stretch costs the line, not the pass.
func (m *stallSafetyManager) noteUnexamined(ctx context.Context, pane, reason string, commands []fleet.StallCommand, now time.Time, meant func() bool) {
	bit := stallUnexaminedReasonBits[reason]
	var job string
	var idle int64
	var logged int
	m.state.store.mu.Lock()
	err := m.state.store.db.QueryRowContext(ctx, `SELECT job,idle_ms,logged FROM stall_safety_idle WHERE pane=?`, pane).Scan(&job, &idle, &logged)
	m.state.store.mu.Unlock()
	age := now.Sub(time.UnixMilli(idle))
	if err == sql.ErrNoRows || (err == nil && (logged&bit != 0 || age < m.limit)) {
		return
	}
	if err == nil {
		if meant != nil && meant() {
			return
		}
		m.state.store.mu.Lock()
		_, err = m.state.store.db.ExecContext(ctx, `UPDATE stall_safety_idle SET logged=logged|? WHERE pane=?`, bit, pane)
		m.state.store.mu.Unlock()
	}
	if err != nil {
		m.logger.Warn("stall safety idle stretch unavailable", "pane", pane, "error", err)
		return
	}
	attrs := []any{"job", job, "pane", pane, "idle_s", int64(age / time.Second), "reason", reason}
	var names []string
	for _, command := range commands[:min(len(commands), stallCommandNamesLogged)] {
		names = append(names, command.Name)
	}
	if len(names) > 0 {
		attrs = append(attrs, "processes", names)
	}
	m.logger.Info("stall safety left pane unexamined", attrs...)
}

// stallStatusesAgree reports whether the stored pane status matches the listed
// one. Herdr reports a finished turn as idle or done, so those two agree.
func stallStatusesAgree(stored, listed string) bool {
	finished := func(status string) bool { return status == "idle" || status == "done" }
	return stored == listed || (finished(stored) && finished(listed))
}
