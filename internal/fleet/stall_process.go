package fleet

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/textbound"
)

// stallHelperWindow is how long after the agent process started another
// foreground process still counts as a helper of its session, such as an MCP
// server, and not as a command.
const stallHelperWindow = time.Minute

// stallStartReadTimeout bounds the one start-time read of a pane's processes.
const stallStartReadTimeout = 5 * time.Second

// stallCommandNameLimit is the longest process name a StallCommand carries.
const stallCommandNameLimit = 64

// StallCommand is a foreground process that counts as a running command.
type StallCommand struct {
	PID int
	// Started is when the operating system says the process started. It is zero
	// when the process cannot be identified: a start time could not be read, or
	// the pid is gone or was reused.
	Started time.Time
	// Name is the process name, never a command line.
	Name string
}

// StallForegroundBusy reports a foreground command other than the agent, the
// pane's shell or a session helper (StallForegroundCommands).
func (a *App) StallForegroundBusy(ctx context.Context, pane, harness string) (bool, error) {
	commands, err := a.StallForegroundCommands(ctx, pane, harness)
	return len(commands) > 0, err
}

// StallForegroundCommands lists the foreground processes that count as a
// running command: every one but the agent, the pane's shell and a session
// helper, which is a process that started no later than stallHelperWindow after
// the agent did. A process whose start cannot be compared with the agent's
// counts. An unavailable or empty process listing is not evidence.
func (a *App) StallForegroundCommands(ctx context.Context, pane, harness string) ([]StallCommand, error) {
	p, err := a.pinfo(ctx, pane)
	if err != nil {
		return nil, err
	}
	// A process that started after this moment is not one the listing named.
	listed := time.Now()
	if a.Now != nil {
		listed = a.Now()
	}
	if p.ShellPID <= 0 || len(p.Processes) == 0 || harness == "" {
		return nil, fmt.Errorf("incomplete pane process information")
	}
	var agents []int
	var others []StallCommand
	for _, process := range p.Processes {
		var incomplete error
		if process.PID <= 0 {
			incomplete = fmt.Errorf("incomplete foreground process information")
		} else if process.PID != p.ShellPID && process.Argv0 == "" && process.Name == "" && len(process.Argv) == 0 {
			incomplete = fmt.Errorf("missing foreground process identity")
		}
		if incomplete != nil {
			// A command listed before the bad row is still a command.
			if len(others) > 0 {
				return others, nil
			}
			return nil, incomplete
		}
		if foregroundAgent(harness, process.Argv0, process.Name, process.Argv) {
			agents = append(agents, process.PID)
		} else if process.PID != p.ShellPID {
			others = append(others, StallCommand{PID: process.PID, Name: stallCommandName(process.Name, process.Argv0, firstArg(process.Argv))})
		}
	}
	if len(others) == 0 {
		return nil, nil
	}
	pids := append([]int(nil), agents...)
	for _, other := range others {
		pids = append(pids, other.PID)
	}
	starts := a.processStarts(ctx, pids)
	// The anchor is the start of the earliest agent process. An agent whose
	// start cannot be read could be that one, so then nothing is compared.
	var anchor time.Time
	for _, pid := range agents {
		started, ok := starts[pid]
		if !ok || started.After(listed) {
			return others, nil
		}
		if anchor.IsZero() || started.Before(anchor) {
			anchor = started
		}
	}
	var commands []StallCommand
	for _, command := range others {
		if started, ok := starts[command.PID]; ok && !started.After(listed) {
			if !anchor.IsZero() && !started.After(anchor.Add(stallHelperWindow)) {
				continue
			}
			command.Started = started
		}
		commands = append(commands, command)
	}
	return commands, nil
}

// stallCommandName is the bounded base name of the first non-empty source. A
// process can rewrite its title to carry arguments, so the name ends at the
// first space.
func stallCommandName(sources ...string) string {
	fields := strings.Fields(firstNonempty(sources...))
	if len(fields) == 0 {
		return ""
	}
	return textbound.PrefixWithin(procName(fields[0]), stallCommandNameLimit)
}

// processStarts reads when each of pids started, in one ps call. ps prints UTC,
// so a change of summer time cannot move one start against another. A pid that
// is gone is absent, and a failed read answers nothing.
func (a *App) processStarts(ctx context.Context, pids []int) map[int]time.Time {
	ids := make([]string, len(pids))
	for i, pid := range pids {
		ids[i] = strconv.Itoa(pid)
	}
	r := a.Runner.Run(ctx, Command{
		Name:    a.commandName("ps"),
		Args:    []string{"-o", "pid=,lstart=", "-p", strings.Join(ids, ",")},
		Env:     []string{"LC_ALL=C", "TZ=UTC0"},
		Timeout: stallStartReadTimeout,
	})
	if r.Code != 0 {
		return nil
	}
	starts := make(map[int]time.Time, len(pids))
	for _, line := range strings.Split(r.Out, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 6 {
			continue
		}
		pid, pidErr := strconv.Atoi(fields[0])
		started, timeErr := time.ParseInLocation("Mon Jan 2 15:04:05 2006", strings.Join(fields[1:], " "), time.UTC)
		if pidErr == nil && timeErr == nil {
			starts[pid] = started
		}
	}
	return starts
}
