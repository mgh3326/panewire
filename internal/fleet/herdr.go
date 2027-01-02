package fleet

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/agybusy"
	"github.com/mgh3326/panewire/internal/claudeaccount"
	"github.com/mgh3326/panewire/internal/envfile"
	"github.com/mgh3326/panewire/internal/herdrpanes"
	"github.com/mgh3326/panewire/internal/loginscreen"
	"github.com/mgh3326/panewire/internal/quotastop"
)

func (a *App) launchArgs(s Seat, l Launch) ([]string, []string, error) {
	m, e := l.ModelID, l.Effort
	var env []string
	switch s.Kind {
	case "claude":
		argv := []string{"--model", m, "--dangerously-skip-permissions"}
		if e != "" && s.Route == "" {
			argv = append(argv, "--effort", e)
		}
		if s.Route != "" {
			env, err := a.routeEnv(s)
			return argv, env, err
		}
		return argv, env, nil
	case "codex":
		// check_for_update_on_startup=false: an "Update now / Skip" prompt at
		// startup holds the pane before it reads the brief (agent_not_ready),
		// whatever the host's ~/.codex/config.toml says. Upgrades are deploys.
		return []string{"--yolo", "-m", m, "-c", "model_reasoning_effort=" + e, "-c", "check_for_update_on_startup=false"}, env, nil
	case "devin":
		return []string{"--model", m, "--permission-mode", "dangerous", "--respect-workspace-trust", "false"}, env, nil
	case "omp":
		if s.NoThinking && e == "off" {
			return []string{"--model", m}, []string{"OMP_SKIP_SETUP=1"}, nil
		}
		return []string{"--model", m + ":" + e}, []string{"OMP_SKIP_SETUP=1"}, nil
	case "cmd":
		return []string{"-m", m, "--effort", e, "--yolo", "--skip-onboarding", "--no-session"}, env, nil
	case "kiro":
		return []string{"chat", "--v3", "--trust-all-tools", "--require-mcp-startup", "--model", m, "--effort", e}, env, nil
	case "opencode":
		return []string{"--auto", "--model", m}, env, nil
	case "agy":
		return []string{"--model", m, "--dangerously-skip-permissions"}, env, nil
	default:
		return nil, nil, fail(exitConfig, "unsupported agent kind %s", s.Kind)
	}
}

// withSessionName names a Claude session after its job, so ListAgents,
// /list-agents and `@name` address it by the id the fleet already uses
// (hk 4258). Only claude takes --name; every other kind's argv is returned
// unchanged. panewire starts no design, desk or policy session (those are
// operator-opened and carry their lane name through /rename), so the job id
// is the one name a panewire-started session gets.
func withSessionName(kind string, argv []string, job string) []string {
	if kind != "claude" || job == "" {
		return argv
	}
	return append(argv, "--name", job)
}

// launchProfile names the launched rung; a rung-less launch has no @effort.
func launchProfile(canon, effort string) string {
	if effort == "" {
		return canon
	}
	return canon + "@" + effort
}

// route describes where a routed claude harness sends its model traffic. The
// endpoint and the key file come from the environment; the key is read at
// spawn time and handed only to the spawned pane.
type route struct{ baseURLEnv, defaultURL, keyFileEnv, defaultKeyFile string }

var routes = map[string]route{
	"clinepass": {"CLINEPASS_GATE_URL", "http://127.0.0.1:8317", "CLINEPASS_GATE_KEY_FILE", ".config/cliproxyapi-key.txt"},
}

func (a *App) routeEnv(s Seat) ([]string, error) {
	r := routes[s.Route]
	keyFile := os.Getenv(r.keyFileEnv)
	if keyFile == "" {
		keyFile = filepath.Join(a.Home, r.defaultKeyFile)
	} else if keyFile == "~" || strings.HasPrefix(keyFile, "~/") {
		keyFile = filepath.Join(a.Home, strings.TrimPrefix(keyFile, "~"))
	}
	b, err := os.ReadFile(keyFile)
	key := strings.TrimSpace(string(b))
	if err != nil || key == "" {
		return nil, fail(exitConfig, "%s route key file is missing or empty", s.Route)
	}
	env := []string{"ANTHROPIC_BASE_URL=" + firstNonempty(os.Getenv(r.baseURLEnv), r.defaultURL), "ANTHROPIC_AUTH_TOKEN=" + key}
	if s.ContextTokens > 0 {
		env = append(env, "CLAUDE_CODE_MAX_CONTEXT_TOKENS="+strconv.Itoa(s.ContextTokens))
	}
	return env, nil
}

type Agent struct {
	Pane           string          `json:"pane_id"`
	Tab            string          `json:"tab_id"`
	Name           string          `json:"name"`
	Kind           string          `json:"agent"`
	Status         string          `json:"agent_status"`
	CWD            string          `json:"cwd"`
	ForegroundCWD  string          `json:"foreground_cwd,omitempty"`
	StateChangeSeq *int64          `json:"state_change_seq,omitempty"`
	Focused        bool            `json:"focused,omitempty"`
	Session        json.RawMessage `json:"agent_session,omitempty"`
}

// SessionID is the session id herdr reports for the agent, empty when it
// reports none. Current herdr sends an object with a value; older snapshots
// carried the id as a plain string.
func (a Agent) SessionID() string {
	var obj struct {
		Value string `json:"value"`
	}
	if json.Unmarshal(a.Session, &obj) == nil && obj.Value != "" {
		return obj.Value
	}
	var plain string
	if json.Unmarshal(a.Session, &plain) == nil {
		return plain
	}
	return ""
}

func (a *App) agents(ctx context.Context) ([]Agent, error) {
	r := a.call(ctx, "herdr", "agent", "list")
	if e := check(r, "herdr agent list"); e != nil {
		return nil, e
	}
	agents, err := ParseAgents([]byte(r.Out))
	if err != nil {
		return nil, err
	}
	// The agy busy check (hk 5241): herdr can read an agy pane done between
	// tool runs, so its screen decides before any caller judges it finished.
	for index := range agents {
		pane := agents[index].Pane
		agents[index].Status = agybusy.Status(agents[index].Kind, agents[index].Status, func() (string, error) {
			read := a.call(ctx, "herdr", "agent", "read", pane, "--source", "visible", "--lines", strconv.Itoa(agybusy.VisibleLines))
			if e := check(read, "herdr agent read"); e != nil {
				return "", e
			}
			return read.Out, nil
		})
	}
	return agents, nil
}

// ParseAgents decodes herdr agent.list metadata.
func ParseAgents(data []byte) ([]Agent, error) {
	return parseHerdrList[Agent](data, "agent", "agents")
}

// Pane is one `herdr pane list` row. The pane list names plain shells as
// well as agents, and carries a pane's label where the agent list has its
// name.
type Pane struct {
	Pane  string `json:"pane_id"`
	Tab   string `json:"tab_id"`
	Label string `json:"label"`
	Name  string `json:"name"`
	// CWD is the pane's shell directory and ForegroundCWD its foreground
	// process's.
	CWD           string `json:"cwd"`
	ForegroundCWD string `json:"foreground_cwd"`
}

// panes reads `herdr pane list`, the full pane inventory, through the shared
// cut-answer rules (herdrpanes). As the node's pane list reader does, an answer
// with no rows array is an error, and a cut answer is read again once.
func (a *App) panes(ctx context.Context) ([]Pane, error) {
	var panes []Pane
	_, err := herdrpanes.Read(ctx, func(ctx context.Context) ([]byte, error) {
		r := a.call(ctx, "herdr", "pane", "list")
		if e := check(r, "herdr pane list"); e != nil {
			return nil, e
		}
		return []byte(r.Out), nil
	}, func(out []byte) (err error) {
		panes, err = parsePaneList(out)
		return err
	})
	return panes, err
}

// parseHerdrList decodes the rows under key of a herdr list answer, bare or
// in its result envelope; list names the command in the error.
func parseHerdrList[T any](data []byte, list, key string) ([]T, error) {
	var m map[string]json.RawMessage
	if e := json.Unmarshal(data, &m); e != nil {
		return nil, e
	}
	if v, ok := m["result"]; ok {
		if e := json.Unmarshal(v, &m); e != nil {
			return nil, e
		}
	}
	v, ok := m[key]
	if !ok {
		return nil, fail(exitConfig, "%s list missing %s", list, key)
	}
	var rows []T
	e := json.Unmarshal(v, &rows)
	return rows, e
}

// parsePaneList decodes a `herdr pane list` answer, bare or in its result
// envelope, more strictly than parseHerdrList: its absence of a pane is
// evidence a job dir may go. An answer that carries an error (an "error"
// member or "ok":false, at either level), one with no panes array, and any
// row that is not an object with a pane id is an error: a row panewire
// cannot read must not read as a pane that is not there.
func parsePaneList(data []byte) ([]Pane, error) {
	var m map[string]json.RawMessage
	if e := json.Unmarshal(data, &m); e != nil {
		return nil, e
	}
	if e := herdrListError(m, "pane"); e != nil {
		return nil, e
	}
	if v, ok := m["result"]; ok {
		m = nil
		if e := json.Unmarshal(v, &m); e != nil {
			return nil, e
		}
		if e := herdrListError(m, "pane"); e != nil {
			return nil, e
		}
	}
	var raw []json.RawMessage
	if v, ok := m["panes"]; ok {
		if e := json.Unmarshal(v, &raw); e != nil {
			return nil, e
		}
	}
	if raw == nil {
		return nil, fail(exitConfig, "pane list missing panes")
	}
	panes := make([]Pane, 0, len(raw))
	for i, r := range raw {
		if !bytes.HasPrefix(bytes.TrimSpace(r), []byte("{")) {
			return nil, fail(exitConfig, "pane list row %d is not an object", i)
		}
		var p Pane
		if e := json.Unmarshal(r, &p); e != nil {
			return nil, e
		}
		if strings.TrimSpace(p.Pane) == "" {
			return nil, fail(exitConfig, "pane list row %d has no pane_id", i)
		}
		panes = append(panes, p)
	}
	return panes, nil
}

// herdrListError names the error a herdr list answer (or its result)
// carries: a non-null "error" member, or "ok":false.
func herdrListError(m map[string]json.RawMessage, list string) error {
	if v, ok := m["error"]; ok && string(bytes.TrimSpace(v)) != "null" {
		return fail(exitConfig, "%s list answered an error", list)
	}
	if v, ok := m["ok"]; ok && string(bytes.TrimSpace(v)) == "false" {
		return fail(exitConfig, "%s list answered ok:false", list)
	}
	return nil
}
func (a *App) paneAgent(ctx context.Context, pane string) (Agent, error) {
	agents, e := a.agents(ctx)
	if e != nil {
		return Agent{}, e
	}
	for _, ag := range agents {
		if ag.Pane == pane {
			return ag, nil
		}
	}
	return Agent{}, fail(exitConfig, "pane absent from agent list")
}

var ansi = regexp.MustCompile("\x1b\\[[0-?]*[ -/]*[@-~]")

func cleanScreen(s string) []string {
	lines := strings.Split(ansi.ReplaceAllString(s, ""), "\n")
	for i := range lines {
		lines[i] = strings.TrimRight(lines[i], " \r\t")
	}
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}
func normalized(s string) string { return strings.Join(strings.Fields(s), " ") }
func (a *App) visible(ctx context.Context, pane string) (string, error) {
	r := a.call(ctx, "herdr", "pane", "read", pane, "--source", "visible", "--lines", "80")
	return r.Out, check(r, "herdr visible read")
}

// agentVisible is visible read at the agent level, or at the pane level when
// herdr refuses the agent read.
func (a *App) agentVisible(ctx context.Context, pane string) (string, error) {
	r := a.call(ctx, "herdr", "agent", "read", pane, "--source", "visible", "--lines", "80")
	if check(r, "herdr visible read") != nil {
		return a.visible(ctx, pane)
	}
	return r.Out, nil
}
func CmdProof(screen, model, effort, cwd, home, brief string) bool {
	lines := cleanScreen(screen)
	if _, name, ok := strings.Cut(model, "/"); ok {
		model = name
	}
	if !strings.HasSuffix(model, "-(latest)") {
		model += "-(latest)"
	}
	want := "# models: " + model + " with " + effort + " effort · "
	count := 0
	for i, line := range lines {
		if !strings.HasPrefix(line, "# models: ") {
			continue
		}
		if !strings.HasPrefix(line, want) || len(line) == len(want) || i == 0 || i+1 >= len(lines) || !regexp.MustCompile(`^# Command Code v\S+$`).MatchString(lines[i-1]) {
			return false
		}
		shown := []string{"# " + cwd}
		if cwd == home {
			shown = append(shown, "# ~")
		} else if strings.HasPrefix(cwd, strings.TrimRight(home, "/")+"/") {
			shown = append(shown, "# ~"+strings.TrimPrefix(cwd, home))
		}
		if !slices.Contains(shown, lines[i+1]) {
			return false
		}
		block := normalized(strings.Join(lines[i-1:i+2], "\n"))
		if strings.Contains(normalized(brief), block) {
			return false
		}
		count++
	}
	return count == 1
}
func (a *App) modelProof(ctx context.Context, s Seat, l Launch, cwd, pane, brief string) error {
	if s.Kind == "omp" {
		return a.ompProof(ctx, l, s.NoThinking, cwd, pane, brief, ompLandedProofWait)
	}
	screen, e := a.visible(ctx, pane)
	if e != nil {
		return e
	}
	ok := true
	if s.Kind == "cmd" {
		ok = CmdProof(screen, l.ModelID, l.Effort, cwd, a.Home, brief)
	}
	if !ok {
		return fail(exitConfig, "%s model/effort not proven by visible session", s.Kind)
	}
	return nil
}

// ompLandedProofWait bounds the re-check after the brief lands: the seat already
// painted its footer once, so only a redraw can hide it.
const ompLandedProofWait = 15 * time.Second

type processInfo struct {
	ShellPID        int `json:"shell_pid"`
	ForegroundGroup int `json:"foreground_process_group_id"`
	Processes       []struct {
		PID     int      `json:"pid"`
		Argv0   string   `json:"argv0"`
		Argv    []string `json:"argv"`
		Name    string   `json:"name"`
		Cmdline string   `json:"cmdline"`
		CWD     string   `json:"cwd"`
	} `json:"foreground_processes"`
}

// paneUnrestored reports that `pane get` answers this same pane with a restore
// error: herdr could not restore it after a restart, so it has no shell and no
// screen. Any other answer proves nothing.
func (a *App) paneUnrestored(ctx context.Context, pane string) bool {
	get := a.call(ctx, "herdr", "pane", "get", pane)
	var answer struct {
		Result struct {
			Pane struct {
				ID           string `json:"pane_id"`
				RestoreError string `json:"restore_error"`
			} `json:"pane"`
		} `json:"result"`
	}
	return get.Code == 0 && json.Unmarshal([]byte(get.Out), &answer) == nil &&
		answer.Result.Pane.ID == pane && strings.TrimSpace(answer.Result.Pane.RestoreError) != ""
}

func (a *App) pinfo(ctx context.Context, pane string) (processInfo, error) {
	return parseProcessInfo(a.processInfoAnswer(ctx, pane))
}

func (a *App) processInfoAnswer(ctx context.Context, pane string) Result {
	return a.call(ctx, "herdr", "pane", "process-info", "--pane", pane)
}

func parseProcessInfo(r Result) (processInfo, error) {
	var p processInfo
	if e := check(r, "process-info"); e != nil {
		return p, e
	}
	var m map[string]json.RawMessage
	if e := json.Unmarshal([]byte(r.Out), &m); e != nil {
		return p, e
	}
	if v, ok := m["result"]; ok {
		if e := json.Unmarshal(v, &m); e != nil {
			return p, e
		}
	}
	v, ok := m["process_info"]
	if !ok {
		return p, fail(exitConfig, "missing process_info")
	}
	if e := json.Unmarshal(v, &p); e != nil {
		return p, e
	}
	if p.Processes == nil {
		return p, fail(exitConfig, "missing foreground_processes")
	}
	return p, nil
}

// proveShellReady waits until the pane's shell is its only foreground process
// and runs a nonce line the shell echoes back. Until it passes, no harness has
// been started in the pane.
func (a *App) proveShellReady(ctx context.Context, seat Seat, pane string, timeout time.Duration) error {
	deadline := a.Now().Add(timeout)
	ready := false
	shell := ""
	for n := 0; n < 120 && a.Now().Before(deadline); n++ {
		p, e := a.pinfo(ctx, pane)
		if e == nil && p.ShellPID != 0 && len(p.Processes) == 1 && p.Processes[0].PID == p.ShellPID {
			ready = true
			shell = paneShellName(p)
			break
		}
		if e = a.Sleep(ctx, time.Second); e != nil {
			return e
		}
	}
	if !ready {
		return fail(exitConfig, "shell not ready")
	}
	// Exact output-line proof avoids typing launch argv into an rc-file read. For
	// agy the line also removes the SSH variables, so the token appears only if
	// the removal ran (docs/config.md#agy-ssh-variables).
	prefix, e := paneReadyPrefix(seat.Kind, shell)
	if e != nil {
		return fail(exitConfig, "%v", e)
	}
	var nonce [12]byte
	if _, e := rand.Read(nonce[:]); e != nil {
		return e
	}
	token := "panewire-ready-" + hex.EncodeToString(nonce[:])
	// A y/n question already on the screen would read the typed echo as its
	// answer. Refuse before typing: nothing is typed or answered (hk 7307).
	// A read that fails is not an empty screen: nothing is typed on a screen
	// panewire could not see (hk 7341).
	screen, e := a.visible(ctx, pane)
	if e != nil {
		// A read the context ended is not a read fault: check the context, since
		// the runner's error text never wraps context.Canceled or DeadlineExceeded
		// (hk 7341 review). A cancel keeps context.Canceled; a deadline keeps the
		// wait's cause, as the readiness sleep does.
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(ctxErr, context.Canceled) {
				return ctxErr
			}
			return shellStartReadFault(e, ctxErr)
		}
		return shellStartReadFault(e, nil)
	}
	if shellPromptWaiting(screen) {
		return shellStartPromptFault(screen)
	}
	if e := a.must(ctx, "herdr", "pane", "run", pane, prefix, token); e != nil {
		return e
	}
	ready = false
	for a.Now().Before(deadline) {
		// A failed read keeps the last good screen as the reported tail (hk 7341).
		r := a.call(ctx, "herdr", "pane", "read", pane, "--source", "visible", "--lines", "40")
		if r.Code == 0 {
			screen = r.Out
		}
		for _, line := range cleanScreen(screen) {
			if line == token {
				ready = true
			}
		}
		if ready {
			break
		}
		// A y/n question that appears after the echo was typed is refused on this
		// sample, not at the deadline: the shell is held and nothing answers it.
		if shellPromptWaiting(screen) {
			return shellStartPromptAfterTypeFault(screen)
		}
		// The reserved launch deadline ending the wait is still a token that never
		// printed, so it is named as a shell-start fault, not a spent budget. An
		// operator cancel is not a shell fault and keeps its own error; the node
		// budget's deadline keeps its own error too (launchBudgetSpent).
		if e := a.Sleep(ctx, time.Second); e != nil {
			if errors.Is(e, context.Canceled) {
				return e
			}
			return shellStartFaultCaused(screen, e)
		}
	}
	if !ready {
		return shellStartFault(screen)
	}
	return nil
}

// unstartedError marks a launch that failed before any harness was started in
// its pane: the pane is still the bare shell the tab create made. Only the
// attempt that created the tab may close it, by id (spawn_cleanup.go).
type unstartedError struct{ err error }

func (e unstartedError) Error() string { return e.err.Error() }
func (e unstartedError) Unwrap() error { return e.err }

type agentStartCutError struct{ err error }

func (e agentStartCutError) Error() string { return e.err.Error() }
func (e agentStartCutError) Unwrap() error { return e.err }

func (a *App) start(ctx context.Context, s Spawn, seat Seat, l Launch, pane string, argv []string, onStarted func()) error {
	timeout := time.Duration(integer(a.Config.Local, "shell_ready_timeout_ms", 120000)) * time.Millisecond
	startTimeout := landingIdleTimeout(seat.Kind, timeout)
	if e := a.proveShellReady(ctx, seat, pane, timeout); e != nil {
		return unstartedError{e}
	}
	var args []string
	if seat.Kind == "devin" || seat.Kind == "cmd" {
		args = append([]string{"pane", "run", pane, seat.Kind}, argv...)
	} else {
		args = append([]string{"agent", "start", s.Label, "--kind", seat.Kind, "--pane", pane, "--timeout", fmt.Sprint(startTimeout.Milliseconds()), "--"}, argv...)
	}
	// An agent start is watched for a shell that never ran the harness
	// (harness_not_started.go). A pane run (devin, cmd) is not.
	var startResult Result
	if seat.Kind == "devin" || seat.Kind == "cmd" {
		startResult = a.callWithTimeout(ctx, startTimeout+10*time.Second, "herdr", args...)
	} else {
		r, e := a.runAgentStart(ctx, seat.Kind, pane, startTimeout+10*time.Second, args)
		if e != nil {
			return e
		}
		startResult = r
	}
	if e := check(startResult, "herdr"); e != nil {
		if ctx.Err() != nil && !errors.Is(ctx.Err(), context.Canceled) {
			return agentStartCutError{e}
		}
		if trustErr := a.checkTrustPrompt(ctx, seat.Kind, pane, s.CWD); trustErr != nil {
			return trustErr
		}
		return e
	}
	// A successful start is the first point at which the new harness session
	// can be bound to this launch. A session observed after a failed start could
	// belong to a replacement and is not cleanup evidence.
	if onStarted != nil {
		onStarted()
	}
	if seat.Kind == "devin" || seat.Kind == "cmd" {
		if e := a.waitAgentIdle(ctx, pane, timeout); e != nil {
			return e
		}
		if e := a.must(ctx, "herdr", "agent", "rename", pane, s.Label); e != nil {
			return e
		}
	}
	foreground := false
	for n := 0; n < 30; n++ {
		p, e := a.pinfo(ctx, pane)
		if e != nil {
			return e
		}
		for _, proc := range p.Processes {
			if foregroundAgent(seat.Kind, proc.Argv0, proc.Name, proc.Argv) {
				foreground = true
			}
		}
		if foreground {
			break
		}
		if e = a.Sleep(ctx, time.Second); e != nil {
			return e
		}
	}
	if !foreground {
		if e := a.checkTrustPrompt(ctx, seat.Kind, pane, s.CWD); e != nil {
			return e
		}
		return fail(exitConfig, "agent not in foreground; brief withheld")
	}
	if e := a.checkTrustPrompt(ctx, seat.Kind, pane, s.CWD); e != nil {
		return e
	}
	if seat.Kind == "devin" {
		r := a.call(ctx, "herdr", "agent", "explain", pane)
		if e := check(r, "Devin identity proof"); e != nil {
			return e
		}
		if !strings.Contains(r.Out, "welcome_prompt_footer") {
			return fail(exitConfig, "Devin identity not proven")
		}
	}
	if seat.Kind == "cmd" {
		if e := a.modelProof(ctx, seat, l, s.CWD, pane, ""); e != nil {
			return e
		}
	}
	if seat.Kind == "omp" {
		if e := a.ompProof(ctx, l, seat.NoThinking, s.CWD, pane, "", timeout); e != nil {
			return e
		}
		if e := a.ompProcessCWD(ctx, s.CWD, pane); e != nil {
			return e
		}
	}
	if seat.Proof == "codex-footer" {
		// Codex draws its footer (model, effort, cwd) a moment after start; a
		// single read right after launch sees only the banner. Re-read until
		// the footer proves the launch or the launch deadline passes.
		proven := false
		for deadline := a.Now().Add(startTimeout); ; {
			screen, e := a.visible(ctx, pane)
			if e != nil {
				return e
			}
			if CodexFooterProof(screen, l.ModelID, l.Effort, s.CWD, a.Home) {
				proven = true
				break
			}
			if e := codexStartupPrompt(screen, s.CWD); e != nil {
				return e
			}
			if !a.Now().Before(deadline) {
				break
			}
			if e := a.Sleep(ctx, time.Second); e != nil {
				return e
			}
		}
		if !proven {
			return &launchProofError{&ExitError{Code: exitConfig, Message: "Codex model/effort footer not proven"}}
		}
	}
	return nil
}

// agentWaitTimeoutError marks a wait that ended on herdr's own timeout: the
// agent was started and never reported idle. The spawn records it so cleanup
// may close the pane while herdr still reports an unknown status.
type agentWaitTimeoutError struct{ err error }

func (e agentWaitTimeoutError) Error() string { return e.err.Error() }
func (e agentWaitTimeoutError) Unwrap() error { return e.err }

// herdrWaitTimedOut reads herdr's timeout answer to an agent wait: the
// "timeout" error code, or the text "timed out".
func herdrWaitTimedOut(r Result) bool {
	out := r.Out + r.Err
	return strings.Contains(out, `"code":"timeout"`) || strings.Contains(out, "timed out")
}

// waitAgentIdle waits for the pane's agent to be ready (idle or done). Herdr's
// default also wakes on blocked, which is not ready for an initial brief. Herdr
// answers agent_not_found at once for a pane whose agent it has not detected
// yet (a CLI started with pane run is recognised a moment later), so that one
// answer is retried until the deadline instead of failing the spawn.
func (a *App) waitAgentIdle(ctx context.Context, pane string, timeout time.Duration) error {
	deadline := a.Now().Add(timeout)
	for {
		left := deadline.Sub(a.Now())
		if left < time.Second {
			left = time.Second
		}
		// Herdr's default wait also returns for blocked; only idle or done may
		// pass the initial brief gate.
		r := a.callWithTimeout(ctx, left+10*time.Second, "herdr", "agent", "wait", pane, "--until", "idle", "--until", "done", "--timeout", fmt.Sprint(left.Milliseconds()))
		if r.Code == 0 || !strings.Contains(r.Out+r.Err, "agent_not_found") || !a.Now().Before(deadline) {
			e := check(r, "herdr")
			if e != nil && herdrWaitTimedOut(r) {
				return agentWaitTimeoutError{e}
			}
			return e
		}
		if e := a.Sleep(ctx, time.Second); e != nil {
			return e
		}
	}
}

func landingIdleTimeout(kind string, shellReadyTimeout time.Duration) time.Duration {
	if kind == "codex" {
		return codexLandingIdleTimeout
	}
	return shellReadyTimeout
}

func CodexFooterProof(screen, model, effort, cwd, home string) bool {
	lines := cleanScreen(screen)
	expected := strings.ToLower(strings.ReplaceAll(model, "-", " "))
	for i := len(lines) - 1; i >= 0; i-- {
		line := lines[i]
		cwdShown := strings.Contains(line, cwd)
		if strings.HasPrefix(cwd, home+"/") {
			cwdShown = cwdShown || strings.Contains(line, "~"+strings.TrimPrefix(cwd, home))
		}
		// The footer is the last row that shows the cwd. Older Codex also
		// printed "Context N%" there; 0.166 prints only "<model> <effort> · <cwd>".
		if !cwdShown && !strings.Contains(strings.ToLower(line), "context") {
			continue
		}
		shown := strings.ToLower(strings.ReplaceAll(line, "-", " "))
		return cwdShown && strings.Contains(shown, expected) && regexp.MustCompile(`(?i)\b`+regexp.QuoteMeta(effort)+`\b`).MatchString(line)
	}
	return false
}
func foregroundAgent(kind, argv0, name string, argv []string) bool {
	exe := procName(firstNonempty(argv0, firstArg(argv), name))
	if slices.Contains(executables(kind), exe) {
		return true
	}
	return kind == "omp" && exe == "bun" && ompBunScript(argv)
}

func executables(kind string) []string {
	switch kind {
	case "claude":
		return []string{"claude", "claude-code"}
	case "devin":
		return []string{"devin", "devin-cli"}
	case "cmd":
		return []string{"cmd", "command-code"}
	case "kiro":
		return []string{"kiro", "kiro-cli"}
	case "opencode":
		return []string{"opencode", "open-code"}
	}
	return []string{kind}
}

const (
	defaultBriefSubmitTimeoutMS = 120000
	defaultBriefSubmitRetryMS   = 15000
	// Codex can keep its animated first-run splash active while herdr reports
	// working. Give startup and the initial brief gate a bounded cold-start window.
	codexLandingIdleTimeout = 5 * time.Minute
	briefSubmitWaitSlice    = 5 * time.Second
	// briefSubmitSettle is the pause between a landing proof and the single
	// composer re-read that follows it (hk 6483). A loaded host reports working
	// before its TUI draws the typed text; three seconds is a few draw frames,
	// shorter than one wait slice, and leaves the retry cadence and the rest of
	// every valid window intact.
	briefSubmitSettle = 3 * time.Second
	// briefSubmitReserve leaves the node time to capture the pane and finish
	// cleanup (10s bound plus the 2s settle) inside its spawn budget.
	briefSubmitReserve = 20 * time.Second
	// briefCaptureNeed is the part of the reserve capture and cleanup really
	// use: the 10s bound plus the 2s settle. A window may run into the rest.
	briefCaptureNeed = 12 * time.Second
)

// deliver sends the brief and waits for the pane to take it up.
func (a *App) deliver(ctx context.Context, kind, pane, brief string) error {
	initial, e := a.sendBrief(ctx, kind, pane, brief)
	if e != nil {
		return e
	}
	_, e = a.confirmBrief(ctx, kind, pane, brief, initial)
	return e
}

// sendBrief puts the brief into the pane and returns the screen it saw first.
// It refuses before sending when the node budget cannot hold the submit
// window, so no pane is ever handed a brief it cannot be confirmed to have
// taken (requireSubmitWindow).
func (a *App) sendBrief(ctx context.Context, kind, pane, brief string) (string, error) {
	return a.sendBriefTracking(ctx, kind, pane, brief, nil)
}

// codexInitialScreen waits for the composer and a fresh idle status on the
// agent in the pane returned by this spawn's tab create.
func (a *App) codexInitialScreen(ctx context.Context, s Spawn, launch Launch, pane string, deadline time.Time, session *HarnessSession) (string, error) {
	readCtx, cancel := context.WithTimeout(ctx, deadline.Sub(a.Now()))
	defer cancel()
	for readCtx.Err() == nil && a.Now().Before(deadline) {
		screen, err := a.visible(readCtx, pane)
		if err != nil {
			if readCtx.Err() != nil {
				break
			}
			return "", err
		}
		if err = codexStartupPrompt(screen, s.CWD); err != nil {
			return "", err
		}
		agents, err := a.agents(readCtx)
		if err != nil {
			if readCtx.Err() != nil {
				break
			}
			return "", err
		}
		var matched *Agent
		for i := range agents {
			agent := &agents[i]
			if agent.Pane != pane {
				continue
			}
			if matched != nil || !matchesSpawnAgent(*agent, s, "codex") {
				return "", fail(exitStateConflict, "spawn pane identity changed before submission")
			}
			matched = agent
		}
		if matched == nil {
			return "", fail(exitStateConflict, "spawn pane has no agent identity before submission")
		}
		if readCtx.Err() != nil || !a.Now().Before(deadline) {
			break
		}
		liveSession := FindHarnessSession([]Agent{*matched}, pane, "codex")
		if liveSession.ID != "unknown" {
			if session.ID != "unknown" && *session != liveSession {
				return "", fail(exitStateConflict, "spawn pane session changed before submission")
			}
			*session = liveSession
		}
		if (matched.Status == "idle" || matched.Status == "done") && a.codexComposerReady(screen, s.CWD, launch) {
			return screen, nil
		}
		if err = a.Sleep(readCtx, time.Second); err != nil && readCtx.Err() == nil {
			return "", err
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "", fail(exitSubmitUnconfirmed, "agent must be idle before initial brief and the Codex composer must be ready")
}

var codexContextFooter = regexp.MustCompile(`^Context [0-9]{1,3}%$`)

// CodexDividerLine accepts only a rule row at column 0. Codex indents every
// continuation row of typed or pasted input by two spaces, so a brief's own
// all-rule line is drawn indented and must stay payload, or composer content
// (hk 8913).
func CodexDividerLine(line string) bool {
	return strings.HasPrefix(line, "─") && strings.Trim(line, " \t─") == ""
}

func (a *App) codexComposerReady(screen, cwd string, launch Launch) bool {
	// Codex uses the same marker for old turns and current input. Check the
	// last marker and reject an assistant response or wrapped input after it.
	lines := cleanScreen(screen)
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if strings.HasPrefix(line, "• ") {
			return false
		}
		if line != "›" && !strings.HasPrefix(line, "› ") {
			continue
		}
		if line != "›" && line != "› Ask Codex to do anything" {
			return false
		}
		// Codex draws unsent follow-ups above an empty composer, which still
		// shows the placeholder. A brief sent now would join that queue.
		if codexQueueShownAbove(lines, i) {
			return false
		}
		nextIndex := i + 1
		if nextIndex < len(lines) && CodexDividerLine(lines[nextIndex]) {
			nextIndex++
		}
		if nextIndex == len(lines) {
			return true
		}
		next := strings.TrimSpace(lines[nextIndex])
		return next == "" || codexContextFooter.MatchString(next) ||
			strings.Contains(next, " · ") && CodexFooterProof(next, launch.ModelID, launch.Effort, cwd, a.Home)
	}
	return false
}

// codexQueueHeadings title the rows Codex draws above its composer for messages
// it holds unsent. It is the list in node_reap.go (nodeCodexQueueHeadings),
// which this package cannot import.
var codexQueueHeadings = []string{
	"• Messages to be submitted after next tool call",
	"• Messages to be submitted at end of turn",
	"• Queued follow-up inputs",
}

// codexQueueShownAbove reports whether the composer row at lines[composer] sits
// under a queue preview: a heading, then indented rows for each queued message.
func codexQueueShownAbove(lines []string, composer int) bool {
	for i := composer - 1; i >= 0; i-- {
		line := lines[i]
		if CodexDividerLine(line) {
			continue
		}
		if strings.TrimSpace(line) == "" || line[0] == ' ' || line[0] == '\t' {
			continue
		}
		for _, heading := range codexQueueHeadings {
			if strings.HasPrefix(line, heading) {
				return true
			}
		}
		return false
	}
	return false
}

// The startup phrases alone can be quoted in a turn. Require the menu
// and its last key hint at the bottom of the visible pane, including wraps.
var hooksMenu = regexp.MustCompile(`(?m)^ *(?:› )?1\. review hooks\s+` +
	`(?:› )?2\. trust all and continue\s+(?:› )?3\. continue without trusting` +
	`(?:\s+\(hooks\s+\S+\s+run\))?\s+enter confirm · esc skip\z`)
var trustMenu = regexp.MustCompile(`(?m)^ *(?:› )?1\. (?:` +
	`trust and continue\s+(?:› )?2\. quit\s+enter continue(?: and create sandbox)? · esc quit|` +
	`yes, continue\s+(?:› )?2\. no, quit\s+press enter to continue)\z`)

func lateCodexPrompt(screen string) string {
	screen = strings.ToLower(strings.TrimSpace(strings.Join(cleanScreen(screen), "\n")))
	switch {
	case codexHooksReviewPrompt(screen) && hooksMenu.MatchString(screen):
		return "hooks_review"
	case codexTrustPrompt(screen) && trustMenu.MatchString(screen):
		return "trust_prompt"
	}
	return ""
}

func codexStartupPrompt(screen, cwd string) error {
	if codexTrustPrompt(screen) {
		return trustPromptError(cwd)
	}
	if codexHooksReviewPrompt(screen) {
		return hooksReviewError()
	}
	return nil
}

// sendBriefTracking marks the input as possibly delivered immediately before
// the first mutating command; a lost transport response cannot prove it failed.
func (a *App) sendBriefTracking(ctx context.Context, kind, pane, brief string, mayHaveSent func()) (string, error) {
	before, e := a.paneAgent(ctx, pane)
	if e != nil {
		return "", e
	}
	if before.Status != "idle" && before.Status != "done" {
		return "", fail(exitSubmitUnconfirmed, "agent must be idle before initial brief")
	}
	initial, e := a.visible(ctx, pane)
	if e != nil {
		return "", e
	}
	if e = a.refusePaneDialog(kind, pane, initial); e != nil {
		return "", e
	}
	if kind == "codex" {
		if e = codexStartupPrompt(initial, "pane "+pane); e != nil {
			return "", e
		}
	}
	if e = a.submitInitialBrief(ctx, kind, pane, brief, mayHaveSent); e != nil {
		return "", e
	}
	return initial, nil
}

func (a *App) submitInitialBrief(ctx context.Context, kind, pane, brief string, mayHaveSent func()) error {
	if e := a.requireSubmitWindow(ctx); e != nil {
		return e
	}
	if mayHaveSent != nil {
		mayHaveSent()
	}
	if kind == "cmd" {
		if e := a.must(ctx, "herdr", "pane", "send-text", pane, brief); e != nil {
			return e
		}
		if e := a.must(ctx, "herdr", "pane", "send-keys", pane, "return"); e != nil {
			return e
		}
	} else {
		if e := a.must(ctx, "herdr", "agent", "prompt", pane, brief); e != nil {
			return e
		}
	}
	return nil
}

// briefConfirm is what confirmBrief observed on the way to a landing proof
// (hk 6483): a brief the TUI drew only after herdr reported working, or a
// readable composer that needed the one late Return. The spawn records it, so
// the late-composer case can be counted.
type briefConfirm struct {
	KeepStartupPane bool   // working or session evidence rules out identity-only cleanup
	StartupScreen   string // a late Codex dialog, still subject to the close proof
	LoginScreen     bool   // confirmBrief stopped on a screen matching loginscreen.Matches
	LateComposer    bool   // the brief was still in the composer after the landing proof
	LateReturn      bool   // the one late Return was sent to a working pane
}

// confirmBrief waits, within the submit window, for the sent brief to start a
// turn on the pane. initial is the screen sendBrief saw before sending.
func (a *App) confirmBrief(ctx context.Context, kind, pane, brief, initial string) (briefConfirm, error) {
	var e error
	var confirmed briefConfirm
	timeout, retry := a.briefSubmitWindow()
	clamped := false
	// A node runs the spawn under its node budget (submitBudgetSource). Refuse with 76 and the
	// capture before that budget expires, or the node reports a bare timeout.
	// requireSubmitWindow held at least the minimum window when the brief was
	// sent. The send can take seconds of it, so the floor may use the slack of
	// the reserve but never the time the capture and cleanup need: the window
	// ends before the node deadline however long the send took (hk 5174).
	if left, bounded := a.submitBudgetLeft(ctx); bounded {
		hard := left + briefSubmitReserve - briefCaptureNeed
		if left < timeout {
			timeout, clamped = max(left, min(a.submitFloor(), hard)), true
		}
		if hard < timeout {
			timeout, clamped = hard, true
		}
		timeout = max(timeout, 0)
	}
	deadline := a.Now().Add(timeout)
	polls := int(timeout / time.Second)
	nextReturn := a.Now().Add(retry)
	residue := false
	settled := false
	lateReturned := false
	useWait := kind != "cmd"
	// Work or a session seen by one poll, from agent wait or agent list, can be
	// gone from the next. Its absence cannot re-establish a pane that never
	// started.
	startupEvidence := false
	observe := func(row Agent) {
		startupEvidence = startupEvidence || row.Status == "working" || row.SessionID() != ""
	}
	pollStatus := func() (string, error) {
		row, err := a.paneAgent(ctx, pane)
		observe(row)
		return row.Status, err
	}
	checkStartup := func(screen string) error {
		if kind != "codex" {
			return nil
		}
		prompt := lateCodexPrompt(screen)
		if prompt == "" || submittedBrief(kind, screen, brief) {
			return nil
		}
		confirmed.StartupScreen = screen
		confirmed.KeepStartupPane = startupEvidence
		return fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: %s session=%s pane=%s", prompt, a.herdrSession(), pane)
	}
	for n := 1; n <= polls && a.Now().Before(deadline); n++ {
		status := ""
		wake := ""
		if useWait {
			left := min(briefSubmitWaitSlice, deadline.Sub(a.Now()), nextReturn.Sub(a.Now()))
			if left >= time.Millisecond {
				r := a.call(ctx, "herdr", "agent", "wait", pane, "--until", "working", "--until", "blocked", "--timeout", fmt.Sprint(left.Milliseconds()))
				var row Agent
				wake, row = briefWaitOutcome(r)
				observe(row)
				if wake == "" {
					useWait = false
				} else if wake == "working" {
					status = wake
				}
			}
		}
		if status == "" {
			status, e = pollStatus()
			if e != nil {
				return confirmed, e
			}
		}
		visible, e := a.visible(ctx, pane)
		if e != nil {
			return confirmed, e
		}
		// A harness at its login screen never takes the brief, and Return would
		// only answer its prompt. Refuse on this poll, so no Return is sent to it.
		// The node saves this capture on the way out (captureFailure), and the
		// hub reads it as a login need (hub_spawn_node.go loginScreenSpawnRefusal).
		if loginscreen.Matches(kind, visible) {
			confirmed.LoginScreen = true
			return confirmed, fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: session=%s pane=%s; harness shows its login screen", a.herdrSession(), pane)
		}
		// hk 11019: the account choice takes no brief either, and Return would
		// end the session there.
		if e = a.refuseAccountPrompt(kind, pane, visible); e != nil {
			return confirmed, e
		}
		// A pasted chip or the brief in the composer is not proof. Require the
		// cold idle pane to start working, corroborated by no unsubmitted chip.
		residue = briefInComposer(kind, visible, brief)
		if !residue {
			// A real dialog contradicts a working transition, even if the
			// launch status raced ahead of the TUI. Never publish or retry it.
			if e = checkStartup(visible); e != nil {
				return confirmed, e
			}
		}
		if !residue && (status == "working" || submittedBrief(kind, visible, brief) && !submittedBrief(kind, initial, brief)) {
			// hk 6483: a loaded host can report working before its TUI draws the
			// typed text, so this read can miss a brief still in the composer.
			// Settle once, inside the window, and read the composer again before
			// landing. Nothing lands while that read still holds the brief.
			if !settled && composerReadable(kind) {
				settled = true
				if settle := min(briefSubmitSettle, deadline.Sub(a.Now())); settle > 0 {
					if e = a.Sleep(ctx, settle); e != nil {
						return confirmed, e
					}
				}
				visible, e = a.visible(ctx, pane)
				if e != nil {
					return confirmed, e
				}
				// A notice drawn during the settle means nothing was sent.
				if e = a.refuseAccountPrompt(kind, pane, visible); e != nil {
					return confirmed, e
				}
				residue = briefInComposer(kind, visible, brief)
				if !residue {
					if e = checkStartup(visible); e != nil {
						return confirmed, e
					}
					return confirmed, nil
				}
				status, e = pollStatus()
				if e != nil {
					return confirmed, e
				}
				confirmed.LateComposer = true
			} else {
				return confirmed, nil
			}
		}
		// hk 11229: a Devin pane whose first prompt met the free limit is idle
		// again, with the brief as its last turn above the limit banner. It
		// landed; nothing more is typed here, and the stop is handled later.
		if !residue && devinBriefLanded(kind, status, visible, initial, brief, a.Now()) {
			return confirmed, nil
		}
		// hk 6483: the brief in a readable composer while the agent reports
		// working never gets the idle retry, and the pane is left holding it at
		// rc 76. One Return submits it. A blocked pane keeps today's refusal: it
		// is waiting on a dialog, and Return there would confirm the dialog's
		// default instead of submitting the brief (submitKeyAllowed). The
		// once-per-spawn limit keeps a genuinely busy agent from repeated
		// Returns, and the gate needs the whole brief so a still-drawing paste
		// is never submitted truncated.
		if residue && !lateReturned && status == "working" && briefReadyToReturn(kind, visible, brief) {
			lateReturned = true
			confirmed.LateComposer = true
			confirmed.LateReturn = true
			if e = a.pressReturn(ctx, kind, pane); e != nil {
				return confirmed, e
			}
			nextReturn = a.Now().Add(retry)
		}
		if !useWait || wake != "timeout" {
			if e = a.Sleep(ctx, time.Second); e != nil {
				return confirmed, e
			}
		}
		// Retry the submit key, never paste a second copy of an ambiguous payload.
		// The cadence is wall-clock: one poll can take seconds on a loaded host.
		if !a.Now().Before(nextReturn) && n < polls && a.Now().Before(deadline) && submitKeyAllowed(kind, status, residue) {
			// The retry follows a sleep. A startup menu can have replaced
			// the composer since the poll that found the residue.
			if kind == "codex" {
				visible, e = a.visible(ctx, pane)
				if e != nil {
					return confirmed, e
				}
				if !briefInComposer(kind, visible, brief) {
					// Let the next poll judge the new screen with fresh status.
					continue
				}
			}
			nextReturn = a.Now().Add(retry)
			if e = a.pressReturn(ctx, kind, pane); e != nil {
				return confirmed, e
			}
		}
	}
	note := ""
	if residue {
		note = "; brief still in composer"
	}
	if confirmed.LateComposer {
		note += "; late composer: brief was still in the composer after the landing proof"
	}
	if clamped {
		note += fmt.Sprintf("; window cut to %ds by the node budget, which is %s", int(timeout/time.Second), submitBudgetSource)
	}
	if note != "" {
		return confirmed, fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: session=%s pane=%s; no working transition or submitted brief turn%s", a.herdrSession(), pane, note)
	}
	return confirmed, fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: session=%s pane=%s; no working transition or submitted brief turn", a.herdrSession(), pane)
}

// pressReturn presses Return in the scope the kind's submit key lives in.
func (a *App) pressReturn(ctx context.Context, kind, pane string) error {
	scope := "agent"
	if kind == "cmd" {
		scope = "pane"
	}
	// The caller's screen can be a second old, so the pane is read again right
	// before the keypress (hk 11019), at the agent level the key goes to. The
	// confirm loop's own pane reads are not part of this check.
	if kind == "claude" || kind == "agy" {
		screen, e := a.agentVisible(ctx, pane)
		if e != nil {
			return e
		}
		if e = a.refusePaneDialog(kind, pane, screen); e != nil {
			return e
		}
	}
	return a.must(ctx, "herdr", scope, "send-keys", pane, "return")
}

// refuseAccountPrompt refuses to type or press in a claude pane whose visible
// screen shows Claude's account choice or the notice of it (hk 11019).
func (a *App) refuseAccountPrompt(kind, pane, screen string) error {
	if kind != "claude" || !claudeaccount.PromptShown(screen) {
		return nil
	}
	return fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: session=%s pane=%s; account_prompt: the pane waits at Claude's account choice, so nothing more is typed or pressed", a.herdrSession(), pane)
}

// refusePaneDialog is the check before the brief is typed or Return is pressed:
// refuseAccountPrompt, and agy's plan-limit dialog (hk 11936), whose
// preselected row buys a plan. The confirm polls do not ask about agy's dialog:
// an agy brief lands on a working report, and a limit met on that first turn is
// the quota stop's to handle.
func (a *App) refusePaneDialog(kind, pane, screen string) error {
	if quotastop.AgyQuotaDialogShown(kind, screen) {
		return fail(exitSubmitUnconfirmed, "BRIEF_SUBMISSION_UNCONFIRMED: session=%s pane=%s; agy_quota_dialog: the pane waits at agy's plan-limit dialog, so nothing more is typed or pressed", a.herdrSession(), pane)
	}
	return a.refuseAccountPrompt(kind, pane, screen)
}

// briefWaitOutcome accepts only the lifecycle responses understood by deliver.
// It also returns the row of an agent_info reply, whatever status it reports.
func briefWaitOutcome(r Result) (string, Agent) {
	var reply struct {
		Result struct {
			Type  string `json:"type"`
			Agent *Agent `json:"agent"`
		} `json:"result"`
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(firstNonempty(r.Out, r.Err)), &reply) != nil {
		return "", Agent{}
	}
	if r.Code != 0 && reply.Error.Code == "timeout" {
		return "timeout", Agent{}
	}
	if r.Code == 0 && reply.Result.Type == "agent_info" && reply.Result.Agent != nil {
		row := *reply.Result.Agent
		switch row.Status {
		case "working", "blocked":
			return row.Status, row
		}
		return "", row
	}
	return "", Agent{}
}

// briefSubmitWindow is how long deliver waits for a turn to start and how often
// it repeats the submit key. A loaded host starts turns late; see docs/config.md.
func (a *App) briefSubmitWindow() (timeout, retry time.Duration) {
	return time.Duration(integer(a.Config.Local, "brief_submit_timeout_ms", defaultBriefSubmitTimeoutMS)) * time.Millisecond,
		time.Duration(integer(a.Config.Local, "brief_submit_retry_ms", defaultBriefSubmitRetryMS)) * time.Millisecond
}

// submitKeyAllowed keeps Return away from a pane that could take it as an
// answer. Return confirms a dialog's default, so only an idle pane gets one;
// where the composer is readable, it must visibly still hold the brief.
func submitKeyAllowed(kind, status string, residue bool) bool {
	if status != "idle" && status != "done" {
		return false
	}
	if kind == "codex" || kind == "claude" {
		return residue
	}
	return true
}

// A pasted screen can carry its own selection arrow. When the rows
// following an earlier prompt spell the full brief, its arrows are payload.
// Keep the last real prompt as the boundary for all three submission checks.
func codexBriefPrompt(lines []string, index int, brief string) bool {
	if !strings.HasPrefix(strings.TrimSpace(lines[index]), "› ") {
		return false
	}
	if !strings.Contains(brief, "› ") {
		return true
	}
	for start := index - 1; start >= 0; start-- {
		if CodexDividerLine(lines[start]) || strings.HasPrefix(lines[start], "• ") {
			break
		}
		if !strings.HasPrefix(strings.TrimSpace(lines[start]), "› ") {
			continue
		}
		payload := compact(strings.TrimPrefix(strings.TrimSpace(lines[start]), "› ") + strings.Join(lines[start+1:index+1], ""))
		if strings.HasPrefix(compact(brief), payload) {
			return false
		}
	}
	return true
}

// A prompt marker alone can be the editor. Require the exact payload followed
// by an assistant turn; this also proves a brief that finished between reads.
func submittedBrief(kind, screen, brief string) bool {
	if kind == "claude" {
		return claudeSubmittedBrief(cleanScreen(screen), brief)
	}
	if kind != "codex" {
		return false
	}
	lines := cleanScreen(screen)
	for i, line := range lines {
		if !codexBriefPrompt(lines, i, brief) {
			continue
		}
		for j := i + 1; j < len(lines); j++ {
			if CodexDividerLine(lines[j]) {
				continue
			}
			if codexBriefPrompt(lines, j, brief) {
				break
			}
			if strings.HasPrefix(strings.TrimSpace(lines[j]), "• ") {
				payload := strings.TrimPrefix(strings.TrimSpace(line), "› ")
				beforeDivider := true
				for _, row := range lines[i+1 : j] {
					if CodexDividerLine(row) {
						beforeDivider = false
					} else if beforeDivider {
						payload += row
					}
				}
				if compact(payload) == compact(brief) {
					return true
				}
				break
			}
		}
	}
	return false
}

func compact(s string) string { return strings.Join(strings.Fields(s), "") }

func briefInComposer(kind, screen, brief string) bool {
	if strings.Contains(screen, "[Pasted text") {
		return true
	}
	if kind == "claude" {
		return claudeBriefInComposer(cleanScreen(screen), brief)
	}
	if kind != "codex" {
		return false
	}
	lines := cleanScreen(screen)
	for i := len(lines) - 1; i >= 0; i-- {
		if codexBriefPrompt(lines, i, brief) {
			end := codexComposerEnd(lines, i)
			tail := lines[i:end]
			return strings.Contains(compact(strings.Join(tail, "")), compact(brief)) && !submittedBrief(kind, strings.Join(tail, "\n"), brief)
		}
	}
	return false
}

// composerReadable reports whether briefInComposer can see kind's composer, so
// a late-drawn brief is detectable there and nowhere else (hk 6483).
func composerReadable(kind string) bool {
	return kind == "claude" || kind == "codex"
}

// briefReadyToReturn reports whether the screen shows the whole brief in a
// readable composer, so one Return submits the payload rather than a partial
// draw. A pasted chip counts: the pane buffered the whole paste. An empty
// composer never qualifies, and neither does a prefix still being drawn
// (hk 6483).
func briefReadyToReturn(kind, screen, brief string) bool {
	if !composerReadable(kind) || brief == "" {
		return false
	}
	needle := compact(brief)
	if kind == "claude" {
		lines := cleanScreen(screen)
		if strings.Contains(claudeComposerBody(lines), "[Pasted text") {
			return true
		}
		text := claudeComposerText(lines)
		return text != "" && text == needle
	}
	lines := cleanScreen(screen)
	for i := len(lines) - 1; i >= 0; i-- {
		if !codexBriefPrompt(lines, i, brief) {
			continue
		}
		end := codexComposerEnd(lines, i)
		tail := strings.Join(lines[i:end], "\n")
		if strings.Contains(tail, "[Pasted text") {
			return true
		}
		return strings.Contains(compact(tail), needle) && !submittedBrief(kind, tail, brief)
	}
	return false
}

func codexComposerEnd(lines []string, start int) int {
	for i := start + 1; i < len(lines); i++ {
		if CodexDividerLine(lines[i]) {
			return i
		}
	}
	return len(lines)
}

// claudePromptLines lists the rows carrying Claude Code's prompt marker; the
// last one is the composer and any earlier one is a submitted turn.
func claudePromptLines(lines []string) []int {
	var rows []int
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "❯") {
			rows = append(rows, i)
		}
	}
	return rows
}

func claudeRule(line string) bool {
	line = strings.TrimSpace(line)
	return line != "" && strings.Trim(line, "─") == ""
}

// claudeComposerBody is the last prompt row's composer as drawn, before any
// compaction, so a pasted-text chip is still readable there.
func claudeComposerBody(lines []string) string {
	rows := claudePromptLines(lines)
	if len(rows) == 0 {
		return ""
	}
	var body []string
	for _, line := range lines[rows[len(rows)-1]:] {
		if claudeRule(line) {
			break
		}
		body = append(body, line)
	}
	return strings.Join(body, "")
}

// claudeComposerText is that composer, marker stripped and compacted.
func claudeComposerText(lines []string) string {
	if len(claudePromptLines(lines)) == 0 {
		return ""
	}
	return compact(strings.TrimPrefix(compact(claudeComposerBody(lines)), "❯"))
}

// claudeBriefInComposer also accepts a prefix: a loaded pane draws the typed
// text a piece at a time, and part of the brief is still unsubmitted text.
func claudeBriefInComposer(lines []string, brief string) bool {
	if len(claudePromptLines(lines)) == 0 {
		return false
	}
	text := claudeComposerText(lines)
	return text != "" && strings.HasPrefix(compact(brief), text)
}

// A turn shows as the brief under a prompt marker above the composer.
func claudeSubmittedBrief(lines []string, brief string) bool {
	rows := claudePromptLines(lines)
	if len(rows) < 2 {
		return false
	}
	composer := rows[len(rows)-1]
	for _, row := range rows[:len(rows)-1] {
		if strings.HasPrefix(strings.TrimPrefix(compact(strings.Join(lines[row:composer], "")), "❯"), compact(brief)) {
			return true
		}
	}
	return false
}

func codexTrustPrompt(screen string) bool {
	s := strings.ToLower(normalized(screen))
	legacy := strings.Contains(s, "do you trust the contents of this directory?") && strings.Contains(s, "yes, continue") && strings.Contains(s, "no, quit")
	current := strings.Contains(s, "folder access") && strings.Contains(s, "trust this folder?") && strings.Contains(s, "trust and continue") && strings.Contains(s, "2. quit")
	return legacy || current
}

func trustPromptError(cwd string) error {
	return fail(exitTrustPrompt, "WORKSPACE_TRUST_REQUIRED: Codex directory trust prompt for %s; brief withheld; approve only this worktree in the executing CODEX_HOME", cwd)
}

// codexHooksReviewPrompt reports Codex's startup "Hooks need review" screen,
// shown before the composer when hooks are new or changed. It matches the title
// and two of the three choices, which every width renders (a narrow terminal
// wraps the explanatory line and the third choice, so those are not matched
// whole). The strings come from codex-rs/tui/src/startup_hooks_review.rs at tag
// rust-v0.166.0 (selection_view_params) and its rendered snapshots
// codex-rs/tui/src/snapshots/codex_tui__startup_hooks_review__tests__startup_hooks_review_prompt*.snap
// (testdata/codex-hooks-review-fixtures.md). panewire only detects the screen;
// hook trust is the host owner's decision.
func codexHooksReviewPrompt(screen string) bool {
	s := strings.ToLower(normalized(screen))
	return strings.Contains(s, "hooks need review") && strings.Contains(s, "trust all and continue") && strings.Contains(s, "continue without trusting")
}

func hooksReviewError() error {
	return fail(exitTrustPrompt, "HOOKS_REVIEW_REQUIRED: Codex is waiting at its Hooks need review screen; brief withheld; the host owner reviews the hooks in Codex on this host (the executing CODEX_HOME), then respawn")
}

func (a *App) checkTrustPrompt(ctx context.Context, kind, pane, cwd string) error {
	if kind == "codex" {
		if screen, e := a.visible(ctx, pane); e == nil {
			if codexTrustPrompt(screen) {
				return trustPromptError(cwd)
			}
			if codexHooksReviewPrompt(screen) {
				return hooksReviewError()
			}
		}
	}
	return nil
}

// laneRegisterRetryDelay is the pause before the one retry of a failed hub lane
// registration; a hub that dropped one request usually answers the next.
const laneRegisterRetryDelay = time.Second

// lanePutRequest is one lane registration. Takeover names the predecessor job
// whose lane row this write moves to the requested pane: a --parent-job
// successor keeps the lane the task's findings are addressed to, which may be
// named differently from the successor's own label.
type lanePutRequest struct {
	Lane     string
	Machine  string
	Pane     string
	Job      string
	Parent   string
	Takeover string
	Role     string
}

// laneRegistration is the row a successful registration holds. A takeover can
// move a row named differently from the requested lane, so the name comes from
// the hub's answer, not from the request.
type laneRegistration struct {
	Lane    string
	Machine string
	Pane    string
	Parent  string
}

// answer reads the published row from a hub lane projection. An answer with no
// readable route falls back to the requested row: a write without a takeover
// always lands under the requested name.
func (req lanePutRequest) answer(raw []byte) laneRegistration {
	fallback := laneRegistration{Lane: req.Lane, Machine: req.Machine, Pane: req.Pane, Parent: req.Parent}
	var projection struct {
		Lane    string `json:"lane"`
		Machine string `json:"machine"`
		Pane    string `json:"pane"`
		Parent  string `json:"parent"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &projection) != nil {
		return fallback
	}
	if projection.Lane == "" || len(projection.Lane) > 128 || projection.Machine == "" || projection.Pane == "" {
		return fallback
	}
	return laneRegistration{Lane: projection.Lane, Machine: projection.Machine, Pane: projection.Pane, Parent: projection.Parent}
}

// laneNamePattern mirrors the hub's LaneNamePattern for the lane a task names:
// the fleet package cannot import the root, and a name the hub would refuse is
// not offered as a takeover hint.
var laneNamePattern = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)

// registerLaneWithRetry registers the lane and, when the hub refuses or is
// unreachable, tries once more. A local configuration refusal (exitConfig) is
// deterministic, so it is not retried. Each failed attempt is logged with its
// cause; the published row of the last attempt is returned.
func (a *App) registerLaneWithRetry(ctx context.Context, req lanePutRequest) (laneRegistration, error) {
	registration, e := a.registerLane(ctx, req)
	if e == nil {
		return registration, nil
	}
	a.warn("lane registration failed (session=%s machine=%s pane=%s): %v", a.herdrSession(), req.Machine, req.Pane, e)
	if ErrorCode(e) == exitConfig {
		return laneRegistration{}, e
	}
	if a.Sleep(ctx, laneRegisterRetryDelay) != nil {
		return laneRegistration{}, e
	}
	registration, e = a.registerLane(ctx, req)
	if e != nil {
		a.warn("lane registration failed again (session=%s machine=%s pane=%s): %v", a.herdrSession(), req.Machine, req.Pane, e)
		return laneRegistration{}, e
	}
	return registration, nil
}

// laneRefused reports whether a lane registration error is the hub's refusal
// rather than a transport or daemon failure. Both routes keep the CLI's
// refusal line, so the code reads the same either way.
func laneRefused(e error) bool {
	text := e.Error()
	return strings.Contains(text, "lanes rejected by hub") || strings.Contains(text, "lanes rejected: ")
}

// laneUnregisteredAtSpawn is the failure line of a LANE_UNREGISTERED notice
// sent at the spawn, after the one retry (announceLaneUnregistered).
const laneUnregisteredAtSpawn = "hub lane registration failed after one retry; this pane's findings are not routed"

// laneUnregisteredText is the LANE_UNREGISTERED notice both senders write: the
// spawn itself (announceLaneUnregistered) and the node's reconcile pass
// (noticeNodeLaneUnregistered). failure says how the registration failed and
// reason is the redacted last cause, or "". The text carries neither the word
// READY nor ESC, which the wait loop reads as job outcomes.
func laneUnregisteredText(job, lane, machine, pane, parent, failure, reason string) string {
	text := fmt.Sprintf("[%s] LANE_UNREGISTERED | lane=%s machine=%s pane=%s | %s | fix: panewire lanes add %s --machine %s --pane %s --parent %s", job, lane, machine, pane, failure, lane, machine, pane, parent)
	if reason != "" {
		text += " | reason=" + reason
	}
	return text
}

// emitLaneUnregistered sends the notice to the parent lane under the job's
// stable event id, and returns the emit's result.
func (a *App) emitLaneUnregistered(ctx context.Context, job, label, parent, pane, machine, text string) Result {
	args := []string{"emit", "--kind", "lane.event", "--lane", parent, "--type", "blocked", "--event-id", job + "-lane-unregistered", "--label", label, "--host", machine, "--pane", pane, "--inbox-root", filepath.Dir(a.Jobs), "--text", text}
	return a.call(ctx, "panewire", args...)
}

// announceLaneUnregistered tells the lane that owns the spawn that this pane's
// findings and escalations have no hub route: a lane.event to the parent lane
// (the owner for a worker, the parent for a builder). It runs for a spawn no
// node loop stands behind; a spawn the node executes leaves the notice to the
// node's reconcile pass (spawn).
func (a *App) announceLaneUnregistered(ctx context.Context, s Spawn, lane, parent, pane, machine string) {
	text := laneUnregisteredText(s.Job, lane, machine, pane, parent, laneUnregisteredAtSpawn, s.laneError)
	if r := a.emitLaneUnregistered(ctx, s.Job, s.Label, parent, pane, machine, text); r.Code != 0 {
		a.warn("LANE_UNREGISTERED event to %s not delivered (rc=%d): %s", parent, r.Code, strings.TrimSpace(r.Err))
		_ = a.event(ctx, s.Job, "job.relay_failed", map[string]any{"kind": "lane.event", "exit": r.Code})
	}
}

// laneSecretRE matches a credential-looking key=value pair in a CLI error.
var laneSecretRE = regexp.MustCompile(`(?i)\b(token|secret|password|authorization|client_secret)\s*[=:]\s*\S+`)

// laneFailureReason turns a lane registration error into the bounded,
// single-line, redacted reason recorded in the receipt and the notice.
func laneFailureReason(e error) string {
	return SanitizeFailureDetail(e.Error())
}

// SanitizeFailureDetail bounds and redacts a diagnostic before it leaves the node.
func SanitizeFailureDetail(text string) string {
	msg := strings.Join(strings.Fields(text), " ")
	msg = laneSecretRE.ReplaceAllString(msg, "$1=<redacted>")
	return strings.ToValidUTF8(clip(msg, 240), "")
}

// registerLane registers a spawned lane with the hub. On a node the daemon
// already holds the hub credential, so the socket route goes first; the
// fleet-config `lanes add` command stays for hosts where no daemon answers.
func (a *App) registerLane(ctx context.Context, req lanePutRequest) (laneRegistration, error) {
	if registration, e := a.registerLaneThroughDaemon(ctx, req); !errors.Is(e, errLaneDaemonAbsent) {
		return registration, e
	}
	if str(a.Config.Hub, "hub_url") == "" {
		return laneRegistration{}, fail(exitConfig, "hub lane config missing")
	}
	args := []string{"lanes", "add", req.Lane, "--machine", req.Machine, "--pane", req.Pane, "--parent", req.Parent}
	if req.Job != "" {
		args = append(args, "--job", req.Job)
	}
	if req.Takeover != "" {
		args = append(args, "--takeover", req.Takeover)
	}
	args = append(args, a.laneHubArgs(req.Role)...)
	for i, arg := range args {
		if arg != "--hub-token-env" || i+1 == len(args) {
			continue
		}
		env, e := envfile.Load(args[i+1])
		if id := env["HUB_MACHINE_ID"]; e == nil && id != "" && id != "operator" && id != req.Machine {
			return laneRegistration{}, fail(exitConfig, "LANE_SESSION_MACHINE_MISMATCH: session=%s route=%s credential_machine=%s; configure hub.session_machine_ids and hub.session_lanes_token_envs together", a.herdrSession(), req.Machine, id)
		}
	}
	r := a.call(ctx, "panewire", args...)
	if e := check(r, "lanes add"); e != nil {
		return laneRegistration{}, e
	}
	return req.answer([]byte(r.Out)), nil
}

func (a *App) laneHubArgs(role string) []string {
	c := a.Config
	c.Hub = maps.Clone(a.Config.Hub)
	if tokens, ok := c.Hub["session_lanes_token_envs"].(map[string]any); ok {
		if token := str(tokens, a.herdrSession()); token != "" {
			c.Hub["lanes_token_env"] = token
		}
	}
	return c.hubArgs(role)
}
func (a *App) hubGate(ctx context.Context, cwd, pool string) error {
	if str(a.Config.Hub, "hub_token_env") == "" {
		return nil
	}
	if !validID(pool) {
		return fail(exitConfig, "quota gate response lacks pool")
	}
	args := []string{"place", "--class", "worker", "--cwd", cwd, "--pool", pool, "--hub-url", str(a.Config.Hub, "hub_url"), "--hub-token-env", str(a.Config.Hub, "hub_token_env")}
	if v := str(a.Config.Hub, "hub_cf_env"); v != "" {
		args = append(args, "--hub-cf-env", v)
	}
	r := a.call(ctx, "panewire", args...)
	switch r.Code {
	case 0:
		return nil
	case 4:
		a.warn("hub quota unavailable; using local gate")
		return nil
	case 2, 5, 6, 70:
		return check(r, "hub quota policy")
	default:
		return fail(exitConfig, "hub quota policy failed closed")
	}
}

// procName is a process's lowercased executable name without a Windows-style
// ".exe" suffix (in any case): Claude Code's native installer links claude to claude.exe, so the
// foreground process can report either name.
func procName(argv0 string) string {
	name := argv0
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}
	return strings.TrimSuffix(strings.ToLower(name), ".exe")
}

// herdr on Linux reports argv and name but no argv0, so the foreground check
// falls back to argv[0], then the process name.
func firstArg(argv []string) string {
	if len(argv) == 0 {
		return ""
	}
	return argv[0]
}
