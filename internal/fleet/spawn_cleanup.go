package fleet

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/loginscreen"
)

const FailedSpawnCloseSettle = 2 * time.Second

// FailedSpawnUnconfirmed is the closed phrase of the refusal a failed spawn's
// cleanup gives when the pane is not provably the one it launched. The hub
// matches it in a landing refusal to re-check the pane (hub_spawn_async.go).
const FailedSpawnUnconfirmed = "pane identity or status is unconfirmed"

// A failed landing can leave its own harness starting in the pane. Close only
// when the pane identity still matches. A confirmed session must still match.
// Before a Codex brief is sent, an unconfirmed session can use pane identity.
func (a *App) closeFailedSpawn(ctx context.Context, s Spawn, pane, kind string, expected HarnessSession, briefMayHaveBeenSent, readinessTimedOut bool) error {
	err := a.closeFailedSpawnPane(ctx, s, pane, kind, expected, briefMayHaveBeenSent, readinessTimedOut, "")
	if err == nil && s.registeredLane != nil {
		// The pane is closed, so its lane row routes to nothing. A failure
		// leaves the row for the hub's release of rows whose panes are gone.
		if e := a.removeLane(ctx, *s.registeredLane); e != nil {
			a.warn("lane retained: %v", e)
		}
	}
	if err != nil {
		a.recordCleanupRefused(ctx, s, pane, kind, err)
	}
	return err
}

// recordCleanupRefused writes the receipt for a pane the cleanup kept open; the
// pane stays open and the receipt lets reap tools find it by id.
func (a *App) recordCleanupRefused(ctx context.Context, s Spawn, pane, kind string, err error) {
	if e := a.event(ctx, s.Job, "job.cleanup_refused", map[string]any{"pane_id": pane, "label": s.Label, "kind": kind, "reason": err.Error()}); e != nil {
		a.warn("cleanup receipt for pane %s failed: %v", pane, e)
	}
}

// createdTabID is the tab id in herdr's tab create answer, which nests the tab
// as result.tab.tab_id beside result.root_pane (the flat tab_id key is absent
// there, so reading it gave "" for every create). Empty when the answer has no
// tab object.
func createdTabID(created map[string]any) string {
	tab, _ := created["tab"].(map[string]any)
	return str(tab, "tab_id")
}

// closeUnstartedSpawn closes the tab a launch created before any harness
// started. Such a pane has no agent record, so closeFailedSpawn cannot prove it;
// the tab is closed by the id the create returned, and only after
// unstartedSpawnPane proves the pane is still the one that create made.
func (a *App) closeUnstartedSpawn(ctx context.Context, s Spawn, tab, pane, kind string) error {
	err := a.unstartedSpawnPane(ctx, s, tab, pane)
	if err == nil {
		err = a.closeCreatedWorkspace(ctx, &createdWorkspace{workspace: s.Workspace, tab: tab, rootPane: pane})
	}
	if err != nil {
		a.recordCleanupRefused(ctx, s, pane, kind, err)
	}
	return err
}

// unstartedSpawnPane proves a pane a failed launch created before its harness
// started is still that bare shell: no agent runs in it, and ownLaunchPane
// proves the rest. Anything else may belong to someone else, so it is refused.
func (a *App) unstartedSpawnPane(ctx context.Context, s Spawn, tab, pane string) error {
	_, err := a.ownLaunchPane(ctx, s, tab, pane, nil)
	return err
}

// ownLaunchPane proves pane is still the shell the launch's create made: exactly
// one pane carries the id, it is in the tab the create returned with the cwd the
// create gave it, and that tab still carries the create's label. The label is
// read from the tab because herdr leaves a bare shell's pane row unlabelled.
//
// With own nil no agent may be in the pane. Otherwise the rows own accepts are
// the attempt's own (ownHalfMadeAgent, or ownCutOffAgent for the restart
// settle); any other row refuses. The returned state names those rows, so a
// caller can compare two reads taken across a settle.
func (a *App) ownLaunchPane(ctx context.Context, s Spawn, tab, pane string, own func(Agent, Spawn) bool) (string, error) {
	if tab == "" {
		return "", fail(exitStateConflict, "failed spawn names no tab; inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return "", err
	}
	var rows []string
	for _, agent := range agents {
		if agent.Pane != pane {
			continue
		}
		if own == nil || !own(agent, s) {
			return "", fail(exitStateConflict, "failed spawn pane runs an agent; inspect panewire find %s on the executing host before cleanup", s.Label)
		}
		rows = append(rows, fmt.Sprintf("%s|%s|%t|%s", agent.Name, agent.Status, agent.Focused, seqText(agent.StateChangeSeq)))
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return "", err
	}
	matches := 0
	var matched Pane
	for _, p := range panes {
		if p.Pane == pane {
			matches++
			matched = p
		}
	}
	if matches != 1 || matched.Tab != tab || matched.CWD == "" || filepath.Clean(matched.CWD) != filepath.Clean(s.CWD) {
		return "", fail(exitStateConflict, "failed spawn pane is not provably the launch's own shell (tab or cwd changed); inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	// herdr puts the create's --label on the tab, not on a bare shell's pane
	// row (herdr 0.9.5: pane rows carry no label until an agent runs there).
	tabs, err := a.tabs(ctx)
	if err != nil {
		return "", err
	}
	labelled := 0
	for _, t := range tabs {
		if t.ID == tab {
			labelled++
			if t.Label != s.Label {
				return "", fail(exitStateConflict, "failed spawn tab changed label; inspect panewire find %s on the executing host before cleanup", s.Label)
			}
		}
	}
	if labelled != 1 {
		return "", fail(exitStateConflict, "failed spawn tab is not provably the launch's own; inspect panewire find %s on the executing host before cleanup", s.Label)
	}
	slices.Sort(rows)
	return fmt.Sprint(rows), nil
}

// ownHalfMadeAgent is an agent row a killed agent start can leave in the
// launch's pane (hk 7409): named after this job, not focused, in the launch's
// cwd when herdr reports one, and not running an agent. Only the statuses that
// claim no live agent qualify, so a working or blocked row is refused.
func ownHalfMadeAgent(agent Agent, s Spawn) bool {
	if agent.Name != s.Label || agent.Focused {
		return false
	}
	if agent.CWD != "" && filepath.Clean(agent.CWD) != filepath.Clean(s.CWD) {
		return false
	}
	switch agent.Status {
	case "", "idle", "done", "unknown":
		return true
	}
	return false
}

// ownCutOffAgent is the restart settle's form of ownHalfMadeAgent for a launch
// of kind (hk 9773). devin and cmd panes are named only once the agent is idle
// (start), so a launch cut off before that leaves a row with no name: it is the
// spawn's own when it is of that same kind and passes every other check. A row
// with another name, another kind or no kind is not.
func ownCutOffAgent(kind string) func(Agent, Spawn) bool {
	return func(agent Agent, s Spawn) bool {
		if agent.Name == "" && (kind == "devin" || kind == "cmd") && agent.Kind == kind {
			agent.Name = s.Label
		}
		return ownHalfMadeAgent(agent, s)
	}
}

// seqText renders a row's state change sequence for comparing two reads; a row
// with no sequence renders as "nil".
func seqText(seq *int64) string {
	if seq == nil {
		return "nil"
	}
	return fmt.Sprint(*seq)
}

// closeKilledAgentStart closes the tab a launch created when its herdr agent
// start was cut by the launch cutoff (hk 7409). The kill can leave no agent
// row, or a half-made one named after this job, so closeFailedSpawn cannot
// prove the pane by identity. The tab is closed only when ownLaunchPane proves
// the create's tab and pane still match and no agent in the pane runs or works,
// and the proof holds across the settle. Anything else keeps the pane: the
// refusal is recorded so the sweep and reap find the pane by id. The caller
// marks the job cleanup_pending (spawn.go).
func (a *App) closeKilledAgentStart(ctx context.Context, s Spawn, tab, pane, kind string) error {
	err := a.proveKilledAgentStart(ctx, s, tab, pane)
	if err == nil {
		err = a.closeCreatedWorkspace(ctx, &createdWorkspace{workspace: s.Workspace, tab: tab, rootPane: pane})
	}
	if err != nil {
		a.recordCleanupRefused(ctx, s, pane, kind, err)
	}
	return err
}

// proveKilledAgentStart is proveLaunchPane with a killed agent start's rows.
func (a *App) proveKilledAgentStart(ctx context.Context, s Spawn, tab, pane string) error {
	return a.proveLaunchPane(ctx, s, tab, pane, ownHalfMadeAgent)
}

// proveLaunchPane reads the pane's proof twice across the settle and requires
// the same state both times.
func (a *App) proveLaunchPane(ctx context.Context, s Spawn, tab, pane string, own func(Agent, Spawn) bool) error {
	first, err := a.ownLaunchPane(ctx, s, tab, pane, own)
	if err != nil {
		return err
	}
	if err = a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
		return err
	}
	second, err := a.ownLaunchPane(ctx, s, tab, pane, own)
	if err != nil {
		return err
	}
	if first != second {
		return fail(exitStateConflict, "failed spawn pane changed during settle; inspect panewire find %s before cleanup", s.Label)
	}
	return nil
}

// keepPaneNotice appends to a launch's failure that its pane stayed open, so the
// caller's text says where the pane is. The exit code of err is kept.
func keepPaneNotice(err error, pane string) error {
	if err == nil {
		return nil
	}
	note := fmt.Sprintf("; pane %s was kept open and the job is marked cleanup_pending for the pane sweep", pane)
	var ee *ExitError
	if errors.As(err, &ee) {
		return fail(ee.Code, "%s%s", ee.Message, note)
	}
	return fmt.Errorf("%w%s", err, note)
}

// A typed brief normally rules out identity-only cleanup. For a late Codex
// startup dialog the failure capture must still match the confirmation poll,
// and the same dialog must survive the guarded close's settle without a session.
func (a *App) closeFailedSpawnPane(ctx context.Context, s Spawn, pane, kind string, expected HarnessSession, briefMayHaveBeenSent, readinessTimedOut bool, startupScreen string) error {
	startup := startupScreen != ""
	if startup && (kind != "codex" || expected.ID != "unknown") {
		return fail(exitStateConflict, "Codex startup pane already has a session")
	}
	allowUnknown := kind == "codex" && !briefMayHaveBeenSent && (readinessTimedOut || expected.ID == "unknown")
	read := func() (Agent, error) {
		row, err := a.failedSpawnPane(ctx, s, pane, kind, expected, briefMayHaveBeenSent && !startup, allowUnknown)
		if err != nil {
			return Agent{}, err
		}
		if startup && (row.Status == "working" || row.SessionID() != "") {
			return Agent{}, fail(exitStateConflict, "Codex startup pane is working or has a session")
		}
		return row, nil
	}
	for {
		first, err := read()
		if err != nil {
			return err
		}
		if err = a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
			return err
		}
		second, err := read()
		if err != nil {
			return err
		}
		if seqText(first.StateChangeSeq) != seqText(second.StateChangeSeq) || first.Status != second.Status {
			break
		}
		firstSession := FindHarnessSession([]Agent{first}, pane, kind)
		secondSession := FindHarnessSession([]Agent{second}, pane, kind)
		if firstSession == secondSession {
			if startup {
				current, err := a.visible(ctx, pane)
				if err != nil {
					return err
				}
				if current != startupScreen {
					break
				}
			}
			return a.must(ctx, "herdr", "pane", "close", pane)
		}
		if !allowUnknown || expected.ID != "unknown" || firstSession.ID != "unknown" || secondSession.ID == "unknown" {
			break
		}
		// A first confirmation on the same pane starts a fresh proof under
		// the now-pinned session. This branch can only run once.
		expected = secondSession
	}
	return fail(exitStateConflict, "failed spawn pane changed during settle; inspect panewire find %s before cleanup", s.Label)
}

func matchesSpawnAgent(agent Agent, s Spawn, kind string) bool {
	return agent.Name == s.Label && agent.Kind == kind && agent.CWD != "" &&
		filepath.Clean(agent.CWD) == filepath.Clean(s.CWD)
}

// closeLoginScreenSpawn closes a pane whose confirmBrief stopped on a screen
// matching loginscreen.Matches. A login screen takes no brief, so no work can
// have begun there and a start that recorded no session id may still close it.
// Two reads one settle apart must confirm the pane row's identity, a
// non-working status, no session id (or the recorded one) and a screen still
// matching the login table for kind; the screens need not match byte for byte.
func (a *App) closeLoginScreenSpawn(ctx context.Context, s Spawn, pane, kind string, expected HarnessSession) error {
	first, err := a.loginScreenSpawnPane(ctx, s, pane, kind, expected)
	if err != nil {
		return err
	}
	if err = a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
		return err
	}
	second, err := a.loginScreenSpawnPane(ctx, s, pane, kind, expected)
	if err != nil {
		return err
	}
	if seqText(first.StateChangeSeq) != seqText(second.StateChangeSeq) || first.Status != second.Status ||
		FindHarnessSession([]Agent{first}, pane, kind) != FindHarnessSession([]Agent{second}, pane, kind) {
		return fail(exitStateConflict, "failed spawn pane changed during settle; inspect panewire find %s before cleanup", s.Label)
	}
	return a.must(ctx, "herdr", "pane", "close", pane)
}

func (a *App) loginScreenSpawnPane(ctx context.Context, s Spawn, pane, kind string, expected HarnessSession) (Agent, error) {
	agents, err := a.agents(ctx)
	if err != nil {
		return Agent{}, err
	}
	matches := 0
	var matched Agent
	for _, agent := range agents {
		if agent.Pane != pane {
			continue
		}
		matches++
		if !matchesSpawnAgent(agent, s, kind) || agent.Focused || agent.Status == "working" ||
			!loginScreenSessionMatches(agent, pane, kind, expected) {
			return Agent{}, fail(exitStateConflict, "failed spawn %s; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
		}
		matched = agent
	}
	if matches == 0 {
		return Agent{}, fail(exitStateConflict, "failed spawn pane has no agent identity; inspect panewire find %s before cleanup", s.Label)
	}
	if matches != 1 {
		return Agent{}, fail(exitStateConflict, "duplicate pane identity; inspect the executing node before cleanup")
	}
	screen, err := a.visible(ctx, pane)
	if err != nil {
		return Agent{}, err
	}
	if !loginscreen.Matches(kind, screen) {
		return Agent{}, fail(exitStateConflict, "login screen no longer matches before cleanup")
	}
	return matched, nil
}

func loginScreenSessionMatches(agent Agent, pane, kind string, expected HarnessSession) bool {
	live := FindHarnessSession([]Agent{agent}, pane, kind)
	hasExpected := expected.Kind == kind && expected.ID != "" && expected.ID != "unknown" && expected.Source != ""
	if agent.SessionID() == "" && live.ID == "unknown" {
		return !hasExpected
	}
	return hasExpected && live == expected
}

func (a *App) failedSpawnPane(ctx context.Context, s Spawn, pane, kind string, expected HarnessSession, briefMayHaveBeenSent, allowUnknown bool) (Agent, error) {
	sessionUnconfirmed := expected.ID == "" || expected.ID == "unknown" || expected.Source == "" || expected.Kind != kind
	identityOnly := kind == "codex" && !briefMayHaveBeenSent && expected.Kind == kind && sessionUnconfirmed
	if sessionUnconfirmed && !identityOnly {
		return Agent{}, fail(exitStateConflict, "failed spawn %s; harness session is unconfirmed; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return Agent{}, err
	}
	matches := 0
	var matched Agent
	for _, agent := range agents {
		if agent.Pane != pane {
			continue
		}
		matches++
		liveSession := FindHarnessSession([]Agent{agent}, pane, kind)
		switch agent.Status {
		case "idle", "done":
		case "working", "blocked":
			if briefMayHaveBeenSent {
				return Agent{}, fail(exitStateConflict, "failed spawn %s; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
			}
		default:
			if !identityOnly && !(allowUnknown && agent.Status == "unknown") {
				return Agent{}, fail(exitStateConflict, "failed spawn %s; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
			}
		}
		if !matchesSpawnAgent(agent, s, kind) || agent.Focused ||
			(!identityOnly && (agent.StateChangeSeq == nil || liveSession != expected)) {
			return Agent{}, fail(exitStateConflict, "failed spawn %s; inspect panewire find %s on the executing host before cleanup", FailedSpawnUnconfirmed, s.Label)
		}
		matched = agent
	}
	if matches == 0 {
		return Agent{}, fail(exitStateConflict, "failed spawn pane has no agent identity; inspect panewire find %s before cleanup", s.Label)
	}
	if matches != 1 {
		return Agent{}, fail(exitStateConflict, "duplicate pane identity; inspect the executing node before cleanup")
	}
	return matched, nil
}

// CloseProvenLaunchPane closes the pane a spawn opened but never typed a
// brief into, for the restart settle (hk 9755): the pane is closed only when
// the proof a killed agent start uses — tab and pane still matching, no working
// agent, the same state on two reads across the settle — accepts it as the
// spawn's own, with one addition: the unnamed row of a devin or cmd harness of
// the recorded kind is also the spawn's (ownCutOffAgent, hk 9773). Anything
// else is an error and the pane stays open. Only that pane is closed, never its
// tab: the proof says nothing of a sibling pane someone added there since (hk
// 9780). label, cwd and kind are the values the spawn's job.pane_opened record
// carries.
func (a *App) CloseProvenLaunchPane(ctx context.Context, label, cwd, kind, tab, pane string) error {
	if err := a.proveLaunchPane(ctx, Spawn{Label: label, CWD: cwd}, tab, pane, ownCutOffAgent(kind)); err != nil {
		return err
	}
	return a.closeCreatedPane(ctx, pane)
}
