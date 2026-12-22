package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/herdrpanes"
)

// Settling a spawn the node restarted in the middle of.
//
// A journal row stays `executing` while the node runs the spawn. If the
// process dies, nothing will ever complete the row, and the old answer to a
// replay was `unknown` until the request deadline. The panes live in herdr, a
// separate process, so the new process asks herdr instead:
//
//   - the job's recorded pane (from its job.spawned event) is an agent of the
//     spawn's name: the spawn landed. The row completes with a success result
//     built from that record, so the replay is answered at once, and the
//     detached watcher (re-armed at start) keeps recording the job.
//   - that pane is in neither herdr list, or its id now names another agent:
//     the row completes as lost, with a reason.
//   - anything herdr cannot prove stays executing: a pane only in the pane
//     list (the agent list alone never proves a pane gone), and a spawn with no
//     job.spawned record while a label match exists (labels are not
//     job-unique, so a match is neither this job's pane nor proof of absence).
//
// herdr unreachable leaves the row executing too; the next pass retries. A pass
// runs at start, on a replay of the request, and every settleRetry until no
// row is left. See docs/hub-spawn-operations.md ("Node restart").

const (
	spawnSettleRetry   = 30 * time.Second
	spawnSettleTimeout = 10 * time.Second
	// spawnCutOffCloseWindow bounds the close of a cut-off pane: only while the
	// node clock is within this long of the job.pane_opened record's time. Later
	// someone may have used the pane, so the settle leaves it open (hk 9780).
	spawnCutOffCloseWindow = 10 * time.Minute
	// Reasons a restart-settled spawn is lost. They are the text after
	// "lost: " in the result's stdout tail.
	spawnLostPaneGone       = "pane_gone"
	spawnLostNoPane         = "no_pane_launched"
	spawnLostNoJobRecorded  = "journal_row_without_job"
	spawnLostCutOff         = "cut_off_before_brief"
	spawnSettledLandedStamp = "settled after node restart: pane landed"
)

// settleExecutingSpawns settles every executing row this process is not
// running. It returns how many rows it completed and how many it left.
func (client *HubClient) settleExecutingSpawns(ctx context.Context, journal *nodeSpawnJournal) (settled, left int) {
	// The ledger ticks at the top of every settle pass: the tick is the
	// liveness signal while rows remain.
	client.nodeLoopTick(nodeSpawnSettle)
	client.spawnActiveMu.Lock()
	rows, err := journal.executing(ctx)
	rows = notActive(rows, client.spawnActive)
	client.spawnActiveMu.Unlock()
	if err != nil {
		client.nodeLoopNoteError(nodeSpawnSettle)
		return 0, 1
	}
	// Flow edges: one item per executing row. A row enters when first listed;
	// a settled row exits.
	for _, row := range rows {
		client.nodeLoopNoteMade(nodeSpawnSettle, row.RequestID)
		if _, ok := client.settleExecutingSpawn(ctx, journal, row); ok {
			client.nodeLoopNoteDone(nodeSpawnSettle, row.RequestID)
			settled++
		} else {
			left++
		}
	}
	return settled, left
}

func notActive(rows []executingSpawn, active map[string]bool) []executingSpawn {
	kept := rows[:0]
	for _, row := range rows {
		if !active[row.RequestID] {
			kept = append(kept, row)
		}
	}
	return kept
}

// settleRequest settles one request's row for a replay, and returns the
// stored completion when it settled.
func (client *HubClient) settleRequest(ctx context.Context, journal *nodeSpawnJournal, requestID string) (*hubSpawnResult, bool) {
	client.spawnActiveMu.Lock()
	rows, err := journal.executing(ctx)
	rows = notActive(rows, client.spawnActive)
	client.spawnActiveMu.Unlock()
	if err != nil {
		return nil, false
	}
	for _, row := range rows {
		if row.RequestID == requestID {
			return client.settleExecutingSpawn(ctx, journal, row)
		}
	}
	return nil, false
}

// settleExecutingSpawn decides one row from herdr and the job's local spawn
// record, completes it, and returns what the journal holds afterwards (a
// concurrent settle may have won; complete only writes an executing row).
func (client *HubClient) settleExecutingSpawn(ctx context.Context, journal *nodeSpawnJournal, row executingSpawn) (*hubSpawnResult, bool) {
	ctx, cancel := context.WithTimeout(ctx, spawnSettleTimeout)
	defer cancel()
	result := hubSpawnResult{RequestID: row.RequestID, JobID: row.Job}
	if row.Job == "" {
		result = lostSpawnResult(result, spawnLostNoJobRecorded, false)
	} else {
		local := client.readLocalSpawnEvents(row.Job, row.RequestID)
		spawnedIsOurs := local.hasSpawned && local.spawned.NodeRequestID == row.RequestID
		openedIsOurs := local.hasOpened && local.opened.PaneID != ""
		proven := false
		switch {
		case spawnedIsOurs:
			// The job's spawn receipt is this request's own: the pane proof
			// decides, as it always has.
			result, proven = client.settleWithSpawnRecord(ctx, result, row, local.spawned)
		case openedIsOurs:
			// The spawn recorded the pane it opened but no job.spawned
			// (hk 9755, hk 9780). The recorded pane decides: gone from both
			// lists it is lost as a recorded pane always was. Present, it is
			// closed only when no record says the brief may have been typed,
			// the record is young and the spawn's own-pane proof accepts it,
			// then lost as cut off before its brief. Anything unproven — herdr
			// unreadable, the proof refusing, the close failing — leaves the
			// row executing for the next pass.
			session := firstNonempty(local.opened.HerdrSession, client.nodeSpawnSession())
			evidence, ok := client.readSpawnEvidence(ctx, session)
			if !ok {
				return nil, false
			}
			if !spawnPaneInEvidence(evidence, local.opened.PaneID) {
				result = lostSpawnResult(result, spawnLostPaneGone, false)
				result.Pane = local.opened.PaneID
				proven = true
			} else {
				// Closing needs the ledger read whole: a record the pass
				// skipped — an unreadable, oversize or undecodable file —
				// could be this request's job.brief_submitting, and a pane
				// whose brief may be running is never closed. Anything else
				// in the matrix closes nothing either way.
				if local.submitting || !local.complete || !client.cutOffCloseAllowed(local.openedAt) {
					return nil, false
				}
				if !client.closeCutOffSpawnPane(ctx, local.opened) {
					return nil, false
				}
				result = lostSpawnResult(result, spawnLostCutOff, false)
				result.Pane = local.opened.PaneID
				proven = true
			}
		case local.submitting:
			// The brief may be running and no record names this request's
			// pane. Labels prove nothing about it, so the row stays executing:
			// never the label rules below (hk 9780).
			return nil, false
		default:
			// Neither a pane nor a submission record of this request: what
			// herdr shows decides exactly as it did before the records
			// existed. A foreign or unbound job.spawned proves nothing in
			// either direction (hk 5829), and a label match is never this
			// job's pane nor proof of absence.
			if local.hasSpawned && local.spawned.NodeRequestID != row.RequestID {
				return nil, false
			}
			result, proven = client.settleWithSpawnRecord(ctx, result, row, localSpawnRecord{})
		}
		if !proven {
			return nil, false
		}
	}
	now := client.nowUTC()
	result.CompletedAt = &now
	client.spawnActiveMu.Lock()
	err := journal.complete(ctx, result)
	if err == nil {
		client.nodeAdmission().releaseSeededSpawn(row.RequestID)
	}
	client.spawnActiveMu.Unlock()
	if err != nil {
		return nil, false
	}
	stored, err := journal.resultOf(ctx, row.RequestID)
	if err != nil || stored == nil {
		return nil, false
	}
	client.warnMessage(fmt.Sprintf("spawn %s settled after restart: rc=%d", row.RequestID, stored.RC))
	if stored.RC == 0 {
		client.rearmWatchers()
	}
	return stored, true
}

// spawnEvidence is everything herdr shows about a session: the agent list and
// the pane list, whose rows carry the label and whose pane exists before its
// agent registers or after it exits.
// spawnPaneRow is one `herdr pane list` row; its label arrives under `label`
// or `name` (as fleet.Pane and jobDirPanes read it).
type spawnPaneRow struct{ PaneID, Label, Name string }

type spawnEvidence struct {
	agents []nodeAgentRow
	panes  []spawnPaneRow
}

func (client *HubClient) readSpawnEvidence(ctx context.Context, session string) (spawnEvidence, bool) {
	var evidence spawnEvidence
	agents, err := client.readNodeAgentsInSession(ctx, session)
	if err != nil {
		return evidence, false
	}
	for _, agent := range agents {
		evidence.agents = append(evidence.agents, agent.nodeAgentRow)
	}
	// A reply without a panes array is unreadable, not an empty list; a cut
	// reply is read again once (herdrpanes), and still unreadable is unproven.
	var panes []spawnPaneRow
	if _, err := herdrpanes.List(ctx, client.nodeHerdrRunnerForSession(session), func(output []byte) error {
		var envelope struct {
			Result struct {
				Panes []struct {
					PaneID string `json:"pane_id"`
					Label  string `json:"label"`
					Name   string `json:"name"`
				} `json:"panes"`
			} `json:"result"`
		}
		if _, err := nodeHerdrRows(output, "panes"); err != nil {
			return err
		}
		if err := json.Unmarshal(output, &envelope); err != nil {
			return err
		}
		panes = panes[:0]
		for _, pane := range envelope.Result.Panes {
			panes = append(panes, spawnPaneRow{pane.PaneID, pane.Label, pane.Name})
		}
		return nil
	}); err != nil {
		return evidence, false
	}
	evidence.panes = panes
	return evidence, true
}

type spawnState int

const (
	spawnLanded spawnState = iota
	spawnPaneGone
	spawnNeverLaunched
)

type spawnDecision struct {
	state spawnState
	pane  nodeAgentRow
}

// decideSpawn judges a restarted spawn. proven is false whenever herdr's
// evidence cannot settle it:
//   - With the job's recorded pane: an agent on that pane with the spawn's
//     name landed it; a pane that is only in the pane list is not proven gone;
//     a pane in neither list, or held by another-named agent, is gone.
//   - Without a record (the crash fell between pane create and the record), a
//     label match is never taken as this job's pane, since labels are not
//     job-unique, and is never proof of absence either: it stays unproven. No
//     match in either list is a spawn that never launched.
func decideSpawn(evidence spawnEvidence, spawned localSpawnRecord, label string) (decision spawnDecision, proven bool) {
	if spawned.PaneID != "" {
		for _, agent := range evidence.agents {
			if agent.PaneID != spawned.PaneID {
				continue
			}
			if label == "" || agent.Name == "" || agent.Name == label {
				return spawnDecision{state: spawnLanded, pane: agent}, true
			}
			return spawnDecision{state: spawnPaneGone}, true // the id now names another agent
		}
		for _, pane := range evidence.panes {
			if pane.PaneID == spawned.PaneID {
				return spawnDecision{}, false
			}
		}
		return spawnDecision{state: spawnPaneGone}, true
	}
	if label != "" {
		for _, agent := range evidence.agents {
			if agent.Name == label {
				return spawnDecision{}, false
			}
		}
		for _, pane := range evidence.panes {
			if pane.Label == label || pane.Name == label {
				return spawnDecision{}, false
			}
		}
	}
	return spawnDecision{state: spawnNeverLaunched}, true
}

func landedSpawnResult(result hubSpawnResult, row executingSpawn, spawned localSpawnRecord, pane nodeAgentRow) hubSpawnResult {
	result.RC, result.Pane = 0, pane.PaneID
	result.StdoutTail = spawnSettledLandedStamp
	result.CheckoutMode = spawned.CheckoutMode
	result.Receipt = &fleet.ExecutionReceipt{
		Job: row.Job, Host: spawned.Host, Pane: pane.PaneID, Profile: spawned.Profile, Model: spawned.Model, Pool: spawned.Pool, AccountKey: spawned.AccountKey,
		Role: spawned.Role, CWD: firstNonempty(spawned.CWD, pane.Cwd), Label: firstNonempty(row.Label, pane.Name),
		Kind: firstNonempty(fleet.ProfileKind(spawned.Profile), pane.Agent), LaneUnregistered: spawned.LaneUnregistered,
	}
	return result
}

func lostSpawnResult(result hubSpawnResult, reason string, retryable bool) hubSpawnResult {
	result.RC, result.Error, result.Retryable = 1, "spawn_failed", retryable // the hub accepts only its known error codes (validHubSpawnResultError); the tail names the loss
	result.StdoutTail = "lost: " + reason + " (the node restarted before this spawn finished)"
	return result
}

// settleWithSpawnRecord decides a row from what herdr shows, with the job's
// recorded pane when the spawn receipt is this request's own and with the
// bare label rules when it is not. proven is false whenever the evidence
// cannot settle the row: herdr unreachable, the recorded pane only in the
// pane list, or a label match, which is never this job's pane nor proof of
// absence.
func (client *HubClient) settleWithSpawnRecord(ctx context.Context, result hubSpawnResult, row executingSpawn, spawned localSpawnRecord) (hubSpawnResult, bool) {
	session := firstNonempty(spawned.HerdrSession, client.nodeSpawnSession())
	evidence, ok := client.readSpawnEvidence(ctx, session)
	if !ok {
		return result, false
	}
	decided, proven := decideSpawn(evidence, spawned, row.Label)
	if !proven {
		return result, false
	}
	switch decided.state {
	case spawnLanded:
		result = landedSpawnResult(result, row, spawned, decided.pane)
	case spawnPaneGone:
		result = lostSpawnResult(result, spawnLostPaneGone, false)
		result.Pane = spawned.PaneID
	default:
		result = lostSpawnResult(result, spawnLostNoPane, false)
	}
	return result, true
}

// spawnPaneInEvidence reports whether herdr shows pane in either list.
func spawnPaneInEvidence(evidence spawnEvidence, pane string) bool {
	for _, agent := range evidence.agents {
		if agent.PaneID == pane {
			return true
		}
	}
	for _, row := range evidence.panes {
		if row.PaneID == pane {
			return true
		}
	}
	return false
}

// cutOffCloseAllowed reports whether a pane recorded at openedAt is still young
// enough to close. A record without a readable time, or one dated after the
// node clock, has no known age and closes nothing.
func (client *HubClient) cutOffCloseAllowed(openedAt time.Time) bool {
	if openedAt.IsZero() {
		return false
	}
	age := client.nowUTC().Sub(openedAt)
	return age >= 0 && age < spawnCutOffCloseWindow
}

// closeCutOffSpawnPane closes the pane a cut-off spawn opened, through the
// own-pane proof a killed agent start's cleanup requires (hk 9755): tab and
// pane still match, no working agent, the same state on two reads across the
// settle. Unlike that cleanup it also accepts the unnamed row of a devin or cmd
// harness the record names (hk 9773; fleet.CloseProvenLaunchPane). It closes
// that pane only, never its tab. It reports false — leaving
// the row executing — whenever the proof refuses or the close fails; a match on
// the label alone never closes a pane.
func (client *HubClient) closeCutOffSpawnPane(ctx context.Context, opened localPaneOpened) bool {
	session := firstNonempty(opened.HerdrSession, client.nodeSpawnSession())
	sleep := client.spawnSettleSleep
	if sleep == nil {
		sleep = spawnSettleSleepContext
	}
	app := &fleet.App{
		Runner:       spawnSettleFleetRunner{run: client.nodeHerdrRunnerForSession(session)},
		Bins:         map[string]string{},
		HerdrSession: session,
		Sleep:        sleep,
		Now:          time.Now,
		Out:          io.Discard,
		Err:          io.Discard,
	}
	if err := app.CloseProvenLaunchPane(ctx, opened.Label, opened.CWD, opened.Kind, opened.TabID, opened.PaneID); err != nil {
		client.warnMessage(fmt.Sprintf("spawn %s: pane %s not closed; the own-pane proof refused or the close failed: %v", opened.NodeRequestID, opened.PaneID, err))
		return false
	}
	return true
}

// spawnSettleSleepContext is the proof's settle wait: a wall-clock sleep the
// context can end.
func spawnSettleSleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// spawnSettleFleetRunner adapts the node's herdr runner to the fleet process
// boundary the own-pane proof reads and closes through. Only herdr runs in
// that path, so the command name is already accounted for in the runner. herdr
// says why it refused on stderr, which the node's runner returns only inside
// the exit error: the proof reads not_found there, and the warning shows it.
type spawnSettleFleetRunner struct{ run relayCommandRunner }

func (r spawnSettleFleetRunner) Run(ctx context.Context, c fleet.Command) fleet.Result {
	out, err := r.run(ctx, c.Args...)
	if err != nil {
		message := err.Error()
		var exit *exec.ExitError
		if errors.As(err, &exit) && len(exit.Stderr) > 0 {
			message += ": " + strings.TrimSpace(string(exit.Stderr))
		}
		return fleet.Result{Code: 1, Out: string(out), Err: message}
	}
	return fleet.Result{Code: 0, Out: string(out)}
}

// localSpawnRecord is the part of a job's newest job.spawned event the settle
// reads: where the pane is, what the hub's pane check compares, and the node
// request the record belongs to (hk 5829).
type localSpawnRecord struct {
	PaneID, HerdrSession, Host, Profile, Model, Role, CWD string
	Pool, AccountKey                                      string
	LaneUnregistered                                      bool
	CheckoutMode                                          string
	NodeRequestID                                         string
}

// localPaneOpened is this request's newest job.pane_opened record (hk 9755):
// the pane and tab the spawn's tab create returned, with the session, label,
// cwd and harness kind the own-pane proof compares.
type localPaneOpened struct {
	PaneID, TabID, HerdrSession, Label, CWD, Kind string
	NodeRequestID                                 string
}

// localSpawnEvents is what the settle reads of a job's ledger: the newest
// job.spawned of any request (so another attempt's receipt is seen to exist),
// this request's newest job.pane_opened with the time that event records (zero
// when it has none readable), and whether any job.brief_submitting carries this
// request. Records of another request never count.
type localSpawnEvents struct {
	spawned    localSpawnRecord
	hasSpawned bool
	opened     localPaneOpened
	hasOpened  bool
	openedAt   time.Time
	submitting bool
	// complete is whether the ledger read whole: the events directory listed
	// and every .json entry read within the size bound and decoded. The
	// branch that closes a pane needs it — a skipped job.brief_submitting
	// must never read as "no brief record" — while every other branch keeps
	// its behavior on a partial ledger.
	complete bool
}

// readLocalSpawnEvents returns the job's spawn records as the settle of request
// requestID reads them. Every other kind — a terminal event such as job.revoked
// after the claim among them — is not the settle's evidence and never stops it.
func (client *HubClient) readLocalSpawnEvents(job, requestID string) localSpawnEvents {
	var out localSpawnEvents
	if client.jobsInboxRoot == "" || !hubJobIDPattern.MatchString(job) {
		return out
	}
	dir := filepath.Join(client.jobsInboxRoot, "jobs", job, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	out.complete = true
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		// A dot name is the ledger writer's unpublished temporary file (as
		// fleet's listEvents skips it): never committed, and nothing is typed
		// before the writing commit returns (hk 9773).
		if strings.HasSuffix(entry.Name(), ".json") && !strings.HasPrefix(entry.Name(), ".") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || len(data) > 16<<10 {
			out.complete = false
			continue
		}
		var event struct {
			Type, Kind, Event string
			// Read only for job.pane_opened, and kept raw so another writer's
			// form of it never makes an event unreadable; so is payload.kind.
			CreatedAt json.RawMessage `json:"created_at"`
			Payload   struct {
				Kind             json.RawMessage `json:"kind"`
				PaneID           string          `json:"pane_id"`
				TabID            string          `json:"tab_id"`
				Label            string          `json:"label"`
				HerdrSession     string          `json:"herdr_session"`
				Host             string          `json:"host"`
				Profile          string          `json:"profile"`
				Model            string          `json:"model_id"`
				Role             string          `json:"role"`
				CWD              string          `json:"cwd"`
				LaneUnregistered bool            `json:"lane_unregistered"`
				Pool             string          `json:"pool"`
				AccountKey       string          `json:"account_key"`
				CheckoutMode     string          `json:"checkout_mode"`
				NodeRequestID    string          `json:"node_request_id"`
			} `json:"payload"`
		}
		if json.Unmarshal(data, &event) != nil {
			out.complete = false
			continue
		}
		p := event.Payload
		switch firstNonempty(event.Type, event.Kind, event.Event) {
		case "job.spawned":
			out.spawned = localSpawnRecord{PaneID: p.PaneID, HerdrSession: p.HerdrSession, Host: p.Host, Profile: p.Profile, Model: p.Model, Pool: p.Pool, AccountKey: p.AccountKey, Role: p.Role, CWD: p.CWD, LaneUnregistered: p.LaneUnregistered, CheckoutMode: p.CheckoutMode, NodeRequestID: p.NodeRequestID}
			out.hasSpawned = true
		case "job.pane_opened":
			if p.NodeRequestID != requestID {
				break
			}
			out.opened = localPaneOpened{PaneID: p.PaneID, TabID: p.TabID, HerdrSession: p.HerdrSession, Label: p.Label, CWD: p.CWD, Kind: eventText(p.Kind), NodeRequestID: p.NodeRequestID}
			out.hasOpened = true
			out.openedAt = eventTime(event.CreatedAt)
		case "job.brief_submitting":
			if p.NodeRequestID == requestID {
				out.submitting = true
			}
		}
	}
	return out
}

// eventText is a ledger event's string value, or "" when it holds none.
func eventText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) != nil {
		return ""
	}
	return text
}

// eventTime is the time a ledger event records in created_at, or the zero time
// when it holds none readable.
func eventTime(raw json.RawMessage) time.Time {
	at, err := time.Parse(time.RFC3339, eventText(raw))
	if err != nil {
		return time.Time{}
	}
	return at
}

// runSpawnSettle settles at start and retries while a pass leaves rows
// (herdr not yet answering), so no row stays executing forever.
func (client *HubClient) runSpawnSettle(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	journal, err := client.acquireSpawnJournal()
	if err != nil {
		// The journal acquire fails silently today: without the ledger the
		// settle loop would vanish with no row and no notice. It counts as a
		// silent error, once per streak per day.
		client.nodeLoopNoteSilentError(nodeSpawnSettle, "hub_spawn_settle.go:acquireSpawnJournal", err)
		return
	}
	client.nodeLoopClearSilent("hub_spawn_settle.go:acquireSpawnJournal")
	defer client.releaseSpawnJournal()
	for {
		if _, left := client.settleExecutingSpawns(ctx, journal); left == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(spawnSettleRetry):
		}
	}
}
