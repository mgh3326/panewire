package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/quotastop"
)

// errStallWaitingOwnLane makes drain retry an examination later instead of
// marking it done: the worker is waiting on its owner lane (askedOwner).
var errStallWaitingOwnLane = errors.New("worker waiting on its own lane")

// defaultStallDesignLane is the lane an unrecognised stall goes to when the
// daemon names none (--stall-design-lane; docs/config.md).
const defaultStallDesignLane = "panewire-design"

type stallSafetyDetails struct {
	Job     HubActiveJob    `json:"job"`
	Agent   HerdrAgentState `json:"agent"`
	Stop    quotastop.Stop  `json:"stop"`
	Quota   bool            `json:"quota"`
	Attempt string          `json:"attempt"`
	// Observed is when the scan examined the pane. The idle minutes a notice
	// names come from it, so a retried delivery writes the same text.
	Observed time.Time `json:"observed"`
	// AccountPrompt is set when the examined screen shows the Claude account
	// choice or its notice; its notice then starts with the cause
	// (job_inactivity_account_prompt.go). Unset, the record is unchanged.
	AccountPrompt bool `json:"account_prompt,omitempty"`
}

type stallSafetyExamination struct {
	job, pane, attempt, screen, explanation, details, actionResult string
	id, since                                                      int64
	hkDone, actionDone, legacyIdentity                             int
}

// stallSafetyConfirmPerPass bounds the hk job reads one scan pass makes, so a
// node with many journals older than the active window cannot flood hk (hk
// 4836).
const stallSafetyConfirmPerPass = 4

const stallBackgroundShellLimit = 6 * time.Hour

// errStallSafetyHKUnset is a manager without an hk job reader: its past-window
// path can confirm nothing, so it examines nothing.
var errStallSafetyHKUnset = errors.New("hk job read not configured")

// stallSafetyConfirmation is one job's cached hk verdict: whether hk and the
// pane still vouch for the job, when the verdict was made, the pane it was
// made on, and whether its refusal has been logged.
type stallSafetyConfirmation struct {
	ok     bool
	at     time.Time
	pane   string
	logged bool
}

type stallSafetyTaskVerdict struct {
	terminal     bool
	at           time.Time
	orderAt      time.Time
	failed       bool
	failureSince time.Time
	warned       bool
	taskID       string
	state        string
	bound        bool
}

const stallSafetyTaskReadGrace = 10 * time.Minute

type stallSafetyManager struct {
	state        *stallSafetyState
	root         string
	limit        time.Duration
	now          func() time.Time
	logger       *slog.Logger
	lookup       func(context.Context, string) (HubActiveJob, bool, error)
	oldJobs      func(context.Context, time.Time) map[string]HubActiveJob
	completedJob func(context.Context, string) (HubActiveJob, bool, error)
	hkJob        func(context.Context, string) (map[string]any, error)
	hkTask       func(context.Context, string) ([]byte, error)
	session      func(context.Context, string, string) fleet.HarnessSession
	signalled    func(context.Context, HubActiveJob) (string, bool, error)
	escalated    func(context.Context, HubActiveJob) (bool, error)
	busy         func(context.Context, HubActiveJob, HerdrAgentState) (bool, error)
	sequence     func(context.Context, string) (int64, string, error)
	read         func(context.Context, string) (string, error)
	explain      func(context.Context, string) (string, error)
	detect       func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool)
	record       func(context.Context, string, string, string) error
	act          func(context.Context, stallSafetyExamination, stallSafetyDetails, string, time.Time) (string, error)
	// lastAsk is the newest lane event the pane sent its owner lane that asks
	// for something; lastDelivery is the newest prompt or order delivered to the
	// job's pane. A worker that asked after its last delivery is waiting.
	lastAsk        func(context.Context, string, string) (time.Time, bool, error)
	workerActivity func(context.Context, string, string) (time.Time, bool, error)
	lastComplete   func(context.Context, string, string) (time.Time, bool, error)
	// lastInfo is the newest lane event of type info the pane sent its owner
	// lane. It completes a post-READY round after the last delivery.
	lastInfo func(context.Context, string, string) (time.Time, bool, error)
	// lastDone is the job's newest panewire done record (jobDoneAt). It is a
	// completion when it is at or after the last delivery under whole-second
	// done precision.
	lastDone     func(context.Context, HubActiveJob) (time.Time, bool)
	lastDelivery func(context.Context, HubActiveJob, string, bool) (time.Time, error)
	// designLane receives every unrecognised stall (--stall-design-lane).
	designLane string
	// enqueue hands the account notices (job_inactivity_account_prompt.go) to
	// the relay; it is read through the quota manager, which the daemon wires
	// after this manager is built.
	enqueue func(hubScannedRelayEvent) bool
	// confirmMu guards the per-job hk verdicts and the pass's hk read budget.
	confirmMu       sync.Mutex
	confirmed       map[string]stallSafetyConfirmation
	completedTasks  map[string]stallSafetyTaskVerdict
	confirmPass     int
	confirmRotation int
	// gitRead runs the local git reads of a handled-order check, and
	// pushedGitTimeout bounds them; pushedLogged holds, per job, the order whose
	// skip INFO line was written (guarded by confirmMu).
	gitRead          func(context.Context, string, ...string) ([]byte, error)
	pushedGitTimeout time.Duration
	pushedLogged     map[string]time.Time
	// foreground holds, per pane, the commands the last busy read counted
	// (guarded by confirmMu; job_inactivity_unexamined.go).
	foreground map[string][]fleet.StallCommand
	// relayNotice reads the pane's newest relay delivery for the blocked-notice
	// rule (job_inactivity_blocked_notice.go).
	relayNotice func(context.Context, HubActiveJob, string) (stallRelayNotice, error)
}

func (d *Daemon) initStallSafety() error {
	manager, err := newStallSafetyManager(d.idleWake.quota, d.idleWake, d.cfg.StallSafetyLimit)
	if err == nil {
		if d.cfg.StallDesignLane != "" {
			manager.designLane = d.cfg.StallDesignLane
		}
		d.stallSafety = manager
	}
	return err
}

func (d *Daemon) scanStallSafety(ctx context.Context, agents []HerdrAgentState, at time.Time) error {
	return d.stallSafety.scan(ctx, agents, at)
}

func (d *Daemon) runStallSafety(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		client, err := NewHerdrClient(d.cfg.HerdrSocket)
		if err == nil {
			readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			agents, readErr := client.AgentStates(readCtx)
			cancel()
			_ = client.Close()
			if readErr == nil {
				if err := d.scanStallSafety(ctx, agents, d.stallSafety.now().UTC()); err != nil {
					d.cfg.Logger.Warn("stall safety scan failed", "error", err)
				}
			} else if err := d.stallSafety.drain(ctx, d.stallSafety.now().UTC()); err != nil {
				d.cfg.Logger.Warn("stall safety delivery failed", "error", err)
			}
		} else if err := d.stallSafety.drain(ctx, d.stallSafety.now().UTC()); err != nil {
			d.cfg.Logger.Warn("stall safety delivery failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func newStallSafetyManager(q *quotaStopManager, _ *idleWakeManager, limit time.Duration) (*stallSafetyManager, error) {
	state, err := newStallSafetyState(q.store)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 30 * time.Minute
	}
	m := &stallSafetyManager{state: state, root: q.root, limit: limit, now: time.Now, logger: q.logger, confirmed: map[string]stallSafetyConfirmation{}, completedTasks: map[string]stallSafetyTaskVerdict{}, designLane: defaultStallDesignLane, gitRead: stallGitRead, pushedGitTimeout: stallPushedOrderGitTimeout, pushedLogged: map[string]time.Time{}}
	m.lookup = q.jobForPane
	m.lastAsk = func(_ context.Context, pane, owner string) (time.Time, bool, error) {
		return laneOwnerAskAt(q.root, pane, owner)
	}
	m.workerActivity = func(_ context.Context, pane, owner string) (time.Time, bool, error) {
		return laneOwnerWorkerActivityAt(q.root, pane, owner)
	}
	m.lastComplete = func(_ context.Context, pane, owner string) (time.Time, bool, error) {
		return laneOwnerCompletionAt(q.root, pane, owner)
	}
	m.lastInfo = func(_ context.Context, pane, owner string) (time.Time, bool, error) {
		return laneOwnerInfoAt(q.root, pane, owner)
	}
	m.lastDone = func(_ context.Context, job HubActiveJob) (time.Time, bool) {
		return jobDoneAt(filepath.Join(q.root, "jobs"), job.JobID)
	}
	m.lastDelivery = func(ctx context.Context, job HubActiveJob, pane string, ordersOnly bool) (time.Time, error) {
		a := &fleet.App{Jobs: filepath.Join(q.root, "jobs")}
		last, _, err := a.StallLastDelivery(job.JobID)
		if err != nil {
			return time.Time{}, err
		}
		// The pane's last delivery is the newest of the job's own prompts, the
		// proven prompt submissions to the pane (an owner's answer included) and
		// the relay deliveries to it; ordersOnly leaves out a relayed info.
		relayed := q.store.RelayFirstDeliveredLastAt
		if ordersOnly {
			relayed = func(ctx context.Context, pane string) (time.Time, bool, error) {
				first, ok, err := q.store.RelayFirstDeliveryNotice(ctx, pane)
				return first.At, ok, err
			}
		}
		for _, source := range []func(context.Context, string) (time.Time, bool, error){q.store.ProvenDeliveryLastAt, relayed} {
			at, ok, err := source(ctx, pane)
			if err != nil {
				return time.Time{}, err
			}
			if ok && at.After(last) {
				last = at
			}
		}
		return last, nil
	}
	m.relayNotice = relayNoticeReader(q)
	m.enqueue = func(e hubScannedRelayEvent) bool {
		return q.enqueue != nil && q.enqueue(e)
	}
	m.oldJobs = q.oldJobsByPane
	m.completedJob = func(ctx context.Context, pane string) (HubActiveJob, bool, error) {
		jobs, err := hubIndexFor(q.root).completedJobsByPane(ctx)
		if err != nil {
			return HubActiveJob{}, false, err
		}
		job, ok := jobs[pane]
		return job, ok, nil
	}
	m.hkJob = q.hk.job
	m.hkTask = q.hk.task
	if m.hkJob == nil {
		m.hkJob = func(context.Context, string) (map[string]any, error) { return nil, errStallSafetyHKUnset }
	}
	if m.hkTask == nil {
		m.hkTask = func(context.Context, string) ([]byte, error) { return nil, errStallSafetyHKUnset }
	}
	m.session = func(ctx context.Context, pane, kind string) fleet.HarnessSession {
		a := &fleet.App{Runner: fleet.ExecRunner{Timeout: 5 * time.Second}, HerdrSession: q.session("", pane)}
		return a.LiveHarnessSession(ctx, pane, kind)
	}
	m.sequence = func(ctx context.Context, pane string) (int64, string, error) {
		q.store.mu.Lock()
		defer q.store.mu.Unlock()
		var seq int64
		var status string
		err := q.store.db.QueryRowContext(ctx, `SELECT state_change_seq,agent_status FROM idle_wake_panes WHERE pane_id=?`, pane).Scan(&seq, &status)
		return seq, status, err
	}
	m.signalled = func(ctx context.Context, job HubActiveJob) (string, bool, error) {
		a := &fleet.App{Jobs: filepath.Join(q.root, "jobs")}
		return a.StallAttemptState(job.JobID)
	}
	m.escalated = func(ctx context.Context, job HubActiveJob) (bool, error) {
		a := &fleet.App{Jobs: filepath.Join(q.root, "jobs")}
		_, _, escalated, err := a.StallAttemptSignals(job.JobID)
		return escalated, err
	}
	m.busy = func(ctx context.Context, job HubActiveJob, agent HerdrAgentState) (bool, error) {
		a := &fleet.App{Runner: fleet.ExecRunner{Timeout: 5 * time.Second}, HerdrSession: q.session(job.JobID, agent.PaneID)}
		commands, err := a.StallForegroundCommands(ctx, agent.PaneID, agent.Harness)
		m.setForeground(agent.PaneID, commands)
		return len(commands) > 0, err
	}
	m.read = q.read
	m.explain = func(ctx context.Context, pane string) (string, error) {
		out, err := herdrCommandOutput(withRelaySession(ctx, q.session("", pane)), pane, "agent", "explain", pane, "--json")
		return string(out), err
	}
	m.detect = func(ctx context.Context, job string, agent HerdrAgentState, screen, explanation string, now time.Time) (quotastop.Stop, bool) {
		rule, kind := parseHerdrExplain([]byte(explanation))
		if kind == "" {
			kind = agent.Harness
		}
		evidence := devinPaneEvidence(withRelaySession(ctx, q.session(job, agent.PaneID)), agent.PaneID, kind)
		stop, _, ok := quotastop.Detect(screen, kind, rule, evidence, now, time.Local)
		_, _, _, profile, _ := q.jobFacts(job, "")
		return fleet.QuotaStopPool(stop, profile), ok
	}
	m.record = q.hk.note
	m.act = func(ctx context.Context, r stallSafetyExamination, detail stallSafetyDetails, key string, now time.Time) (string, error) {
		q.mu.Lock()
		defer q.mu.Unlock()
		current, ok, err := m.lookup(ctx, r.pane)
		if err != nil {
			if ctx.Err() == nil {
				m.logger.Warn("quota-stop job scan failed", "pane", r.pane, "job", r.job, "error", err)
			}
			return "", err
		}
		if !ok {
			if completed, found, err := m.completedJob(ctx, r.pane); err == nil && found && completed.JobID == r.job {
				current, ok = completed, true
			}
		}
		if !ok {
			// The examination may belong to a job older than the active
			// window. hk must still vouch for it before the net acts on it.
			if old, found := m.oldJobs(ctx, now)[r.pane]; found && old.JobID == r.job && m.vouched(ctx, old, detail.Agent, now, false) {
				current, ok = old, true
			}
		}
		if !ok || current.JobID != r.job {
			return "job no longer active", nil
		}
		attempt, signalled, err := m.signalled(ctx, current)
		if err != nil {
			return "", err
		}
		escalated, err := m.escalated(ctx, current)
		if err != nil {
			return "", err
		}
		if escalated {
			return "job signalled ESC", nil
		}
		completionFound, newOrder, _, err := m.completedTurnOrder(ctx, current, r.pane)
		if err != nil {
			return "", err
		}
		if (signalled && !completionFound) || (completionFound && !newOrder) {
			return "job signalled READY or ESC", nil
		}
		if attempt != detail.Attempt {
			return "job attempt changed", nil
		}
		seq, status, err := m.sequence(ctx, r.pane)
		if err != nil {
			return "", err
		}
		if status == "working" || status == "unknown" {
			return "pane state changed", nil
		}
		episodeSeq, active, err := m.state.episodeSequence(ctx, r.job, r.pane, r.attempt, r.since)
		if err != nil {
			return "", err
		}
		if !active {
			return "inactivity episode ended", nil
		}
		if seq != episodeSeq {
			return "", fmt.Errorf("waiting for current pane observation")
		}
		// Only a still-current idle episode is held. A worker that resumed work
		// or whose episode ended closes its examination above. A worker still
		// waiting on its owner lane keeps the examination pending, so a later
		// delivery lets the retry route the stall (a done examination would close
		// the episode). A quota stop is never held back by this.
		if !detail.Quota {
			asked, err := m.askedOwner(ctx, current, r.pane)
			if err != nil {
				return "", err
			}
			if asked {
				return "", errStallWaitingOwnLane
			}
		}
		if detail.Quota {
			job := current
			role, inherited, taskID, profile, err := q.jobFacts(job.JobID, job.Role)
			if err != nil {
				if ctx.Err() == nil {
					m.logger.Warn("quota-stop job facts unavailable", "pane", r.pane, "job", job.JobID, "error", err)
				}
				return "", err
			}
			job.Role = role
			candidate := idleWakeCandidate{PaneID: r.pane, WorkspaceID: detail.Agent.WorkspaceID, Label: detail.Agent.Label, Status: status, EventID: "stall:" + key, JobID: job.JobID, OwnerLane: job.OwnerLane}
			q.store.mu.Lock()
			_, err = q.store.db.ExecContext(ctx, `INSERT OR IGNORE INTO quota_stall_wakes(event_id,pane_id,state_change_seq) VALUES(?,?,?)`, candidate.EventID, r.pane, seq)
			q.store.mu.Unlock()
			if err != nil {
				return "", err
			}
			stop := fleet.QuotaStopPool(detail.Stop, profile)
			return "quota stop submitted to policy", q.actOnQuotaStop(ctx, candidate, job, inherited, taskID, stop, "stall-examination", now)
		}
		// An unrecognised stall is the design lane's to act on: it gets the
		// blocked event. The owner gets one info line naming it, unless the owner
		// is the design lane itself, which holds the one event already.
		owner := detail.Job.OwnerLane
		at := time.UnixMilli(r.since).UTC()
		idle := m.idleMinutes(detail, r.since)
		cause := stallAccountCauseFor(detail.AccountPrompt)
		if err := stallLaneEvent(q.root, q.enqueue, m.designLane, "stall:"+key, "blocked", stallDesignTextCaused(cause, r.job, r.pane, owner, idle, key, r.screen), r.pane, at, nil); err != nil {
			return "", err
		}
		if err := m.state.markRaised(ctx, r.id); err != nil {
			return "", err
		}
		if owner != m.designLane {
			info := cause + fmt.Sprintf("[stall] %s pane %s: idle %d min, not recognised; %s has it (examination %s)", r.job, r.pane, idle, m.designLane, key)
			// The info line is about the job, so it carries the job's notice: the hub
			// applies the job's --owner-notify mode to it (hk 5454).
			if err := stallLaneEvent(q.root, q.enqueue, owner, "stall-info:"+key, "info", info, r.pane, at, ownerNoticeFor(r.job, "stall_unrecognised", false)); err != nil {
				return "", err
			}
		}
		return "blocked event recorded for " + m.designLane, nil
	}
	return m, nil
}

// askedOwner reports whether the worker on pane asked its owner lane something
// after the last order, info or prompt its job's pane received. An ask with no
// delivery before it counts. Nothing is sent for an asked stall.
func (m *stallSafetyManager) askedOwner(ctx context.Context, job HubActiveJob, pane string) (bool, error) {
	asked, ok, err := m.lastAsk(ctx, pane, job.OwnerLane)
	if err != nil || !ok {
		return false, err
	}
	delivered, err := m.lastDelivery(ctx, job, pane, false)
	if err != nil {
		return false, err
	}
	return asked.After(delivered), nil
}

func (m *stallSafetyManager) completedTurnOrder(ctx context.Context, job HubActiveJob, pane string) (found, newOrder bool, orderAt time.Time, err error) {
	completeAt, found, err := m.lastComplete(ctx, pane, job.OwnerLane)
	if err != nil {
		return false, false, time.Time{}, err
	}
	if !found && job.LastEventKind == "job.completed" {
		completeAt, err = time.Parse(time.RFC3339Nano, job.LastEventAt)
		found = err == nil && !completeAt.IsZero()
	}
	doneAt, doneFound := m.lastDone(ctx, job)
	// A completion or a done is ordered against orders only: an info asks for
	// nothing (hk 10932). Without either, every delivery counts.
	delivered, err := m.lastDelivery(ctx, job, pane, found || doneFound)
	if err != nil {
		if !found && !doneFound {
			return false, false, time.Time{}, nil
		}
		// A done cannot be ordered without the delivery time, so it is no
		// completion here. A lane completion keeps the error it always had.
		if found {
			return true, false, time.Time{}, err
		}
		return false, false, time.Time{}, nil
	}
	if !found && !doneFound {
		// Return the newest first-delivery time even without a completion
		// marker; scan uses it to distinguish new work from harness activity.
		return false, false, delivered, nil
	}
	// A done older than the last delivery is a prior round and counts for
	// nothing. One that qualifies against the delivery completes the turn at
	// its own time, even when an existing completion has the same whole-second
	// timestamp or an earlier fractional one in that second.
	doneCompletion := false
	if doneFound && doneAtOrAfterDelivery(doneAt, delivered) {
		completeAt, found = doneAt, true
		doneCompletion = true
	}
	if !found {
		return false, false, delivered, nil
	}
	deliveredAfterCompletion := delivered.After(completeAt)
	if doneCompletion && completeAt.Nanosecond() == 0 {
		deliveredAfterCompletion = !doneAtOrAfterDelivery(completeAt, delivered)
	}
	if deliveredAfterCompletion {
		// A post-READY round ends with one info to its owner naming the
		// follow-up task. Only a completion found before the last delivery
		// reaches this point, so an info never completes a pre-READY turn. An
		// error reading the info is no info: the stall stays a stall.
		if infoAt, infoFound, infoErr := m.lastInfo(ctx, pane, job.OwnerLane); infoErr == nil && infoFound && infoAt.After(delivered) {
			return true, false, delivered, nil
		}
	}
	return true, deliveredAfterCompletion, delivered, nil
}

func (m *stallSafetyManager) revivedRunCompletion(ctx context.Context, job HubActiveJob) (time.Time, bool, error) {
	if job.LastEventKind == "job.completed" {
		at, err := time.Parse(time.RFC3339Nano, job.LastEventAt)
		return at, err == nil && !at.IsZero(), err
	}
	return hubIndexFor(m.root).revivedCompletionForJob(ctx, job.JobID)
}

// idleMinutes is the whole minutes the pane had been idle when the examination
// observed it. A detail with no observation time falls back to the limit.
func (m *stallSafetyManager) idleMinutes(detail stallSafetyDetails, since int64) int {
	if detail.Observed.IsZero() {
		return int(m.limit / time.Minute)
	}
	return int(detail.Observed.Sub(time.UnixMilli(since)) / time.Minute)
}

// stallLaneEvent records one stall notice for lane under root and hands it to
// the relay. The record is keyed by lane and event id, so a retried delivery
// finds the same record again.
func stallLaneEvent(root string, enqueue func(hubScannedRelayEvent) bool, lane, eventID, notify, text, pane string, at time.Time, notice *ownerInfoNotice) error {
	record := emitRecord{Type: "lane.event", Epoch: 1, CreatedAt: at.Format(time.RFC3339Nano), OwnerLane: lane, EventID: eventID, Text: text, PaneID: pane, NotifyType: notify, Notice: notice}
	if _, err := ensureLaneEmitRecord(root, record); err != nil {
		return err
	}
	if enqueue != nil {
		enqueue(hubScannedRelayEvent{Kind: "lane.event", NotifyType: notify, Notice: notice, HubActiveJob: HubActiveJob{JobID: laneEventTransportID(lane, eventID), Epoch: 1, OwnerLane: lane}, PaneID: pane, EventID: eventID, Text: text})
	}
	return nil
}

func (m *stallSafetyManager) scan(ctx context.Context, agents []HerdrAgentState, now time.Time) error {
	if err := m.state.retainPanes(ctx, agents); err != nil {
		return err
	}
	if err := m.state.retainAccountLooks(ctx, agents); err != nil {
		return err
	}
	m.confirmMu.Lock()
	m.confirmPass = 0
	rotation := 0
	if len(agents) > 0 {
		rotation = m.confirmRotation % len(agents)
		m.confirmRotation = (rotation + 1) % len(agents)
	}
	m.confirmMu.Unlock()
	if rotation > 0 {
		rotated := make([]HerdrAgentState, 0, len(agents))
		rotated = append(rotated, agents[rotation:]...)
		rotated = append(rotated, agents[:rotation]...)
		agents = rotated
	}
	agents = m.prioritizeCompletedTaskRefreshes(ctx, agents, now)
	var old map[string]HubActiveJob
	oldRead := false
	var accountFound []stallAccountFound
	for _, agent := range agents {
		if agent.Status == "working" || agent.Status == "unknown" {
			if err := m.state.clearAccountLook(ctx, agent.PaneID); err != nil {
				return err
			}
			if err := m.state.clearIdle(ctx, agent.PaneID); err != nil {
				return err
			}
		}
		job, ok, err := m.lookup(ctx, agent.PaneID)
		activeJob := ok
		completedNewOrder := false
		completedOrderAt := time.Time{}
		taskStateUnread := false
		pastWindow := false
		if err != nil {
			if ctx.Err() == nil {
				m.logger.Warn("quota-stop job scan failed", "pane", agent.PaneID, "error", err)
			}
			m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			continue
		}
		if !ok {
			// The pane may still host a job that started before the active
			// window. Only hk can say it is still running; until it does, the
			// old local journal stays unexamined (hk 4836).
			if agent.Status == "working" || agent.Status == "unknown" {
				continue
			}
			if completed, found, err := m.completedJob(ctx, agent.PaneID); err != nil {
				m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
				continue
			} else if found {
				_, newOrder, orderAt, err := m.completedTurnOrder(ctx, completed, agent.PaneID)
				if err == nil && newOrder {
					job, ok = completed, true
					completedNewOrder = true
					completedOrderAt = orderAt
				} else if err == nil && completed.OwnerLane != "" {
					// A finished job with no newer order still gets the account look:
					// its pane can be at the account choice. The skip below (the old
					// job path) is unchanged.
					found, shown, err := m.accountLook(ctx, completed, agent, now)
					if err != nil {
						m.logger.Warn("stall safety account look failed", "job", completed.JobID, "pane", agent.PaneID, "error", err)
					} else if shown {
						accountFound = append(accountFound, found)
					}
				} else if err != nil && completed.OwnerLane != "" {
					if err := m.state.noteIdle(ctx, agent.PaneID, completed.JobID, now); err != nil {
						return err
					}
					m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
				}
			}
			if ok {
				// A completed run is eligible only when a new order reached its
				// pane after the completed turn.
			} else {
				if !oldRead {
					old, oldRead = m.oldJobs(ctx, now), true
				}
				candidate, found := old[agent.PaneID]
				if !found || !m.vouched(ctx, candidate, agent, now, true) {
					continue
				}
				job, ok, pastWindow = candidate, true, true
			}
		}
		if !ok || job.OwnerLane == "" {
			continue
		}
		if agent.Status != "working" && agent.Status != "unknown" {
			if err := m.state.noteIdle(ctx, agent.PaneID, job.JobID, now); err != nil {
				return err
			}
		}
		// The account look comes before the skips below (READY recorded, an owner
		// wait, a pushed order, a terminal task): a pane at the account choice
		// cannot take its next message in any of those states. Only its own row
		// is written, so none of those outcomes change.
		if !pastWindow {
			found, shown, err := m.accountLook(ctx, job, agent, now)
			if err != nil {
				m.logger.Warn("stall safety account look failed", "job", job.JobID, "pane", agent.PaneID, "error", err)
			} else if shown {
				accountFound = append(accountFound, found)
			}
		}
		if completedNewOrder {
			terminal, deferred := m.completedTask(ctx, job, now, completedOrderAt, false)
			if terminal || deferred {
				continue
			}
		}
		if agent.Status == "working" || agent.Status == "unknown" {
			if _, err := m.state.observe(ctx, job.JobID, agent.PaneID, "", true, false, 0, now, m.limit); err != nil {
				return err
			}
			continue
		}
		attempt, signalled, err := m.signalled(ctx, job)
		if err != nil {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			continue
		}
		escalated, err := m.escalated(ctx, job)
		if err != nil {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			continue
		}
		if escalated {
			if _, err := m.state.observe(ctx, job.JobID, agent.PaneID, attempt, true, false, 0, now, m.limit); err != nil {
				return err
			}
			continue
		}
		completionFound, newOrder, orderAt, err := m.completedTurnOrder(ctx, job, agent.PaneID)
		if err != nil {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			continue
		}
		if !completionFound {
			if revivedAt, revived, err := m.revivedRunCompletion(ctx, job); err == nil && revived && orderAt.After(revivedAt) {
				completionFound, newOrder = true, true
			}
		}
		handledOrderEligible := completionFound && newOrder
		if activeJob && handledOrderEligible {
			completedAt, belongsToJob, err := m.revivedRunCompletion(ctx, job)
			if err != nil || !belongsToJob || !orderAt.After(completedAt) {
				handledOrderEligible = false
			}
		}
		if completionFound && !newOrder {
			if _, err := m.state.observe(ctx, job.JobID, agent.PaneID, attempt, true, false, 0, now, m.limit); err != nil {
				return err
			}
			continue
		}
		// meant reports that a later rule leaves this pane alone on purpose: a
		// recorded READY or ESC, a wait on the owner lane, or an order its author
		// already handled. Such a skip logs nothing.
		meant := func() bool {
			if signalled && !completionFound {
				return true
			}
			if asked, err := m.askedOwner(ctx, job, agent.PaneID); err == nil && asked {
				return true
			}
			return handledOrderEligible && now.Before(orderAt.Add(stallPushedOrderLimit)) && m.handledOrderReason(ctx, job, agent, orderAt) != ""
		}
		seq, status, err := m.sequence(ctx, agent.PaneID)
		if err != nil || seq <= 0 || !stallStatusesAgree(status, agent.Status) {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonStateMismatch, nil, now, meant)
			continue
		}
		busy, err := m.busy(ctx, job, agent)
		commands := m.takeForeground(agent.PaneID)
		if err != nil {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonProcessUnreadable, nil, now, meant)
			continue
		}
		var heldSince time.Time
		switch {
		case !busy:
			err = m.state.dropCommands(ctx, agent.PaneID)
		case len(commands) > 0:
			busy, heldSince, err = m.state.holdCommands(ctx, agent.PaneID, commands, now)
		}
		if err != nil {
			return err
		}
		if !heldSince.IsZero() {
			if err := m.state.backdateEpisode(ctx, job.JobID, agent.PaneID, attempt, seq, heldSince); err != nil {
				return err
			}
		}
		startAt := now
		if completionFound && newOrder {
			startAt = orderAt
		}
		due, err := m.state.observeFrom(ctx, job.JobID, agent.PaneID, attempt, false, busy, seq, now, startAt, m.limit)
		if err != nil {
			return err
		}
		if busy {
			m.noteUnexamined(ctx, agent.PaneID, stallReasonForegroundCommand, commands, now, meant)
		}
		if !due {
			continue
		}
		if completedNewOrder {
			terminal, deferred := m.completedTask(ctx, job, now, orderAt, true)
			if deferred && m.completedTaskReadFailed(job.JobID) {
				m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			}
			if terminal || deferred {
				continue
			}
			taskStateUnread = m.completedTaskReadExpired(job.JobID, orderAt, now)
		}
		since, active, err := m.state.episodeStart(ctx, job.JobID, agent.PaneID, attempt)
		if err != nil {
			return err
		}
		if !active {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		screen, err := m.read(readCtx, agent.PaneID)
		if err != nil {
			screen = "screen unavailable"
		}
		accountPrompt := accountPromptOn(agent, screen)
		expiredShellCount := 0
		if agent.Harness == "claude" {
			if count, found := claudeRunningShells(nodeScreenTail(nodeScreenPlain(screen), 3)); found && now.Sub(time.UnixMilli(since)) <= stallBackgroundShellLimit {
				m.logger.Info("stall safety kept pane waiting on background shells", "job", job.JobID, "pane", agent.PaneID, "reason", "background_shells", "shells", count)
				cancel()
				continue
			} else if found {
				expiredShellCount = count
			}
		}
		explanation, err := m.explain(readCtx, agent.PaneID)
		if err != nil {
			explanation = "herdr explanation unavailable"
		}
		stop, quota := m.detect(readCtx, job.JobID, agent, screen, explanation, now)
		cancel()
		if !quota {
			previousAt, examined, err := m.state.lastExaminationWatermark(ctx, job.JobID, agent.PaneID, attempt)
			if err != nil {
				return err
			}
			if examined {
				activity, activityFound, err := m.workerActivity(ctx, agent.PaneID, job.OwnerLane)
				if err != nil {
					return err
				}
				if !orderAt.After(previousAt) && (!activityFound || !activity.After(previousAt)) {
					continue
				}
			}
		}
		// A completed job whose author already handled the order (it pushed since
		// the order, or the order's notice names a commit it has moved past) is
		// left alone until the pushed-order limit; a recognised quota stop never
		// waits.
		if handledOrderEligible && !quota && now.Before(orderAt.Add(stallPushedOrderLimit)) {
			if reason := m.handledOrderReason(ctx, job, agent, orderAt); reason != "" {
				m.logOrderSkip(job.JobID, agent.PaneID, orderAt, reason)
				continue
			}
		}
		if completedNewOrder {
			m.confirmMu.Lock()
			task := m.completedTasks[job.JobID]
			m.confirmMu.Unlock()
			m.logger.Info("stall safety completed task due examination", "job", job.JobID, "pane", agent.PaneID, "task", task.taskID, "state", task.state, "bound", task.bound)
		}
		if expiredShellCount > 0 {
			screen += fmt.Sprintf("\n[stall reason: %d background shells still running for more than 6h]", expiredShellCount)
		}
		if taskStateUnread {
			screen += "\n[task state unread]"
		}
		details, err := json.Marshal(stallSafetyDetails{Job: job, Agent: agent, Stop: stop, Quota: quota, Attempt: attempt, Observed: now, AccountPrompt: accountPrompt})
		if err != nil {
			return err
		}
		if _, err = m.state.recordExamination(ctx, job.JobID, agent.PaneID, attempt, since, now, screen, explanation, string(details)); err != nil {
			return err
		}
	}
	// A failed notice is retried at the next pass with the same records; it
	// must not stop the examinations and deliveries that follow.
	if err := m.noticeAccountPanes(ctx, accountFound); err != nil {
		m.logger.Warn("stall safety account notice failed", "error", err)
	}
	return m.drain(ctx, now)
}

func (m *stallSafetyManager) completedTaskReadExpired(jobID string, orderAt, now time.Time) bool {
	m.confirmMu.Lock()
	defer m.confirmMu.Unlock()
	entry, ok := m.completedTasks[jobID]
	return ok && entry.failed && entry.orderAt.Equal(orderAt) &&
		!entry.failureSince.IsZero() && !now.Before(entry.failureSince.Add(stallSafetyTaskReadGrace))
}

// completedTaskReadFailed reports whether the job's last hk task read failed,
// as opposed to a pass with no read budget left.
func (m *stallSafetyManager) completedTaskReadFailed(jobID string) bool {
	m.confirmMu.Lock()
	defer m.confirmMu.Unlock()
	return m.completedTasks[jobID].failed
}

// The trailing space precedes the next footer separator.
var claudeAgentSegment = regexp.MustCompile(`^← 0*[1-9][0-9]* agents? $`)

// claudeRunningShells recognizes complete Claude Code running-shell markers
// only in the bottom footer rows, where its turn and footer status are rendered.
// Claude Code prints the singular "1 shell" as well as "<n> shells".
func claudeRunningShells(screen string) (int, bool) {
	lines := strings.Split(strings.TrimRight(screen, "\n"), "\n")
	start := len(lines) - 3
	if start < 0 {
		start = 0
	}
	for _, line := range lines[start:] {
		segments := strings.Split(line, "· ")[1:]
		for i, segment := range segments {
			if count, ok := claudeShellCount(segment, " still running"); ok {
				return count, true
			}
			count, ok := claudeShellCount(segment, " ")
			if !ok {
				continue
			}
			for _, next := range segments[i+1:] {
				if strings.HasPrefix(next, "↓ to manage") {
					return count, true
				}
				if !claudeAgentSegment.MatchString(next) {
					break
				}
			}
		}
	}
	return 0, false
}

// claudeShellCount returns n when segment is "<n> shell" or "<n> shells"
// followed by rest, with n > 0.
func claudeShellCount(segment, rest string) (int, bool) {
	head, ok := strings.CutSuffix(segment, rest)
	if !ok {
		return 0, false
	}
	digits, ok := strings.CutSuffix(head, " shells")
	if !ok {
		digits, ok = strings.CutSuffix(head, " shell")
	}
	if !ok {
		return 0, false
	}
	count, err := strconv.Atoi(digits)
	return count, err == nil && count > 0
}

func (m *stallSafetyManager) drain(ctx context.Context, now time.Time) error {
	m.state.store.mu.Lock()
	rows, err := m.state.store.db.QueryContext(ctx, `SELECT id,job,pane,attempt,since_ms,screen,explanation,details,hk_done,action_done,action_result,legacy_identity FROM stall_safety_examinations WHERE details<>'' AND (hk_done=0 OR action_done=0)`)
	if err != nil {
		m.state.store.mu.Unlock()
		return err
	}
	var pending []stallSafetyExamination
	for rows.Next() {
		var r stallSafetyExamination
		if err = rows.Scan(&r.id, &r.job, &r.pane, &r.attempt, &r.since, &r.screen, &r.explanation, &r.details, &r.hkDone, &r.actionDone, &r.actionResult, &r.legacyIdentity); err != nil {
			break
		}
		pending = append(pending, r)
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	m.state.store.mu.Unlock()
	if err != nil {
		return err
	}
	for _, r := range pending {
		var details stallSafetyDetails
		if err := json.Unmarshal([]byte(r.details), &details); err != nil {
			return err
		}
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d", r.job, r.pane, r.attempt, r.id)))
		key := hex.EncodeToString(sum[:])
		if !details.Quota {
			raised, err := laneOwnerEventIDExists(m.root, m.designLane, "stall:"+key)
			if err != nil {
				return err
			}
			if !raised && r.legacyIdentity != 0 {
				legacySum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d", r.job, r.pane, r.attempt, r.since)))
				raised, err = laneOwnerEventIDExists(m.root, m.designLane, "stall:"+hex.EncodeToString(legacySum[:]))
				if err != nil {
					return err
				}
			}
			if raised {
				if err := m.state.markRaised(ctx, r.id); err != nil {
					return err
				}
			}
		}
		if r.actionDone == 0 {
			result, actErr := m.act(ctx, r, details, key, now)
			if actErr == nil {
				r.actionResult = result
				if strings.HasPrefix(result, "blocked event recorded for ") || result == "quota stop submitted to policy" {
					if err := m.state.markRaised(ctx, r.id); err != nil {
						return err
					}
				}
				if err := m.mark(ctx, r, "action_done"); err != nil {
					return err
				}
				r.actionDone = 1
				r.hkDone = 0
			}
		}
		if r.hkDone == 0 {
			action := r.actionResult
			if action == "" {
				action = "pending; delivery will be retried"
			}
			body := fmt.Sprintf("job: %s\npane: %s\naction: %s\nherdr explanation:\n%s\nscreen:\n%s\n", r.job, r.pane, action, r.explanation, r.screen)
			if err := m.record(ctx, "stall-examination/"+key, r.job, body); err == nil {
				if err := m.mark(ctx, r, "hk_done"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// prioritizeCompletedTaskRefreshes moves due completed-order candidates that
// need an hk verdict ahead of other scans that may use the shared read budget.
func (m *stallSafetyManager) prioritizeCompletedTaskRefreshes(ctx context.Context, agents []HerdrAgentState, now time.Time) []HerdrAgentState {
	priority := make(map[string]int)
	skipped := make(map[string]bool)
	for _, agent := range agents {
		_, ok, err := m.lookup(ctx, agent.PaneID)
		if err != nil {
			if ctx.Err() == nil {
				m.logger.Warn("quota-stop job scan failed", "pane", agent.PaneID, "error", err)
			}
			skipped[agent.PaneID] = true
			// The pane leaves this pass here, so its stretch is kept up here too.
			if agent.Status == "working" || agent.Status == "unknown" {
				if err := m.state.clearIdle(ctx, agent.PaneID); err != nil {
					m.logger.Warn("stall safety idle stretch unavailable", "pane", agent.PaneID, "error", err)
				}
			} else {
				m.noteUnexamined(ctx, agent.PaneID, stallReasonJobUnreadable, nil, now, nil)
			}
			continue
		}
		if ok {
			continue
		}
		job, found, err := m.completedJob(ctx, agent.PaneID)
		if err != nil || !found {
			continue
		}
		_, newOrder, orderAt, err := m.completedTurnOrder(ctx, job, agent.PaneID)
		if err != nil || !newOrder {
			continue
		}
		m.confirmMu.Lock()
		entry, cached := m.completedTasks[job.JobID]
		m.confirmMu.Unlock()
		needsRead := !cached || entry.failed || !entry.terminal || !entry.orderAt.Equal(orderAt)
		if needsRead && now.After(orderAt.Add(m.limit)) {
			priority[agent.PaneID] = 1
			if !cached || !entry.orderAt.Equal(orderAt) {
				priority[agent.PaneID] = 2
			}
		}
	}
	ordered := make([]HerdrAgentState, 0, len(agents))
	for _, agent := range agents {
		if skipped[agent.PaneID] {
			continue
		}
		ordered = append(ordered, agent)
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return priority[ordered[i].PaneID] > priority[ordered[j].PaneID]
	})
	return ordered
}

// completedTask reports whether hk says the completed job's linked task is
// terminal, and whether the caller must defer because its hk read failed or
// this pass has no read budget. Successful verdicts are cached; failed reads
// retain only the deferral episode, never a terminal verdict.
func (m *stallSafetyManager) completedTask(ctx context.Context, job HubActiveJob, now, orderAt time.Time, refreshDue bool) (terminal, deferred bool) {
	m.confirmMu.Lock()
	entry, exists := m.completedTasks[job.JobID]
	if exists {
		sameOrder := entry.orderAt.Equal(orderAt)
		if !sameOrder {
			entry = stallSafetyTaskVerdict{orderAt: orderAt}
			exists = false
		}
		if sameOrder && !entry.failed && (entry.terminal || !refreshDue || entry.at.Equal(now)) {
			m.confirmMu.Unlock()
			return entry.terminal, false
		}
		if sameOrder && entry.failed && refreshDue && entry.failureSince.IsZero() && now.After(orderAt.Add(m.limit)) {
			entry.failureSince = now
			m.completedTasks[job.JobID] = entry
		}
		if sameOrder && entry.failed && entry.at.Equal(now) {
			deferred := refreshDue && (entry.failureSince.IsZero() || now.Before(entry.failureSince.Add(stallSafetyTaskReadGrace)))
			m.confirmMu.Unlock()
			return false, deferred
		}
	}
	if m.confirmPass >= stallSafetyConfirmPerPass {
		if exists && entry.failed && !entry.failureSince.IsZero() &&
			!now.Before(entry.failureSince.Add(stallSafetyTaskReadGrace)) {
			m.confirmMu.Unlock()
			return false, false
		}
		m.confirmMu.Unlock()
		return false, true
	}
	m.confirmPass++
	m.confirmMu.Unlock()

	result := stallSafetyTaskVerdict{at: now, orderAt: orderAt, state: "no_task"}
	readFailure, errorKind := "", ""
	if record, err := m.hkJob(ctx, job.JobID); err != nil || record == nil {
		readFailure, errorKind, result.state = "hk_job", fleet.HKReadErrorKind(err), "unread"
	} else if task, ok := hkRecordTask(record); !ok {
		readFailure, errorKind, result.state = "hk_job", "bad_record", "unread"
	} else if task != "" {
		result.taskID = task
		body, err := m.hkTask(ctx, task)
		if err != nil {
			readFailure, errorKind, result.state = "hk_task", fleet.HKReadErrorKind(err), "unread"
		} else {
			var bound struct {
				State    string `json:"state"`
				Category string `json:"category"`
				Refs     struct {
					Job string `json:"job_id"`
				} `json:"refs"`
			}
			if json.Unmarshal(body, &bound) != nil {
				readFailure, errorKind, result.state = "hk_task", "other", "unread"
			} else {
				result.state = bound.State
				result.bound = bound.Refs.Job == job.JobID
				result.terminal = result.bound && fleet.TaskStatus{State: bound.State, Category: bound.Category}.Ended()
			}
		}
	}
	m.confirmMu.Lock()
	if readFailure != "" {
		result.failed = true
		if exists && entry.orderAt.Equal(orderAt) {
			result.failureSince = entry.failureSince
			result.warned = entry.warned
		}
		if !result.warned {
			attrs := []any{"job", job.JobID, "pane", job.Pane, "read", readFailure, "error_kind", errorKind}
			if result.taskID != "" {
				attrs = append(attrs, "task", result.taskID)
			}
			m.logger.Warn("stall safety completed task hk read failed", attrs...)
			result.warned = true
		}
		if refreshDue && now.After(orderAt.Add(m.limit)) && result.failureSince.IsZero() {
			result.failureSince = now
		}
		m.completedTasks[job.JobID] = result
		deferred = refreshDue && (result.failureSince.IsZero() || now.Before(result.failureSince.Add(stallSafetyTaskReadGrace)))
	} else {
		m.completedTasks[job.JobID] = result
	}
	m.confirmMu.Unlock()
	return result.terminal, deferred
}

func (m *stallSafetyManager) mark(ctx context.Context, r stallSafetyExamination, column string) error {
	if column != "hk_done" && column != "action_done" {
		return fmt.Errorf("invalid stall outbox field")
	}
	m.state.store.mu.Lock()
	defer m.state.store.mu.Unlock()
	query := `UPDATE stall_safety_examinations SET hk_done=1 WHERE id=?`
	if column == "action_done" {
		_, err := m.state.store.db.ExecContext(ctx, `UPDATE stall_safety_examinations SET action_done=1,action_result=?,hk_done=0 WHERE id=?`, r.actionResult, r.id)
		return err
	}
	_, err := m.state.store.db.ExecContext(ctx, query, r.id)
	return err
}

// vouched reports whether hk and the live pane still vouch for a job older
// than the active window, caching the verdict per job for the examination
// interval. capped charges the read to one scan pass's budget and answers no,
// like a refusal, once that budget is spent; a verdict already cached costs
// nothing. A refusal or an unreadable hk is logged once per job, so a node
// with many stale journals cannot flood the log either.
func (m *stallSafetyManager) vouched(ctx context.Context, job HubActiveJob, agent HerdrAgentState, now time.Time, capped bool) bool {
	m.confirmMu.Lock()
	entry, cached := m.confirmed[job.JobID]
	if cached && entry.pane == agent.PaneID && now.Sub(entry.at) < m.limit {
		m.confirmMu.Unlock()
		return entry.ok
	}
	if capped && m.confirmPass >= stallSafetyConfirmPerPass {
		m.confirmMu.Unlock()
		return false
	}
	if capped {
		m.confirmPass++
	}
	m.confirmMu.Unlock()

	ok, err := m.hkVouches(ctx, job, agent)
	reason := ""
	switch {
	case err != nil:
		reason = err.Error()
	case !ok:
		reason = "hk does not vouch for the job"
	}
	m.confirmMu.Lock()
	logged := reason != "" && !entry.logged
	m.confirmed[job.JobID] = stallSafetyConfirmation{ok: ok, at: now, pane: agent.PaneID, logged: entry.logged || logged}
	m.confirmMu.Unlock()
	if logged {
		m.logger.Warn("stall safety left the job unexamined", "job", job.JobID, "pane", agent.PaneID, "reason", reason)
	}
	return ok
}

// hkVouches proves that a job older than the active window is still the job
// running on agent's pane: hk's job record is not terminal, the job's task (if
// any) is developing or reviewing, and hk's record and the pane's live harness
// session match the job's own job.spawned receipt. Any mismatch is a no; an
// unreadable hk is an error.
func (m *stallSafetyManager) hkVouches(ctx context.Context, job HubActiveJob, agent HerdrAgentState) (bool, error) {
	record, err := m.hkJob(ctx, job.JobID)
	if err != nil {
		return false, err
	}
	switch state, _ := record["state"].(string); state {
	case "claimed", "spawned":
	case "completed", "escalated", "lost":
		return false, nil
	default:
		return false, nil
	}
	task, taskOK := hkRecordTask(record)
	if !taskOK {
		return false, nil
	}
	if task != "" {
		body, err := m.hkTask(ctx, task)
		if err != nil {
			return false, err
		}
		var bound struct {
			State string `json:"state"`
			Refs  struct {
				Job string `json:"job_id"`
			} `json:"refs"`
		}
		if json.Unmarshal(body, &bound) != nil {
			return false, nil
		}
		if bound.Refs.Job != job.JobID || (bound.State != "developing" && bound.State != "reviewing") {
			return false, nil
		}
	}
	spawn, ok := stallSpawnIdentity(filepath.Join(m.root, "jobs", job.JobID, "events"))
	if !ok || spawn.pane != agent.PaneID || spawn.pane != job.Pane {
		return false, nil
	}
	if pane, _ := record["pane_id"].(string); pane != spawn.pane {
		return false, nil
	}
	if harness, _ := record["harness"].(string); spawn.harness.Kind == "" || harness != spawn.harness.Kind {
		return false, nil
	}
	if !usableHarnessSession(spawn.harness) {
		return false, nil
	}
	live := m.session(ctx, agent.PaneID, spawn.harness.Kind)
	if live.Kind != spawn.harness.Kind || live.ID != spawn.harness.ID || !usableHarnessSession(live) {
		return false, nil
	}
	return true, nil
}

// usableHarnessSession reports whether a harness session reference names a
// conversation: an unknown or unavailable reference cannot prove that the pane
// still hosts the session the job spawned.
func usableHarnessSession(session fleet.HarnessSession) bool {
	return session.Kind != "" && session.ID != "" && session.ID != "unknown" &&
		session.Source != "" && session.Source != "unavailable"
}

// hkRecordTask is the task id an hk job record names; ok is false when the
// record carries a value that cannot name a task, which reads as unreadable
// rather than as a job without a task.
func hkRecordTask(record map[string]any) (string, bool) {
	switch id := record["task_id"].(type) {
	case nil:
		return "", true
	case float64:
		if id == float64(int64(id)) && id > 0 {
			return strconv.FormatInt(int64(id), 10), true
		}
	case string:
		trimmed := strings.TrimSpace(id)
		if trimmed == "" {
			return "", true
		}
		if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil && n > 0 {
			return trimmed, true
		}
	}
	return "", false
}

// stallSpawn is what a job's newest job.spawned receipt says about where it
// landed: the pane and the harness session it started.
type stallSpawn struct {
	pane    string
	harness fleet.HarnessSession
}

// stallSpawnIdentity reads the newest job.spawned receipt under eventsDir, as
// both the flat local form and the payload form write it. The newest receipt
// wins, because a reclaimed job can have been spawned on another pane.
func stallSpawnIdentity(eventsDir string) (stallSpawn, bool) {
	entries, err := os.ReadDir(eventsDir)
	if err != nil {
		return stallSpawn{}, false
	}
	var found stallSpawn
	ok := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "-job.spawned.json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(eventsDir, entry.Name()))
		if err != nil || len(data) > 16<<10 {
			continue
		}
		var event struct {
			PaneID         string               `json:"pane_id"`
			HarnessSession fleet.HarnessSession `json:"harness_session"`
			Payload        struct {
				PaneID         string               `json:"pane_id"`
				HarnessSession fleet.HarnessSession `json:"harness_session"`
			} `json:"payload"`
		}
		if json.Unmarshal(data, &event) != nil {
			continue
		}
		harness := event.Payload.HarnessSession
		if harness.Kind == "" && harness.ID == "" && harness.Source == "" {
			harness = event.HarnessSession
		}
		found = stallSpawn{
			pane:    firstNonempty(event.Payload.PaneID, event.PaneID),
			harness: harness,
		}
		ok = true
	}
	return found, ok
}
