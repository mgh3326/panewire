package fleet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/quota/devin"
	"github.com/mgh3326/panewire/internal/quotastop"
)

// quotaStopRoles are the seats whose idle pane on a quota or rate-limit screen
// the job watcher ends. Counsel panes are consults, not jobs a retry can
// replace. An implementer is not here: the quota-stop manager decides
// whether it waits for the reset or is handed over (hk 3334,
// docs/quota-stop.md), so the watcher leaves its job live.
//
// A reviewer is not here either (hk 5690): its limit stop is decided by the
// quota-stop manager (hand over, or wait and resume once for a short reset) and
// announced through the same path as an implementer's, so the watcher has one
// announced-stop path (the grace, recordQuotaResume, the missing-pane rules) and
// no stop detection of its own for a reviewer.
var quotaStopRoles = []string{}

// QuotaStopHandOffGrace is how long a watcher leaves the hub to replace a job
// whose quota stop was announced (an implementer the quota-stop manager
// handed over, or a credit-stopped job) before it ends the job itself, without
// a replacement. The hub writes replaced_by after a reviewer successor has
// start proof, or stores a guarded implementer hand-over before asking the node
// to write handed_over_to. A lost record is immutable in hk. Zero ends the job
// at once. The grace must cover the hub's replacement budget plus relay time
// so the watcher does not end a reviewer before the hub writes the pointer.
const QuotaStopHandOffGrace = 10 * time.Minute

// QuotaStopEndReason is the hk end_reason of a quota-stopped job:
// "quota_stop pool=<pool> reset_at=<RFC3339 UTC>", reset_at left out when the
// reset is unknown. A successor, when there is one, is the LAST key=value
// token: "replaced_by=<job>" for a reviewer or "handed_over_to=<job>" for a
// implementer (mergewake hk 3335 follows replaced_by).
func QuotaStopEndReason(pool string, reset time.Time, successorKey, successor string) string {
	reason := "quota_stop pool=" + pool
	if !reset.IsZero() {
		reason += " reset_at=" + reset.UTC().Format(time.RFC3339)
	}
	if successor != "" {
		reason += " " + successorKey + "=" + successor
	}
	return reason
}

// quotaStopWatch remembers the pane state the watcher last read, so an idle
// pane is read once per state change and not on every poll.
type quotaStopWatch struct {
	read bool
	seq  int64
}

// pendingCreditRejection recovers a recorded rejection until publication is
// acknowledged. The event contains only the pool and the fixed timestamp.
func pendingCreditRejection(j Job) (quotastop.Stop, bool) {
	var pending quotastop.Stop
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.credit_rejection":
			at, err := time.Parse(time.RFC3339Nano, str(ev.Payload, "at"))
			if err == nil {
				pool := str(ev.Payload, "pool")
				if pool == "commandcode" {
					// Older watcher versions recorded this pool through the
					// pool-scoped API path. Command Code is handed off by the
					// quota-stop manager so the hub can use its placement account.
					pending = quotastop.Stop{}
				} else {
					pending = quotastop.Stop{Pool: pool, CreditExhaustedAt: at}
				}
			}
		case "job.credit_published":
			if str(ev.Payload, "pool") == pending.Pool && str(ev.Payload, "at") == pending.CreditExhaustedAt.UTC().Format(time.RFC3339Nano) {
				pending = quotastop.Stop{}
			}
		}
	}
	return pending, pending.Pool != "" && !pending.CreditExhaustedAt.IsZero()
}

func creditPublicationPaused(j Job, stop quotastop.Stop) bool {
	paused := false
	for _, ev := range j.Events {
		if str(ev.Payload, "pool") != stop.Pool || str(ev.Payload, "at") != stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano) {
			continue
		}
		switch ev.Kind {
		case "job.credit_publication_paused":
			paused = true
		case "job.credit_published":
			paused = false
		}
	}
	return paused
}

func creditPublicationAccountReady(a *App, j Job, stop quotastop.Stop) bool {
	key := str(j.Receipt, "account_key")
	if key != "" {
		return validAccountKey(key) && accountPool(key) == stop.Pool
	}
	_, err := manualAccountKey(a, stop.Pool)
	return err == nil
}

func creditRejectionStateChangeSeq(j Job, stop quotastop.Stop) (*int64, bool) {
	want := stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)
	var seq *int64
	found := false
	for _, ev := range j.Events {
		if ev.Kind != "job.credit_rejection" || str(ev.Payload, "pool") != stop.Pool || str(ev.Payload, "at") != want {
			continue
		}
		found = true
		seq = nil
		if value, ok := ev.Payload["state_change_seq"].(float64); ok {
			parsed := int64(value)
			seq = &parsed
		}
	}
	return seq, found
}

// safeCreditStopHandoff reports whether a credit-rejected job may be handed off:
// herdr is reachable, the pane is still idle or done, and it is the state the
// rejection was read in. A missing state_change_seq on either side cannot prove
// the pane unchanged, so the idle or done check stands alone then, as
// quotaHandOff.unchanged does (hk 4505).
func safeCreditStopHandoff(j Job, stop quotastop.Stop, agent Agent, present, herdrReachable bool) bool {
	if !herdrReachable || !present || agent.Status != "idle" && agent.Status != "done" {
		return false
	}
	expected, found := creditRejectionStateChangeSeq(j, stop)
	if !found {
		return false
	}
	return expected == nil || agent.StateChangeSeq == nil || *agent.StateChangeSeq == *expected
}

// paneAfterPublication reads the pane's agent row now, for a decision taken
// after a credit rejection was published. present is false when the pane is
// gone; reachable is false when herdr could not be read.
func (a *App) paneAfterPublication(ctx context.Context, pane string) (agent Agent, present, reachable bool) {
	agents, err := a.agents(ctx)
	if err != nil {
		return Agent{}, false, false
	}
	for _, ag := range agents {
		if ag.Pane == pane {
			return ag, true, true
		}
	}
	return Agent{}, false, true
}

func creditRejectionPublished(j Job, stop quotastop.Stop) bool {
	for i := len(j.Events) - 1; i >= 0; i-- {
		ev := j.Events[i]
		if ev.Kind == "job.credit_published" && str(ev.Payload, "pool") == stop.Pool && str(ev.Payload, "at") == stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano) {
			return true
		}
	}
	return false
}

// creditStopped uses the session's structured provider error, not pane text.
func (a *App) creditStopped(j Job, ag Agent) (quotastop.Stop, bool) {
	if ag.Status != "idle" && ag.Status != "done" {
		return quotastop.Stop{}, false
	}
	if live := FindHarnessSession([]Agent{ag}, j.Pane, "omp"); live.Source != "unavailable" {
		receipt := make(map[string]any, len(j.Receipt)+1)
		for key, value := range j.Receipt {
			receipt[key] = value
		}
		receipt["harness_session"] = map[string]any{"kind": live.Kind, "id": live.ID, "source": live.Source}
		j.Receipt = receipt
	}
	if slices.Contains(spawnRoles, j.QuotaRole()) {
		if stop, ok := ompCreditStop(a.Home, j); ok {
			return stop, true
		}
	}
	return quotastop.Stop{}, false
}

// quotaSeen is what one look at a pane found.
type quotaSeen int

const (
	// quotaNotStopped: the look succeeded and the pane is not on a quota stop
	// (or is not a pane this path watches).
	quotaNotStopped quotaSeen = iota
	// quotaStopFound: the pane shows a quota stop.
	quotaStopFound
	// quotaScreenUnavailable: the screen could not be read. It proves nothing
	// either way, so a pending close keeps waiting instead of dropping.
	quotaScreenUnavailable
)

// quotaStopped also recognizes the existing visible quota status lines. A
// failed read is not a stop; neither path sends input to the pane.
func (a *App) quotaStopped(ctx context.Context, j Job, ag Agent, seen *quotaStopWatch) (quotastop.Stop, bool) {
	stop, found := a.quotaStopScreen(ctx, j, ag, seen)
	return stop, found == quotaStopFound
}

// quotaStopScreen looks at the pane once. seen, when not nil, skips a pane
// whose state_change_seq was already read successfully; a failed read is not
// remembered, so it is tried again.
func (a *App) quotaStopScreen(ctx context.Context, j Job, ag Agent, seen *quotaStopWatch) (quotastop.Stop, quotaSeen) {
	if stop, ok := a.creditStopped(j, ag); ok {
		return stop, quotaStopFound
	}
	if ag.Status != "idle" && ag.Status != "done" {
		return quotastop.Stop{}, quotaNotStopped
	}
	if !slices.Contains(quotaStopRoles, j.QuotaRole()) {
		return quotastop.Stop{}, quotaNotStopped
	}
	return a.readQuotaStopScreen(ctx, j, ag, seen)
}

// readQuotaStopScreen is quotaStopScreen's read of the idle pane, without the role
// gate: the legacy close intent's reconcile verifies a stop a watcher already
// decided on, for a role the watcher no longer detects (hk 5690).
func (a *App) readQuotaStopScreen(ctx context.Context, j Job, ag Agent, seen *quotaStopWatch) (quotastop.Stop, quotaSeen) {
	if seen != nil && ag.StateChangeSeq != nil && seen.read && seen.seq == *ag.StateChangeSeq {
		return quotastop.Stop{}, quotaNotStopped
	}
	r := a.call(ctx, "herdr", "agent", "read", ag.Pane, "--source", "visible", "--lines", "60")
	if e := check(r, "pane screen"); e != nil {
		a.warn("quota-stop screen read unavailable: %v", e)
		return quotastop.Stop{}, quotaScreenUnavailable
	}
	if seen != nil && ag.StateChangeSeq != nil {
		seen.read, seen.seq = true, *ag.StateChangeSeq
	}
	stop, _, ok := quotastop.Detect(r.Out, ag.Kind, "", a.devinSessionEvidence(ag), a.Now(), time.Local)
	if ok {
		return QuotaStopPool(stop, j.Profile), quotaStopFound
	}
	return quotastop.Stop{}, quotaNotStopped
}

// devinSessionEvidence reads the devin CLI's own record of a devin pane's
// session: its process log says how the session's last turn ended, which a
// screen cannot prove (hk 4542). Any failure is no evidence, so the screen
// classifier decides alone.
func (a *App) devinSessionEvidence(ag Agent) quotastop.DevinSessionEvidence {
	if ag.Kind != "devin" {
		return quotastop.DevinSessionEvidence{}
	}
	return quotastop.ReadDevinSessionEvidence(quotastop.DevinCLIDir(a.Home), ag.SessionID(), time.Local)
}

// QuotaRole is the role a quota stop is handled by: the spawn receipt's
// (reviewer, implementer, consult), else the claim's. The claim always says implementer
// for a spawned job, so reading only it would treat every reviewer as a worker.
func (j Job) QuotaRole() string {
	if j.SpawnRole != "" {
		return j.SpawnRole
	}
	return j.Role
}

// quotaHandOff is a reviewer watcher's wait for the hub to replace a
// quota-stopped job: the stop it announced, when it ends the job itself, and
// the pane state the stop was read in.
type quotaHandOff struct {
	stop   quotastop.Stop
	until  time.Time
	seq    *int64
	active bool
}

// unchanged reports whether the pane is still in the state the stop was read
// in. A pane that went back to work is not stopped any more.
func (h quotaHandOff) unchanged(ag Agent) bool {
	sameSeq := h.seq == nil || ag.StateChangeSeq == nil || *h.seq == *ag.StateChangeSeq
	// A blocked dialog at exactly the announced sequence is the stop's own dialog,
	// not movement: only a blocked pane at another sequence has moved (hk 5690).
	if ag.Status == "blocked" && h.seq != nil && ag.StateChangeSeq != nil && sameSeq {
		return true
	}
	if ag.Status != "idle" && ag.Status != "done" {
		return false
	}
	return sameSeq
}

// expired reports whether the grace has run out with the stop still standing:
// the pane unchanged, or gone (the hub closed it, or it died).
func (h quotaHandOff) expired(now time.Time, ag Agent, present bool) bool {
	return !now.Before(h.until) && (!present || h.unchanged(ag))
}

func quotaStopPayload(j Job, stop quotastop.Stop) map[string]any {
	payload := map[string]any{"pane_id": j.Pane, "reason": "quota_stop", "pool": stop.Pool}
	if stop.Window != "" {
		payload["window"] = stop.Window
	}
	if !stop.Reset.IsZero() {
		payload["reset_at"] = stop.Reset.UTC().Format(time.RFC3339)
	}
	if !stop.CreditExhaustedAt.IsZero() {
		payload["credit_exhausted_at"] = stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)
	}
	if stop.PaneSeq != 0 {
		// The pane state the stop was observed in: the hub's close is fenced to it
		// (pane.close stop_seq, hk 5690).
		payload["state_change_seq"] = stop.PaneSeq
	}
	return payload
}

// ErrQuotaStopJobCompleted is returned by AnnounceQuotaStop when the observed
// pane and attempt are a completed job's: nothing is announced and the
// completed author is never resumed or replaced by the quota-stop path. It
// wraps errQuotaStopSuperseded so other callers still drop the stop as
// superseded.
var ErrQuotaStopJobCompleted = fmt.Errorf("quota stop superseded: the job completed: %w", errQuotaStopSuperseded)

// AnnounceQuotaStop records job.lost reason "quota_stop" for job on the node's
// jobs root without ending its hk record: the quota-stop manager's hand-over of
// an implementer (hk 3334). The hub replaces the job and closes the pane;
// the job's own watcher ends it without a replacement when the hub does not
// (QuotaStopHandOffGrace).
//
// attempt is the identity (CurrentAttempt) of the attempt the manager observed
// the stop in; the announcement is dropped, as superseded, if the ledger's
// current attempt is another one. An empty attempt is a decision recorded
// before attempts were bound (or without one): it cannot be verified, so it is
// dropped as superseded rather than announced for whatever attempt runs now.
//
// When the current attempt is a completed job on this pane, nothing is written
// and ErrQuotaStopJobCompleted is returned so the manager can tell its owner
// once; every other superseded ledger still returns nil. ErrQuotaStopJobCompleted
// wraps errQuotaStopSuperseded, so other callers keep dropping it as superseded.
//
// session is the herdr session the pane lives in. The watcher this starts reads
// the pane through it, so it must not fall back to the default session (hk 5777).
func AnnounceQuotaStop(ctx context.Context, jobs, job, pane, session, attempt string, stop quotastop.Stop) error {
	if attempt == "" {
		return nil
	}
	home, _ := os.UserHomeDir()
	a := &App{Jobs: jobs, Home: home, Now: time.Now, Runner: ExecRunner{}, HerdrSession: session}
	if e := a.quotaStopAnnounceAttempt(ctx, Job{ID: job, Pane: pane}, stop, attempt); e != nil {
		if errors.Is(e, ErrQuotaStopJobCompleted) {
			return ErrQuotaStopJobCompleted
		}
		if errors.Is(e, errQuotaStopSuperseded) {
			// The hub ended the job on its posted result or another end won
			// while it waited: nothing to announce, and no watcher to start
			// for an ended job.
			return nil
		}
		return e
	}
	// The job's own watcher may have ended already (a worker that waited past
	// its completion deadline). Its fallback is what ends the job and frees its
	// quota lease when the hub cannot replace it, so make sure one is running.
	if !a.watchActive(job) {
		if e := announceStartWatch(a, job); e != nil {
			return e
		}
	}
	return nil
}

// announceStartWatch starts the job's re-armed watcher; tests replace it.
var announceStartWatch = func(a *App, job string) error { return a.startWatchMode(job, true) }

// RecordReviewerQuotaIntent hands a safety-net observation to the reviewer's
// existing durable close and watcher reconciliation path.
func RecordReviewerQuotaIntent(ctx context.Context, jobs, job, pane, session string, stop quotastop.Stop) error {
	home, _ := os.UserHomeDir()
	a := &App{Jobs: jobs, Home: home, Now: time.Now, Runner: ExecRunner{}, HerdrSession: session}
	j, err := a.job(job)
	if err != nil {
		return err
	}
	if j.Terminal || j.Reaped {
		return nil
	}
	if j.Pane != pane || j.QuotaRole() != "reviewer" {
		return fmt.Errorf("reviewer pane changed")
	}
	if err := a.recordQuotaIntent(ctx, j, stop); err != nil {
		if errors.Is(err, errQuotaStopSuperseded) {
			return nil
		}
		return err
	}
	if !a.watchActive(job) {
		return announceStartWatch(a, job)
	}
	return nil
}

// announcedQuotaStop returns the quota stop a job.lost of this attempt
// announced, if the job's newest end is one: the ledger's view in sequence
// order (ledgerView.Announced), never in timestamp order.
func announcedQuotaStop(j Job) (quotastop.Stop, bool) {
	return viewLedger(j.Events).Announced()
}

// quotaStopAnnounce records job.lost for a quota stop without ending the hk
// record, so the hub sees the stop and can replace the job first. A devin
// free-tier limit is also written to this host's free-limit record and
// published at once, so later selections skip the free rung until its reset on
// every host (RecordFreeLimit, publishFreeLimit).
//
// It takes the job's end lock, as every other local end does, and appends
// under the job's events lock only while the ledger's current attempt is still
// the one j observed (quotaStopAnnounceAttempt): an announcement after a
// revoke, a completion, a reap or a re-prompt would become the job's newest end
// and read as a live hand-over (announcedQuotaStop), masking the end it
// followed (hk 4761, from #593 round 6). Such a job is superseded and nothing
// is written.
func (a *App) quotaStopAnnounce(ctx context.Context, j Job, stop quotastop.Stop) error {
	return a.quotaStopAnnounceAttempt(ctx, j, stop, viewLedger(j.Events).Attempt)
}

// quotaStopAnnounceAttempt is quotaStopAnnounce for an observation of the
// attempt named attempt (ledgerView.Attempt), empty when it is not known.
func (a *App) quotaStopAnnounceAttempt(ctx context.Context, j Job, stop quotastop.Stop, attempt string) error {
	dir := filepath.Join(a.Jobs, j.ID)
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return a.quotaStopAnnounceEndLocked(ctx, j, stop, attempt)
	}
	// Bounded like the operation lock: the quota-stop manager calls this
	// with its daemon context while holding its own mutexes, and an end-lock
	// holder can wait a long time; a timed-out hand-over is retried.
	lockCtx, cancel := context.WithTimeout(ctx, quotaRecordLockWait)
	defer cancel()
	endUnlock, err := LockJobEndContext(lockCtx, dir)
	if err != nil {
		return err
	}
	defer endUnlock()
	return a.quotaStopAnnounceEndLocked(ctx, j, stop, attempt)
}

// NoAttempt is the identity CurrentAttempt reports for a job whose ledger has
// no attempt event yet; the empty identity is an unbound decision.
const NoAttempt = "-"

// CurrentAttempt is the identity of the job's current attempt on the node's
// jobs root (ledgerView.Attempt): the quota-stop manager records it with its
// decision and AnnounceQuotaStop refuses the decision once it changed. A job
// without a ledger is NoAttempt; a ledger that cannot be read is an error.
func CurrentAttempt(jobs, job string) (string, error) {
	a := &App{Jobs: jobs, Now: time.Now}
	evs, err := a.ledgerEvents(job)
	if err != nil {
		return "", err
	}
	if attempt := viewLedger(evs).Attempt; attempt != "" {
		return attempt, nil
	}
	return NoAttempt, nil
}

// JobAccountKey is the account key the job's newest spawn receipt records on
// the node's jobs root, "" when it records none or the job has no ledger; a
// ledger that cannot be read is an error.
func JobAccountKey(jobs, job string) (string, error) {
	a := &App{Jobs: jobs, Now: time.Now}
	evs, err := a.ledgerEvents(job)
	if err != nil {
		return "", err
	}
	account := ""
	for _, ev := range sequenceGroups(evs) {
		if ev.Kind == "job.spawned" {
			account = str(ev.Payload, "account_key")
		}
	}
	return account, nil
}

// quotaStopAnnounceEndLocked is quotaStopAnnounce for a caller that already
// holds the job's end lock (the watcher's end, endUnlessHubClose).
func (a *App) quotaStopAnnounceEndLocked(ctx context.Context, j Job, stop quotastop.Stop, attempt string) error {
	unlock, err := a.lockJobOperation(ctx, j.ID, quotaRecordLockWait)
	if err != nil {
		return err
	}
	defer unlock()
	if ended, err := a.endedByResultPosted(ctx, j.ID, true); err != nil {
		return err
	} else if ended {
		// The hub ended the job on its posted result while this record waited
		// for the lock; announcing a hand-over now would start a replacement
		// for a job hk already holds lost without a successor pointer. The
		// caller must not activate a hand-over either.
		return errQuotaStopSuperseded
	}
	// The end lock does not order a hub revocation, which the dispatcher
	// writes under the events lock alone: the announcement is appended only
	// if, under that lock, the attempt is still the observed one and nothing
	// ended it (hk 5224). A completed job on this pane and attempt is reported
	// to AnnounceQuotaStop's caller separately, so its owner is told once.
	return a.quotaStopEvent(ctx, j, stop, false, func(v ledgerView) error {
		if v.Completed(j.Pane, attempt) {
			return ErrQuotaStopJobCompleted
		}
		if v.Superseded(j.Pane, attempt) {
			return errQuotaStopSuperseded
		}
		return nil
	})
}

// ledgerSeq is the numeric sequence prefix of a ledger file name, -1 when
// there is none.
func ledgerSeq(name string) int {
	i := strings.IndexByte(name, '-')
	if i <= 0 {
		return -1
	}
	n, err := strconv.Atoi(name[:i])
	if err != nil {
		return -1
	}
	return n
}

// quotaRecordLockWait bounds how long a quota-stop record waits for the job's
// operation lock. The lock orders the record against the hub's posted-result
// end of a reviewer job (node_job_mark_lost_result_posted.go): whichever takes
// it first decides, and the other sees the outcome.
const quotaRecordLockWait = 10 * time.Second

// quotaStopEvent records job.lost for a quota stop. final marks a stop whose hk
// lost record is already written (a reviewer ended by its watcher): unlike an
// announcement it hands nothing over, so it is never adopted as a hand-off
// grace by a watcher or a re-arm, which would reprompt a resumed pane.
//
// check, when not nil, decides under the events lock whether the record is
// still wanted (eventIf).
func (a *App) quotaStopEvent(ctx context.Context, j Job, stop quotastop.Stop, final bool, check func(ledgerView) error) error {
	a.keepLimitedRungOut(ctx, j.ID, stop)
	payload := quotaStopPayload(j, stop)
	if final {
		payload["final"] = true
	}
	return a.eventIf(ctx, j.ID, "job.lost", payload, check)
}

// keepLimitedRungOut keeps the rung a provider-limit stop spent out of new
// placements until the stop's reset (hk 5562). Today that is the Devin free
// band, from the stop itself: the limit is recorded on this host and published
// at once into the account's shared reading, so every host's selection drops
// the free rungs as free_limit. A stop of another pool is cooled by the hub
// when it reads the stop's job.lost (hub_pool_cooling.go).
func (a *App) keepLimitedRungOut(ctx context.Context, job string, stop quotastop.Stop) {
	if stop.Pool != "devin-free" {
		return
	}
	if e := RecordFreeLimit(devin.Config{Home: a.Home, Now: a.Now}, job, stop); e != nil {
		a.warn("free-limit observation failed: %v", e)
		return
	}
	if e := a.publishFreeLimit(ctx, job); e != nil {
		a.warn("%v", e)
	}
}

// The quota-stop manager sees a stop when the pane goes idle on it, whatever it
// then decides (wait, resume or hand over). Before hk 5562 it recorded the
// limit but left it for the next devin measurement to publish, and a host with a
// fresh reading never measures: the account kept admitting free rungs that
// stopped on the same limit. It records before its observation returns (the
// wake is reserved and never read again, so the record must not depend on a
// later step) and publishes beside it, retrying a refresh that failed.

// RecordLimitObserved writes the host's record of a provider-limit stop; only a
// Devin free limit has one. It is a local file write and returns its error.
func RecordLimitObserved(job string, stop quotastop.Stop, now func() time.Time) error {
	home, _ := os.UserHomeDir()
	return RecordFreeLimit(devin.Config{Home: home, Now: now}, job, stop)
}

// PublishLimitObserved publishes the recorded limit into the account's shared
// reading, so every host's selection drops the rung until the reset. It returns
// the refresh's failure (a lease held elsewhere, a store error) for the caller to
// retry.
func PublishLimitObserved(ctx context.Context, job string, now func() time.Time) error {
	home, _ := os.UserHomeDir()
	a := &App{Home: home, Now: now, Runner: ExecRunner{}, Err: io.Discard}
	return a.publishFreeLimit(ctx, job)
}

// freeLimitPublishTimeout bounds publishing a recorded free limit into the
// shared store. The refresh is a store read, a publication and a release
// unless the paid reading needs a measurement, so it normally ends in well
// under a second; a slow measurement must not hold the stop.
const freeLimitPublishTimeout = 15 * time.Second

// publishFreeLimit publishes the free limit this host just recorded into the
// devin account's shared reading, so every host's selection drops the free
// rungs from the stop itself. Waiting for the next devin measurement is not
// enough: a host with a fresh reading never runs one, and a host without the
// record never publishes it, so the account keeps admitting free rungs that
// stop on the same limit as soon as they start. A failure only logs: the
// record is durable, and the next measurement publishes it.
func (a *App) publishFreeLimit(ctx context.Context, job string) error {
	if !a.nativeQuotaPool("devin") {
		return nil
	}
	if e := checkQuotaPlain(runQuotaCommand(ctx, a.Runner, refreshCommand("devin", "", true), "quota refresh", freeLimitPublishTimeout), "quota refresh"); e != nil {
		return fmt.Errorf("free-limit publish for job %s: %w", job, e)
	}
	return nil
}

// RecordFreeLimit writes a devin free-tier limit a quota-stopped pane reported
// into cfg's host free-limit record (internal/quota/devin), the same record
// `panewire quota observe devin-free-limit` writes. The node merges it into the
// devin account's published reading (shared.Flow.LocalFree); quotaStopEvent also
// publishes it at once (publishFreeLimit), and selection drops the free rungs
// as free_limit until the reset. A zero stop.Reset uses the record's one-hour
// unknown-reset hold. A stop of another pool is a no-op.
func RecordFreeLimit(cfg devin.Config, job string, stop quotastop.Stop) error {
	if stop.Pool != "devin-free" {
		return nil
	}
	reset := ""
	if !stop.Reset.IsZero() {
		reset = stop.Reset.UTC().Format(time.RFC3339Nano)
	}
	return devin.ObserveFreeLimit(cfg, reset, "", "", "job:"+job, "", stop.Reset.IsZero(), false)
}

// quotaStopLost ends a job whose idle pane shows a quota stop and has no
// report. The contract mergewake reads (hk 3302): the hk record takes
// state=lost and end_reason="quota_stop pool=<pool> reset_at=<RFC3339 UTC>"
// (reset_at left out when unknown), and job.lost carries reason="quota_stop",
// pool and reset_at. No result is written; hk takes one only with completed.
// emit is false when quotaStopAnnounce already recorded job.lost.
func (a *App) quotaStopLost(ctx context.Context, j Job, stop quotastop.Stop, emit bool) error {
	ctx = withJobEpoch(ctx, j)
	// After a hand-off grace the hub may already have written the record lost
	// with the successor pointer; hk would refuse a rewrite, so leave it.
	if (emit || !a.hkJobEnded(ctx, j.ID)) && !a.hubReassigned(j) {
		if e := a.putJobRecord(ctx, j.ID, map[string]any{"state": "lost", "end_reason": QuotaStopEndReason(stop.Pool, stop.Reset, "", ""), "at": a.Now().UTC()}); e != nil {
			if IsJobReassigned(e) {
				if !a.sameJobOwnerEpoch(j) {
					return nil
				}
				return a.releaseQuota(ctx, j)
			}
			a.jobRecordFailed(ctx, j.ID, "lost", e)
		}
	}
	return a.quotaStopFinish(ctx, j, stop, emit)
}

// quotaStopFinish announces job.lost (when emit) and releases the quota lease.
func (a *App) quotaStopFinish(ctx context.Context, j Job, stop quotastop.Stop, emit bool) error {
	if emit {
		// The caller (the watcher's end) holds the end lock already.
		if e := a.quotaStopAnnounceEndLocked(ctx, j, stop, viewLedger(j.Events).Attempt); e != nil && !errors.Is(e, errQuotaStopSuperseded) {
			// The hk record is already lost: an announcement that could not
			// read the ledger must not also keep the lease held.
			if re := a.releaseQuota(ctx, j); re != nil {
				return errors.Join(e, re)
			}
			return e
		}
	}
	return a.releaseQuota(ctx, j)
}

// A reviewer's quota stop is ended through a durable close intent. The intent
// is recorded before the first hk write, with the stop and the exact end_reason
// of that attempt, and is reconciled until the job is finished: the end_reason
// is frozen because a fresh parse of a relative reset ("reset in 5 minutes")
// differs on every poll, and a restart between the hk write and the local
// finish finds the intent and finishes the job instead of losing the lease.
const (
	quotaIntentKind       = "job.quota_stop_intent"
	quotaIntentCancelKind = "job.quota_stop_cancelled"
)

// quotaIntent is a recorded close intent.
type quotaIntent struct {
	stop   quotastop.Stop
	reason string
	pane   string
}

// pendingQuotaIntent returns the job's open close intent: the newest intent not
// followed by a cancellation, an end, a re-prompt or a new claim or spawn.
func pendingQuotaIntent(j Job) (quotaIntent, bool) {
	var cur quotaIntent
	open := false
	for _, ev := range j.Events {
		switch ev.Kind {
		case quotaIntentKind:
			cur = quotaIntent{stop: quotastop.Stop{Pool: str(ev.Payload, "pool")}, reason: str(ev.Payload, "end_reason"), pane: str(ev.Payload, "pane_id")}
			if reset, err := time.Parse(time.RFC3339, str(ev.Payload, "reset_at")); err == nil {
				cur.stop.Reset = reset
			}
			open = cur.stop.Pool != "" && cur.reason != ""
		case quotaIntentCancelKind, "job.reprompted", "job.spawned", "job.claim", "job.claimed", "job.reclaim",
			"job.completed", "job.joined", "job.revoked", "job.handed_off", "job.lost":
			open = false
		}
	}
	return cur, open
}

func (a *App) recordQuotaIntent(ctx context.Context, j Job, stop quotastop.Stop) error {
	unlock, err := a.lockJobOperation(ctx, j.ID, quotaRecordLockWait)
	if err != nil {
		return err
	}
	defer unlock()
	if fresh, err := a.job(j.ID); err == nil {
		if _, exists := pendingQuotaIntent(fresh); exists {
			return nil
		}
	}
	if ended, _ := a.endedByResultPosted(ctx, j.ID, false); ended {
		return errQuotaStopSuperseded
	}
	payload := map[string]any{"pane_id": j.Pane, "pool": stop.Pool, "end_reason": QuotaStopEndReason(stop.Pool, stop.Reset, "", "")}
	if !stop.Reset.IsZero() {
		payload["reset_at"] = stop.Reset.UTC().Format(time.RFC3339)
	}
	return a.event(ctx, j.ID, quotaIntentKind, payload)
}

// quotaIntentOutcome is what one reconciliation of a close intent did.
type quotaIntentOutcome int

const (
	// quotaIntentRetry: nothing was proven; the intent stays open.
	quotaIntentRetry quotaIntentOutcome = iota
	// quotaIntentEnded: the job was finished, or another terminal outcome owns it.
	quotaIntentEnded
	// quotaIntentCancelled: fresh evidence shows the pane moved on.
	quotaIntentCancelled
)

// finishQuotaIntent finishes a job whose hk lost record is known to be written:
// the lease is released first, then the final job.lost closes the intent. The
// order is the recovery: a crash or a failure between the two leaves the intent
// open, so the next poll (or a re-armed watcher) repeats both idempotent steps,
// and the closing event is only written once the lease is free.
func (a *App) finishQuotaIntent(ctx context.Context, j Job, stop quotastop.Stop) quotaIntentOutcome {
	if e := a.releaseQuota(ctx, j); e != nil {
		a.warn("quota-stop lease release failed, retrying: %v", e)
		return quotaIntentRetry
	}
	if e := a.quotaStopEvent(ctx, j, stop, true, nil); e != nil {
		a.warn("quota-stop job.lost not recorded, retrying: %v", e)
		return quotaIntentRetry
	}
	return quotaIntentEnded
}

// reconcileQuotaIntent drives an open close intent one step. hk decides first:
// exactly the intended lost record finishes the job even if the screen can no
// longer be read (the write already happened); another terminal record ends the
// watch without announcing or releasing anything; an unreadable record keeps
// the intent. Only a live hk record needs another write, and that needs fresh
// positive evidence: a readable screen that still shows a stop. An unreadable
// screen or herdr never cancels the intent.
func (a *App) reconcileQuotaIntent(ctx context.Context, j Job, in quotaIntent, herdrOK, present, reportPending bool, ag Agent) (quotaIntentOutcome, error) {
	ctx = withJobEpoch(ctx, j)
	cancel := func(reason string) (quotaIntentOutcome, error) {
		return quotaIntentCancelled, a.event(ctx, j.ID, quotaIntentCancelKind, map[string]any{"reason": reason})
	}
	state, reason, ok := a.hkJobState(ctx, j.ID)
	if !ok {
		return quotaIntentRetry, nil
	}
	switch {
	case state == "lost" && reason == in.reason:
		return a.finishQuotaIntent(ctx, j, in.stop), nil
	case state == "completed" || state == "lost" || state == "escalated":
		a.warn("quota-stop lost record not written: hk holds another terminal record (%s)", state)
		_, e := cancel("superseded")
		return quotaIntentEnded, e
	}
	if reportPending {
		return cancel("report_written")
	}
	if !herdrOK {
		return quotaIntentRetry, nil
	}
	if !present {
		return cancel("pane_gone")
	}
	// An intent with the hk record still live is conditional: the pane may have
	// moved on since the older watcher recorded it. The screen is read here for the
	// reconcile only; reviewer detection in general stays with the manager (hk 5690).
	if ag.Status == "idle" || ag.Status == "done" {
		stop, seen := a.readQuotaStopScreen(ctx, j, ag, nil)
		switch {
		case seen == quotaScreenUnavailable:
			return quotaIntentRetry, nil
		case seen != quotaStopFound || !stop.CreditExhaustedAt.IsZero():
			return cancel("pane_moved_on")
		}
	} else {
		return cancel("pane_moved_on")
	}
	if e := a.putJobRecord(ctx, j.ID, map[string]any{"state": "lost", "end_reason": in.reason, "at": a.Now().UTC()}); e != nil {
		if IsJobOwnerMismatch(e) || errors.Is(e, errJobReassigned) {
			return cancel("job_reassigned")
		}
		a.warn("quota-stop lost record not written, retrying: %v", e)
		return quotaIntentRetry, nil
	}
	return a.finishQuotaIntent(ctx, j, in.stop), nil
}

// hkJobState reads the job's hk record state and end_reason. ok is false when
// the record cannot be read.
func (a *App) hkJobState(ctx context.Context, id string) (state, endReason string, ok bool) {
	store, e := a.jobStore()
	if e != nil {
		return "", "", false
	}
	rec, e := store.Get(ctx, id)
	if e != nil {
		return "", "", false
	}
	state, _ = rec["state"].(string)
	endReason, _ = rec["end_reason"].(string)
	return state, endReason, true
}

// hkJobEnded reports whether hk already holds a terminal record for the job. An
// unreadable record is not an end.
func (a *App) hkJobEnded(ctx context.Context, id string) bool {
	state, _, ok := a.hkJobState(ctx, id)
	return ok && (state == "completed" || state == "lost" || state == "escalated")
}
