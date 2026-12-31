package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// LaneEventMaxBytes bounds one events-lane record file, as the relay scanner
// does. It is panewire's laneEventFrameMax (text_bounds.go): 16 KiB of lane.event
// text, six-fold for JSON escapes, plus the envelope. A root test pins the two.
const LaneEventMaxBytes = 6*(16<<10) + 8<<10

// laneTerminalMarker is the head of a lane event that ends a job. The optional
// [label] prefix is the form most workers use; a marker later in the text, such
// as "READY withheld" inside a progress note, does not count.
var laneTerminalMarker = regexp.MustCompile(`^(\[[^\]]*\]\s*)?(READY|DONE)\b`)

// watchExecutable names the binary a detached watcher runs; tests point it at
// a stand-in.
var watchExecutable = os.Executable

// SetWatcherExecutable points detached watchers at exe until the returned
// restore runs. A test in another package uses it so a watcher never re-execs
// that test binary, which would run the whole suite as the watcher (hk 5343).
func SetWatcherExecutable(exe func() (string, error)) (restore func()) {
	old := watchExecutable
	watchExecutable = exe
	return func() { watchExecutable = old }
}

func (a *App) startWatch(job string) error {
	return a.startWatchMode(job, false)
}

func (a *App) startWatchMode(job string, rearmed bool) error {
	// Unit fakes never spawn real processes.
	if _, ok := a.Runner.(ExecRunner); !ok {
		return nil
	}
	exe, e := watchExecutable()
	if e != nil {
		return e
	}
	dir := filepath.Join(a.Jobs, job)
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	log, e := os.OpenFile(filepath.Join(dir, "panewire-watch.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer log.Close()
	cmd := watchCommand(exe, job, rearmed)
	cmd.Env = append(os.Environ(), "HERDR_SESSION="+a.herdrSession(), "ARBITER_INBOX_ROOT="+a.Jobs)
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.Stdin = nil
	if e = cmd.Start(); e != nil {
		return e
	}
	// The watcher outlives this call, and often the daemon, but while the daemon
	// runs the watcher is its child: one that ends and is never waited on stays
	// defunct and takes a process slot for as long as the daemon lives (hk 7992).
	// Wait only reaps; it neither signals the watcher nor holds it to the daemon.
	go func() { _ = cmd.Wait() }()
	return nil
}

// watchCommand builds the watcher's command. The watcher must outlive the
// daemon that starts it, because a rollout restarts the daemon while a job
// runs and the watcher is what records that job's result (hk 4345):
//
//   - Setsid gives it its own session and process group, so a signal to the
//     daemon's group, and launchd's group kill, miss it.
//   - The service manager must also leave it alone: systemd KillMode=process
//     (KillMode=mixed still SIGKILLs the cgroup's remaining processes once the
//     main process exits) and AbandonProcessGroup in the launchd plist. Both
//     are in deploy/; TestDeployUnitsLetWatchersOutliveDaemon pins them.
func watchCommand(exe, job string, rearmed bool) *exec.Cmd {
	args := []string{"_watch", job}
	if rearmed {
		args = append(args, "--rearmed")
	}
	cmd := exec.Command(exe, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return cmd
}

// RearmWatchers starts missing completion watchers for live jobs at node startup.
func (a *App) RearmWatchers(start func(string) error, log func(string)) error {
	return a.rearmWatchers(start, log, false)
}

func (a *App) rearmWatchers(start func(string) error, log func(string), pendingOnly bool) error {
	entries, err := os.ReadDir(a.Jobs)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var failures []error
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !validID(id) {
			continue
		}
		j, err := a.job(id)
		if err != nil {
			continue
		}
		view := viewLedger(j.Events)
		credit, pendingCredit := pendingCreditRejection(j)
		if pendingOnly && !pendingCredit {
			continue
		}
		if pendingOnly && creditPublicationPaused(j, credit) && !creditPublicationAccountReady(a, j, credit) {
			continue
		}
		if (view.Reaped || j.Pane == "") && !pendingCredit || a.watchActive(id) {
			continue
		}
		// A job ended by an announced quota stop is not finished until its
		// hand-off grace has run: a watcher that died during it is re-armed.
		if _, announced := view.Announced(); view.Ended != "" && !announced && !pendingCredit {
			continue
		}
		if err := start(id); err != nil {
			failures = append(failures, fmt.Errorf("re-arm watcher %s: %w", id, err))
			continue
		}
		log(id)
	}
	return errors.Join(failures...)
}

func (a *App) pauseCreditPublication(ctx context.Context, j Job, stop quotastop.Stop, cause error) error {
	latest, err := a.job(j.ID)
	if err != nil {
		return err
	}
	if creditPublicationPaused(latest, stop) {
		return nil
	}
	reason := "publication_unavailable"
	if errors.Is(cause, errCreditAccountMismatch) {
		reason = "receipt_account_mismatch"
	} else if errors.Is(cause, errCreditAccountUnidentifiable) {
		reason = "account_not_identifiable"
	}
	if latest.Owner != "" {
		at := stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)
		text := fmt.Sprintf("[%s] CREDIT_CLOSE_PAUSED | pool=%s at=%s | 공유 exhausted-credit 게시가 일시 중단됐습니다(reason=%s). 계정 fingerprint를 확인하면 다음 안전 재시도에서 복구합니다.", j.ID, stop.Pool, at, reason)
		eventID := fmt.Sprintf("credit-close-paused-%s-%d", j.ID, stop.CreditExhaustedAt.Unix())
		r := a.call(ctx, "panewire", ownerInfoEmitArgs(latest.Owner, eventID, filepath.Dir(a.Jobs), text, j.ID, "credit_close_paused")...)
		if err := check(r, "credit publication notice"); err != nil {
			return err
		}
	} else {
		a.warn("credit rejection publication paused without an owner lane (job %s, pool %s)", j.ID, stop.Pool)
	}
	return a.event(ctx, j.ID, "job.credit_publication_paused", map[string]any{
		"pool":   stop.Pool,
		"at":     stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano),
		"reason": reason,
	})
}

// RearmPendingCreditWatchers retries durable credit publications without
// restarting other completion watchers.
func RearmPendingCreditWatchers(jobs, session string, start func(string) error, log func(string)) error {
	a, err := New(os.Stdout, os.Stderr)
	if err != nil {
		return err
	}
	a.Jobs, a.HerdrSession = jobs, session
	if start == nil {
		start = func(id string) error { return a.startWatchMode(id, true) }
	}
	return a.rearmWatchers(start, log, true)
}

// RearmNodeWatchers uses the node's jobs root and session for detached watchers.
func RearmNodeWatchers(jobs, session string, start func(string) error, log func(string)) error {
	a, err := New(os.Stdout, os.Stderr)
	if err != nil {
		return err
	}
	a.Jobs, a.HerdrSession = jobs, session
	if start == nil {
		start = func(id string) error { return a.startWatchMode(id, true) }
	}
	return a.RearmWatchers(start, log)
}
func (a *App) watch(ctx context.Context, args []string) error {
	if (len(args) != 1 && (len(args) != 2 || args[1] != "--rearmed")) || !validID(args[0]) {
		return fail(exitUsage, "invalid watch job")
	}
	id := args[0]
	lock, e := os.OpenFile(filepath.Join(a.Jobs, id, ".panewire-watch.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if !tryLock(lock) {
		// Another watcher, or the node's fence for an open hub close
		// (FenceWatchers): the node settles that close itself.
		return nil
	}
	// The lending socket is up before the capability lock, so a watcher the
	// node probes as aware can always lend its watch lock. If the socket
	// cannot be served (e.g. its directory is not private), the watcher
	// continues without lock-lending rather than abandoning the job, holding
	// only the watch lock: ProbeHubCloseWatcher reads it as Incompatible.
	stopLending, e := serveWatchLock(filepath.Join(a.Jobs, id), lock)
	var lendingDisabled bool
	if e != nil {
		a.warn("watch-lock lending disabled for job %s: %v", id, e)
		lendingDisabled = true
	} else {
		defer stopLending()
		// Held for the watcher's life: it tells the node this watcher defers to
		// hub-close intents (watch_hub_close.go ProbeHubCloseWatcher).
		hubCloseLock, e := secureOpen(filepath.Join(a.Jobs, id, hubCloseWatchLock), true, a.warn)
		if e != nil {
			return e
		}
		defer hubCloseLock.Close()
		if e := syscall.Flock(int(hubCloseLock.Fd()), syscall.LOCK_EX); e != nil {
			return e
		}
	}
	timeout := time.Hour
	if v := a.envOr("PANEWIRE_COMPLETION_TIMEOUT_S", "WRK_COMPLETION_TIMEOUT_S"); v != "" {
		d, ok := timeoutValue(v)
		if !ok {
			return fail(exitUsage, "invalid completion timeout")
		}
		timeout = d
	}
	decisionTimeout := 6 * time.Hour
	if v := a.envOr("PANEWIRE_DECISION_TIMEOUT_S", ""); v != "" {
		var ok bool
		decisionTimeout, ok = timeoutValue(v)
		if !ok {
			return fail(exitUsage, "invalid decision timeout")
		}
	}
	deadline := a.Now().Add(timeout)
	var size int64 = -1
	var modified time.Time
	pending := false
	wasWaiting := false
	missing := 0
	seen := len(args) == 1
	latePoll := false
	var handOff quotaHandOff
	// heldWait is the manager's wait this watcher has adopted (hk 5749): its
	// deadline is extended for that wait only.
	var heldWait time.Time
	var creditAttempts int
	quotaRetry := false
	var lastCredit time.Time
	var watchedAttempt string
	for {
		j, e := a.job(id)
		if e != nil {
			return e
		}
		// The ledger's attempt and its end, in sequence order (ledgerView):
		// the one answer every check below reads.
		view := viewLedger(j.Events)
		// An open hub close owns this attempt's end, and the node settles it
		// (watch_hub_close.go HubCloseSettlement): completion, the decision
		// timeout, the deadline exit and the missing-pane fallback all wait.
		// The node's final job.lost closes the intent and ends this watch; a
		// request that closed nothing hands the job back.
		if _, ok := pendingHubCloseIntent(j); ok {
			if lendingDisabled {
				// Lending is disabled: the node cannot borrow our watch lock,
				// and settlement needs to fence it. Exit so the node can take
				// the fence without spinning on an intent that only the node's
				// settlement can end.
				return nil
			}
			if err := a.Sleep(ctx, 5*time.Second); err != nil {
				return err
			}
			continue
		}
		// A settled hub close ends this attempt, even during a quota
		// hand-off that would otherwise keep the watch going: nothing may
		// follow its final job.lost (#662 review).
		// A credit rejection recorded before the close is still published:
		// other hosts must stop choosing that account (#662 review).
		if view.Settled {
			credit, creditPending := pendingCreditRejection(j)
			if !creditPending {
				return nil
			}
			if err := a.publishCreditRejection(ctx, j, credit); err != nil {
				creditAttempts++
				a.warn("credit rejection publication failed (attempt %d): %v", creditAttempts, err)
				if errors.Is(err, errCreditAccountMismatch) || errors.Is(err, errCreditAccountUnidentifiable) || creditAttempts >= 3 {
					if pauseErr := a.pauseCreditPublication(ctx, j, credit, err); pauseErr != nil {
						return pauseErr
					}
					return nil
				}
				if err := a.Sleep(ctx, 5*time.Second); err != nil {
					return err
				}
				continue
			}
			return a.event(ctx, id, "job.credit_published", map[string]any{"pool": credit.Pool, "at": credit.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)})
		}
		// Observation state belongs to the attempt it was read on: a
		// re-prompt, reclaim or respawn since then ends a hand-off and starts
		// a fresh completion deadline (#662 review).
		if mark := view.Attempt; mark != watchedAttempt {
			if watchedAttempt != "" {
				handOff = quotaHandOff{}
				heldWait = time.Time{}
				deadline, latePoll = a.Now().Add(timeout), false
				pending, size, modified = false, -1, time.Time{}
				missing, seen, wasWaiting = 0, false, false
			}
			watchedAttempt = mark
		}
		// The job.lost announced for a quota stop (by this watcher for a
		// reviewer, by the manager for a handed-over implementer) is not
		// an end until the grace for the hub's replacement runs out.
		if !handOff.active {
			if stop, ok := view.Announced(); ok {
				handOff = quotaHandOff{stop: stop, until: a.Now().Add(a.QuotaHandOffGrace), active: true}
				if stop.PaneSeq != 0 {
					seq := stop.PaneSeq
					handOff.seq = &seq
				}
			}
		}
		// A reviewer's short-reset wait the quota-stop manager asked this attempt's
		// watcher to adopt (hk 5749): the ack is written before the deadline moves,
		// and a stop already announced is never adopted.
		if !handOff.active {
			deadline, heldWait = a.adoptQuotaWait(ctx, j, view, heldWait, deadline)
		}
		credit, creditPending := pendingCreditRejection(j)
		intent, hasIntent := pendingQuotaIntent(j)
		quotaRetry = hasIntent
		agents, e := a.agents(ctx)
		if e != nil && hasIntent && !creditPending && !view.Reaped {
			// An open close intent outlives a herdr outage: hk alone can
			// finish it, and anything else waits for herdr.
			var out quotaIntentOutcome
			deferred, err := a.endUnlessHubClose(id, j, func(j Job) (err error) {
				out, err = a.reconcileQuotaIntent(ctx, j, intent, false, false, false, Agent{})
				return err
			})
			if err != nil {
				return err
			}
			if deferred {
				continue
			}
			if out == quotaIntentEnded {
				return nil
			}
			a.warn("quota-stop close intent waits for herdr: %v", e)
			if err := a.Sleep(ctx, 5*time.Second); err != nil {
				return err
			}
			continue
		}
		if e != nil && !creditPending {
			if workerEscalated(j) {
				return a.releaseQuota(ctx, j)
			}
			if view.Reaped || view.Ended != "" && !handOff.active {
				return nil
			}
			return e
		}
		present := false
		var paneAgent Agent
		for _, ag := range agents {
			if ag.Pane == j.Pane {
				present, paneAgent = true, ag
			}
		}
		if !creditPending && present {
			if stop, ok := a.creditStopped(j, paneAgent); ok && !stop.CreditExhaustedAt.Equal(lastCredit) && !creditRejectionPublished(j, stop) {
				credit = stop
				payload := map[string]any{"pool": stop.Pool, "at": stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)}
				if paneAgent.StateChangeSeq != nil {
					payload["state_change_seq"] = *paneAgent.StateChangeSeq
				}
				if err := a.event(ctx, id, "job.credit_rejection", payload); err != nil {
					return err
				}
				j, e = a.job(id)
				if e != nil {
					return e
				}
				view = viewLedger(j.Events)
				credit, creditPending = pendingCreditRejection(j)
			}
		}
		if creditPending {
			if err := a.publishCreditRejection(ctx, j, credit); err != nil {
				creditAttempts++
				a.warn("credit rejection publication failed (attempt %d): %v", creditAttempts, err)
				if errors.Is(err, errCreditAccountMismatch) || errors.Is(err, errCreditAccountUnidentifiable) || creditAttempts >= 3 {
					if pauseErr := a.pauseCreditPublication(ctx, j, credit, err); pauseErr != nil {
						return pauseErr
					}
					return nil
				}
				if err := a.Sleep(ctx, 5*time.Second); err != nil {
					return err
				}
				continue
			}
			creditAttempts = 0
			lastCredit = credit.CreditExhaustedAt
			published := map[string]any{"pool": credit.Pool, "at": credit.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)}
			if view.Ended == "" && !view.Reaped && !workerEscalated(j) && j.QuotaRole() != "consult" && !handOff.active {
				// The pane may have resumed while the rejection was being
				// written, so the hand-off is decided on a fresh row, not on
				// the snapshot read before the write (hk 4505).
				current, currentPresent, currentReachable := a.paneAfterPublication(ctx, j.Pane)
				for !currentReachable {
					// The rejection stays pending until the pane is read: writing
					// job.credit_published now would end the retry for good (hk 4505).
					a.warn("credit hand-off waits for herdr: agent list unavailable")
					if err := a.Sleep(ctx, 5*time.Second); err != nil {
						return err
					}
					current, currentPresent, currentReachable = a.paneAfterPublication(ctx, j.Pane)
				}
				if safeCreditStopHandoff(j, credit, current, currentPresent, currentReachable) {
					if a.QuotaHandOffGrace <= 0 {
						deferred, err := a.endUnlessHubClose(id, j, func(j Job) error { return a.quotaStopLost(ctx, j, credit, true) })
						if err != nil {
							return err
						}
						if !deferred {
							return a.event(ctx, id, "job.credit_published", published)
						}
						// The rejection stays pending: a close that ends
						// up closing nothing hands it back to this path.
						continue
					}
					switch err := a.quotaStopAnnounce(ctx, j, credit); {
					case errors.Is(err, errQuotaStopSuperseded):
						// The hub ended the job on its posted result: no hand-over
						// is active, so no grace expires and no re-prompt can
						// follow the end and make the ledger live again.
					case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
						// The end lock stayed held past its bound: the
						// rejection stays pending and the next poll retries
						// the hand-over; only the watcher's own cancellation
						// ends it.
						a.warn("credit hand-off waits for the job end lock: %v", err)
						continue
					case err != nil:
						return err
					default:
						// A fresh row without a seq keeps the seq the rejection was read
						// in, so a later changed seq still shows the pane moved on (hk 4505).
						seq := current.StateChangeSeq
						if seq == nil {
							seq, _ = creditRejectionStateChangeSeq(j, credit)
						}
						handOff = quotaHandOff{stop: credit, until: a.Now().Add(a.QuotaHandOffGrace), seq: seq, active: true}
					}
				}
			}
			if err := a.event(ctx, id, "job.credit_published", published); err != nil {
				return err
			}
		}
		if view.Reaped || view.Ended != "" && !handOff.active {
			return nil
		}
		if workerEscalated(j) {
			return a.releaseQuota(ctx, j)
		}
		waiting, err := a.updateDecision(ctx, j)
		if err != nil && waiting == nil {
			return err
		}
		if err != nil {
			a.warn("decision reply query unavailable: %v", err)
		}
		if wasWaiting && waiting == nil {
			deadline = a.Now().Add(timeout)
			latePoll = false
		}
		wasWaiting = waiting != nil

		if j.Report != "" {
			if info, e := os.Stat(j.Report); e == nil && info.Mode().IsRegular() {
				// An open close intent is settled against hk first (below): completing
				// the report here could close it locally while hk holds, or may hold,
				// the lost record.
				if !handOff.active && !hasIntent && pending && size == info.Size() && modified.Equal(info.ModTime()) && a.workerSignalledEnd(j) {
					deferred, err := a.endUnlessHubClose(id, j, func(Job) error {
						return a.lifecycleWithOptions(ctx, "done", []string{id, "--report", j.Report}, true, len(args) == 2)
					})
					if !deferred {
						return err
					}
					continue
				}
				pending = true
				size = info.Size()
				modified = info.ModTime()
			} else {
				pending = false
			}
		}
		if waiting != nil && !hasIntent && !handOff.active && !(pending && a.workerSignalledEnd(j)) && !a.Now().Before(waiting.at.Add(decisionTimeout)) {
			deferred, err := a.endUnlessHubClose(id, j, func(j Job) error {
				if e := a.putJobRecord(withJobEpoch(ctx, j), id, map[string]any{"state": "lost", "at": a.Now().UTC()}); e != nil {
					if IsJobReassigned(e) {
						return a.releaseQuota(ctx, j)
					}
					a.jobRecordFailed(ctx, id, "lost", e)
				}
				if e := a.event(ctx, id, "job.lost", map[string]any{"pane_id": j.Pane, "reason": "decision_unanswered"}); e != nil {
					return e
				}
				a.recordLostFailure(ctx, j)
				return a.releaseQuota(ctx, j)
			})
			if !deferred {
				return err
			}
			continue
		}
		// An announced quota stop is watched through its hand-off grace, past
		// the ordinary completion deadline: its fallback ends the job and
		// releases the lease, which nothing else would.
		if waiting == nil && !handOff.active && !quotaRetry && a.Now().After(deadline) && (!pending || latePoll) {
			// Under the end lock: a hub close recorded meanwhile keeps the
			// watcher, which is what finishes that close.
			deferred, err := a.endUnlessHubClose(id, j, func(Job) error {
				fmt.Fprintln(a.Err, "watch-expired: job stays live; quota retained")
				return nil
			})
			if !deferred {
				return err
			}
			continue
		}
		if waiting == nil && a.Now().After(deadline) {
			latePoll = true
		}
		if present {
			seen = true
			missing = 0
		} else if seen {
			missing++
		}
		// A close intent an older watcher recorded for a reviewer's quota stop
		// (hk 4507) is still reconciled: it is a durable intent, recorded before
		// the first hk write with the exact end_reason, reconciled on every poll
		// past the completion deadline, across read errors, herdr outages and
		// restarts. Only a successful contradictory look at the pane cancels it.
		// This watcher records none: a reviewer's stop is decided by the quota-stop
		// manager (hand over, or wait once after adopting the wait, hk 5749).
		// Not while a hand-off is active: its stop is already announced.
		if !handOff.active && j.QuotaRole() != "consult" {
			if hasIntent {
				var out quotaIntentOutcome
				deferred, err := a.endUnlessHubClose(id, j, func(j Job) (err error) {
					out, err = a.reconcileQuotaIntent(ctx, j, intent, true, present, pending, paneAgent)
					return err
				})
				if err != nil {
					return err
				}
				if deferred {
					continue
				}
				switch out {
				case quotaIntentEnded:
					return nil
				case quotaIntentCancelled:
					quotaRetry = false
				}
			}
		}

		if handOff.active {
			// A consult's report answers over its quota stop: hk takes one
			// terminal write, so while the node's sweep may still complete the
			// consult from that report, this end waits.
			if handOff.expired(a.Now(), paneAgent, present) && !a.consultReportHoldsEnd(ctx, j, present) {
				// Asked again under the end lock, which the sweep holds while it
				// records and runs a completion.
				held := false
				deferred, err := a.endUnlessHubClose(id, j, func(j Job) error {
					if held = a.consultReportHoldsEnd(ctx, j, present); held {
						return nil
					}
					return a.quotaStopLost(ctx, j, handOff.stop, false)
				})
				if !deferred && !held {
					return err
				}
				continue
			}
			if present && !handOff.unchanged(paneAgent) {
				// The pane moved on during the grace (someone resumed it): the
				// stop is stale and the job lives. job.reprompted makes the
				// job live again, so the announced job.lost is not adopted a
				// second time and the grace does not restart.
				// Under the end lock: a hub close recorded since this poll's
				// look owns the pane now, and a stale re-prompt would close
				// its intent.
				deferred, err := a.endUnlessHubClose(id, j, func(Job) error { return a.recordQuotaResume(ctx, j) })
				if err != nil {
					return err
				}
				if deferred {
					continue
				}
				handOff = quotaHandOff{}
			}
		}
		// A pane that vanished during a quota hand-off is the hub closing it
		// after placing the successor: the hk record is the hub's to write
		// (with the successor pointer), and the watcher ends the job after the
		// grace instead.
		// An unresolved close intent is settled against hk first: the bare lost
		// write below would end the job without the quota_stop record and close the
		// intent with its event.
		if missing >= 2 && !handOff.active && !quotaRetry {
			deferred, err := a.endUnlessHubClose(id, j, func(j Job) error {
				if e := a.putJobRecord(withJobEpoch(ctx, j), id, map[string]any{"state": "lost", "at": a.Now().UTC()}); e != nil {
					if IsJobReassigned(e) {
						return a.releaseQuota(ctx, j)
					}
					a.jobRecordFailed(ctx, id, "lost", e)
				}
				if e := a.event(ctx, id, "job.lost", map[string]any{"pane_id": j.Pane}); e != nil {
					return e
				}
				a.recordLostFailure(ctx, j)
				return a.releaseQuota(ctx, j)
			})
			if !deferred {
				return err
			}
			continue
		}
		if e = a.Sleep(ctx, 5*time.Second); e != nil {
			return e
		}
	}
}

// recordQuotaResume writes the watcher's resume marker, a job.reprompted that
// makes a job live again after its pane moved on from a quota stop. The marker
// is only valid for the attempt seen observed: under the events lock, one a
// reap, a revocation, an end or another attempt has since superseded is void
// and nothing is written; the next poll decides on the fresh ledger (hk 5224,
// consult-4761-bb8ce409).
func (a *App) recordQuotaResume(ctx context.Context, seen Job) error {
	attempt := viewLedger(seen.Events).Attempt
	err := a.eventIf(ctx, seen.ID, "job.reprompted", map[string]any{"reason": QuotaStopResumeReason, "pane_id": seen.Pane}, func(v ledgerView) error {
		if v.Superseded(seen.Pane, attempt) {
			return errQuotaStopSuperseded
		}
		return nil
	})
	if errors.Is(err, errQuotaStopSuperseded) {
		return nil
	}
	return err
}

func workerEscalated(j Job) bool {
	escalated := false
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.reprompted":
			escalated = false
		case "job.escalate":
			escalated = true
		}
	}
	return escalated
}

// workerSignalledEnd requires a READY or DONE event from this attempt.
func (a *App) workerSignalledEnd(j Job) bool {
	var since time.Time
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.reprompted":
			since = ev.when
		}
	}
	return a.paneEmittedMarker(j.Pane, since)
}

// paneEmittedMarker scans events-lane for a terminal marker the pane emitted at
// or after since. Lane events carry no job id, so the pane that `panewire emit`
// stamps is what ties an event to a job. An unreadable record is not a signal.
func (a *App) paneEmittedMarker(pane string, since time.Time) bool {
	return a.paneEmittedMatching(pane, since, func(_ string, text string) bool {
		return laneTerminalMarker.MatchString(text)
	})
}

// StallAttemptState identifies the current attempt and reports its completion
// or escalation using the watcher's lane-event rules.
func (a *App) StallAttemptState(job string) (string, bool, error) {
	attempt, complete, escalated, err := a.StallAttemptSignals(job)
	return attempt, complete || escalated, err
}

// StallAttemptSignals separates a completed turn from an escalation so a
// later order may reopen a READY pane without clearing an unanswered ESC.
// A reprompt starts a new completion window and preserves the ESC window.
func (a *App) StallAttemptSignals(job string) (string, bool, bool, error) {
	j, err := a.job(job)
	if err != nil {
		return "", false, false, err
	}
	var completionSince, questionSince time.Time
	var attempt string
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.decision_resumed":
			completionSince, questionSince = ev.when, ev.when
			attempt = ev.name
		case "job.reprompted":
			completionSince = ev.when
			attempt = ev.name
		}
	}
	complete := a.paneEmittedMarker(j.Pane, completionSince)
	escalated := workerEscalated(j) || a.paneEmittedMatching(j.Pane, questionSince, laneEventSignalsESC)
	return attempt, complete, escalated, nil
}

// StallLastDelivery is when the job ledger last recorded a prompt delivered to
// the job's pane: its spawn, reclaim, reprompt, or the decision a worker's
// question got back (the same attempt boundaries StallAttemptState uses).
// ok is false when it has none.
func (a *App) StallLastDelivery(job string) (time.Time, bool, error) {
	return a.stallLastDelivery(job, true)
}

func (a *App) stallLastDelivery(job string, countQuotaResume bool) (time.Time, bool, error) {
	j, err := a.job(job)
	if err != nil {
		return time.Time{}, false, err
	}
	var last time.Time
	found := false
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.spawned", "job.reclaim", "job.reprompted", "job.decision_resumed":
			if !countQuotaResume && ev.Kind == "job.reprompted" && str(ev.Payload, "reason") == QuotaStopResumeReason {
				continue
			}
			if !found || ev.when.After(last) {
				last, found = ev.when, true
			}
		}
	}
	return last, found, nil
}

func (a *App) paneEmittedMatching(pane string, since time.Time, matches func(notifyType, text string) bool) bool {
	if pane == "" {
		return false
	}
	dir := filepath.Join(filepath.Dir(a.Jobs), "events-lane")
	entries, e := os.ReadDir(dir)
	if e != nil {
		return false
	}
	// Records are stamped in whole seconds, so compare at that resolution.
	since = since.Truncate(time.Second)
	for _, entry := range entries {
		info, e := entry.Info()
		if e != nil || !info.Mode().IsRegular() || filepath.Ext(entry.Name()) != ".json" || info.Size() > LaneEventMaxBytes || info.ModTime().Before(since) {
			continue
		}
		body, e := os.ReadFile(filepath.Join(dir, entry.Name()))
		if e != nil {
			continue
		}
		var record struct {
			Kind       string `json:"kind"`
			Pane       string `json:"pane_id"`
			Text       string `json:"text"`
			ID         string `json:"event_id"`
			NotifyType string `json:"notify_type"`
		}
		if json.Unmarshal(body, &record) == nil && record.Kind == "lane.event" && record.Pane == pane &&
			LaneEventSentByPane(record.NotifyType, record.ID) && matches(record.NotifyType, record.Text) {
			return true
		}
	}
	return false
}

var laneDecisionMarker = regexp.MustCompile(`^(\[[^\]]*\]\s*)?ESC\b`)

func laneEventSignalsESC(notifyType, text string) bool {
	return notifyType != "info" && laneDecisionMarker.MatchString(text)
}

type decisionWait struct {
	id string
	at time.Time
}

// updateDecision reconstructs the pending question from durable job and lane
// records. The newest job.spawned or job.reclaim starts the question window.
// A job.reprompted preserves the window and the question's original time.
// Info events neither ask nor answer. A later non-info lane event from the
// pane or a recorded delivery answers the question. Stall and idle-wake notices
// are sent by the node.
func (a *App) updateDecision(ctx context.Context, j Job) (*decisionWait, error) {
	var since time.Time
	var waiting *decisionWait
	seen := map[string]bool{}
	for _, ev := range j.Events {
		switch ev.Kind {
		case "job.spawned", "job.reclaim":
			since = ev.when
			waiting = nil
			seen = map[string]bool{}
		case "job.waiting_decision":
			id := str(ev.Payload, "event_id")
			at, _ := time.Parse(time.RFC3339Nano, str(ev.Payload, "time"))
			waiting = &decisionWait{id: id, at: at}
			seen[id] = true
		case "job.decision_resumed":
			seen[str(ev.Payload, "event_id")] = true
			waiting = nil
		}
	}
	dir := filepath.Join(filepath.Dir(a.Jobs), "events-lane")
	entries, _ := os.ReadDir(dir)
	type decisionEvent struct {
		id            string
		at            time.Time
		asks, answers bool
	}
	var events []decisionEvent
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || filepath.Ext(entry.Name()) != ".json" || info.Size() > LaneEventMaxBytes || info.ModTime().Before(since.Truncate(time.Second)) {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var r struct {
			Kind       string `json:"kind"`
			Pane       string `json:"pane_id"`
			Text       string `json:"text"`
			ID         string `json:"event_id"`
			NotifyType string `json:"notify_type"`
		}
		if json.Unmarshal(body, &r) != nil || r.Kind != "lane.event" || r.Pane != j.Pane || j.Pane == "" || r.ID == "" ||
			!LaneEventSentByPane(r.NotifyType, r.ID) {
			continue
		}
		events = append(events, decisionEvent{
			id: r.ID, at: info.ModTime(),
			asks:    LaneEventAsksDecision(r.NotifyType, r.Text),
			answers: laneEventAnswersDecision(r.NotifyType, r.ID),
		})
	}
	// The producer can write its temporary file before it acquires the lock
	// that assigns the filename. Replay by mtime, with filename order for ties.
	slices.SortStableFunc(events, func(a, b decisionEvent) int { return a.at.Compare(b.at) })
	for _, ev := range events {
		if waiting != nil && ev.at.Before(waiting.at) {
			continue
		}
		if waiting != nil && ev.at.After(waiting.at) && ev.answers {
			if err := a.event(ctx, j.ID, "job.decision_resumed", map[string]any{"event_id": waiting.id}); err != nil {
				return nil, err
			}
			waiting = nil
		}
		if !ev.asks || seen[ev.id] {
			continue
		}
		payload := map[string]any{"event_id": ev.id, "time": ev.at.UTC().Format(time.RFC3339Nano)}
		if err := a.event(ctx, j.ID, "job.waiting_decision", payload); err != nil {
			return nil, err
		}
		waiting = &decisionWait{id: ev.id, at: ev.at}
		seen[ev.id] = true
	}
	if waiting != nil {
		reply := a.DecisionReply
		if reply == nil {
			reply = decisionReply
		}
		answered, err := reply(ctx, j.Pane, j.HubLane, waiting.at)
		if err != nil {
			return waiting, err
		}
		if answered {
			if err := a.event(ctx, j.ID, "job.decision_resumed", map[string]any{"event_id": waiting.id}); err != nil {
				return nil, err
			}
			waiting = nil
		}
	}
	return waiting, nil
}
