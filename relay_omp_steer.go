package panewire

// Contract: docs/relay-harness-delivery.md ("omp: a directive into a running
// turn"). Screens: testdata/relay_omp (omp 19.9.1).
//
// hk 12408: a worker directive is typed into a working omp pane only when the
// visible read before the send shows a running turn, an empty composer and no
// open dialog. omp then lists the message under "Steering · N", or at once
// echoes it in the transcript, and reads it in the same turn.

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

var (
	// ompWorkingRowRE is the row omp draws above its status row while a turn
	// works: "⎋ Working…", or the running tool's intent in the same place.
	ompWorkingRowRE = regexp.MustCompile(`^  ⎋ \S`)
	// ompJobRowRE is a row of the background-job tree, which omp draws between
	// the working row and the status row.
	ompJobRowRE = regexp.MustCompile(`^ {2,}[├└│]`)
	// ompAskStatusRE is the status row while omp's ask dialog waits: the spinner
	// is replaced by a question mark.
	ompAskStatusRE = regexp.MustCompile(`^\s*❓`)
	// ompListFooterRE closes a list of queued messages ("└ ⌥↑ to edit", or
	// "└ Alt+↑ to edit"), and ompListItemRE is one of its numbered lines.
	ompListFooterRE = regexp.MustCompile(`^\s+└ .+ to edit\s*$`)
	ompListItemRE   = regexp.MustCompile(`^\s+[0-9]+\. (.*)$`)
	// ompListHeadNonceRE is the nonce at the head of a listed relay text, behind
	// nothing but the prefixes relayBatchText writes.
	ompListHeadNonceRE = regexp.MustCompile(`^(?:\[batch [0-9]+건\] [0-9]+\) )?(?:\[대기 만료 [0-9]+분\] )?(\[r[0-9][0-9a-z]{2,}\])`)
)

// relayOmpDialogOpen reports whether the visible screen shows omp waiting on a
// dialog: the ask status row, or a running status row without the working row
// right above it, which is what an approval box draws between the two. Both
// leave the composer row bare.
func relayOmpDialogOpen(visible string) bool {
	lines := strings.Split(visible, "\n")
	row, ok := relayOmpComposerRow(lines)
	if !ok {
		return false
	}
	previous := func(from int, skip *regexp.Regexp) int {
		for i := from - 1; i >= 0; i-- {
			if strings.TrimSpace(lines[i]) != "" && (skip == nil || !skip.MatchString(lines[i])) {
				return i
			}
		}
		return -1
	}
	status := previous(row, nil)
	switch {
	case status < 0:
		return false
	case ompAskStatusRE.MatchString(lines[status]):
		return true
	case !ompRunningStatusRE.MatchString(lines[status]):
		return false
	}
	above := previous(status, ompJobRowRE)
	return above < 0 || !ompWorkingRowRE.MatchString(lines[above])
}

// relayOmpSteerBlocker names why a directive must not be typed into a working
// omp pane showing visible, beyond a composer that is not empty. "" means it
// can: a turn is running and no dialog is open.
func relayOmpSteerBlocker(visible string) string {
	if relayOmpDialogOpen(visible) {
		return "dialog_open"
	}
	if !relayOmpTurnRunning(visible) {
		return "no_running_turn"
	}
	return ""
}

// relayOmpSplitList cuts the numbered lines of a queued-message list out of
// transcript, and returns their text apart. The list is found by its footer, so
// it is still found when a long one has scrolled its header out of the read.
func relayOmpSplitList(transcript string) (rest string, items []string) {
	lines := strings.Split(transcript, "\n")
	listed := make([]bool, len(lines))
	for footer, line := range lines {
		if !ompListFooterRE.MatchString(line) {
			continue
		}
		for i := footer - 1; i >= 0; i-- {
			item := ompListItemRE.FindStringSubmatch(lines[i])
			if item == nil {
				break
			}
			listed[i] = true
			items = append(items, item[1])
		}
	}
	kept := lines[:0:0]
	for i, line := range lines {
		if !listed[i] {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n"), items
}

// relayListedNonces returns the nonces that head a listed message.
func relayListedNonces(items, nonces []string) []string {
	var listed []string
	for _, item := range items {
		if head := ompListHeadNonceRE.FindStringSubmatch(item); head != nil && slices.Contains(nonces, head[1]) {
			listed = relayNonceUnion(listed, head[1:])
		}
	}
	return listed
}

// relayHarnessSteers reports whether a directive for harness may be typed into
// its working pane, when that pane's screen allows it.
func relayHarnessSteers(harness string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.steerBlocker != nil
}

// relayHarnessDialogOpen reports a dialog on the screen of a harness that can
// show one beside a bare composer. A return pressed then would answer it.
func relayHarnessDialogOpen(harness, visible string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.dialogOpen != nil && adapter.dialogOpen(visible)
}

// relayReturnAbortsTurn reports a screen on which a return could end the
// running turn. omp 19.9.1 aborts it on an empty return while a message is
// queued.
func relayReturnAbortsTurn(harness, visible string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.returnAbortsTurn && adapter.turnRunning != nil && adapter.turnRunning(visible)
}

// relaySteerHoldEvidence opens the evidence of an inject that typed nothing
// because its working pane could not take a directive. The row stays held.
const relaySteerHoldEvidence = "presend:working_hold:"

// relayOmpDialogEvidence is the evidence of a "now" send refused because the
// omp pane shows an open dialog: nothing is typed, and the sender is told why
// (hk 12534).
const relayOmpDialogEvidence = "presend:omp_dialog_open"

type relayDirectiveKey struct{}

type relaySteerKey struct{}

type relayNowKey struct{}

// withRelayNow marks an inject that carries a "now" row. It skips the holds, but
// an omp pane's screen still decides (hk 12534).
func withRelayNow(ctx context.Context) context.Context {
	return context.WithValue(ctx, relayNowKey{}, true)
}

func relayNowSend(ctx context.Context) bool {
	now, _ := ctx.Value(relayNowKey{}).(bool)
	return now
}

// relayOmpScreenRefusal is the screen rule of an inject no steer mark covers
// (hk 12534), judged on its own presend read. It returns the evidence that
// refuses the send, or "". Hold evidence opens with relaySteerHoldEvidence, so
// the row stays held and its wait goes on: an omp pane shows an open dialog, or
// an omp composer cannot be located. A "now" send is refused at an open dialog
// instead, with a reason the sender sees. A read that failed is not judged here:
// it is the presend verdict, and deliverRows holds the row once it has failed
// (relayOmpReadHeld). Every other harness is not judged here either, and a pane
// whose harness could not be read (harness "") is judged by its read alone.
func relayOmpScreenRefusal(ctx context.Context, harness string, presend relayPaneReads) string {
	omp := relayHarnessSteers(harness)
	if !presend.visibleOK || (harness != "" && !omp) {
		return ""
	}
	now := relayNowSend(ctx)
	switch {
	case !omp:
		return ""
	case relayOmpDialogOpen(presend.visible):
		if now {
			return relayOmpDialogEvidence
		}
		return relaySteerHoldEvidence + "dialog_open"
	case relayComposerState(harness, presend.visible) == "composer_unlocated" && !now:
		return relaySteerHoldEvidence + "composer_unlocated"
	}
	return ""
}

// relayOmpReadHeld reports a send whose presend read failed and which is held,
// not dropped (hk 12534): its harness could not be read (an arrival whose agent
// get failed), or it is a held omp row whose wait ran out (the end of max_wait,
// where the fresh read decides). Any other omp send keeps its drop. A "now" send
// keeps its refusal. The caller has spent the one retry an immediate row gets,
// so a failure here is the second, and it counts no attempt.
func relayOmpReadHeld(result relayInjectResult, now, expired bool) bool {
	if now || result.Evidence != "presend:unproven:read_failed" {
		return false
	}
	return result.Harness == "" || (expired && relayHarnessSteers(result.Harness))
}

// relayOmpBlockedRefusal is the hold of an omp row whose pane herdr reports as
// blocked, for an inject that is not a "now" send (hk 12534). A blocked pane is
// waiting on a prompt, so what a row would answer is not known until the pane
// turns. Such a row reaches the inject only once its wait ran out.
func relayOmpBlockedRefusal(ctx context.Context, harness, status string) string {
	if status != "blocked" || !relayHarnessSteers(harness) || relayNowSend(ctx) {
		return ""
	}
	return relaySteerHoldEvidence + "blocked"
}

// relayDirectiveSend marks a context whose inject carries worker directives.
// expired says their hold already ran out.
type relayDirectiveSend struct {
	expired bool
	// seen is the harness the caller read on a working pane that can be
	// steered, or "".
	seen string
}

func withRelayDirective(ctx context.Context, expired bool, seen string) context.Context {
	return context.WithValue(ctx, relayDirectiveKey{}, relayDirectiveSend{expired: expired, seen: seen})
}

// relayUnreadableRefusal refuses a send whose caller saw a working pane that
// can be steered, when the inject cannot read that pane's agent: nothing then
// says which screen rule applies.
func relayUnreadableRefusal(ctx context.Context, harness, status string) (relayInjectResult, bool) {
	send, _ := ctx.Value(relayDirectiveKey{}).(relayDirectiveSend)
	if send.seen == "" || (harness != "" && status != "" && status != "unknown") {
		return relayInjectResult{}, false
	}
	return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: send.seen, Evidence: relaySteerHoldEvidence + "agent_unreadable"}, true
}

// withRelaySteer marks the inject as one that meets the screen rule before it
// types, when ctx carries a directive, harness can be steered and herdr says
// the pane is working. A blocked pane holds it too, unless the hold ran out,
// which releases it as before (hk 12359).
func withRelaySteer(ctx context.Context, harness, status string) context.Context {
	send, directive := ctx.Value(relayDirectiveKey{}).(relayDirectiveSend)
	if !directive || !relayHarnessSteers(harness) {
		return ctx
	}
	if status != "working" && (status != "blocked" || send.expired) {
		return ctx
	}
	return context.WithValue(ctx, relaySteerKey{}, status)
}

// relaySteerFrom returns the status withRelaySteer saw.
func relaySteerFrom(ctx context.Context) (string, bool) {
	status, ok := ctx.Value(relaySteerKey{}).(string)
	return status, ok
}

// relaySteerRefusal is why a marked inject types nothing after presend, or "".
// The composer must be located and empty: a working pane is not pressed or
// typed into for any text already there.
func relaySteerRefusal(harness, status string, presend relayPaneReads) string {
	switch {
	case status == "blocked":
		return "blocked"
	case !presend.visibleOK:
		return "read_failed"
	}
	if state := relayComposerState(harness, presend.visible); state != "composer_empty" {
		return state
	}
	adapter, _ := relayAdapterFor(harness)
	return adapter.steerBlocker(presend.visible)
}

// promptSteerRefusal is why Prompt types no directive into p, or "": the
// relay's rule on a fresh visible read, and a preflight read whose composer is
// located, without which an old copy of the text could not be told apart.
func promptSteerRefusal(ctx context.Context, c *HerdrClient, p paneIdentity, pre string) (string, error) {
	screen, err := readPane(ctx, c, p, "visible")
	if err != nil {
		return "", err
	}
	if why := relaySteerRefusal(p.Harness, p.Status, relayPaneReads{visible: screen.Text, visibleOK: true}); why != "" {
		return why, nil
	}
	if relayComposerState(p.Harness, pre) == "composer_unlocated" {
		return "composer_unlocated", nil
	}
	return "", nil
}

// classifySteeredPrompt judges a directive Prompt typed into a working omp
// pane. It has no nonce, so its proof is the head of its text: heading one
// more line of the queued list than before the send, or freshly echoed in the
// transcript with that list cut away. The composer is never proof, and text
// still in it is only unproven: composer_residue would earn it a return, which
// omp may receive after it emptied the composer.
func classifySteeredPrompt(harness, pre, screen, body string) (string, string) {
	head, tail := compactWhitespace(markerFor(body)), compactWhitespace(promptTailMarker(body))
	composer, ok := relayComposer(harness, screen)
	if !ok {
		return "unproven", "composer_unlocated"
	}
	if strings.Contains(composer, head) || strings.Contains(composer, tail) || pasteChipRE.MatchString(screen) {
		return "unproven", "composer_row"
	}
	before, listedBefore := relayOmpSplitList(promptTranscript(harness, pre))
	after, listedAfter := relayOmpSplitList(promptTranscript(harness, screen))
	// omp draws a line break of a listed message as ↵.
	headed := func(items []string) (n int) {
		for _, item := range items {
			if strings.HasPrefix(compactWhitespace(strings.ReplaceAll(item, "↵", "")), head) {
				n++
			}
		}
		return n
	}
	if headed(listedAfter) > headed(listedBefore) {
		return "marker_observed", "steering_list"
	}
	if freshEcho(before, after, tail) {
		if freshEcho(before, after, head) {
			return "marker_observed", "marker_echo"
		}
		if !strings.Contains(compactWhitespace(after), head) {
			return "marker_observed", "marker_echo_tail"
		}
	}
	return "unproven", "none"
}

// olderDirectiveHeld reports a directive for item's pane that arrived before
// item and is still in the store, one a release holds in flight included. Typed
// past it, item would reach the worker first and the older order would read as
// the newer one. A store that cannot be read counts as one: the row waits.
func (manager *relayBusyManager) olderDirectiveHeld(parent context.Context, item relayHeld) bool {
	store := manager.client.relayStore()
	if store == nil {
		return false
	}
	rows, err := store.RelayHeldForPane(parent, item.Pane)
	if err != nil {
		return true
	}
	return slices.ContainsFunc(rows, func(row relayHeld) bool {
		return row.DeliverPolicy == relayDeliverDirective && row.EventID != item.EventID && row.RecvSeq < item.RecvSeq
	})
}

// relayArrivalReleaseKey marks a release that an arrival asked for, not a wait.
type relayArrivalReleaseKey struct{}

// holdUnsteered keeps a directive row held after its inject typed nothing. No
// attempt is spent and nothing is reported as uncertain. A released row is
// still in the store and the release waits for it again; a row that was being
// typed as it arrived is held now. evidence is why nothing was typed.
func (manager *relayBusyManager) holdUnsteered(parent context.Context, item relayHeld, expired bool, evidence string) {
	// hk 12534: a row with no durable identity (an inbox wake line, an inject
	// without an event id) is never held. Nothing marks it delivered, so a later
	// release would type it again, and a second one would collide on the
	// (lane, event_id) key. It ends untyped, as a refused row without a hold does,
	// and this warning is its only trace (hk 12552).
	if item.EventID == 0 || item.Lane == "" {
		job := ""
		if item.JobID != "" {
			job = " job=" + item.JobID
		}
		manager.client.warnMessage(fmt.Sprintf("relay row without an identity was refused and not held: pane=%s%s evidence=%s", item.Pane, job, evidence))
		return
	}
	manager.mu.Lock()
	manager.screenHeld[item.Pane] = true
	manager.mu.Unlock()
	// A lookup that fails falls through to the insert, which keeps an existing
	// row as it is and is warned about if it fails too.
	if _, held, err := manager.client.relayHeldByKey(parent, item.Lane, item.EventID); err == nil && held {
		if expired && !manager.keepWorkingCmdHold(parent, item) {
			manager.emit("relay.unconfirmed", relayAckPayload{JobID: item.JobID, Pane: item.Pane, Reason: relayDroppedWorkingExpired, OriginalEventID: item.EventID})
			manager.expireHeldLease(parent, item, relayDroppedWorkingExpired, "omp")
		}
		return
	}
	if item.MaxWait == 0 {
		item.MaxWait = min(defaultRelayMaxWait, manager.client.relayCmdHoldMax())
	}
	if item.Lease == "" {
		if runner := manager.client.relayRunnerFor(item.JobID, item.Pane); runner != nil {
			getContext, cancel := context.WithTimeout(parent, manager.client.relayInjectTimeout())
			output, err := runner(getContext, "agent", "get", item.Pane)
			cancel()
			if occupant, ok := parseRelayAgentOccupant(output); err == nil && ok && occupant.Pane == item.Pane {
				item.Lease = occupant.key()
			}
		}
	}
	// hold would type the row when it cannot be stored, which is what the
	// screen refused. The hub still owes an unstored row and replays it.
	if store := manager.client.relayStore(); store == nil || !manager.holdRow(parent, store, item, "working") {
		manager.client.warnMessage(fmt.Sprintf("relay directive was not typed and could not be held: lane=%s event_id=%d", item.Lane, item.EventID))
	}
}

// screenHeldStatus reports whether the rows held on pane were refused by a
// screen while it was not working (holdUnsteered, hk 12534), and the status
// the pane shows now. A working pane clears the mark: its rows wait as before.
func (manager *relayBusyManager) screenHeldStatus(ctx context.Context, runner relayCommandRunner, pane string) (string, bool) {
	manager.mu.Lock()
	marked := manager.screenHeld[pane]
	manager.mu.Unlock()
	if !marked {
		return "", false
	}
	getContext, cancel := context.WithTimeout(ctx, manager.client.relayInjectTimeout())
	defer cancel()
	status := "unknown"
	if output, err := runner(getContext, "agent", "get", pane); err == nil {
		status, _ = parseRelayAgentStatus(output)
	}
	if status == "working" {
		manager.mu.Lock()
		delete(manager.screenHeld, pane)
		manager.mu.Unlock()
		return "", false
	}
	return status, true
}

// relayRowsPastWait reports whether one of items has run out the wait it was
// held for: its own max_wait from when it was held. A row held by an omp screen
// keeps a later recheck deadline (cmdHoldUntil), which is not that wait, so
// expiry is judged from the policy wait alone (hk 12534). A row without a wait
// (max_wait 0, a "now" row) never is.
func relayRowsPastWait(items []relayHeld, now time.Time) bool {
	for _, item := range items {
		if item.MaxWait > 0 && !now.Before(item.HeldSince.Add(item.MaxWait)) {
			return true
		}
	}
	return false
}

// screenWaitDue reports whether a wait that ended on pane ends a held row's own
// wait: a row on pane has run out its max_wait, or nothing is held. A wait on a
// screen hold ends at the recheck first, which is not an expiry (hk 12534).
func (manager *relayBusyManager) screenWaitDue(pane string, now time.Time) bool {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	rows := manager.held[pane]
	return len(rows) == 0 || relayRowsPastWait(rows, now)
}

// screenRecheck is the ceiling check of a recheck that ends a screen hold, with
// no wait of a row having run out (hk 12534). Each row still held on pane keeps
// its hold up to relay.cmd_hold_max, and past it is dropped as
// working_wait_expired, as an expired hold is. A row another release is typing
// is not judged, and the rows judged here are marked in flight meanwhile, so no
// release starts to type one of them (hk 12552).
func (manager *relayBusyManager) screenRecheck(parent context.Context, pane string) {
	store := manager.client.relayStore()
	if store == nil {
		return
	}
	manager.mu.Lock()
	rows, err := manager.heldSnapshot(parent, store, pane)
	if err != nil {
		manager.mu.Unlock()
		return
	}
	manager.markInflight(rows)
	manager.mu.Unlock()
	for _, item := range rows {
		if manager.keepWorkingCmdHold(parent, item) {
			continue
		}
		manager.emit("relay.unconfirmed", relayAckPayload{JobID: item.JobID, Pane: item.Pane, Reason: relayDroppedWorkingExpired, OriginalEventID: item.EventID})
		manager.expireHeldLease(parent, item, relayDroppedWorkingExpired, "omp")
	}
	manager.finishInflight(rows)
	// A wake that canceled this wait may have skipped the marked rows, and the
	// release that follows this check cannot run: wait for them again.
	if len(rows) > 0 && parent.Err() != nil {
		manager.reconcileHeld(context.Background(), pane)
		manager.arm(context.Background(), pane)
	}
}
