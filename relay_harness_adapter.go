package panewire

// Contract and per-harness table: docs/relay-harness-delivery.md.

import (
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/loginscreen"
)

// relayProof names the on-screen evidence that earns relay.delivered for one
// harness. Every proof starts from the per-row nonce (#687); what differs is
// how the harness lets the relay tell a submitted prompt from text that is
// only sitting in the composer.
type relayProof int

const (
	// relayProofNone is a harness with no rule: nothing it shows can prove the
	// text was taken, so the relay reports unconfirmed (hk 3276).
	relayProofNone relayProof = iota
	// relayProofTranscriptEcho: the nonce is an exact token in the transcript
	// above the located composer, or the harness's queue banner newly appeared
	// beside it. Claude, codex and devin draw enough chrome for this.
	relayProofTranscriptEcho
	// relayProofEchoAndWorking is for a harness whose composer cannot be
	// located. A pending paste would also show the nonce, so the nonce alone
	// proves nothing; the proof is the nonce on screen plus herdr reporting the
	// pane went from idle/done to working after the send, which only a
	// submitted prompt causes.
	relayProofEchoAndWorking
)

// relayHarnessAdapter is one harness's entry in the relay: how its composer is
// found, how a message queued mid-turn shows, and which evidence proves
// delivery. A harness without an entry gets
// no injection proof at all.
type relayHarnessAdapter struct {
	// composerEdge and composerGlyph locate the live composer between two
	// divider lines; a nil edge means the harness draws no locatable composer.
	composerEdge  func(line string) bool
	composerGlyph string
	// composerRow locates a one-row composer instead (omp, hk 5413): it returns
	// the index of the row holding the composer, whose text follows
	// composerGlyph. nil means the divider rule above applies.
	composerRow func(lines []string) (int, bool)
	// composerHint is the text omp draws right-aligned on an empty composer's
	// row. It is not composer text, so the row is cut at it.
	composerHint string
	// composerCounterHint matches the same kind of hint when its text carries a
	// count, against the glyph row as drawn: its right-alignment padding and
	// word spacing tell it from a typed draft of the same words (hk 12359).
	composerCounterHint *regexp.Regexp
	// drawsLate marks a harness that, for a moment after herdr returns from a
	// send, still draws the screen from before it took the Enter. An unproven
	// composer is then re-read for relayLateDrawWindow before it is judged
	// (hk 12359). The re-reads type and press nothing.
	drawsLate bool
	// turnRunning reports a running turn drawn on the visible screen, for a
	// harness that draws a message sent into one as a single cut line. A batch
	// is not typed into such a screen, because that line shows only its first
	// nonce: its rows are typed one by one instead (hk 12359).
	turnRunning func(visible string) bool
	// heldWhileBlocked marks a harness whose open dialog leaves a bare composer,
	// which the presend check reads as empty. A released row stays held while
	// herdr says its pane is blocked, until its wait runs out; then the screen
	// decides again, and an open dialog holds it again (hk 12359, hk 12534).
	heldWhileBlocked bool
	// queued reports the harness's "accepted into the submit-later queue"
	// evidence on a visible read; nil means the harness shows none.
	queued func(screen string) bool
	proof  relayProof
	// paneTransport types through the pane-level calls (pane send-text, then
	// pane send-keys return) instead of herdr's agent prompt. herdr refuses
	// the agent-level calls for a cmd pane with agent_not_ready, and the spawn
	// path already delivers a cmd brief this way. The relay and `panewire
	// prompt` both read this one field, so the two cannot disagree about how a
	// pane is reached.
	paneTransport bool
	// workingUnprovable marks a harness whose working pane holds a row: it is
	// not typed into blind, because a send that stays unproven would be typed
	// again by the retry-once rule (hk 3370). A held row waits for idle or
	// done. steerBlocker is the one exception, for a directive.
	workingUnprovable bool
	// steerBlocker names why a directive must not be typed into a working pane
	// showing visible, "" when it can be typed and proven there (hk 12408); the
	// composer must be empty besides. nil means a working pane is never typed
	// into.
	steerBlocker func(visible string) string
	// dialogOpen reports a dialog drawn beside a bare composer, which a return
	// would answer.
	dialogOpen func(visible string) bool
	// returnAbortsTurn marks a harness that ends the running turn on a return
	// into an empty composer. A composer read as holding the text may be a late
	// drawing of one already empty, so no return is pressed while a turn runs.
	returnAbortsTurn bool
	// splitList cuts a list of queued messages out of the transcript. A listed
	// message counts by the nonce at the head of its line only.
	splitList func(transcript string) (rest string, items []string)
	// observe: a read that shows no proof yet is re-read for the observation
	// window before the inject is called unconfirmed, because the echo renders
	// late on a busy pane. Observation never types or presses anything.
	observe bool
	// maxAttempts bounds re-injection after herdr rejected a send; zero means
	// relayMaxInjectAttempts.
	maxAttempts int
}

// relayObserveWindow is how long an adapter with observe set keeps reading a
// pane whose inject is not yet proven.
var relayObserveWindow = 8 * time.Second

func relayQueuedClaudeCodex(screen string) bool {
	return strings.Contains(screen, "Press up to edit queued messages") ||
		strings.Contains(screen, "Messages to be submitted after next tool call")
}

// relayHarnessAdapters is the closed table of harnesses the relay can prove a
// delivery on. The grok and cmd entries have no captured queue banner, so they
// use the one rule that needs none (relayProofEchoAndWorking): that rule needs
// the pane idle or done before the send, so a message injected into a working
// grok or cmd pane is typed but stays unconfirmed until a live capture gives a
// transcript rule.
//
// omp has a captured composer (hk 5413, testdata/relay_omp): a one-row composer
// at the foot of the screen, and a submitted prompt echoed in the transcript
// above it. Its proof is that echo; a pending paste sits in the composer and is
// never proof. omp is workingUnprovable, with the steering exception: a
// directive is typed into a working pane whose screen shows a running turn, an
// empty composer and no dialog, and is proven by the nonce heading its line of
// omp's Steering list or by its echo once omp took it (hk 12408,
// relay_omp_steer.go).
//
// cmd is also the one pane-level harness: herdr answers agent get and agent
// read for it but refuses agent prompt and agent send-keys with
// agent_not_ready, so its text goes through pane send-text and its submit
// through pane send-keys (hk 3330). cmd draws claude's two-divider composer
// with the same ❯ prompt, so it takes claude's composer rule: a draft or its
// own typed text is found there, and the relay never types over a draft or
// submits a text it cannot see.
var relayHarnessAdapters = map[string]relayHarnessAdapter{
	"claude": {composerEdge: isClaudeDividerLine, composerGlyph: "❯", queued: relayQueuedClaudeCodex, proof: relayProofTranscriptEcho, observe: true},
	"codex":  {queued: relayQueuedClaudeCodex, proof: relayProofTranscriptEcho, observe: true},
	"devin":  {composerEdge: isDevinDividerLine, composerGlyph: "❭", queued: devinQueued, proof: relayProofTranscriptEcho, maxAttempts: relayDevinMaxInjectAttempts},
	"grok":   {proof: relayProofEchoAndWorking, observe: true},
	"omp":    {composerRow: relayOmpComposerRow, composerGlyph: ompComposerGlyph, composerHint: ompComposerHint, composerCounterHint: ompAgentsHintRE, drawsLate: true, turnRunning: relayOmpTurnRunning, heldWhileBlocked: true, proof: relayProofTranscriptEcho, observe: true, workingUnprovable: true, steerBlocker: relayOmpSteerBlocker, dialogOpen: relayOmpDialogOpen, returnAbortsTurn: true, splitList: relayOmpSplitList},
	"cmd":    {composerEdge: isClaudeDividerLine, composerGlyph: "❯", proof: relayProofEchoAndWorking, observe: true, paneTransport: true, workingUnprovable: true},
}

// ompComposerGlyph opens omp's composer row: the row's text follows it, as in
// "╰─ <typed text>" (testdata/relay_omp, captured on omp 18.14.2).
const ompComposerGlyph = "╰─"

// ompComposerHint is the hint omp draws right-aligned on the composer row while
// the composer is empty ("╰─    ⇧⇥ to change thinking effort"), captured on
// omp 18.14.2 and 19.9.1. Typed text replaces it.
const ompComposerHint = "⇧⇥ to change thinking effort"

// ompAgentsHintRE is omp 19.9.1's other empty-composer hint, drawn while
// background agents run ("╰─    ←← to see 2 running agents"). Typed text
// starts one space after the glyph; the placeholder sits far to the right.
var ompAgentsHintRE = regexp.MustCompile(`^╰─ {4,}←← to see [1-9][0-9]* running agents?$`)

// ompRunningStatusRE is the head of omp's status row while a turn runs: a
// braille spinner and the elapsed time ("⠸ 5s > ..."), where an idle pane
// draws "π > ...".
var ompRunningStatusRE = regexp.MustCompile(`^\s*[\x{2800}-\x{28FF}]\s+[0-9]+[smhd]`)

// relayOmpTurnRunning reports whether omp's status row, the last drawn row
// above the composer, shows a running turn.
func relayOmpTurnRunning(visible string) bool {
	lines := strings.Split(visible, "\n")
	row, ok := relayOmpComposerRow(lines)
	if !ok {
		return false
	}
	for i := row - 1; i >= 0; i-- {
		if strings.TrimSpace(lines[i]) != "" {
			return ompRunningStatusRE.MatchString(lines[i])
		}
	}
	return false
}

// relayOmpComposerRow locates omp's composer and returns the index of its first
// row. A composer wider than the pane wraps onto continuation rows, each indented
// by the three-space wrap indent (testdata/relay_omp, long-*), so the composer is
// the row that opens with ompComposerGlyph plus every row below it, each of which
// is indented or blank. A screen whose rows below the glyph are not wrap
// continuations, or that has no glyph row, has no locatable composer, so nothing
// in it can be read as the composer's text. A composer taller than the visible
// read has its glyph row out of the read, and is unlocated the same way.
func relayOmpComposerRow(lines []string) (int, bool) {
	end := len(lines)
	for end > 0 && strings.TrimSpace(lines[end-1]) == "" {
		end--
	}
	for i := end - 1; i >= 0; i-- {
		// The glyph opens the composer at column 0; wrap continuations are
		// indented, so a continuation whose text begins with the glyph is not
		// taken for the composer row (mergewake 734).
		if !strings.HasPrefix(lines[i], ompComposerGlyph) {
			continue
		}
		for _, below := range lines[i+1 : end] {
			if strings.TrimSpace(below) != "" && !strings.HasPrefix(below, "   ") {
				return 0, false
			}
		}
		return i, true
	}
	return 0, false
}

// harnessLoginScreen reports whether screen is kind's login screen. The table
// and its matcher live in internal/loginscreen, shared with internal/fleet; the
// node reads it on the capture of a spawn that ended rc=76 (quota_login_probe.go).
func harnessLoginScreen(kind, screen string) bool {
	return loginscreen.Matches(kind, screen)
}

// emptyComposerRow reports whether row, the glyph row with nothing below it,
// holds only the glyph and one of the harness's hints.
func (adapter relayHarnessAdapter) emptyComposerRow(row string) bool {
	if adapter.composerHint != "" && compactWhitespace(row) == compactWhitespace(adapter.composerGlyph+adapter.composerHint) {
		return true
	}
	return adapter.composerCounterHint != nil && adapter.composerCounterHint.MatchString(strings.TrimRight(row, " \t\r"))
}

// relayDrawsLate reports whether harness is re-read while its screen can still
// be the one from before a send (hk 12359).
func relayDrawsLate(harness string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.drawsLate
}

// relayHarnessHeldWhileBlocked reports whether a released row of harness stays
// held while its pane is blocked (hk 12359).
func relayHarnessHeldWhileBlocked(harness string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.heldWhileBlocked
}

// relayAdapterFor looks a harness name up case-insensitively. An empty or
// unknown name has no adapter.
func relayAdapterFor(harness string) (relayHarnessAdapter, bool) {
	adapter, ok := relayHarnessAdapters[strings.ToLower(strings.TrimSpace(harness))]
	return adapter, ok
}

func (adapter relayHarnessAdapter) injectAttempts() int {
	if adapter.maxAttempts > 0 {
		return adapter.maxAttempts
	}
	return relayMaxInjectAttempts
}

// relayHarnessWorkingUnprovable reports whether a row for harness is held while
// its pane is working (hk 3370). A directive for a harness that can be steered
// (relayHarnessSteers) is the exception.
func relayHarnessWorkingUnprovable(harness string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.workingUnprovable
}

// relayPaneWorkingUnprovable reports whether a pane in status, occupied by
// harness, must not be typed into blind: it is working and its harness cannot
// prove text typed into just any working pane (hk 3370, hk 3384).
func relayPaneWorkingUnprovable(status, harness string) bool {
	return status == "working" && relayHarnessWorkingUnprovable(harness)
}

// harnessPaneTransport reports whether harness is typed at the pane level
// rather than through herdr's agent prompt. Both the relay and `panewire
// prompt` ask this, so the two can never disagree about how a pane is
// reached.
func harnessPaneTransport(harness string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.paneTransport
}
