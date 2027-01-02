package panewire

// hk 12359: deliveries into omp 19.9.1 panes judged uncertain although the
// text arrived. Every screen is a 19.9.1 capture (testdata/relay_omp); a test
// that needs a screen no capture shows edits one and says so.

import (
	"cmp"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	// The text of the after-return-* frames.
	omp1991Redraw = "[r12359a1] reply once you have checked the finding"
	// The text of the after-return-ghost-* frames. omp completes its last
	// word in dim ghost text, drawn "open the pull request".
	omp1991Ghost = "[r12359a2] open the pull requ"
	// The text of the typed-unsent-ghost frame, drawn "... the findings".
	omp1991Unsent = "[r12359g1] reply once you have checked the finding"
)

// omp1991 is one captured 19.9.1 screen as its two reads.
func omp1991(t *testing.T, name string) (visible, unwrapped string) {
	t.Helper()
	return ompFixture(t, "19.9.1-"+name+"-visible.txt"), ompFixture(t, "19.9.1-"+name+"-unwrapped.txt")
}

// omp1991Relay relays text into a fake omp pane whose reads walk the named
// captures; the first is the read before the send and the last repeats.
func omp1991Relay(t *testing.T, text string, names ...string) (relayInjectResult, []string) {
	t.Helper()
	var visible, unwrapped []string
	for _, name := range names {
		v, u := omp1991(t, name)
		visible, unwrapped = append(visible, v), append(unwrapped, u)
	}
	_, calls := task683FakeHerdr(t, "omp", visible, unwrapped)
	return defaultHubRelayInjectVerdict(context.Background(), "w1:p1", text, nil), calls()
}

func omp1991NoObserveWindow(t *testing.T) {
	t.Helper()
	previous := relayObserveWindow
	relayObserveWindow = 0
	t.Cleanup(func() { relayObserveWindow = previous })
}

// Evidence after_return:composer_divider: omp still draws the submitted text
// when the read after the one return is taken.
func TestOmpRedrawAfterReturnIsReread_12359(t *testing.T) {
	result, calls := omp1991Relay(t, omp1991Redraw, "idle-empty", "after-return-1", "after-return-1", "after-return-3")
	if result.Outcome != relayInjectDelivered || result.Evidence != "after_return:visible+recent-unwrapped:nonce_echo" {
		t.Fatalf("result=%+v, want delivered on the echo after the redraw", result)
	}
	if task683Count(calls, "prompt") != 1 || task683Count(calls, "send-keys") != 1 {
		t.Fatalf("herdr calls = %q, want one prompt and one return", calls)
	}
}

// Evidence return_withheld:composer_foreign: the composer is read before omp
// took herdr's Enter, and holds the text plus omp's word completion.
func TestOmpGhostCompletionBeforeSubmitIsReread_12359(t *testing.T) {
	result, calls := omp1991Relay(t, omp1991Ghost, "idle-empty", "after-return-ghost-1", "after-return-ghost-3")
	if result.Outcome != relayInjectDelivered || result.Evidence != "visible+recent-unwrapped:nonce_echo" {
		t.Fatalf("result=%+v, want delivered on the echo once omp drew the submit", result)
	}
	if task683Count(calls, "prompt") != 1 || task683Count(calls, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want one prompt and no return", calls)
	}
}

// Typed text that was never sent stays in the composer with its completion:
// the return is not pressed on it.
func TestOmpUnsentTextWithCompletionStaysWithheld_12359(t *testing.T) {
	result, calls := omp1991Relay(t, omp1991Unsent, "idle-empty", "typed-unsent-ghost")
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "return_withheld:composer_foreign" {
		t.Fatalf("result=%+v, want the return withheld", result)
	}
	if task683Count(calls, "prompt") != 1 || task683Count(calls, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want one prompt and no return", calls)
	}
}

// Typed text that was never sent and has no completion gets the one return and,
// still sitting there, stays uncertain.
func TestOmpUnsentTextStaysUncertain_12359(t *testing.T) {
	result, calls := omp1991Relay(t, "[r12359s1] composer probe", "idle-empty", "typed-unsent")
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "after_return:composer_divider" {
		t.Fatalf("result=%+v, want uncertain on the composer after the return", result)
	}
	if task683Count(calls, "prompt") != 1 || task683Count(calls, "send-keys") != 1 {
		t.Fatalf("herdr calls = %q, want one prompt and one return", calls)
	}
}

// A draft in the composer that is not the relay's text is never typed over.
func TestOmpForeignDraftStaysUntouched_12359(t *testing.T) {
	result, calls := omp1991Relay(t, "[r12359z9] another row", "typed-unsent")
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "presend:composer_pending" {
		t.Fatalf("result=%+v, want presend:composer_pending", result)
	}
	if task683Count(calls, "prompt") != 0 || task683Count(calls, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want nothing typed or pressed", calls)
	}
}

// A draft typed ahead of the relay's text is not a drawing delay: the return
// is withheld. The frame is edited to add the draft.
func TestOmpDraftAheadOfTextIsNeverSubmitted_12359(t *testing.T) {
	idle, idleUnwrapped := omp1991(t, "idle-empty")
	ghost, ghostUnwrapped := omp1991(t, "after-return-ghost-1")
	mixed := strings.Replace(ghost, ompComposerGlyph+" [", ompComposerGlyph+" keep this [", 1)
	_, calls := task683FakeHerdr(t, "omp", []string{idle, mixed}, []string{idleUnwrapped, ghostUnwrapped})
	result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", omp1991Ghost, nil)
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "return_withheld:composer_foreign" {
		t.Fatalf("result=%+v, want the return withheld", result)
	}
	if got := calls(); task683Count(got, "send-keys") != 0 || task683Count(got, "read") != 4 {
		t.Fatalf("herdr calls = %q, want no return and no re-read", got)
	}
}

// An echo without the nonce is no proof. The nonce is cut from the capture.
func TestOmpEchoWithoutNonceStaysUncertain_12359(t *testing.T) {
	omp1991NoObserveWindow(t)
	idle, idleUnwrapped := omp1991(t, "idle-empty")
	echo, echoUnwrapped := omp1991(t, "after-return-3")
	_, calls := task683FakeHerdr(t, "omp",
		[]string{idle, strings.ReplaceAll(echo, "[r12359a1] ", "")},
		[]string{idleUnwrapped, strings.ReplaceAll(echoUnwrapped, "[r12359a1] ", "")})
	result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", omp1991Redraw, nil)
	if result.Outcome != relayInjectMaybeInPane || len(result.Proven) != 0 || result.Evidence != "unproven:composer_empty" {
		t.Fatalf("result=%+v, want unproven", result)
	}
	if got := calls(); task683Count(got, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want no return", got)
	}
}

// Text seen in the composer that leaves it with no echo may have gone
// somewhere the screen does not show: it is not typed a second time.
func TestOmpTextGoneWithoutEchoIsNotRetyped_12359(t *testing.T) {
	omp1991NoObserveWindow(t)
	result, calls := omp1991Relay(t, omp1991Ghost, "idle-empty", "after-return-ghost-1", "idle-empty")
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "unproven:composer_cleared" {
		t.Fatalf("result=%+v, want unproven:composer_cleared", result)
	}
	if relayRetriesOnce(result) {
		t.Fatal("text seen in the composer must not be typed again")
	}
	if task683Count(calls, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want no return", calls)
	}
}

func TestOmp1991SubmittedEchoesAreProof_12359(t *testing.T) {
	for name, nonces := range map[string][]string{
		"submitted":               {"[r12359a1]"},
		"long-submitted":          {"[r12359l1]"},
		"batch-submitted":         {"[r12359b1]", "[r12359b2]"},
		"working-steering-second": {"[r12359b1]", "[r12359b2]"},
		"after-return-long-3":     {"[r12359l1]"},
		"after-return-ghost-3":    {"[r12359a2]"},
		"working-steering-first":  {"[r12359b1]"},
		"working-steering-batch":  {"[r12359b1]"},
		"after-return-3":          {"[r12359a1]"},
		"typed-unsent":            nil,
		"typed-unsent-ghost":      nil,
		"long-typed-unsent":       nil,
		"wrapped-typed-unsent":    nil,
		"after-return-1":          nil,
		"after-return-long-1":     nil,
	} {
		visible, unwrapped := omp1991(t, name)
		// The text names every nonce the capture typed, so a composer that
		// still holds one reads as residue and a batch is judged per member.
		text := strings.Join([]string{"[r12359a1]", "[r12359a2]", "[r12359b1]", "[r12359b2]", "[r12359g1]", "[r12359l1]", "[r12359n1]", "[r12359s1]"}, " ")
		_, _, proven := relayClassifyReads("omp", ompReads(visible, unwrapped), text, true, false)
		// A later capture keeps earlier echoes on screen; ask only for the
		// nonces of this screen's own send.
		for _, nonce := range nonces {
			if !slices.Contains(proven, nonce) {
				t.Errorf("%s: proven %v, want %s", name, proven, nonce)
			}
		}
		if nonces == nil && len(proven) != 0 {
			t.Errorf("%s: proven %v, want none: nothing was sent", name, proven)
		}
		if len(nonces) == 1 && len(proven) != 1 && strings.HasPrefix(name, "working-steering") {
			t.Errorf("%s: proven %v, want only %v", name, proven, nonces)
		}
	}
}

// Every empty 19.9.1 composer reads empty, with each hint and with none.
func TestOmp1991EmptyComposerHintsReadEmpty_12359(t *testing.T) {
	for _, name := range []string{
		"idle-empty",              // ⇧⇥ to change thinking effort
		"idle-agents-hint-one",    // ←← to see 1 running agent
		"idle-agents-hint-two",    // ←← to see 2 running agents
		"working-agents-hint-one", // the same while the turn waits
		"after-return-3",          // no hint
		"working-empty",
		"ask-open",
	} {
		visible, _ := omp1991(t, name)
		if got := relayComposerState("omp", visible); got != "composer_empty" {
			t.Errorf("%s: state = %q, want composer_empty", name, got)
		}
	}
	agents, _ := omp1991(t, "idle-agents-hint-one")
	draft := strings.Replace(agents, "running agent", "running agent, keep this", 1)
	if got := relayComposerState("omp", draft); got != "composer_pending" {
		t.Fatalf("a draft containing the hint reads %q, want composer_pending", got)
	}
}

// t12359Opts changes what t12359Batch's fake pane does.
type t12359Opts struct {
	edit      func(string) string // applied to every screen after a send
	failReads []int               // visible reads, counted from 1, that fail
	onSingle  string              // shell run as a row typed on its own is sent; $d is the fake's dir
}

// t12359Batch relays two leased rows as one release into a fake omp pane. herdr
// says idle throughout unless a hook changes it. before is the screen ahead of
// any send, batch the screen after a batch is typed, and singles the screens
// after the first and second row typed on its own. The captures' b1 and b2
// nonces become the rows' own.
func t12359Batch(t *testing.T, before, batch string, singles []string, opts t12359Opts) (typed, kinds []string, reasons []string) {
	t.Helper()
	rig, rows, dir := t12359Rig(t, before, batch, singles, opts)
	rig.node.relayBusyManager().deliver(t.Context(), rows, false)
	kinds, reasons = t12359Events(rig)
	return t12359Lines(t, filepath.Join(dir, "typed")), kinds, reasons
}

// t12359Rig is t12359Batch's node, rows and fake pane, with nothing sent yet.
func t12359Rig(t *testing.T, before, batch string, singles []string, opts t12359Opts) (*t3276Rig, []relayHeld, string) {
	t.Helper()
	rig := t3276Start(t)
	lease := relayOccupant{Agent: "omp", Name: t3276Worker, Terminal: "t1"}.key()
	var rows []relayHeld
	for index, id := range []string{"ev-12359-a", "ev-12359-b"} {
		directive := rig.send(id, "findings", "[worker] progress "+string(rune('a'+index)))
		if directive.Deliver != relayDeliverDirective {
			t.Fatalf("directive deliver = %q, want the one a worker directive is retried under", directive.Deliver)
		}
		rows = append(rows, relayHeld{Pane: directive.Pane, Lane: directive.Lane, EventID: directive.EventID, JobID: directive.JobID, Text: directive.Text, DeliverPolicy: directive.Deliver, Lease: lease, HeldSince: time.Now(), RecvSeq: int64(index)})
	}
	nonces := strings.NewReplacer("[r12359b1]", relayNonce(rows[0]), "[r12359b2]", relayNonce(rows[1]))
	dir := t.TempDir()
	write := func(stage, name string) {
		visible, unwrapped := omp1991(t, name)
		for key, screen := range map[string]string{"visible": visible, "recent-unwrapped": unwrapped} {
			screen = nonces.Replace(screen)
			if opts.edit != nil && stage != "before" {
				screen = opts.edit(screen)
			}
			if err := os.WriteFile(filepath.Join(dir, stage+"."+key), []byte(screen), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, value := range map[string]string{"status": "idle", "terminal": "t1"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range opts.failReads {
		if err := os.WriteFile(filepath.Join(dir, "fail"+strconv.Itoa(n)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("before", before)
	write("batch", batch)
	for index, name := range singles {
		write("single"+string(rune('1'+index)), name)
	}
	installFakeHerdr(t, dir, `#!/bin/sh
d=`+shellQuote(dir)+`
case "$1 $2" in
"agent get")
  [ -e "$d/getfail" ] && exit 1
  printf '{"result":{"type":"agent_info","agent":{"agent":"omp","agent_status":"%s","name":"`+t3276Worker+`","pane_id":"w1:pW","terminal_id":"%s"}}}\n' "$(cat "$d/status")" "$(cat "$d/terminal")" ;;
"agent read")
  src=visible; prev=
  for a in "$@"; do [ "$prev" = "--source" ] && src=$a; prev=$a; done
  if [ "$src" = visible ]; then
    n=$(( $(cat "$d/reads" 2>/dev/null || echo 0) + 1 )); echo $n > "$d/reads"
    [ -e "$d/fail$n" ] && exit 1
  fi
  cat "$d/$(cat "$d/stage" 2>/dev/null || echo before).$src" ;;
"agent prompt")
  printf '%s\n' "$4" >> "$d/typed"
  case "$4" in
    "[batch "*) echo batch > "$d/stage" ;;
    *) n=$(( $(cat "$d/singles" 2>/dev/null || echo 0) + 1 )); echo $n > "$d/singles"; echo "single$n" > "$d/stage"
      `+cmp.Or(opts.onSingle, ":")+` ;;
  esac ;;
"agent send-keys") echo return >> "$d/keys" ;;
esac
`)
	return rig, rows, dir
}

// t12359Lines is the lines of a file the fake wrote, none if it wrote none.
func t12359Lines(t *testing.T, path string) []string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(body) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
}

// t12359Events drains what the node has emitted.
func t12359Events(rig *t3276Rig) (kinds, reasons []string) {
	for {
		select {
		case event := <-rig.events:
			kinds = append(kinds, event.Kind)
			if event.Kind == "relay.unconfirmed" {
				reasons = append(reasons, string(event.Payload))
			}
		default:
			return kinds, reasons
		}
	}
}

// Evidence nonce_missing: a batch sent into a running turn is drawn as one cut
// line, so only its first nonce is on screen. It is sent row by row instead,
// and each row's own line carries its nonce.
func TestOmpBatchIntoRunningTurnProvesEveryRow_12359(t *testing.T) {
	typed, kinds, reasons := t12359Batch(t, "working-empty", "working-steering-batch", []string{"working-steering-first", "working-steering-second"}, t12359Opts{})
	if got := t3276Count(kinds, "relay.delivered"); got != 2 || len(reasons) != 0 {
		t.Fatalf("delivered=%d unconfirmed=%v, want both rows delivered", got, reasons)
	}
	if len(typed) != 2 || strings.HasPrefix(typed[0], "[batch") || strings.HasPrefix(typed[1], "[batch") {
		t.Fatalf("typed = %q, want each row on its own", typed)
	}
}

// A batch whose echo lacks one member's nonce stays uncertain for that member,
// and an idle pane keeps the batch. The second nonce is cut from the capture.
func TestOmpBatchEchoLackingANonceStaysUncertain_12359(t *testing.T) {
	var second string
	typed, kinds, reasons := t12359Batch(t, "idle-empty", "batch-submitted", nil, t12359Opts{edit: func(screen string) string {
		lines := strings.Split(screen, "\n")
		for i, line := range lines {
			if start := strings.Index(line, " 2) [r"); start >= 0 {
				end := start + strings.Index(line[start:], "]") + 1
				second, lines[i] = line[start+len(" 2) "):end], line[:start]+" 2) "+line[end:]
			}
		}
		return strings.Join(lines, "\n")
	}})
	if second == "" {
		t.Fatal("the capture edit found no second nonce")
	}
	if len(typed) != 1 || !strings.HasPrefix(typed[0], "[batch 2") {
		t.Fatalf("typed = %q, want one batch", typed)
	}
	if t3276Count(kinds, "relay.delivered") != 1 || len(reasons) != 1 || !strings.Contains(reasons[0], "nonce_missing") {
		t.Fatalf("kinds=%v unconfirmed=%v, want one delivered and one nonce_missing", kinds, reasons)
	}
}

// mergewake r5116892147: the first read after the send is still the empty
// screen, a later one shows the text in the composer, then it is gone with no
// echo. That send is not typed again.
func TestOmpTextSeenWhileObservingIsNotRetyped_12359(t *testing.T) {
	previous := relayObserveWindow
	relayObserveWindow = 700 * time.Millisecond
	t.Cleanup(func() { relayObserveWindow = previous })
	result, calls := omp1991Relay(t, omp1991Ghost, "idle-empty", "idle-empty", "after-return-ghost-1", "idle-empty")
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "unproven:composer_cleared" || relayRetriesOnce(result) {
		t.Fatalf("result=%+v, want unproven:composer_cleared and no retry", result)
	}
	if task683Count(calls, "prompt") != 1 || task683Count(calls, "send-keys") != 0 {
		t.Fatalf("herdr calls = %q, want one prompt and no return", calls)
	}
}

// mergewake r5116892161, r5116894383: a typed draft of the agents hint's words
// is not the right-aligned placeholder, so nothing is typed over it. Each
// frame is the capture with its composer row edited.
func TestOmpDraftOfAgentsHintWordsIsNotTypedOver_12359(t *testing.T) {
	visible, unwrapped := omp1991(t, "idle-agents-hint-one")
	placeholder := regexp.MustCompile(`(?m)^╰─ +←← to see 1 running agent$`)
	for _, draft := range []string{
		"╰─ ←← to see 2 running agents",
		"╰─ ←←tosee1runningagent",
		"╰─        ←←tosee1runningagent",
	} {
		if !placeholder.MatchString(visible) {
			t.Fatal("the capture has no placeholder row")
		}
		_, calls := task683FakeHerdr(t, "omp", []string{placeholder.ReplaceAllLiteralString(visible, draft)}, []string{placeholder.ReplaceAllLiteralString(unwrapped, draft)})
		result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", omp1991Redraw, nil)
		if result.Outcome != relayInjectMaybeInPane || result.Evidence != "presend:composer_pending" {
			t.Errorf("%q: result=%+v, want presend:composer_pending", draft, result)
		}
		if got := calls(); task683Count(got, "prompt") != 0 || task683Count(got, "send-keys") != 0 {
			t.Errorf("%q: herdr calls = %q, want nothing typed or pressed", draft, got)
		}
	}
}

// mergewake r5116892155, r5116894389: the first read before the batch fails and
// the retry finds a running turn. Nothing was typed, so the rows still go one
// by one. The retry is spent: a row whose own read fails is not read again.
func TestOmpBatchSplitsAfterItsRetry_12359(t *testing.T) {
	singles := []string{"working-steering-first", "working-steering-second"}
	typed, kinds, reasons := t12359Batch(t, "working-empty", "working-steering-batch", singles, t12359Opts{failReads: []int{1}})
	if got := t3276Count(kinds, "relay.delivered"); got != 2 || len(reasons) != 0 || len(typed) != 2 {
		t.Fatalf("delivered=%d unconfirmed=%v typed=%q, want both rows typed alone and delivered", got, reasons, typed)
	}
	// Visible reads: 1 fails, 2 is the retry's, 3 the first row's own. Only the
	// second row is typed, so its screen is the one showing both nonces.
	typed, kinds, reasons = t12359Batch(t, "working-empty", "working-steering-batch", singles[1:], t12359Opts{failReads: []int{1, 3}})
	if got := t3276Count(kinds, "relay.delivered"); got != 1 || len(reasons) != 1 || len(typed) != 1 || !strings.Contains(typed[0], "progress b") {
		t.Fatalf("delivered=%d unconfirmed=%v typed=%q, want only the second row typed", got, reasons, typed)
	}
}

// mergewake r5116894391: after the return one frame echoes the first member
// only and the next shows neither. The member that was seen stays proven. The
// composer frame is the after-return-1 capture holding a batch's two nonces.
func TestOmpEchoSeenOnceStaysProven_12359(t *testing.T) {
	text := "[r12359b1] first [r12359b2] second"
	var visible, unwrapped []string
	for _, name := range []string{"idle-empty", "after-return-1", "working-steering-batch", "idle-empty"} {
		v, u := omp1991(t, name)
		visible = append(visible, strings.ReplaceAll(v, omp1991Redraw, text))
		unwrapped = append(unwrapped, strings.ReplaceAll(u, omp1991Redraw, text))
	}
	_, calls := task683FakeHerdr(t, "omp", visible, unwrapped)
	result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", text, nil)
	if result.Outcome != relayInjectDelivered || !slices.Equal(result.Proven, []string{"[r12359b1]"}) {
		t.Fatalf("result=%+v, want the first member proven and only it", result)
	}
	if got := calls(); task683Count(got, "send-keys") != 1 {
		t.Fatalf("herdr calls = %q, want one return", got)
	}
}

// mergewake r5117735068: each row split from a batch is a send of its own, so
// it passes the release gate again. After the first row is sent, the pane's
// occupant is replaced, cannot be read, or turns working; the second row is not
// typed into it.
func TestOmpSplitRowsPassTheReleaseGate_12359(t *testing.T) {
	singles := []string{"working-steering-first", "working-steering-second"}
	// hk 12408: a pane that turned working takes the second row when its screen
	// allows it, and holds it when the screen does not.
	for name, test := range map[string]struct {
		hook, kind string
	}{
		"replaced":               {`echo t2 > "$d/terminal"`, "relay.dropped"},
		"unreadable":             {`: > "$d/getfail"`, "relay.held"},
		"working":                {`echo working > "$d/status"`, "relay.delivered"},
		"working behind a draft": {`echo working > "$d/status"; cp "$d/draft" "$d/single1.visible"`, "relay.held"},
	} {
		t.Run(name, func(t *testing.T) {
			rig, held, dir := t12359Rig(t, "working-empty", "working-steering-batch", singles, t12359Opts{onSingle: test.hook})
			// The screen after the first row with a draft in the composer.
			first, _ := omp1991(t, singles[0])
			first = strings.Replace(first, "[r12359b1]", relayNonce(held[0]), 1)
			if err := os.WriteFile(filepath.Join(dir, "draft"), []byte(strings.Replace(first, "\n╰─", "\n╰─ half a line", 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			rig.node.relayBusyManager().deliver(t.Context(), held, false)
			kinds, reasons := t12359Events(rig)
			typed := t12359Lines(t, filepath.Join(dir, "typed"))
			rows := 1
			if test.kind == "relay.delivered" {
				rows = 2
			}
			if len(typed) != rows || !strings.Contains(typed[0], "progress a") {
				t.Fatalf("typed = %q, want %d rows, first row first", typed, rows)
			}
			if t3276Count(kinds, "relay.delivered") != rows || len(reasons) != 0 {
				t.Fatalf("kinds=%v unconfirmed=%v, want %d delivered", kinds, reasons, rows)
			}
			dropped := 0
			if test.kind == "relay.dropped" {
				dropped = 1
			}
			if t3276Count(kinds, "relay.dropped") != dropped || (test.kind == "relay.held" && t3276Count(kinds, test.kind) != 1) {
				t.Fatalf("kinds = %v, want %q for the second row", kinds, test.kind)
			}
			if name != "working behind a draft" {
				return
			}
			// Held with nothing typed and no attempt used.
			row, stored, err := rig.node.relayHeldByKey(t.Context(), held[1].Lane, held[1].EventID)
			if err != nil || !stored || row.Attempts != 0 {
				t.Fatalf("second row stored=%v attempts=%d err=%v, want it held with no attempt used", stored, row.Attempts, err)
			}
		})
	}
}

// omp1991FailingHerdr is an omp pane whose visible and recent-unwrapped reads
// walk their own captures; an empty name is a read that fails. The last entry
// repeats.
func omp1991FailingHerdr(t *testing.T, visible, unwrapped []string) (calls func() []string) {
	t.Helper()
	dir := t.TempDir()
	for key, names := range map[string][]string{"visible": visible, "recent-unwrapped": unwrapped} {
		for i, name := range names {
			if name == "" {
				continue
			}
			screen := ompFixture(t, "19.9.1-"+name+"-"+strings.TrimPrefix(key, "recent-")+".txt")
			files := []string{key + "." + strconv.Itoa(i+1)}
			if i == len(names)-1 {
				files = append(files, key+".last")
			}
			for _, file := range files {
				if err := os.WriteFile(filepath.Join(dir, file), []byte(screen), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	installFakeHerdr(t, dir, `#!/bin/sh
d=`+shellQuote(dir)+`
echo "$2" >> "$d/calls"
case "$2" in
get) echo '{"result":{"agent":{"agent":"omp"}}}' ;;
read)
  src=visible; prev=
  for a in "$@"; do [ "$prev" = "--source" ] && src=$a; prev=$a; done
  n=$(( $(cat "$d/$src.idx" 2>/dev/null || echo 0) + 1 )); echo $n > "$d/$src.idx"
  f="$d/$src.$n"
  if [ "$n" -gt '`+strconv.Itoa(len(visible))+`' ]; then f="$d/$src.last"; fi
  cat "$f" 2>/dev/null || exit 1 ;;
esac
`)
	return func() []string {
		b, err := os.ReadFile(filepath.Join(dir, "calls"))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Fields(string(b))
	}
}

// mergewake r5117735071: the two reads fail on their own. The echo one of them
// shows during the wait is proof even when the other fails.
func TestOmpEchoOnOneReadSurvivesTheOtherFailing_12359(t *testing.T) {
	for name, reads := range map[string]struct{ visible, unwrapped []string }{
		"visible fails": {
			[]string{"idle-empty", "after-return-ghost-1", "", "idle-empty"},
			[]string{"idle-empty", "after-return-ghost-1", "after-return-ghost-3", "idle-empty"},
		},
		"unwrapped fails": {
			[]string{"idle-empty", "after-return-ghost-1", "after-return-ghost-3", "idle-empty"},
			[]string{"idle-empty", "after-return-ghost-1", "", "idle-empty"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			omp1991NoObserveWindow(t)
			calls := omp1991FailingHerdr(t, reads.visible, reads.unwrapped)
			result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", omp1991Ghost, nil)
			if result.Outcome != relayInjectDelivered || !slices.Equal(result.Proven, []string{"[r12359a2]"}) {
				t.Fatalf("result=%+v, want delivered on the echo", result)
			}
			if got := calls(); task683Count(got, "prompt") != 1 || task683Count(got, "send-keys") != 0 {
				t.Fatalf("herdr calls = %q, want one prompt and no return", got)
			}
		})
	}
}

// mergewake r5117791490: after the first split row the agent opens an ask
// dialog, whose bare composer passes the empty check. The second row stays held
// and is not typed into it; the next idle wake sends it alone. The screen after
// the first row is the ask-open capture with that row's echo put above it.
func TestOmpSplitRowStaysHeldWhileBlocked_12359(t *testing.T) {
	for name, failReads := range map[string][]int{"first attempt": nil, "after a failed read": {1}} {
		t.Run(name, func(t *testing.T) {
			rig, rows, dir := t12359Rig(t, "working-empty", "working-steering-batch", []string{"working-steering-first", "working-steering-second"},
				t12359Opts{failReads: failReads, onSingle: `[ -e "$d/answered" ] || echo blocked > "$d/status"`})
			askVisible, askUnwrapped := omp1991(t, "ask-open")
			for key, screen := range map[string]string{"visible": askVisible, "recent-unwrapped": askUnwrapped} {
				screen = " " + relayNonce(rows[0]) + " progress a\n" + screen
				if err := os.WriteFile(filepath.Join(dir, "single1."+key), []byte(screen), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			manager, store, pane := rig.node.relayBusyManager(), rig.node.relayStore(), rows[0].Pane
			t.Cleanup(func() {
				manager.mu.Lock()
				defer manager.mu.Unlock()
				for _, cancel := range manager.waits {
					cancel()
				}
			})
			for _, row := range rows {
				row.MaxWait = time.Hour
				if _, err := store.InsertRelayHeld(t.Context(), row); err != nil {
					t.Fatal(err)
				}
			}

			manager.release(t.Context(), pane, false)
			kinds, reasons := t12359Events(rig)
			typed := t12359Lines(t, filepath.Join(dir, "typed"))
			if len(typed) != 1 || !strings.Contains(typed[0], "progress a") {
				t.Fatalf("typed = %q, want only the first row", typed)
			}
			if keys := t12359Lines(t, filepath.Join(dir, "keys")); len(keys) != 0 {
				t.Fatalf("returns pressed = %d, want none", len(keys))
			}
			if t3276Count(kinds, "relay.delivered") != 1 || len(reasons) != 0 || t3276Count(kinds, "relay.dropped") != 0 {
				t.Fatalf("kinds=%v unconfirmed=%v, want only the first row acknowledged", kinds, reasons)
			}
			held, err := store.RelayHeldForPane(t.Context(), pane)
			if err != nil || len(held) != 1 || held[0].EventID != rows[1].EventID {
				t.Fatalf("held = %+v err = %v, want the second row", held, err)
			}

			for file, value := range map[string]string{"status": "idle", "stage": "before", "answered": ""} {
				if err := os.WriteFile(filepath.Join(dir, file), []byte(value), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			manager.release(t.Context(), pane, false)
			kinds, reasons = t12359Events(rig)
			typed = t12359Lines(t, filepath.Join(dir, "typed"))
			if len(typed) != 2 || !strings.Contains(typed[1], "progress b") {
				t.Fatalf("typed = %q, want the second row added alone", typed)
			}
			if t3276Count(kinds, "relay.delivered") != 1 || len(reasons) != 0 {
				t.Fatalf("kinds=%v unconfirmed=%v, want the second row delivered", kinds, reasons)
			}
			if held, err := store.RelayHeldForPane(t.Context(), pane); err != nil || len(held) != 0 {
				t.Fatalf("held = %+v err = %v, want none", held, err)
			}
		})
	}
}
