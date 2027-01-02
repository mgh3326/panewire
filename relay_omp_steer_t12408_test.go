package panewire

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// hk 12408: a worker directive is typed into a running omp turn and proven
// there. Screens are captures of omp 19.9.1 (testdata/relay_omp).

const t12408Pane = "w1:pW"

type t12408Screen struct{ visible, unwrapped string }

// t12408Capture is a captured screen with each old string replaced by the one
// after it, in both reads.
func t12408Capture(t *testing.T, name string, oldnew ...string) t12408Screen {
	t.Helper()
	visible, unwrapped := omp1991(t, name)
	replacer := strings.NewReplacer(oldnew...)
	return t12408Screen{replacer.Replace(visible), replacer.Replace(unwrapped)}
}

// t12408Fake is an omp pane whose screen is "before" until the first prompt,
// and "after<n>" once the n-th one is typed.
type t12408Fake struct {
	t   *testing.T
	dir string
}

// t12408Install registers the rig's cleanup after the fake's temp directory, so
// that the cleanup runs before the directory is removed (hk 12591).
func t12408Install(t *testing.T, rig *t3276Rig, status string) t12408Fake {
	t.Helper()
	fake := t12408Fake{t: t, dir: t.TempDir()}
	t.Cleanup(func() { rig.endPaneWaits(t) })
	fake.status(status)
	installFakeHerdr(t, fake.dir, `#!/bin/sh
d=`+shellQuote(fake.dir)+`
case "$1 $2" in
"agent get")
  # Each call claims the lowest unused get.<n> name, so calls that overlap (a
  # wait re-armed after a release probes the pane while the next release runs)
  # take distinct counts in arrival order. A count kept in one file and read
  # then rewritten lost updates when calls overlapped, and moved the counted
  # failure onto a later caller (hk 12632). A call killed after its claim still
  # counts as made, as it did when the count was taken first.
  k=0; set -C; until true 2>/dev/null > "$d/get.$((k+1))"; do k=$((k+1)); done; set +C
  n=$((k+1))
  if [ -e "$d/gets_ok" ] && [ $n -gt $(cat "$d/gets_ok") ] && [ $n -le $(cat "$d/gets_bad") ]; then
    eval "$(cat "$d/get_then")"; exit
  fi
  printf '{"result":{"type":"agent_info","agent":{"agent":"omp","agent_status":"%s","name":"`+t3276Worker+`","pane_id":"`+t12408Pane+`","terminal_id":"t1"}}}\n' "$(cat "$d/status")" ;;
"agent read")
  src=visible; prev=
  for a in "$@"; do [ "$prev" = "--source" ] && src=$a; prev=$a; done
  stage=$(cat "$d/stage" 2>/dev/null || echo before)
  if [ -e "$d/$stage.late.$src" ]; then cat "$d/$stage.late.$src"; rm "$d/$stage.late.$src"
  else
    cat "$d/$stage.$src" || exit 1
    if [ -e "$d/$stage.next.$src" ]; then mv "$d/$stage.next.$src" "$d/$stage.late.$src"; fi
  fi ;;
"agent prompt")
  printf '%s\n' "$4" >> "$d/typed"
  echo "after$(($(wc -l < "$d/typed")))" > "$d/stage" ;;
"agent send-keys") echo return >> "$d/keys" ;;
esac
`)
	return fake
}

func (fake t12408Fake) write(name, body string) {
	fake.t.Helper()
	if err := os.WriteFile(filepath.Join(fake.dir, name), []byte(body), 0o600); err != nil {
		fake.t.Fatal(err)
	}
}

func (fake t12408Fake) status(status string) { fake.write("status", status) }

// getsFail runs answer instead for the count `agent get` calls that follow the
// next ok ones.
func (fake t12408Fake) getsFail(ok, count int, answer string) {
	fake.resetGets()
	fake.write("gets_ok", strconv.Itoa(ok))
	fake.write("gets_bad", strconv.Itoa(ok+count))
	fake.write("get_then", answer)
}

// resetGets forgets the `agent get` calls counted so far.
func (fake t12408Fake) resetGets() {
	claims, err := filepath.Glob(filepath.Join(fake.dir, "get.*"))
	if err != nil {
		fake.t.Fatal(err)
	}
	for _, claim := range claims {
		if err := os.Remove(claim); err != nil {
			fake.t.Fatal(err)
		}
	}
}

func (fake t12408Fake) screen(stage string, screen t12408Screen) {
	fake.write(stage+".visible", screen.visible)
	fake.write(stage+".recent-unwrapped", screen.unwrapped)
}

func (fake t12408Fake) typed() []string {
	return t12359Lines(fake.t, filepath.Join(fake.dir, "typed"))
}

func (fake t12408Fake) returns() int {
	return len(t12359Lines(fake.t, filepath.Join(fake.dir, "keys")))
}

// t12408Send is a findings directive for the worker and the nonce it is typed
// with.
func t12408Send(rig *t3276Rig, eventID string) (hubOutboundMessage, string) {
	rig.t.Helper()
	directive := rig.send(eventID, "findings", "[mergewake] findings for the worker: "+eventID)
	if directive.Deliver != relayDeliverDirective || directive.Pane != t12408Pane {
		rig.t.Fatalf("directive = %+v, want a directive for %s", directive, t12408Pane)
	}
	return t3276Message(directive), relayNonce(relayHeld{EventID: directive.EventID, Text: directive.Text})
}

func t12408Stored(rig *t3276Rig, message hubOutboundMessage) (relayHeld, bool) {
	rig.t.Helper()
	row, stored, err := rig.node.relayHeldByKey(rig.t.Context(), message.Lane, message.EventID)
	if err != nil {
		rig.t.Fatal(err)
	}
	return row, stored
}

// t12408Kinds fails unless the node emitted exactly want since the last call,
// beside the relay.released that drops a hold from the hub's projection.
func t12408Kinds(rig *t3276Rig, want ...string) {
	rig.t.Helper()
	kinds, _ := rig.drainEvents()
	kinds = slices.DeleteFunc(kinds, func(kind string) bool { return kind == "relay.released" })
	slices.Sort(kinds)
	slices.Sort(want)
	if !slices.Equal(kinds, want) {
		rig.t.Fatalf("events = %v, want %v", kinds, want)
	}
}

// Acceptance 2: typed once and proven, whether omp still lists the message or
// has already taken it.
func TestOmpDirectiveTypedIntoRunningTurnIsProven_12408(t *testing.T) {
	for name, capture := range map[string]struct{ name, nonce string }{
		"listed":                          {"steer-one-listed", "[r12408a1]"},
		"listed on a cut line":            {"steer-long-listed", "[r12408a2]"},
		"listed with the header off view": {"steer-forty-listed", "[r12408s40]"},
		"taken into the transcript":       {"steer-one-taken", "[r12408a1]"},
		"taken wrapped":                   {"steer-long-taken", "[r12408a2]"},
		"taken while a tool ran":          {"steer-tool-taken", "[r12408s1]"},
	} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12408Send(rig, "ev-12408")
			pane := t12408Install(t, rig, "working")
			pane.screen("before", t12408Capture(t, "working-empty"))
			pane.screen("after1", t12408Capture(t, capture.name, capture.nonce, nonce))

			rig.node.relayBusyManager().offer(t.Context(), message)

			if typed := pane.typed(); len(typed) != 1 || !strings.HasPrefix(typed[0], nonce+" ") || pane.returns() != 0 {
				t.Fatalf("typed = %q returns = %d, want the row typed once", typed, pane.returns())
			}
			t12408Kinds(rig, "relay.delivered")
			if _, stored := t12408Stored(rig, message); stored {
				t.Fatal("a proven row is still held")
			}
		})
	}
}

// The listed line is proof by the nonce that heads it; the echo by its own rule.
func TestOmpSteeringProofRule_12408(t *testing.T) {
	for capture, want := range map[string]struct{ nonce, rule string }{
		"steer-one-listed":    {"[r12408a1]", "steering_list"},
		"steer-two-one-taken": {"[r12408a4]", "steering_list"},
		"steer-one-taken":     {"[r12408a1]", "nonce_echo"},
		"steer-tool-taken":    {"[r12408s1]", "nonce_echo"},
	} {
		screen := t12408Capture(t, capture)
		result, rule, proven := relayClassifyReads("omp", ompReads(screen.visible, screen.unwrapped), want.nonce+" text", true, false)
		if result != "marker_observed" || rule != "visible+recent-unwrapped:"+want.rule || !slices.Equal(proven, []string{want.nonce}) {
			t.Errorf("%s: %q (%s) proven %v, want %s by %s", capture, result, rule, proven, want.nonce, want.rule)
		}
	}
}

// Acceptance 2: two rows to a working pane are typed one by one, each with its
// own proof.
func TestOmpRunningTurnTakesRowsOneByOne_12408(t *testing.T) {
	rig := t3276Start(t)
	first, firstNonce := t12408Send(rig, "ev-12408-a")
	second, secondNonce := t12408Send(rig, "ev-12408-b")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", firstNonce))
	pane.screen("after2", t12408Capture(t, "steer-two-listed", "[r12408a3]", firstNonce, "[r12408a4]", secondNonce))

	rig.node.relayBusyManager().offer(t.Context(), first)
	rig.node.relayBusyManager().offer(t.Context(), second)

	typed := pane.typed()
	if len(typed) != 2 || !strings.HasPrefix(typed[0], firstNonce+" ") || !strings.HasPrefix(typed[1], secondNonce+" ") {
		t.Fatalf("typed = %q, want one row a prompt", typed)
	}
	t12408Kinds(rig, "relay.delivered", "relay.delivered")
}

// Rows held while the pane is blocked are typed one by one when it turns
// working again, which their wait watches for.
func TestOmpRowsHeldWhileBlockedReachTheRunningTurn_12408(t *testing.T) {
	rig := t3276Start(t)
	first, firstNonce := t12408Send(rig, "ev-12408-a")
	second, secondNonce := t12408Send(rig, "ev-12408-b")
	pane := t12408Install(t, rig, "blocked")
	pane.screen("before", t12408Capture(t, "working-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", firstNonce))
	pane.screen("after2", t12408Capture(t, "steer-two-listed", "[r12408a3]", firstNonce, "[r12408a4]", secondNonce))

	manager := rig.node.relayBusyManager()
	manager.offer(t.Context(), first)
	manager.offer(t.Context(), second)
	t12408Kinds(rig, "relay.held", "relay.held")
	eventually(t, 5*time.Second, "a wait that ends on working", func() bool {
		rig.waitMu.Lock()
		defer rig.waitMu.Unlock()
		return len(rig.waits) > 0 && strings.Contains(rig.waits[len(rig.waits)-1], "--until working")
	})

	pane.status("working")
	manager.releaseWorking(t.Context(), t12408Pane, false)

	typed := pane.typed()
	if len(typed) != 2 || !strings.HasPrefix(typed[0], firstNonce+" ") || !strings.HasPrefix(typed[1], secondNonce+" ") {
		t.Fatalf("typed = %q, want one row a prompt", typed)
	}
	t12408Kinds(rig, "relay.delivered", "relay.delivered")
}

// A newer directive typed past an older held one would reach the worker first.
// It queues behind it instead, and they are typed in the order they arrived.
func TestOmpNewerDirectiveWaitsBehindAHeldOne_12408(t *testing.T) {
	type queue struct {
		t                       *testing.T
		rig                     *t3276Rig
		pane                    t12408Fake
		manager                 *relayBusyManager
		first, second           hubOutboundMessage
		firstNonce, secondNonce string
	}
	// start holds the first directive over a draft.
	start := func(t *testing.T) queue {
		rig := t3276Start(t)
		q := queue{t: t, rig: rig, pane: t12408Install(t, rig, "working")}
		q.manager = q.rig.node.relayBusyManager()
		q.first, q.firstNonce = t12408Send(q.rig, "ev-12408-a")
		q.second, q.secondNonce = t12408Send(q.rig, "ev-12408-b")
		// The hub read loop numbers each arrival.
		q.first.RecvSeq, q.second.RecvSeq = 1, 2
		q.pane.screen("before", t12408Capture(t, "steer-typed-unsent"))
		q.pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", q.firstNonce))
		q.pane.screen("after2", t12408Capture(t, "steer-two-listed", "[r12408a3]", q.firstNonce, "[r12408a4]", q.secondNonce))
		q.manager.offer(t.Context(), q.first)
		t12408Kinds(q.rig, "relay.held")
		return q
	}
	held := func(q queue, message hubOutboundMessage) {
		q.t.Helper()
		if row, stored := t12408Stored(q.rig, message); !stored || row.Attempts != 0 {
			q.t.Fatalf("row stored=%v attempts=%d, want it held with no attempt used", stored, row.Attempts)
		}
	}
	inOrder := func(q queue) {
		q.t.Helper()
		typed := q.pane.typed()
		if len(typed) != 2 || !strings.HasPrefix(typed[0], q.firstNonce+" ") || !strings.HasPrefix(typed[1], q.secondNonce+" ") {
			q.t.Fatalf("typed = %q, want the two rows in arrival order", typed)
		}
	}

	t.Run("the screen has cleared when it arrives", func(t *testing.T) {
		q := start(t)
		q.pane.screen("before", t12408Capture(t, "working-empty"))
		q.manager.offer(t.Context(), q.second)
		inOrder(q)
		t12408Kinds(q.rig, "relay.held", "relay.delivered", "relay.delivered")
	})
	t.Run("the release it asks for cannot read the pane", func(t *testing.T) {
		q := start(t)
		// A held row's waiter probes the pane once before it waits.
		eventually(t, 10*time.Second, "the held row's wait", func() bool {
			q.rig.waitMu.Lock()
			defer q.rig.waitMu.Unlock()
			return len(q.rig.waits) > 0
		})
		// The arrival's own read answers and no later one does.
		q.pane.getsFail(1, 1000, "exit 1")
		q.manager.offer(t.Context(), q.second)
		if typed := q.pane.typed(); len(typed) != 0 {
			t.Fatalf("typed = %q, want nothing", typed)
		}
		t12408Kinds(q.rig, "relay.held")
		held(q, q.first)
		held(q, q.second)
		q.pane.getsFail(0, 0, "exit 1")
		q.pane.screen("before", t12408Capture(t, "working-empty"))
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		inOrder(q)
	})
	t.Run("the screen still refuses", func(t *testing.T) {
		q := start(t)
		q.manager.offer(t.Context(), q.second)
		if typed := q.pane.typed(); len(typed) != 0 {
			t.Fatalf("typed = %q, want nothing", typed)
		}
		t12408Kinds(q.rig, "relay.held")
		held(q, q.first)
		held(q, q.second)
		q.pane.screen("before", t12408Capture(t, "working-empty"))
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		inOrder(q)
	})
	t.Run("the older row alone is refused on release", func(t *testing.T) {
		q := start(t)
		q.manager.offer(t.Context(), q.second)
		t12408Kinds(q.rig, "relay.held")
		// The batch's read is clear, the older row's own shows a draft, and the
		// reads after it are clear again.
		q.pane.screen("before", t12408Capture(t, "working-empty"))
		q.pane.screen("before.next", t12408Capture(t, "steer-typed-unsent"))
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		if typed := q.pane.typed(); len(typed) != 0 {
			t.Fatalf("typed = %q, want the newer row to wait behind the older", typed)
		}
		held(q, q.first)
		held(q, q.second)
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		inOrder(q)
	})
	t.Run("the older row is being released", func(t *testing.T) {
		q := start(t)
		q.pane.screen("before", t12408Capture(t, "working-empty"))
		arrived := false
		relayWorkingReleaseGap = func() {
			if !arrived {
				arrived = true
				q.manager.offer(t.Context(), q.second)
			}
		}
		t.Cleanup(func() { relayWorkingReleaseGap = nil })
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		q.manager.releaseWorking(t.Context(), t12408Pane, false)
		inOrder(q)
	})
}

// Arrivals are handled side by side. The second waits for the first one's
// verdict, so it is not typed while the first is still reading the screen.
func TestOmpArrivalWaitsForTheOneBeingTyped_12408(t *testing.T) {
	rig := t3276Start(t)
	first, firstNonce := t12408Send(rig, "ev-12408-a")
	second, secondNonce := t12408Send(rig, "ev-12408-b")
	first.RecvSeq, second.RecvSeq = 1, 2
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", firstNonce))
	pane.screen("after2", t12408Capture(t, "steer-two-listed", "[r12408a3]", firstNonce, "[r12408a4]", secondNonce))

	// The first inject stops before its read, then finds a draft.
	reading, answer := make(chan struct{}), make(chan struct{})
	var once sync.Once
	rig.node.relayInjectVerdict = func(ctx context.Context, paneID, text string, members []string) relayInjectResult {
		refused := false
		once.Do(func() {
			close(reading)
			<-answer
			refused = true
		})
		if refused {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: "omp", Evidence: relaySteerHoldEvidence + "composer_pending"}
		}
		return defaultHubRelayInjectVerdict(ctx, paneID, text, members)
	}
	manager := rig.node.relayBusyManager()
	var offers sync.WaitGroup
	offers.Go(func() { manager.offer(t.Context(), first) })
	<-reading
	offers.Go(func() { manager.offer(t.Context(), second) })
	// A window in which nothing more is to happen.
	time.Sleep(500 * time.Millisecond)
	early := pane.typed()
	close(answer)
	offers.Wait()

	if len(early) != 0 {
		t.Fatalf("typed = %q while the first row was being read, want nothing", early)
	}
	typed := pane.typed()
	if len(typed) != 2 || !strings.HasPrefix(typed[0], firstNonce+" ") || !strings.HasPrefix(typed[1], secondNonce+" ") {
		t.Fatalf("typed = %q, want the two rows in arrival order", typed)
	}
}

// Acceptance 3: nothing is typed and the row stays held with no attempt used.
// A directive held so is typed once the screen allows it.
func TestOmpDirectiveStaysHeldUntilTheScreenAllows_12408(t *testing.T) {
	statusRow := func(screen t12408Screen) t12408Screen {
		cut := func(s string) string {
			lines := strings.Split(s, "\n")
			return strings.Join(slices.DeleteFunc(lines, ompRunningStatusRE.MatchString), "\n")
		}
		return t12408Screen{cut(screen.visible), cut(screen.unwrapped)}
	}
	for name, test := range map[string]struct {
		status, policy string
		before         func(t *testing.T) *t12408Screen
	}{
		"draft in the composer": {status: "working", before: t12408Before("steer-typed-unsent")},
		"ask dialog":            {status: "working", before: t12408Before("ask-open")},
		"approval dialog":       {status: "working", before: t12408Before("approval-open")},
		"no running status row": {status: "working", before: func(t *testing.T) *t12408Screen {
			screen := statusRow(t12408Capture(t, "working-empty"))
			return &screen
		}},
		"idle screen":            {status: "working", before: t12408Before("idle-empty")},
		"unreadable screen":      {status: "working", before: func(*testing.T) *t12408Screen { return nil }},
		"blocked pane":           {status: "blocked", before: t12408Before("working-empty")},
		"row on the idle policy": {status: "working", policy: "idle", before: t12408Before("working-empty")},
	} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12408Send(rig, "ev-12408")
			if test.policy != "" {
				message.DeliverPolicy = test.policy
			}
			pane := t12408Install(t, rig, test.status)
			if screen := test.before(t); screen != nil {
				pane.screen("before", *screen)
			}
			pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", nonce))
			manager := rig.node.relayBusyManager()

			manager.offer(t.Context(), message)

			if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
				t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
			}
			t12408Kinds(rig, "relay.held")
			if row, stored := t12408Stored(rig, message); !stored || row.Attempts != 0 {
				t.Fatalf("row stored=%v attempts=%d, want it held with no attempt used", stored, row.Attempts)
			}

			// The same wake again changes nothing; then the screen allows it.
			manager.releaseWorking(t.Context(), t12408Pane, false)
			if typed := pane.typed(); len(typed) != 0 {
				t.Fatalf("typed on a second wake = %q", typed)
			}
			t12408Kinds(rig)
			pane.status("working")
			pane.screen("before", t12408Capture(t, "working-empty"))
			manager.releaseWorking(t.Context(), t12408Pane, false)
			if test.policy != "" {
				if typed := pane.typed(); len(typed) != 0 {
					t.Fatalf("typed = %q, want a row on the idle policy to wait for idle", typed)
				}
				return
			}
			if typed := pane.typed(); len(typed) != 1 {
				t.Fatalf("typed = %q, want the held row once", typed)
			}
			t12408Kinds(rig, "relay.delivered")
		})
	}
}

// The screen is judged for the harness and status the inject reads itself. When
// that read fails after the caller saw omp working, nothing says which screen
// rule applies, so nothing is typed; the next wake types the row.
func TestOmpDirectiveNeedsAReadableAgentToBeTyped_12408(t *testing.T) {
	for name, answer := range map[string]string{
		"the read fails":      "exit 1",
		"no agent answers":    "echo '{}'",
		"the status is unset": `echo '{"result":{"type":"agent_info","agent":{"agent":"omp","name":"` + t3276Worker + `","pane_id":"` + t12408Pane + `","terminal_id":"t1"}}}'`,
	} {
		t.Run(name, func(t *testing.T) {
			for path, released := range map[string]bool{"as it arrives": false, "as a held row is released": true} {
				t.Run(path, func(t *testing.T) {
					rig := t3276Start(t)
					message, nonce := t12408Send(rig, "ev-12408")
					pane := t12408Install(t, rig, "working")
					manager := rig.node.relayBusyManager()
					// A held row's waiter probes the pane once before it waits.
					waiting := func() {
						eventually(t, 10*time.Second, "the held row's wait", func() bool {
							rig.waitMu.Lock()
							defer rig.waitMu.Unlock()
							return len(rig.waits) > 0
						})
					}
					// A draft: typed blind, the send would submit it.
					pane.screen("before", t12408Capture(t, "steer-typed-unsent"))
					pane.screen("after1", t12408Capture(t, "steer-one-listed", "[r12408a1]", nonce))
					if released {
						manager.offer(t.Context(), message)
						t12408Kinds(rig, "relay.held")
						waiting()
					}
					// The caller's read answers; the inject's own does not.
					pane.getsFail(1, 1, answer)

					if released {
						manager.releaseWorking(t.Context(), t12408Pane, false)
						t12408Kinds(rig)
					} else {
						manager.offer(t.Context(), message)
						t12408Kinds(rig, "relay.held")
						waiting()
					}

					if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
						t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
					}
					if row, stored := t12408Stored(rig, message); !stored || row.Attempts != 0 {
						t.Fatalf("row stored=%v attempts=%d, want it held with no attempt used", stored, row.Attempts)
					}

					pane.screen("before", t12408Capture(t, "working-empty"))
					manager.releaseWorking(t.Context(), t12408Pane, false)
					if typed := pane.typed(); len(typed) != 1 {
						t.Fatalf("typed = %q, want the held row once", typed)
					}
					t12408Kinds(rig, "relay.delivered")
				})
			}
		})
	}
}

func t12408Before(name string) func(*testing.T) *t12408Screen {
	return func(t *testing.T) *t12408Screen {
		screen := t12408Capture(t, name)
		return &screen
	}
}

// A hold that ran out on a working pane the screen still refuses is extended as
// a cmd hold is, and dropped past the ceiling. Nothing is typed either way.
func TestOmpExpiredHoldIsKeptUntilTheCeiling_12408(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12408Send(rig, "ev-12408")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "steer-typed-unsent"))
	manager := rig.node.relayBusyManager()
	manager.offer(t.Context(), message)
	t12408Kinds(rig, "relay.held")

	manager.release(t.Context(), t12408Pane, true)
	t12408Kinds(rig)
	if _, stored := t12408Stored(rig, message); !stored || len(pane.typed()) != 0 {
		t.Fatalf("stored=%v typed=%q, want the row kept and nothing typed", stored, pane.typed())
	}

	rig.node.relayControl.cmdHoldMax = time.Nanosecond
	manager.release(t.Context(), t12408Pane, true)
	if _, stored := t12408Stored(rig, message); stored || len(pane.typed()) != 0 {
		t.Fatalf("stored=%v typed=%q, want the row dropped untyped", stored, pane.typed())
	}
	if kinds, reasons := rig.drainEvents(); t3276Count(kinds, "relay.unconfirmed") != 1 || reasons["relay.unconfirmed"].Reason != relayDroppedWorkingExpired {
		t.Fatalf("kinds=%v reasons=%v, want %s", kinds, reasons, relayDroppedWorkingExpired)
	}
}

// Acceptance 4: a send that is not proven is uncertain and is not typed again.
func TestOmpUnprovenSteerIsNeverRetyped_12408(t *testing.T) {
	window := relayObserveWindow
	relayObserveWindow = 300 * time.Millisecond
	t.Cleanup(func() { relayObserveWindow = window })
	for name, after := range map[string]func(t *testing.T, nonce string) t12408Screen{
		"nonce only in the composer": func(t *testing.T, nonce string) t12408Screen {
			return t12408Capture(t, "steer-typed-unsent", "[r12408s1]", nonce)
		},
		"listed line without the nonce": func(t *testing.T, _ string) t12408Screen {
			return t12408Capture(t, "steer-one-listed", "[r12408a1] ", "")
		},
		"another message's nonce": func(t *testing.T, _ string) t12408Screen {
			return t12408Capture(t, "steer-one-listed")
		},
		"nonce inside a listed line": func(t *testing.T, nonce string) t12408Screen {
			return t12408Capture(t, "steer-one-listed", "1. [r12408a1]", "1. about "+nonce)
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12408Send(rig, "ev-12408")
			pane := t12408Install(t, rig, "working")
			pane.screen("before", t12408Capture(t, "working-empty"))
			pane.screen("after1", after(t, nonce))
			manager := rig.node.relayBusyManager()

			manager.offer(t.Context(), message)
			manager.releaseWorking(t.Context(), t12408Pane, false)

			if typed := pane.typed(); len(typed) != 1 || pane.returns() != 0 {
				t.Fatalf("typed = %q returns = %d, want one send and no return", typed, pane.returns())
			}
			kinds, _ := rig.drainEvents()
			if t3276Count(kinds, "relay.unconfirmed") != 1 || t3276Count(kinds, "relay.delivered") != 0 || t3276Count(kinds, "relay.held") != 0 {
				t.Fatalf("kinds = %v, want one uncertain verdict", kinds)
			}
		})
	}
}

// omp ends a running turn on a return into an empty composer, and may draw the
// text there after it has already taken it. So no return follows a send into a
// running turn, whatever herdr says the pane is doing: the echo is waited for.
func TestOmpNoReturnIntoARunningTurn_12408(t *testing.T) {
	window := relayObserveWindow
	relayObserveWindow = 300 * time.Millisecond
	t.Cleanup(func() { relayObserveWindow = window })
	for name, test := range map[string]struct {
		status, event string
		drawsLate     bool
	}{
		"drawn late":                    {"working", "relay.delivered", true},
		"drawn late, herdr says idle":   {"idle", "relay.delivered", true},
		"never leaves the composer":     {"working", "relay.unconfirmed", false},
		"never leaves, herdr says idle": {"idle", "relay.unconfirmed", false},
	} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12408Send(rig, "ev-12408")
			typedText := relayBatchText([]relayHeld{{Pane: message.Pane, Lane: message.Lane, EventID: message.EventID, JobID: message.JobID, Text: message.Text}}, false, time.Now())
			residue := t12408Capture(t, "working-empty", "\n╰─", "\n╰─ "+typedText)
			pane := t12408Install(t, rig, test.status)
			pane.screen("before", t12408Capture(t, "working-empty"))
			if test.drawsLate {
				pane.screen("after1.late", residue)
				pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
			} else {
				pane.screen("after1", residue)
			}

			rig.node.relayBusyManager().offer(t.Context(), message)

			if typed := pane.typed(); len(typed) != 1 || pane.returns() != 0 {
				t.Fatalf("typed = %q returns = %d, want one send and no return", typed, pane.returns())
			}
			if kinds, _ := rig.drainEvents(); t3276Count(kinds, test.event) != 1 {
				t.Fatalf("kinds = %v, want %s", kinds, test.event)
			}
		})
	}
}

// A return beside an open dialog would answer it.
func TestOmpNoReturnBesideADialog_12408(t *testing.T) {
	for _, name := range []string{"ask-open", "approval-open"} {
		screen := t12408Capture(t, name)
		if safe, why := relayComposerReturnSafe("omp", screen.visible, "text", screen.visible); safe || why != "dialog_open" {
			t.Errorf("%s: safe=%v (%s), want dialog_open", name, safe, why)
		}
	}
}
