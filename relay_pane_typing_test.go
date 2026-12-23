package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var paneTypingStart = time.Date(2026, 3, 1, 12, 0, 0, 123000000, time.UTC)

// paneTypingRig is a relay node with a real store and a clock the test sets.
type paneTypingRig struct {
	store  *Store
	client *HubClient
	at     atomic.Int64
}

func newPaneTypingRig(t *testing.T) *paneTypingRig {
	t.Helper()
	rig := &paneTypingRig{store: NewMemoryStore(t)}
	rig.set(paneTypingStart)
	rig.client = &HubClient{now: func() time.Time { return time.Unix(0, rig.at.Load()).UTC() }}
	rig.client.outbox = rig.store
	return rig
}

func (rig *paneTypingRig) set(at time.Time) { rig.at.Store(at.UnixNano()) }

func (rig *paneTypingRig) send(item relayHeld) {
	rig.client.relayBusyManager().deliver(context.Background(), []relayHeld{item}, false)
}

// verdicts answers each send with the next of results.
func (rig *paneTypingRig) verdicts(t *testing.T, results ...relayInjectResult) {
	t.Helper()
	sent := 0
	rig.client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		sent++
		if sent > len(results) {
			t.Errorf("send %d, want %d", sent, len(results))
			return results[len(results)-1]
		}
		return results[sent-1]
	}
	t.Cleanup(func() {
		if sent != len(results) {
			t.Errorf("sends = %d, want %d", sent, len(results))
		}
	})
}

func idlePaneRow(text string) relayHeld {
	return relayHeld{Pane: "p1", JobID: "consult-1", Text: text}
}

func directivePaneRow() relayHeld {
	return relayHeld{Pane: "p1", Lane: "owner", JobID: "consult-1", EventID: 1, Text: "one more question", DeliverPolicy: relayDeliverDirective, HeldSince: paneTypingStart}
}

func rejected(harness string) relayInjectResult {
	return relayInjectResult{Outcome: relayInjectRetryable, Harness: harness, Evidence: "prompt_failed"}
}

// assertTypedAt checks what a restarted node and this one read for p1: want, or
// nothing when want is zero.
func (rig *paneTypingRig) assertTypedAt(t *testing.T, want time.Time) {
	t.Helper()
	restarted := &HubClient{now: rig.client.now}
	restarted.outbox = rig.store
	for name, client := range map[string]*HubClient{"running": rig.client, "restarted": restarted} {
		at, ok, err := client.paneDeliveredLast(context.Background(), "p1")
		if err != nil || ok == want.IsZero() || ok && at.UnixMilli() != want.UnixMilli() {
			t.Errorf("%s node reads %v ok=%t err=%v, want %v", name, at, ok, err, want)
		}
	}
}

func (rig *paneTypingRig) assertSendRows(t *testing.T, want int) {
	t.Helper()
	var rows int
	if err := rig.store.db.QueryRow(`SELECT COUNT(*) FROM pane_typing_sends`).Scan(&rows); err != nil {
		t.Errorf("send rows: %v", err)
	} else if rows != want {
		t.Errorf("send rows = %d, want %d", rows, want)
	}
}

// refuse makes the store refuse one kind of write.
func (rig *paneTypingRig) refuse(t *testing.T, write string) {
	t.Helper()
	if _, err := rig.store.db.Exec(`CREATE TRIGGER refused BEFORE ` + write + ` BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
		t.Fatal(err)
	}
}

func captureRelayLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	logs := &bytes.Buffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func TestRelayPaneTypingMarkKeepsTheLaterTime(t *testing.T) {
	var typing relayPaneTyping
	later := time.Date(2026, 3, 1, 12, 10, 0, 0, time.UTC)
	earlier := later.Add(-time.Minute)
	typing.mark("p1", later)
	typing.mark("p1", earlier)
	_, got := typing.read("p1")
	if !got.Equal(later) {
		t.Fatalf("typed = %v, want %v", got, later)
	}
}

// A node that stops after the text went out and before the outcome is recorded
// still names the pane at the attempt that was typing, after a restart.
func TestRelayStopWhileTypingIsRememberedFromThatAttempt(t *testing.T) {
	const stop = "node stopped while typing"
	retried := paneTypingStart.Add(time.Minute)
	for name, tc := range map[string]struct {
		item     relayHeld
		attempts int
		attempt  time.Time
	}{
		"first attempt":   {item: idlePaneRow("one more question"), attempts: 1, attempt: paneTypingStart},
		"immediate retry": {item: directivePaneRow(), attempts: 2, attempt: retried},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			rig := newPaneTypingRig(t)
			attempts := 0
			rig.client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
				attempts++
				if attempts < tc.attempts {
					rig.set(retried)
					return rejected("claude")
				}
				panic(stop)
			}
			func() {
				defer func() {
					if got := recover(); got != stop {
						t.Fatalf("relay stop = %v, want %q", got, stop)
					}
				}()
				rig.send(tc.item)
			}()
			if err := rig.store.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenStore(rig.store.Path())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			at, ok, err := reopened.PaneTypedLastAt(ctx, "p1")
			if err != nil || !ok || at.Before(tc.attempt) {
				t.Fatalf("reopened typed time = %v ok=%t err=%v, want not before %v", at, ok, err, tc.attempt)
			}
			restarted := &HubClient{}
			restarted.outbox = reopened
			// A report written before that attempt is older than the delivery,
			// so the sweep's condition 4 does not complete the consult from it.
			report := tc.attempt.Add(-time.Second)
			delivered, ok, err := restarted.paneDeliveredLast(ctx, "p1")
			if err != nil || !ok || !delivered.After(report) {
				t.Fatalf("reopened delivery = %v ok=%t err=%v, want after the report at %v", delivered, ok, err, report)
			}
		})
	}
}

// A rejection that proves nothing was typed leaves the pane as it was.
func TestRelayProvenRejectionLeavesNoTrace(t *testing.T) {
	stale := directivePaneRow()
	stale.staleScreen = "screen-digest"
	presend := relayInjectResult{Outcome: relayInjectRetryable, Evidence: "presend:read_failed"}
	for name, tc := range map[string]struct {
		item    relayHeld
		results []relayInjectResult
	}{
		"one send":             {item: idlePaneRow("one more question"), results: []relayInjectResult{rejected("claude")}},
		"send and its retry":   {item: directivePaneRow(), results: []relayInjectResult{rejected("claude"), rejected("claude")}},
		"stale screen, unsent": {item: stale, results: []relayInjectResult{presend}},
	} {
		for history, earlier := range map[string]time.Time{"never typed": {}, "typed before": paneTypingStart.Add(-time.Hour)} {
			t.Run(name+", "+history, func(t *testing.T) {
				rig := newPaneTypingRig(t)
				if !earlier.IsZero() {
					if err := rig.store.RecordPaneTyped(context.Background(), "p1", earlier); err != nil {
						t.Fatal(err)
					}
					rig.client.paneTyping.mark("p1", earlier)
				}
				rig.verdicts(t, tc.results...)
				rig.send(tc.item)
				rig.assertTypedAt(t, earlier)
				rig.assertSendRows(t, 0)
			})
		}
	}
}

// devin may type part of a send it then rejects, and a rejection that names no
// harness proves nothing: both count as typed.
func TestRelayRejectionThatProvesNothingCountsAsTyped(t *testing.T) {
	stale := directivePaneRow()
	stale.staleScreen = "screen-digest"
	unsent := relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: "devin", Evidence: "presend:read_failed"}
	for name, tc := range map[string]struct {
		item    relayHeld
		results []relayInjectResult
	}{
		"devin, idle row":                    {item: idlePaneRow("one more question"), results: []relayInjectResult{rejected("devin")}},
		"devin, stale screen row":            {item: stale, results: []relayInjectResult{rejected("devin")}},
		"devin, retry after an unsent first": {item: directivePaneRow(), results: []relayInjectResult{unsent, rejected("devin")}},
		"unnamed harness":                    {item: idlePaneRow("one more question"), results: []relayInjectResult{rejected("")}},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newPaneTypingRig(t)
			rig.verdicts(t, tc.results...)
			rig.send(tc.item)
			rig.assertTypedAt(t, paneTypingStart)
			rig.assertSendRows(t, 0)
		})
	}
}

// Two deliveries to one pane end on their own: what one learns changes nothing
// the other left, in either order, also within one millisecond.
func TestRelayOverlappingDeliveriesKeepOnlyWhatMayHaveTyped(t *testing.T) {
	const stop = "node stopped while typing"
	texts := [2]string{"first question", "second question"}
	for _, gap := range []time.Duration{time.Second, 0} {
		for endsFirst := range texts {
			for _, stopped := range []int{-1, 0, 1} { // -1: both rejected
				name := "gap " + gap.String() + ", ends first " + texts[endsFirst] + ", stopped "
				if stopped < 0 {
					name += "neither"
				} else {
					name += texts[stopped]
				}
				t.Run(name, func(t *testing.T) {
					rig := newPaneTypingRig(t)
					var typing, end, done [2]chan struct{}
					for i := range texts {
						typing[i], end[i], done[i] = make(chan struct{}), make(chan struct{}), make(chan struct{})
					}
					rig.client.relayInjectVerdict = func(_ context.Context, _, text string, _ []string) relayInjectResult {
						i := 0
						if strings.Contains(text, texts[1]) {
							i = 1
						}
						close(typing[i])
						<-end[i]
						if i == stopped {
							panic(stop)
						}
						return rejected("claude")
					}
					rig.client.relayBusyManager()
					started := [2]time.Time{paneTypingStart, paneTypingStart.Add(gap)}
					for i := range texts {
						rig.set(started[i])
						go func() {
							defer close(done[i])
							defer func() {
								if got := recover(); got != nil && got != stop {
									panic(got)
								}
							}()
							rig.send(idlePaneRow(texts[i]))
						}()
						<-typing[i]
					}
					for _, i := range []int{endsFirst, 1 - endsFirst} {
						close(end[i])
						<-done[i]
					}
					if stopped < 0 {
						rig.assertTypedAt(t, time.Time{})
						rig.assertSendRows(t, 0)
						return
					}
					rig.assertTypedAt(t, started[stopped])
					rig.assertSendRows(t, 1)
				})
			}
		}
	}
}

func TestRelayGoesOnWhenTheStoreRefusesTheRowBeforeTyping(t *testing.T) {
	logs := captureRelayLog(t)
	rig := newPaneTypingRig(t)
	rig.refuse(t, "INSERT ON pane_typing_sends")
	rig.verdicts(t, relayInjectResult{Outcome: relayInjectDelivered})
	rig.send(idlePaneRow("one more question"))
	rig.assertTypedAt(t, paneTypingStart)
	if !strings.Contains(logs.String(), "pane send not recorded") {
		t.Fatalf("the refused row was not logged: %q", logs.String())
	}
}

func TestRelayKeepsTheRowWhenTheStoreRefusesTheRecordAfterTyping(t *testing.T) {
	logs := captureRelayLog(t)
	rig := newPaneTypingRig(t)
	rig.refuse(t, "INSERT ON pane_typed")
	rig.verdicts(t, relayInjectResult{Outcome: relayInjectDelivered})
	rig.send(idlePaneRow("one more question"))
	rig.assertSendRows(t, 1)
	rig.assertTypedAt(t, paneTypingStart)
	if !strings.Contains(logs.String(), "typed pane not recorded") {
		t.Fatalf("the refused record was not logged: %q", logs.String())
	}
}

// A row the store will not delete is logged and keeps holding the pane.
func TestRelayLogsASendRowTheStoreWillNotDelete(t *testing.T) {
	logs := captureRelayLog(t)
	rig := newPaneTypingRig(t)
	rig.refuse(t, "DELETE ON pane_typing_sends")
	rig.verdicts(t, rejected("claude"))
	rig.send(idlePaneRow("one more question"))
	rig.assertSendRows(t, 1)
	rig.assertTypedAt(t, paneTypingStart)
	if !strings.Contains(logs.String(), "ended pane send not removed") {
		t.Fatalf("the refused delete was not logged: %q", logs.String())
	}
}
