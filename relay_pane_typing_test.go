package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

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

func TestRelayPaneTypedBeforeTypingSurvivesAStopBeforeTheAfterRow(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	started := time.Date(2026, 3, 1, 12, 0, 0, 123000000, time.UTC)
	client := &HubClient{now: func() time.Time { return started }}
	client.outbox = store
	const stop = "stop before the after-typing row"
	client.relayInject = func(context.Context, string, string) bool {
		panic(stop)
	}
	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	}()
	if got := <-recovered; got != stop {
		t.Fatalf("relay stop = %v, want %q", got, stop)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(store.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	at, ok, err := reopened.PaneTypedLastAt(ctx, "p1")
	if err != nil || !ok || !at.Equal(started) {
		t.Fatalf("reopened pane_typed = %v ok=%t err=%v, want %v", at, ok, err, started)
	}
	restarted := &HubClient{}
	restarted.outbox = reopened
	delivered, ok, err := restarted.paneDeliveredLast(ctx, "p1")
	if err != nil || !ok || delivered.Before(at) {
		t.Fatalf("reopened delivery = %v ok=%t err=%v, want the typed time %v", delivered, ok, err, at)
	}
}

func TestRelayGoesOnWhenTheTypedPaneRecordFailsBeforeTyping(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	store := NewMemoryStore(t)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{}
	client.outbox = store
	injected := false
	client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		injected = true
		return relayInjectResult{Outcome: relayInjectRetryable, Evidence: "try again"}
	}
	client.relayBusyManager().deliver(context.Background(), []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	if !injected {
		t.Fatal("the relay stopped when the typed-pane record failed")
	}
	if !strings.Contains(logs.String(), "typed pane not recorded") {
		t.Fatalf("the failed record was not logged: %q", logs.String())
	}
}

func TestRelayRetryableInjectRetractsThePreTypeMark(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	started := time.Date(2026, 3, 1, 12, 0, 0, 123000000, time.UTC)
	client := &HubClient{now: func() time.Time { return started }}
	client.outbox = store
	client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectRetryable, Harness: "claude", Evidence: "prompt_failed"}
	}
	client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	if at, ok, err := store.PaneTypedLastAt(ctx, "p1"); err != nil || ok {
		t.Fatalf("stored typed mark = %v ok=%t err=%v, want none after a rejected send", at, ok, err)
	}
	if at, ok, err := client.paneDeliveredLast(ctx, "p1"); err != nil || ok {
		t.Fatalf("delivery evidence = %v ok=%t err=%v, want none after a rejected send", at, ok, err)
	}
}

func TestRelayRetryableImmediateAttemptsRetractThePreTypeMark(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	started := time.Date(2026, 3, 1, 12, 0, 0, 123000000, time.UTC)
	client := &HubClient{now: func() time.Time { return started }}
	client.outbox = store
	attempts := 0
	client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		attempts++
		return relayInjectResult{Outcome: relayInjectRetryable, Harness: "claude", Evidence: "prompt_failed"}
	}
	client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", Lane: "owner", JobID: "consult-1", EventID: 1, Text: "one more question", DeliverPolicy: relayDeliverDirective, HeldSince: started}}, false)
	if attempts != 2 {
		t.Fatalf("attempts = %d, want the immediate send and its one retry", attempts)
	}
	if at, ok, err := store.PaneTypedLastAt(ctx, "p1"); err != nil || ok {
		t.Fatalf("stored typed mark = %v ok=%t err=%v, want none after two rejected sends", at, ok, err)
	}
	if at, ok, err := client.paneDeliveredLast(ctx, "p1"); err != nil || ok {
		t.Fatalf("delivery evidence = %v ok=%t err=%v, want none after two rejected sends", at, ok, err)
	}
}

func TestRelayRetryableInjectRestoresAnEarlierTypedPaneMark(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	started := time.Date(2026, 3, 1, 12, 0, 0, 123000000, time.UTC)
	earlier := started.Add(-time.Hour)
	if err := store.RecordPaneTyped(ctx, "p1", earlier); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{now: func() time.Time { return started }}
	client.outbox = store
	client.paneTyping.mark("p1", earlier)
	client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectRetryable, Harness: "claude", Evidence: "prompt_failed"}
	}
	client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	if at, ok, err := store.PaneTypedLastAt(ctx, "p1"); err != nil || !ok || at.UnixMilli() != earlier.UnixMilli() {
		t.Fatalf("stored typed mark = %v ok=%t err=%v, want the earlier mark %v", at, ok, err, earlier)
	}
	if at, ok, err := client.paneDeliveredLast(ctx, "p1"); err != nil || !ok || at.UnixMilli() != earlier.UnixMilli() {
		t.Fatalf("delivery evidence = %v ok=%t err=%v, want the earlier mark %v", at, ok, err, earlier)
	}
}
