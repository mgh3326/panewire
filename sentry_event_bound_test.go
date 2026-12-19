package panewire

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

// boundHubEvents reads what the fake transport received, split into error
// events and transactions.
func boundHubEvents(transport *spawnSentryTransport) (errs []*sentry.Event, transactions int) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	for _, event := range transport.events {
		if event.Type == "transaction" {
			transactions++
			continue
		}
		errs = append(errs, event)
	}
	return errs, transactions
}

// Fifty identical relay drops for distinct jobs inside one minute send one
// error event; the next one after the window carries held_back=49. A
// transaction is delivered while the events are held.
func TestSentryEventBoundHubPerKeyAndTransactions(t *testing.T) {
	hub, _, _ := acceptObserveHub(t)
	clock := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	hub.now = func() time.Time { return clock }
	transport := &spawnSentryTransport{}
	client, err := hub.newSpawnSentryClient("https://public@example.invalid/1", transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	hub.spawnSentry = client

	drop := func(i int) {
		hub.observeRelayDropped("host-a", relayDroppedPayload{JobID: fmt.Sprintf("lane-event-worker-a-e%d", i), Pane: "w1:p1", Lane: "worker-a", OriginalEventID: int64(i + 1), Reason: relayDroppedWorkingExpired, Harness: "cmd"})
	}
	for i := range 50 {
		drop(i)
	}
	errs, _ := boundHubEvents(transport)
	if len(errs) != 1 {
		t.Fatalf("error events=%d after 50 identical drops in one minute, want 1", len(errs))
	}
	if _, ok := errs[0].Tags["held_back"]; ok {
		t.Fatalf("first event carries held_back: %v", errs[0].Tags)
	}

	// A transaction is not part of the bound: it is delivered while events are held.
	ctx := sentry.SetHubOnContext(context.Background(), sentry.NewHub(client, sentry.NewScope()))
	trace := sentry.StartTransaction(ctx, "runtug.spawn", sentry.WithSpanSampled(sentry.SampledTrue))
	trace.Finish()
	if _, transactions := boundHubEvents(transport); transactions != 1 {
		t.Fatalf("transactions=%d while events were held, want 1", transactions)
	}

	clock = clock.Add(sentrybound.Window)
	drop(50)
	errs, _ = boundHubEvents(transport)
	if len(errs) != 2 {
		t.Fatalf("error events=%d after the window, want 2", len(errs))
	}
	if got := errs[1].Tags["held_back"]; got != "49" {
		t.Fatalf("held_back=%q, want 49 (tags=%v)", got, errs[1].Tags)
	}
}

// The hub logs the bound once, when it builds its spawn client.
func TestSentryEventBoundHubLogsOnce(t *testing.T) {
	var logs bytes.Buffer
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": "op", "host-a": "node-token"},
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	t.Setenv(crashReportDSNEnv, "https://public@example.invalid/1")

	first := hub.spawnSentryClient()
	second := hub.spawnSentryClient()
	if first == nil || second != first {
		t.Fatalf("spawn client built twice or missing: first=%p second=%p", first, second)
	}
	t.Cleanup(first.Close)
	var lines []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "sentry event bound") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 {
		t.Fatalf("bound lines=%d, want 1; logs=%q", len(lines), logs.String())
	}
	if !strings.Contains(lines[0], "first=always") || !strings.Contains(lines[0], "per_key=1") || !strings.Contains(lines[0], "window=10m") {
		t.Fatalf("bound line=%q", lines[0])
	}
}

// A client with no DSN sends nothing, so the hub does not claim a bound for it.
func TestSentryEventBoundHubNoLogWithoutDSN(t *testing.T) {
	var logs bytes.Buffer
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": "op", "host-a": "node-token"},
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	t.Setenv(crashReportDSNEnv, "")
	t.Setenv("SENTRY_DSN", "")

	if client := hub.spawnSentryClient(); client != nil {
		t.Cleanup(client.Close)
	}
	if strings.Contains(logs.String(), "sentry event bound") {
		t.Fatalf("bound line logged without a DSN: %q", logs.String())
	}
}
