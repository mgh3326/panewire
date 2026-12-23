package panewire

import (
	"context"
	"testing"
	"time"
)

// The node's consult report rule reads the newest prompt or relayed order to a
// pane from both delivery journals (hk 10040). Without them it answers an
// error, never "nothing was delivered".
func TestPaneDeliveredLastReadsBothJournals(t *testing.T) {
	ctx := context.Background()
	client := &HubClient{}
	// The node's sweeper carries the reader; without it the rule completes
	// nothing.
	if client.nodeTaskPaneSweeper().PaneDelivered == nil {
		t.Fatal("the node sweeper reads no delivery journal")
	}
	if _, _, err := client.paneDeliveredLast(ctx, "p1"); err == nil {
		t.Fatal("no journals read as an answer")
	}
	store := NewMemoryStore(t)
	client.outbox = store
	if _, ok, err := client.paneDeliveredLast(ctx, "p1"); err != nil || ok {
		t.Fatalf("empty journals: ok=%t err=%v", ok, err)
	}
	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	assertLast := func(want time.Time) {
		t.Helper()
		got, ok, err := client.paneDeliveredLast(ctx, "p1")
		if err != nil || !ok || got.UnixMilli() != want.UnixMilli() {
			t.Fatalf("last delivery = %v ok=%t err=%v, want %v", got, ok, err, want)
		}
	}
	if err := store.RecordRelayDelivered(ctx, "lane-a", 1, "p1", "sha-a", base); err != nil {
		t.Fatal(err)
	}
	assertLast(base)
	prompt := base.Add(time.Hour).UnixMilli()
	if _, err := store.InsertDelivery(ctx, Delivery{DeliveryID: "d1", RequestedAtMS: prompt, CompletedAtMS: prompt, ResolvedPaneID: "p1", SubmissionResult: "submitted"}, ""); err != nil {
		t.Fatal(err)
	}
	assertLast(base.Add(time.Hour))
	// A later relay to another pane changes nothing here.
	if err := store.RecordRelayDelivered(ctx, "lane-b", 2, "p2", "sha-b", base.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	assertLast(base.Add(time.Hour))
}

// A relay is journaled only once its submission is over. While it is being
// typed the node already answers that the pane was delivered to, and a delivery
// with no journal row of its own is still remembered.
func TestPaneDeliveredLastSeesARelayBeforeItIsJournaled(t *testing.T) {
	ctx := context.Background()
	client := &HubClient{}
	client.outbox = NewMemoryStore(t)
	started := time.Now().Add(-time.Second)
	var during time.Time
	var seen bool
	client.relayInject = func(ctx context.Context, pane, _ string) bool {
		var err error
		if during, seen, err = client.paneDeliveredLast(ctx, pane); err != nil {
			t.Error(err)
		}
		return true
	}
	client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	if !seen || during.Before(started) {
		t.Fatalf("while typing: %v ok=%t", during, seen)
	}
	if at, ok, err := client.paneDeliveredLast(ctx, "p1"); err != nil || !ok || at.Before(started) {
		t.Fatalf("after typing: %v ok=%t err=%v", at, ok, err)
	}
	if _, ok, err := client.paneDeliveredLast(ctx, "p2"); err != nil || ok {
		t.Fatalf("another pane: ok=%t err=%v", ok, err)
	}
}

// A prompt counts from the time its send ended, proven or not, an ambiguous
// failure included; one still being sent counts as now, for a bounded time. One
// refused before it was sent does not count.
func TestPaneDeliveredLastCountsAPromptWithoutProof(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	now := base.Add(30 * time.Minute)
	client := &HubClient{now: func() time.Time { return now }}
	client.outbox = store
	insert := func(pane string, at, completed time.Time, acceptance, result string) {
		t.Helper()
		d := Delivery{DeliveryID: pane, ResolvedPaneID: pane, RequestedAtMS: at.UnixMilli(), HerdrAcceptance: acceptance, SubmissionResult: result}
		if !completed.IsZero() {
			d.CompletedAtMS = completed.UnixMilli()
		}
		if _, err := store.InsertDelivery(ctx, d, ""); err != nil {
			t.Fatal(err)
		}
	}
	assertLast := func(pane string, want time.Time) {
		t.Helper()
		got, ok, err := client.paneDeliveredLast(ctx, pane)
		if err != nil || !ok || got.UnixMilli() != want.UnixMilli() {
			t.Fatalf("%s: %v ok=%t err=%v, want %v", pane, got, ok, err, want)
		}
	}
	insert("refused", base, base, "", "")
	if _, ok, err := client.paneDeliveredLast(ctx, "refused"); err != nil || ok {
		t.Fatalf("a refused prompt: ok=%t err=%v", ok, err)
	}
	ended := base.Add(20 * time.Minute)
	insert("unproven", base, ended, "accepted", "unproven")
	assertLast("unproven", ended)
	insert("residue", base, ended, "accepted", "composer_residue")
	assertLast("residue", ended)
	insert("reply-lost", base, ended, "rejected", "")
	assertLast("reply-lost", ended)
	insert("sending", base, time.Time{}, "", "")
	assertLast("sending", now)
	now = base.Add(48 * time.Hour)
	assertLast("sending", base.Add(time.Hour))
}

// An unproven relay has no delivery row. That it may have been typed outlives a
// restart of the node.
func TestPaneDeliveredLastRemembersAnUnprovenRelayAcrossARestart(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(t)
	client := &HubClient{}
	client.outbox = store
	client.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "unproven"}
	}
	started := time.Now().Add(-time.Second)
	client.relayBusyManager().deliver(ctx, []relayHeld{{Pane: "p1", JobID: "consult-1", Text: "one more question"}}, false)
	restarted := &HubClient{}
	restarted.outbox = store
	if at, ok, err := restarted.paneDeliveredLast(ctx, "p1"); err != nil || !ok || at.Before(started) {
		t.Fatalf("after a restart: %v ok=%t err=%v", at, ok, err)
	}
}

// A node completion that stopped between job.completed and the emit is still
// announced: the scan relays that event once, to the owner lane, and the
// fields that name the node as completer put nothing on the wire.
func TestNodeConsultCompletionWithoutAFlatRecordIsRelayedOnce(t *testing.T) {
	inbox := t.TempDir()
	envelope := `{"created_at":"` + t2734SettledAt() + `","job_id":"consult-1","kind":"job.completed","payload":{"completed_by":"node","document":"reports/consult-1/sha256/ab.md","label":"consult-1","owner_lane":"owner-lane","pane_id":"w1:p1","parent_lane":"parent-lane","question":"","reason":"consult_report_idle","report":"/inbox/jobs/consult-1/report.md","report_sha256":"ab"},"seq":5}`
	r20t7WriteEvent(t, inbox, "consult-1", "00005-job.completed.json", envelope)
	completed := t2734Completions(t, inbox)
	if len(completed) != 1 || completed[0].OwnerLane != "owner-lane" {
		t.Fatalf("relayed completions = %+v", completed)
	}
	if completed[0].ReportPath != "reports/consult-1/sha256/ab.md" {
		t.Fatalf("notice names %q, not the hk document", completed[0].ReportPath)
	}
	if key := relayEventOutboxKeyFor(relayEventWireForm(completed[0])); key.Reason != "" {
		t.Fatalf("completion keyed by reason %q", key.Reason)
	}
}
