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
	if key := relayEventOutboxKeyFor(relayEventWireForm(completed[0])); key.Reason != "" {
		t.Fatalf("completion keyed by reason %q", key.Reason)
	}
}
