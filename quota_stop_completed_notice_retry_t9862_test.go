package panewire

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

// Acceptance 1 (hk 9862): a handover row whose lane record is already on disk
// from an earlier pass, with the row still action_recorded=0, finds that record
// on a later pass, hands it to the relay once, and retires the row as
// author_completed. Fails on b2ec10e8, where the later pass stamps another
// CreatedAt and ensureLaneEmitRecord answers errEmitDuplicateOutboxKey.
func TestQuotaStopCompletedAuthorRetryFindsEarlierRecord_t9862(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed-retry", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-retry"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)

	// The earlier pass wrote the record stamped with the row's created time and
	// stopped before retiring the row; the relay saw nothing.
	text := completedAuthorNoticeText(job, pool, pane, reset)
	if err := stallLaneEvent(r.root, nil, owner, "quota-stop-completed:"+id, "blocked", text, pane, time.UnixMilli(r.now.UnixMilli()).UTC(), nil); err != nil {
		t.Fatal(err)
	}

	r.q.tick(context.Background(), r.now.Add(5*time.Minute), false)
	checkCompletedAuthorNotice(t, r, id, job, pool, pane, reset)
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("row after retry: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
}

// Acceptance 2 (hk 9862): the same retry after a manager restart on the same
// store and root leaves one record, relays once, and retires the row.
func TestQuotaStopCompletedAuthorRetryFindsEarlierRecordAfterRestart_t9862(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed-restart", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-restart"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)

	text := completedAuthorNoticeText(job, pool, pane, reset)
	if err := stallLaneEvent(r.root, nil, owner, "quota-stop-completed:"+id, "blocked", text, pane, time.UnixMilli(r.now.UnixMilli()).UTC(), nil); err != nil {
		t.Fatal(err)
	}

	restarted, err := newQuotaStopManager(r.store, r.root, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	restarted.hk = r.q.hk
	restarted.enqueue = func(e hubScannedRelayEvent) bool {
		r.relayed = append(r.relayed, e)
		return true
	}
	restarted.tick(context.Background(), r.now.Add(5*time.Minute), false)
	checkCompletedAuthorNotice(t, r, id, job, pool, pane, reset)
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("row after restart retry: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
}

// Acceptance 3 (hk 9862): the lane record's created_at is the decision row's
// created time, not the pass's now.
func TestQuotaStopCompletedAuthorRecordUsesDecisionCreated_t9862(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed-created", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-created"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)

	r.q.tick(context.Background(), r.now.Add(5*time.Minute), false)
	records := laneEventRecords(t, r.root)
	if len(records) != 1 {
		t.Fatalf("lane records = %d, want 1: %+v", len(records), records)
	}
	want := time.UnixMilli(r.now.UnixMilli()).UTC().Format(time.RFC3339Nano)
	if records[0].CreatedAt != want {
		t.Fatalf("record created_at = %q, want the decision row's created %q", records[0].CreatedAt, want)
	}
}
