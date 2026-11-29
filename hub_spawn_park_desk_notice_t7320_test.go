package panewire

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNeedsPersonParkDeskNoticeIsOnceAcrossRestartAndSuppressesOwner_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	newParkNoticePriority(t, map[string]int{"466101": 1})
	_, client, stop := newFakeHandoffkeep(t)
	t.Cleanup(stop)
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	h, _ := parkNoticeHub(t, path, client, &clock)
	request, job := parkRequest(1)
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, job, "parent", clock)
	if err != nil {
		t.Fatal(err)
	}
	parked, err := h.parkSpawnTask(t.Context(), task, spawnParkBranchInUse, "checkout_refused:branch_in_use", []hubSpawnTried{{Host: "machine-a", Reason: "checkout_refused:branch_in_use"}}, h.spawnWakeSnapshot())
	if err != nil || !parked {
		t.Fatal("needs-person park was refused")
	}
	checkParkNotices(t, h)
	if got, err := h.inbox.store.list("operator-desk", false); err != nil || len(got) != 0 {
		t.Fatalf("desk inbox before delay = %+v, err=%v", got, err)
	}
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, h)
	deskItems, err := h.inbox.store.list("operator-desk", false)
	if err != nil || len(deskItems) != 1 {
		t.Fatalf("operator desk has %d notices, want one; err=%v items=%+v", len(deskItems), err, deskItems)
	}
	for _, want := range []string{
		"SPAWN_NEEDS_PERSON " + task.Job,
		"task=466101",
		"host=machine-a",
		"reason=" + spawnParkBranchInUse,
		"since=" + clock.Add(-2*time.Minute).Format(time.RFC3339),
		"clears=" + "holding_worktree_ends_or_person_unparks",
		"owner=parent",
		"request=" + task.Request.RequestID,
	} {
		if !strings.Contains(deskItems[0].Event.Text, want) {
			t.Fatalf("desk line omits %q: %q", want, deskItems[0].Event.Text)
		}
	}
	if got := deskItems[0].Event.NotifyType; got != "blocked" {
		t.Fatalf("urgent desk notify type = %q, want blocked", got)
	}
	if got := parkedTask(t, h, task.Request.RequestID).ParkDeskNoticeReason; got != spawnParkBranchInUse {
		t.Fatalf("durable desk marker = %q, want %q", got, spawnParkBranchInUse)
	}
	normalTask := parkedTask(t, h, task.Request.RequestID)
	normalTask.Request.Args = append(normalTask.Request.Args, "--urgency", "normal")
	if got, _, _ := h.parkDeskNoticeType(t.Context(), normalTask); got != "info" {
		t.Fatalf("non-urgent desk notify type = %q, want info", got)
	}

	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	second, _ := parkNoticeHub(t, path, client, &clock)
	checkParkNotices(t, second)
	deskItems, err = second.inbox.store.list("operator-desk", false)
	if err != nil || len(deskItems) != 1 {
		t.Fatalf("restart changed desk notice count to %d; err=%v", len(deskItems), err)
	}
	clock = clock.Add(31 * time.Minute)
	checkParkNotices(t, second)
	ownerItems, err := second.inbox.store.list("parent", false)
	if err != nil || len(ownerItems) != 0 {
		t.Fatalf("needs-person park sent an owner SPAWN_PARKED notice: %+v err=%v", ownerItems, err)
	}
	if _, err := second.inbox.store.db.Exec(`UPDATE spawn_operations SET park_reason='',park_reason_since_ms=0 WHERE request_id=?`, task.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, second)
	deskItems, err = second.inbox.store.list("operator-desk", false)
	if err != nil || len(deskItems) != 1 {
		t.Fatalf("clearing the park changed desk notice count: %d err=%v", len(deskItems), err)
	}
}

func TestCapacityParkDoesNotSendNeedsPersonDeskNotice_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	_, client, stop := newFakeHandoffkeep(t)
	t.Cleanup(stop)
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	task := claimParkRequest(t, h, 1, clock)
	if !parkNow(t, h, task, spawnParkQuota) {
		t.Fatal("capacity park was refused")
	}
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, h)
	if got, err := h.inbox.store.list("operator-desk", false); err != nil || len(got) != 0 {
		t.Fatalf("capacity park sent a needs-person desk notice: %+v err=%v", got, err)
	}
}

func TestEndUnstartedAttemptKeepsSameParkReasonSince_t7320(t *testing.T) {
	h := asyncSpawnHub(t)
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	task := liveOp(t, h, 7320, "job-same-park", "auto", now)
	reason, nextCheck := spawnBackoffPark(now.Add(time.Minute))
	reasonSince := now.Add(-3 * time.Minute)
	parkSince := now.Add(-5 * time.Minute)
	if _, err := h.inbox.store.db.Exec(`UPDATE spawn_operations SET status='retryable',park_reason=?,next_check_ms=?,park_since_ms=?,park_reason_since_ms=? WHERE request_id=?`, reason, nextCheck, parkSince.UnixMilli(), reasonSince.UnixMilli(), task.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	task, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := h.inbox.store.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := h.inbox.store.endUnstartedAttempt(t.Context(), tx, task, hubSpawnOutcome{RC: 124, Stage: "claim", Reason: "deadline_not_started", Host: "machine-a", Retryable: true, NodeResult: true}, now)
	if err != nil || !changed {
		t.Fatalf("expiry handover changed=%v err=%v", changed, err)
	}
	got, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ParkReason != reason || !got.ParkReasonSince.Equal(reasonSince) {
		t.Fatalf("same-reason expiry changed park to %q since %s; want %q since %s", got.ParkReason, got.ParkReasonSince, reason, reasonSince)
	}
}

func TestParkDeskNoticeDelayIsPlacementConfig_t7320(t *testing.T) {
	policy, err := ParsePlacementPolicy([]byte(`{"local_machine":"mac-work","max_active_jobs":5,"spawn_park_desk_notice_seconds":240}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := policy.spawnParkDeskNotice(); got != 4*time.Minute {
		t.Fatalf("configured desk notice delay = %s, want 4m", got)
	}
	if got := (PlacementPolicy{}).spawnParkDeskNotice(); got != 2*time.Minute {
		t.Fatalf("default desk notice delay = %s, want 2m", got)
	}
}
