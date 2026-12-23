package panewire

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type parkDeskPriorityServer struct {
	mu         sync.Mutex
	priorities map[string]int
	reads      map[string]int
	fail       bool
	onRead     func(string)
	server     *httptest.Server
}

func newParkDeskPriorityServer(t *testing.T, priorities map[string]int) *parkDeskPriorityServer {
	t.Helper()
	p := &parkDeskPriorityServer{priorities: priorities, reads: map[string]int{}}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/v1/tasks/")
		p.mu.Lock()
		p.reads[id]++
		priority, known := p.priorities[id]
		fail, onRead := p.fail, p.onRead
		p.mu.Unlock()
		if onRead != nil {
			onRead(id)
		}
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !known {
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"id":%s,"state":"developing","priority":%d}`, id, priority)
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *parkDeskPriorityServer) client(t *testing.T) *handoffkeepRelayClient {
	t.Helper()
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: p.server.URL, Token: "park-desk-test"}, p.server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func (p *parkDeskPriorityServer) setFail(fail bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = fail
}

func (p *parkDeskPriorityServer) setOnRead(fn func(string)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onRead = fn
}

func (p *parkDeskPriorityServer) readCount(id string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reads[id]
}

func TestNeedsPersonParkDeskNoticeIsOnceAcrossRestartAndSuppressesOwner_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1})
	client := priorityServer.client(t)
	// The desk priority lookup must use the hub's configured client, not the
	// process-wide fleet credential path.
	t.Setenv("HANDOFFKEEP_URL", "http://127.0.0.1:1")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "unused")
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	h, _ := parkNoticeHub(t, path, client, &clock)
	request, job := parkRequest(1)
	request.Args = append(request.Args, "--owner-notify", "never")
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, job, "parent", clock)
	if err != nil {
		t.Fatal(err)
	}
	parked, err := h.parkSpawnTask(t.Context(), task, spawnParkBranchInUse, "checkout_refused:branch_in_use", []hubSpawnTried{{Host: "machine-a", Reason: "checkout_refused:branch_in_use"}}, h.spawnWakeSnapshot(), time.Time{})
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
	if priorityServer.readCount("466101") != 1 {
		t.Fatalf("configured hub client read task priority %d times, want 1", priorityServer.readCount("466101"))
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

func TestDeskNoticeCursorContinuesPastUnlistedSQLMatches_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), nil, &clock)
	for n := range spawnParkDeskNoticePage {
		request, job := parkRequest(n + 1)
		request.Args = append(request.Args, "--urgency", "normal")
		task, _, err := h.inbox.store.claimSpawn(t.Context(), request, job, "parent", clock)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := h.parkSpawnTask(t.Context(), task, "login_missing()", "", nil, h.spawnWakeSnapshot(), time.Time{}); err != nil || !ok {
			t.Fatalf("park false-positive row %d: ok=%v err=%v", n, ok, err)
		}
	}
	request, job := parkRequest(spawnParkDeskNoticePage + 1)
	request.Args = append(request.Args, "--urgency", "normal")
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, job, "parent", clock)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := h.parkSpawnTask(t.Context(), task, spawnParkBranchInUse, "", nil, h.spawnWakeSnapshot(), time.Time{}); err != nil || !ok {
		t.Fatalf("park needs-person row: ok=%v err=%v", ok, err)
	}
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, h)
	if got, err := h.inbox.store.list("operator-desk", false); err != nil || len(got) != 0 {
		t.Fatalf("false-positive page sent notices: %+v err=%v", got, err)
	}
	clock = clock.Add(spawnParkNoticePoll)
	checkParkNotices(t, h)
	got, err := h.inbox.store.list("operator-desk", false)
	if err != nil || len(got) != 1 || !strings.Contains(got[0].Event.Text, "request="+task.Request.RequestID) {
		t.Fatalf("cursor did not reach the needs-person row after false positives: %+v err=%v", got, err)
	}
}

func TestDeskNoticeBoundsPriorityOutagesAndResumesCursor_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1, "466102": 1, "466103": 1})
	priorityServer.setFail(true)
	client := priorityServer.client(t)
	t.Setenv("HANDOFFKEEP_URL", priorityServer.server.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "park-desk-test")
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	for n := 1; n <= 3; n++ {
		task := claimParkRequest(t, h, n, clock)
		if !parkNow(t, h, task, spawnParkBranchInUse) {
			t.Fatalf("park request %d refused", n)
		}
	}
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, h)
	if got := priorityServer.readCount("466101") + priorityServer.readCount("466102") + priorityServer.readCount("466103"); got != spawnParkNoticeOutages {
		t.Fatalf("priority reads on one sweep = %d, want cap %d", got, spawnParkNoticeOutages)
	}
	if h.parkDeskNoticeCursor.request == "" {
		t.Fatal("desk cursor reset after abandoning a page on systemic failures")
	}
	priorityServer.setFail(false)
	clock = clock.Add(spawnParkNoticePoll)
	checkParkNotices(t, h)
	clock = clock.Add(spawnParkNoticePoll)
	checkParkNotices(t, h)
	got, err := h.inbox.store.list("operator-desk", false)
	if err != nil || len(got) != 3 {
		t.Fatalf("desk notices after cursor resumed = %d, want 3; err=%v", len(got), err)
	}
}

func TestDeskNoticePriorityDeferralIsBounded_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1})
	priorityServer.setFail(true)
	client := priorityServer.client(t)
	t.Setenv("HANDOFFKEEP_URL", priorityServer.server.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "park-desk-test")
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	task := claimParkRequest(t, h, 1, clock)
	if !parkNow(t, h, task, spawnParkBranchInUse) {
		t.Fatal("park refused")
	}
	for attempt := 1; attempt <= spawnParkPriorityFailures; attempt++ {
		notifyType, skip, outage := h.parkDeskNoticeType(t.Context(), parkedTask(t, h, task.Request.RequestID))
		if attempt < spawnParkPriorityFailures && (!outage || skip) {
			t.Fatalf("failed priority read %d returned type=%q skip=%v outage=%v", attempt, notifyType, skip, outage)
		}
		if attempt == spawnParkPriorityFailures && (notifyType != "info" || skip || outage) {
			t.Fatalf("priority deferral did not fall back to info after %d failures: type=%q skip=%v outage=%v", attempt, notifyType, skip, outage)
		}
	}
}

func TestDeskNoticeRechecksExpiryAfterPriorityRead_t7320(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1, "466102": 1})
	client := priorityServer.client(t)
	t.Setenv("HANDOFFKEEP_URL", priorityServer.server.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "park-desk-test")
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	expiring := claimParkRequest(t, h, 1, clock)
	if !parkNow(t, h, expiring, spawnParkBranchInUse) {
		t.Fatal("park refused")
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE spawn_operations SET expires_ms=? WHERE request_id=?`, clock.Add(3*time.Minute).UnixMilli(), expiring.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	alreadyExpired := claimParkRequest(t, h, 2, clock)
	if !parkNow(t, h, alreadyExpired, spawnParkBranchInUse) {
		t.Fatal("second park refused")
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE spawn_operations SET expires_ms=? WHERE request_id=?`, clock.UnixMilli(), alreadyExpired.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	priorityServer.setOnRead(func(id string) {
		if id == "466101" {
			_, _ = h.inbox.store.db.Exec(`UPDATE spawn_operations SET expires_ms=? WHERE request_id=?`, clock.UnixMilli(), expiring.Request.RequestID)
		}
	})
	clock = clock.Add(2 * time.Minute)
	checkParkNotices(t, h)
	if got := priorityServer.readCount("466101"); got != 1 {
		t.Fatalf("expiry-race priority reads = %d, want one", got)
	}
	if got := priorityServer.readCount("466102"); got != 0 {
		t.Fatalf("already-expired row caused %d priority reads, want none", got)
	}
	items, err := h.inbox.store.list("operator-desk", false)
	if err != nil || len(items) != 0 {
		t.Fatalf("expired parked row sent desk notice: %+v err=%v", items, err)
	}
}
