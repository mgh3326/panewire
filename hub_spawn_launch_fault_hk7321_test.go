package panewire

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/panewire/internal/parkreason"
)

func launchFaultTask(t *testing.T, h *HubServer, id int, pinned string) hubSpawnTask {
	return launchFaultTaskWithJob(t, h, id, pinned, fmt.Sprintf("launch-fault-%d", id))
}

func launchFaultTaskWithJob(t *testing.T, h *HubServer, id int, pinned, job string) hubSpawnTask {
	t.Helper()
	request := durableSpawnRequest()
	request.RequestID = t14RequestID(732100 + id)
	request.Args = append([]string(nil), request.Args...)
	for i, arg := range request.Args {
		if arg == "--task" {
			request.Args[i+1] = fmt.Sprint(732100 + id)
		}
	}
	if pinned != "" {
		for i, arg := range request.Args {
			if arg == "--host" {
				request.Args[i+1] = pinned
			}
		}
		request.Args = append(request.Args, "--containment", "hk:1")
	}
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, job, "parent", h.now())
	if err != nil {
		t.Fatal(err)
	}
	nodeArgs := append([]string(nil), request.Args...)
	for i, arg := range nodeArgs {
		if arg == "-m" {
			nodeArgs[i+1] = "sonnet"
		}
	}
	node := hubSpawnRequest{RequestID: t14RequestID(732200 + id), Machine: "machine-a", CWDKey: "project", Args: nodeArgs, WaitSeconds: 600}
	task, err = h.inbox.store.bindSpawn(t.Context(), request.RequestID, task.Attempt, node, h.now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	return sentSpawnFixture(t, h.inbox.store, task)
}

func shellStartFaultResult() hubSpawnResult {
	return hubSpawnResult{RC: 70, Error: "spawn_failed", Stage: "launch", Retryable: true, StdoutTail: "stderr: SHELL_START_FAULT: shell prompt is waiting\nFix: make the shell start without prompts"}
}

func TestUnpinnedLaunchFaultKeepsCurrentOutcome_hk7321(t *testing.T) {
	for i, tc := range []struct {
		name       string
		retryable  bool
		wantStatus string
	}{{"cleanup proved", true, "retryable"}, {"cleanup unconfirmed", false, "failed"}} {
		t.Run(tc.name, func(t *testing.T) {
			h := asyncSpawnHub(t)
			task := launchFaultTask(t, h, i+1, "")
			transport := directSpawnTransport{h: h, task: task}
			completed := h.now()
			result := shellStartFaultResult()
			result.Retryable = tc.retryable
			result.RequestID, result.CompletedAt = task.Node.RequestID, &completed
			reply, err := transport.settleNodeResult(t.Context(), *task.Node, result, false)
			if err != nil || reply.NextHost {
				t.Fatalf("settleNodeResult = %+v, %v; want current-host outcome", reply, err)
			}
			saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
			if err != nil || saved.Status != tc.wantStatus {
				t.Fatalf("spawn status=%q err=%v, want %q", saved.Status, err, tc.wantStatus)
			}
		})
	}
}

func TestPinnedLaunchFaultParksUntilRequestLimit_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 2, "machine-a")
	transport := directSpawnTransport{h: h, task: task}
	completed := h.now()
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt = task.Node.RequestID, &completed
	reply, err := transport.settleNodeResult(t.Context(), *task.Node, result, false)
	if err != nil || !reply.NextHost {
		t.Fatalf("settleNodeResult = %+v, %v; want the pinned request parked", reply, err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	want := parkreason.LaunchFaultCode("shell_start_fault")
	if saved.Status != "accepted" || saved.Node != nil || saved.ParkReason != want || !saved.NextCheck.Equal(saved.Expires) {
		t.Fatalf("pinned launch fault = status %q park %q next %s expiry %s node %+v; want parked %q until expiry", saved.Status, saved.ParkReason, saved.NextCheck, saved.Expires, saved.Node, want)
	}
	if got := spawnParkClass(saved, h.now()); got != string(parkreason.NeedsPerson) {
		t.Fatalf("park class=%q, want %q", got, parkreason.NeedsPerson)
	}
	h.flushSpawnNotifications(t.Context())
	if items := t4270Items(t, h, "parent"); len(items) != 0 {
		t.Fatalf("requester heard a launch failure before its limit: %+v", items)
	}
}

func TestPinnedLateLaunchFaultParksUntilRequestLimit_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 9, "machine-a")
	task.Deadline = h.now().Add(-time.Second)
	transport := directSpawnTransport{h: h, task: task}
	completed := h.now()
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt = task.Node.RequestID, &completed
	reply, err := transport.settleNodeResult(t.Context(), *task.Node, result, true)
	if err != nil || !reply.NextHost {
		t.Fatalf("late settleNodeResult = %+v, %v; want pinned request parked", reply, err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Node != nil || saved.ParkReason != parkreason.LaunchFaultCode("shell_start_fault") || !saved.NextCheck.Equal(saved.Expires) || saved.ClaimedHost != "machine-a" || saved.ClaimResult == nil || saved.ClaimResult.Reason == "" {
		t.Fatalf("late pinned launch fault = task %+v err=%v; want parked through request expiry", saved, err)
	}
	h.flushSpawnNotifications(t.Context())
	if items := t4270Items(t, h, "parent"); len(items) != 0 {
		t.Fatalf("requester heard a launch failure before request expiry: %+v", items)
	}
}

func TestLaunchFaultNoticeRetriesPersistenceFailure_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", defaultLaunchFaultLane)
	task := launchFaultTask(t, h, 10, "")
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `CREATE TRIGGER fail_launch_fault BEFORE INSERT ON lane_inbox WHEN NEW.payload LIKE '%HOST_LAUNCH_FAULT%' BEGIN SELECT RAISE(ABORT, 'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	h.emitLaunchFault(t.Context(), task, *task.Node, shellStartFaultResult())
	if items := t4270Items(t, h, defaultLaunchFaultLane); len(items) != 0 {
		t.Fatalf("fault event persisted through injected store failure: %+v", items)
	}
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `DROP TRIGGER fail_launch_fault`); err != nil {
		t.Fatal(err)
	}
	second := launchFaultTask(t, h, 12, "")
	h.emitLaunchFault(t.Context(), second, *second.Node, shellStartFaultResult())
	items := t4270Items(t, h, defaultLaunchFaultLane)
	if len(items) != 1 || items[0].Event.EventID == "" || !strings.Contains(items[0].Event.Text, "request="+task.Request.RequestID) {
		t.Fatalf("fault event was not retried with its first episode identity after relay recovery: %+v", items)
	}
}

func TestLaunchFaultEpisodeIdentitySurvivesHubRestart_hk7321(t *testing.T) {
	_, client, stop := newFakeHandoffkeep(t)
	defer stop()
	storePath := filepath.Join(t.TempDir(), "inbox.sqlite3")
	newHub := func() *HubServer {
		h, err := NewHubServer(HubServerConfig{
			Tokens:          map[string]string{"operator": t14OperatorToken, "machine-a": "node-token", "machine-b": "desk-token"},
			InboxStorePath:  storePath,
			ReportRelayPath: r20LanesFile(t, `{"lanes":{"panewire-design":{"machine":"machine-b","pane":"w1:p1"}}}`),
			Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
			LaunchFaultLane: defaultLaunchFaultLane,
			handoffkeep:     client,
		})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	firstHub := newHub()
	first := launchFaultTask(t, firstHub, 13, "")
	firstHub.emitLaunchFault(t.Context(), first, *first.Node, shellStartFaultResult())
	items := t4270Items(t, firstHub, defaultLaunchFaultLane)
	if len(items) != 1 {
		t.Fatalf("first host fault event = %+v", items)
	}
	eventID := items[0].Event.EventID
	if err := firstHub.Close(); err != nil {
		t.Fatal(err)
	}
	secondHub := newHub()
	t.Cleanup(func() { _ = secondHub.Close() })
	second := launchFaultTask(t, secondHub, 14, "")
	secondHub.emitLaunchFault(t.Context(), second, *second.Node, shellStartFaultResult())
	items = t4270Items(t, secondHub, defaultLaunchFaultLane)
	if len(items) != 1 || items[0].Event.EventID != eventID {
		t.Fatalf("host episode changed or duplicated across hub restart: first=%s rows=%+v", eventID, items)
	}
}

func TestLaunchFaultOnClaimedHostStaysPinned_hk7321(t *testing.T) {
	h := asyncSpawnHub(t)
	task := launchFaultTask(t, h, 3, "")
	task.ClaimedHost = "machine-a"
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET claimed_host=? WHERE request_id=?`, task.ClaimedHost, task.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	transport := directSpawnTransport{h: h, task: task}
	moved, err := transport.nextHostAfterRefusal(t.Context(), *task.Node, shellStartFaultResult())
	if err != nil || !moved {
		t.Fatalf("launch fault on claimed host was not parked: moved=%v err=%v", moved, err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Node != nil || saved.ClaimedHost != "machine-a" || saved.ParkReason != parkreason.LaunchFaultCode("shell_start_fault") {
		t.Fatalf("claimed host was not retained under launch_fault: task=%+v err=%v", saved, err)
	}
}

func TestLaunchFaultParkUntilIsCappedByExpiry_hk7321(t *testing.T) {
	h := asyncSpawnHub(t)
	task := launchFaultTask(t, h, 4, "machine-a")
	clock := h.now()
	h.now = func() time.Time { return clock }
	transport := directSpawnTransport{h: h, task: task}
	if _, err := transport.nextHostAfterRefusal(t.Context(), *task.Node, shellStartFaultResult()); err != nil {
		t.Fatal(err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || !saved.NextCheck.Equal(saved.Expires) {
		t.Fatalf("park next check=%s expiry=%s err=%v", saved.NextCheck, saved.Expires, err)
	}
}

func TestLaunchFaultEventIsOnePerHostReasonEpisode_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", defaultLaunchFaultLane)
	first := launchFaultTask(t, h, 5, "")
	second := launchFaultTask(t, h, 6, "")
	completed := h.now()
	result := shellStartFaultResult()
	result.StdoutTail += "\nquestion prompt\n› waiting"
	result.CompletedAt = &completed
	for _, task := range []hubSpawnTask{first, second} {
		transport := directSpawnTransport{h: h, task: task}
		if _, err := transport.settleNodeResult(t.Context(), *task.Node, result, false); err != nil {
			t.Fatal(err)
		}
	}
	items := t4270Items(t, h, defaultLaunchFaultLane)
	if len(items) != 1 || items[0].Kind != "lane.event" || items[0].Event.NotifyType != "blocked" {
		t.Fatalf("host fault inbox items=%+v, want one blocked lane.event", items)
	}
	for _, want := range []string{"HOST_LAUNCH_FAULT", "host=machine-a", "stage=launch", "reason=shell_start_fault", "job=" + first.Job, "request=" + first.Request.RequestID, "question prompt › waiting"} {
		if !strings.Contains(items[0].Event.Text, want) {
			t.Errorf("host fault event %q omits %q", items[0].Event.Text, want)
		}
	}
	h.mu.Lock()
	bench := h.launchBackoffs[launchKey{"machine-a", "claude"}]
	h.mu.Unlock()
	if bench == nil || bench.failures != 2 || bench.until.IsZero() {
		t.Fatalf("launch backoff changed by fault replacement: %+v", bench)
	}
	h.observeLaunchResult("machine-a", "sonnet", hubSpawnResult{RC: 0}, "", h.now())
	third := launchFaultTask(t, h, 8, "")
	transport := directSpawnTransport{h: h, task: third}
	if _, err := transport.settleNodeResult(t.Context(), *third.Node, result, false); err != nil {
		t.Fatal(err)
	}
	if got := t4270Items(t, h, defaultLaunchFaultLane); len(got) != 2 {
		t.Fatalf("recovered host did not start a new fault episode: %+v", got)
	}
}

func TestLaneInboxStoreConcurrentLaunchFaultEpisodeUsesOneEvent_hk7321(t *testing.T) {
	forEachHubInboxStorage(t, func(t *testing.T, storage hubInboxStorage) {
		open := func() (*laneInboxStore, error) {
			if storage.dsn != "" {
				return openLaneInboxStoreURL(t.Context(), storage.dsn)
			}
			return openLaneInboxStore(storage.path)
		}
		store, err := open()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.close() })
		if err := store.ensureSpawnTasks(); err != nil {
			t.Fatal(err)
		}
		other, err := open()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = other.close() })
		if err := other.ensureSpawnTasks(); err != nil {
			t.Fatal(err)
		}
		const callers = 8
		start := make(chan struct{})
		type result struct {
			event hubJobEventPayload
			err   error
		}
		results := make(chan result, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				handle := store
				if i%2 != 0 {
					handle = other
				}
				event, _, err := handle.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", func(eventID string) hubJobEventPayload {
					return hubJobEventPayload{EventID: eventID}
				})
				results <- result{event: event, err: err}
			}(i)
		}
		close(start)
		wg.Wait()
		close(results)
		var eventID string
		for got := range results {
			if got.err != nil {
				t.Fatal(got.err)
			}
			if eventID == "" {
				eventID = got.event.EventID
			} else if got.event.EventID != eventID {
				t.Fatalf("concurrent episode IDs differ: %q and %q", eventID, got.event.EventID)
			}
		}
		var active, total int
		if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*), SUM(active) FROM launch_fault_episodes`).Scan(&total, &active); err != nil {
			t.Fatal(err)
		}
		if total != 1 || active != 1 {
			t.Fatalf("launch fault episode rows total=%d active=%d, want one active generation", total, active)
		}
		if err := other.closeLaunchFaultEpisodes(t.Context(), "machine-a"); err != nil {
			t.Fatal(err)
		}
		next, delivered, err := other.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", func(eventID string) hubJobEventPayload {
			return hubJobEventPayload{EventID: eventID}
		})
		if err != nil || delivered || next.EventID == eventID {
			t.Fatalf("fault after recovery = %+v delivered=%v err=%v, prior event=%q", next, delivered, err, eventID)
		}
		var pending int
		if err := store.db.QueryRowContext(t.Context(), store.q(`SELECT COUNT(*) FROM launch_fault_episodes WHERE machine=? AND delivered=0`), "machine-a").Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending != 2 {
			t.Fatalf("pending generations=%d, want both notices to retain their own event IDs", pending)
		}
	})
}

func TestLaunchFaultNoticeRedactsTailBeforeBounding_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", defaultLaunchFaultLane)
	task := launchFaultTask(t, h, 11, "")
	secret := "shortCredentialValue"
	result := shellStartFaultResult()
	result.StdoutTail += strings.Repeat("x", 900) + "password=" + secret
	h.emitLaunchFault(t.Context(), task, *task.Node, result)
	items := t4270Items(t, h, defaultLaunchFaultLane)
	if len(items) != 1 || strings.Contains(items[0].Event.Text, secret) {
		t.Fatalf("launch-fault event did not redact credential before tail bounding: %+v", items)
	}
}

func TestLaunchFaultEpisodeKeepsPendingIdentityAndAdvancesAfterRecovery_hk7321(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", defaultLaunchFaultLane)
	store := h.inbox.store
	makeEvent := func(id string) hubJobEventPayload { return hubJobEventPayload{EventID: id, Text: "first fault"} }
	first, delivered, err := store.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", makeEvent)
	if err != nil || delivered {
		t.Fatalf("open episode = %+v delivered=%v err=%v", first, delivered, err)
	}
	var dbPath string
	if err := store.db.QueryRowContext(t.Context(), `PRAGMA database_list`).Scan(new(int), new(string), &dbPath); err != nil {
		t.Fatal(err)
	}
	restarted, err := openLaneInboxStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.close() })
	if err := restarted.ensureSpawnTasks(); err != nil {
		t.Fatal(err)
	}
	second, delivered, err := restarted.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", func(id string) hubJobEventPayload {
		return hubJobEventPayload{EventID: id, Text: "different request"}
	})
	if err != nil || delivered || second.EventID != first.EventID || second.Text != first.Text {
		t.Fatalf("pending episode changed identity or payload: first=%+v second=%+v delivered=%v err=%v", first, second, delivered, err)
	}
	if err := restarted.acknowledgeLaunchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", first.EventID); err != nil {
		t.Fatal(err)
	}
	second, delivered, err = restarted.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", makeEvent)
	if err != nil || !delivered || second.EventID != first.EventID {
		t.Fatalf("acknowledged episode = %+v delivered=%v err=%v", second, delivered, err)
	}
	if err := restarted.closeLaunchFaultEpisodes(t.Context(), "machine-a"); err != nil {
		t.Fatal(err)
	}
	third, delivered, err := restarted.launchFaultEpisode(t.Context(), "machine-a", "shell_start_fault", makeEvent)
	if err != nil || delivered || third.EventID == first.EventID {
		t.Fatalf("recovered host reused episode identity: first=%+v third=%+v delivered=%v err=%v", first, third, delivered, err)
	}
	pendingOld, _, err := restarted.launchFaultEpisode(t.Context(), "machine-b", "shell_start_fault", makeEvent)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.closeLaunchFaultEpisodes(t.Context(), "machine-b"); err != nil {
		t.Fatal(err)
	}
	pendingNew, _, err := restarted.launchFaultEpisode(t.Context(), "machine-b", "shell_start_fault", makeEvent)
	if err != nil || pendingOld.EventID == pendingNew.EventID {
		t.Fatalf("unacknowledged generations reused an identity: old=%+v new=%+v err=%v", pendingOld, pendingNew, err)
	}
	outbox, err := restarted.pendingLaunchFaultEpisodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var machineB int
	for _, item := range outbox {
		if item.machine == "machine-b" {
			machineB++
		}
	}
	if machineB != 2 {
		t.Fatalf("new generation overwrote the earlier pending notice: outbox=%+v", outbox)
	}
}

func TestLaunchFaultLaneConfigAndScreenTailBound_hk7321(t *testing.T) {
	for _, tc := range []struct {
		name string
		lane string
		want string
		bad  bool
	}{{name: "default", want: defaultLaunchFaultLane}, {name: "override", lane: "custom-design", want: "custom-design"}, {name: "invalid", lane: "bad lane", bad: true}} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken}, InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3"), LaunchFaultLane: tc.lane})
			if tc.bad {
				if err == nil {
					h.Close()
					t.Fatal("invalid launch fault lane was accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			if h.launchFaultLane != tc.want {
				t.Fatalf("launch fault lane=%q, want %q", h.launchFaultLane, tc.want)
			}
		})
	}

	long := strings.Repeat("界", launchFaultScreenTailLimit)
	got := launchFaultScreenTail(long)
	if len(got) > launchFaultScreenTailLimit || !utf8.ValidString(got) {
		t.Fatalf("screen tail bytes=%d valid_utf8=%v, want <= %d valid UTF-8", len(got), utf8.ValidString(got), launchFaultScreenTailLimit)
	}
}
