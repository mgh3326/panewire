package panewire

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	quotaUnreadStale = "fresh automatic shared quota unavailable for account"
	quotaUnreadA     = "p:0000000000000001"
	quotaUnreadB     = "q:0000000000000002"
)

func quotaUnreadAnswer(reason string) map[string]any {
	return map[string]any{"rc": 4, "job_id": "", "pane": "", "stdout_tail": "stderr: quota gate: " + reason + "\nFix: x", "error": "spawn_failed", "stage": "placement", "retryable": true}
}

type quotaUnreadSource struct {
	retrySource
	presence []fleet.PresenceRecord
}

func (s quotaUnreadSource) Presence(context.Context) ([]fleet.PresenceRecord, error) {
	return s.presence, nil
}

type quotaUnreadCatalog struct{ retryQuota }

func (quotaUnreadCatalog) Catalog(context.Context) ([]fleet.CatalogRow, error) {
	return []fleet.CatalogRow{
		{Profile: "sonnet", Effort: "high", Grade: "B", ModelID: "m", Pool: "p", Gate: "default"},
		{Profile: "codex-sol", Effort: "high", Grade: "B", ModelID: "m2", Pool: "p", Gate: "default"},
		{Profile: "codex-luna", Effort: "high", Grade: "B", ModelID: "m3", Pool: "q", Gate: "default"},
	}, nil
}

func (quotaUnreadCatalog) Gate(_ context.Context, request fleet.QuotaRequest) (string, error) {
	if request.AccountKey == quotaUnreadB {
		return "pool=q\n", nil
	}
	return "pool=p\n", nil
}

func quotaUnreadHub(t *testing.T, path string, clock *time.Time, holders map[string][]string, logger *slog.Logger) (*HubServer, map[string]*websocket.Conn) {
	t.Helper()
	tokens := map[string]string{"operator": t14OperatorToken}
	for host := range holders {
		tokens[host] = "node-token"
	}
	h, err := NewHubServer(HubServerConfig{
		Tokens: tokens, InboxStorePath: path, Logger: logger,
		PlacementPolicyPath: backoffPolicyFile(t, `{"local_machine":"desktop","spill_targets":[],"max_active_jobs":5,"launch_backoff_minutes":10}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	h.now = func() time.Time { return *clock }
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		app := retryDispatchApp(t, out, errout)
		app.Config.Hosts = map[string]map[string]any{}
		app.Config.HostOrder = nil
		var presence []fleet.PresenceRecord
		for host, keys := range holders {
			app.Config.Hosts[host] = map[string]any{}
			for _, key := range keys {
				presence = append(presence, fleet.PresenceRecord{HostID: host, AccountKey: key, LastSeen: *clock})
			}
		}
		app.Now = h.now
		app.Source = quotaUnreadSource{retrySource{now: *clock}, presence}
		app.Quota = quotaUnreadCatalog{}
		return app, nil
	}
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	nodes := map[string]*websocket.Conn{}
	for host := range holders {
		nodes[host] = t14NamedNode(t, h, server, host, true, true)
	}
	return h, nodes
}

func quotaUnreadClaim(t *testing.T, h *HubServer, request fleet.Submission) hubSpawnTask {
	t.Helper()
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, "test-job", "parent", h.now())
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func quotaUnreadBind(t *testing.T, h *HubServer, task hubSpawnTask, id int, host, profile, account string) hubSpawnTask {
	t.Helper()
	node := boundaryTestNode(task, id, host)
	node.Args = []string{"--job", task.Job, "-l", task.Job, "-m", profile, "--role", "implementer"}
	bound, err := h.inbox.store.bindSpawnPlaced(t.Context(), task.Request.RequestID, task.Attempt, node, account, h.now())
	if err != nil {
		t.Fatal(err)
	}
	return bound
}

func quotaUnreadPlace(t *testing.T, h *HubServer, task hubSpawnTask, host string) hubSpawnTask {
	t.Helper()
	h.executeSpawnTask(t.Context(), task)
	current := parkedTask(t, h, task.Request.RequestID)
	if current.Status != "bound" || current.Node == nil || current.Node.Machine != host || current.Attempt != task.Attempt || current.Job != task.Job {
		t.Fatalf("want %s bound on attempt %d: status=%s node=%+v park=%q outcome=%+v", host, task.Attempt, current.Status, current.Node, current.ParkReason, current.Outcome)
	}
	return current
}

func quotaUnreadDispatch(t *testing.T, h *HubServer, task hubSpawnTask, node *websocket.Conn, answer map[string]any) hubSpawnTask {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = (&directSpawnTransport{h: h, task: task}).dispatch(ctx, *task.Node)
	}()
	frame := t14ReadNodeSpawn(t, node)
	if frame.RequestID != task.Node.RequestID || hubSpawnArg(frame.Args, "--job") != task.Job {
		t.Fatalf("unexpected dispatch: %+v", frame)
	}
	answer["type"], answer["request_id"] = "job.spawn.result", frame.RequestID
	_, landed := answer["receipt"]
	if err := wsjson.Write(t.Context(), node, answer); err != nil {
		t.Fatal(err)
	}
	if landed {
		command := nodeCommandRead(t, node)
		if string(command["op"]) != `"pane.read"` {
			t.Fatalf("expected pane verification, got %s", command["op"])
		}
		nodeCommandReplyTo(t, node, command, map[string]any{"result": PaneReadResult{Outcome: nodePaneReadOK, AgentStatus: "working", Composer: nodeComposerUnknown}})
	}
	<-done
	return parkedTask(t, h, task.Request.RequestID)
}

func quotaUnreadLanded(task hubSpawnTask) map[string]any {
	receipt := fleet.ExecutionReceipt{
		Job: task.Job, Host: task.Node.Machine, Pane: "pane-1", Profile: hubSpawnArg(task.Node.Args, "-m"),
		Model: "fixture", Role: "implementer", CWD: "/work/" + task.Node.Checkout.Dir, Label: task.Job, Kind: "claude",
	}
	return map[string]any{"rc": 0, "job_id": task.Job, "pane": receipt.Pane, "stdout_tail": "OK pane=pane-1", "stage": "landing", "receipt": receipt}
}

func quotaUnreadNoticeCount(t *testing.T, h *HubServer, task hubSpawnTask, want int) {
	t.Helper()
	var count int
	if err := h.inbox.store.db.QueryRowContext(t.Context(), `SELECT count(*) FROM spawn_notifications WHERE request_id=? AND owner=?`, task.Request.RequestID, task.Owner).Scan(&count); err != nil || count != want {
		t.Fatalf("owner notices=%d, want %d (err=%v)", count, want, err)
	}
}

func TestQuotaUnreadMovesOn_T10090(t *testing.T) {
	for _, reason := range []string{
		quotaUnreadStale,
		quotaUnreadStale + "; local refresh failed",
		"shared quota observation unusable for account",
		"shared quota unavailable for account",
	} {
		t.Run(reason, func(t *testing.T) {
			retryHK(t)
			clock := time.Now().UTC().Truncate(time.Second)
			path := filepath.Join(t.TempDir(), "inbox.sqlite3")
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			h, nodes := quotaUnreadHub(t, path, &clock, map[string][]string{"desktop": {quotaUnreadA}, "machine-b": {quotaUnreadA}}, logger)
			task := quotaUnreadClaim(t, h, quotaFullRequest())
			// Set the first binding explicitly so both otherwise equivalent
			// holders are available on the real coordinator re-placement pass.
			task = quotaUnreadBind(t, h, task, 10090, "desktop", "sonnet", quotaUnreadA)
			after := quotaUnreadDispatch(t, h, task, nodes["desktop"], quotaUnreadAnswer(reason))
			if after.Status != "accepted" || after.Node != nil || after.ParkReason != "" || !after.NextCheck.IsZero() || after.Attempt != task.Attempt {
				t.Fatalf("want immediate continuation: status=%s park=%q next=%v outcome=%+v", after.Status, after.ParkReason, after.NextCheck, after.Outcome)
			}
			if len(after.Exclusions) != 1 || after.Exclusions[0].Account != quotaUnreadA || after.Exclusions[0].ExpiresMS != clock.Add(h.hostRefusalBackoff()).UnixMilli() {
				t.Fatalf("incorrect saved exclusion: %+v", after.Exclusions)
			}
			quotaUnreadNoticeCount(t, h, task, 0)
			snap := h.fleetSnapshot(clock)
			h.mu.Lock()
			faults := len(h.launchBackoffs)
			h.mu.Unlock()
			if len(snap.Cooling) != 0 || len(snap.AccountCreditExhausted) != 0 || faults != 0 {
				t.Fatalf("refusal changed fleet state: cooling=%+v marks=%+v faults=%d", snap.Cooling, snap.AccountCreditExhausted, faults)
			}
			if logged := logs.String(); strings.Count(logged, "level=WARN msg=\"hub spawn refused by node; trying next candidate\"") != 1 || !strings.Contains(logged, reason) {
				t.Fatalf("missing refusal WARN: %s", logged)
			}
			bound := quotaUnreadPlace(t, h, after, "machine-b")
			if bound.PlacedAccountKey != quotaUnreadA {
				t.Fatalf("same account on another host was skipped: %+v", bound.Node)
			}
			landed := quotaUnreadDispatch(t, h, bound, nodes["machine-b"], quotaUnreadLanded(bound))
			if landed.Status != "succeeded" || landed.Request.RequestID != task.Request.RequestID || landed.Job != task.Job || landed.Attempt != task.Attempt {
				t.Fatalf("next candidate did not start the same request: %+v", landed)
			}
			quotaUnreadNoticeCount(t, h, task, 1)
		})
	}
}

func TestQuotaUnreadScopeAndRestart_T10090(t *testing.T) {
	retryHK(t)
	clock := time.Now().UTC().Truncate(time.Second)
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	holders := map[string][]string{"desktop": {quotaUnreadA, quotaUnreadB}}
	first, nodes := quotaUnreadHub(t, path, &clock, holders, nil)
	task := quotaUnreadClaim(t, first, quotaFullRequest())
	task = quotaUnreadBind(t, first, task, 10091, "desktop", "sonnet", quotaUnreadA)
	refused := quotaUnreadDispatch(t, first, task, nodes["desktop"], quotaUnreadAnswer(quotaUnreadStale))
	wantExpiry := clock.Add(first.hostRefusalBackoff()).UnixMilli()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, nodes := quotaUnreadHub(t, path, &clock, holders, nil)
	saved := parkedTask(t, second, refused.Request.RequestID)
	if len(saved.Exclusions) != 1 || saved.Exclusions[0].ExpiresMS != wantExpiry || saved.Exclusions[0].Account != quotaUnreadA {
		t.Fatalf("restart lost account or expiry: %+v", saved.Exclusions)
	}
	// codex-sol also uses account p. The same host's q account can still land.
	bound := quotaUnreadPlace(t, second, saved, "desktop")
	if bound.PlacedAccountKey != quotaUnreadB || hubSpawnArg(bound.Node.Args, "-m") != "codex-luna" ||
		hubSpawnArg(bound.Node.Args, "--exclude-pool") != "" || hubSpawnArg(bound.Node.Args, "--exclude-host") != "" {
		t.Fatalf("account exclusion changed the choice or added a flag: account=%s args=%v", bound.PlacedAccountKey, bound.Node.Args)
	}
	if got := quotaUnreadDispatch(t, second, bound, nodes["desktop"], quotaUnreadLanded(bound)); got.Status != "succeeded" {
		t.Fatalf("other account on same host did not start: %+v", got.Outcome)
	}
}

func TestQuotaUnreadUnknownAccountSkipsOneSeat_T10090(t *testing.T) {
	f := newQuotaFullFixture(t, quotaFullRequest())
	if reply, err := f.node(10092, quotaUnreadAnswer(quotaUnreadStale)); err != nil || !reply.NextHost {
		t.Fatalf("unknown account did not move on: %+v %v", reply, err)
	}
	placementSkipsRequest(t, f, 10093, "devin-swe2-flash")
	other := refusalNodeRequest(f.request, 10094, "machine-a")
	reply, err := f.transport.Spawn(t.Context(), other)
	if err != fleet.ErrHubPlacementBound || reply.NextHost || f.transport.task.Node == nil || f.transport.task.Node.RequestID != other.RequestID {
		t.Fatalf("unknown account excluded more than the seat: %+v %v", reply, err)
	}
}

func TestQuotaUnreadPreservesTerminalRefusals_T10090(t *testing.T) {
	for _, tc := range []struct {
		name, flag, value, stage, status string
		retryable                        bool
	}{
		{"pinned model", "-m", "devin-swe2-flash", "placement", "retryable", true},
		{"pinned host", "--host", "machine-a", "placement", "retryable", true},
		{"after claim", "", "", "launch", "retryable", true},
		{"non-retryable", "", "", "placement", "failed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := quotaFullRequest()
			if tc.flag != "" {
				for i := range request.Args {
					if request.Args[i] == tc.flag {
						request.Args[i+1] = tc.value
					}
				}
				request.Args = append(request.Args, "--containment", "hk:10090", "--override-reason", "fixture pin")
			}
			f := newQuotaFullFixture(t, request)
			answer := quotaUnreadAnswer(quotaUnreadStale)
			answer["stage"], answer["retryable"] = tc.stage, tc.retryable
			reply, err := f.node(10095, answer)
			saved := f.stored(t)
			if err != nil || reply.NextHost || saved.Status != tc.status || len(saved.Exclusions) != 0 {
				t.Fatalf("refusal changed: reply=%+v err=%v status=%s exclusions=%+v", reply, err, saved.Status, saved.Exclusions)
			}
		})
	}
}

func TestQuotaUnreadParkRechecksAndStarts_T10090(t *testing.T) {
	retryHK(t)
	clock := time.Now().UTC().Truncate(time.Second)
	h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, map[string][]string{"desktop": {quotaUnreadA}}, nil)
	task := quotaUnreadClaim(t, h, quotaFullRequest())
	bound := quotaUnreadPlace(t, h, task, "desktop")
	refused := quotaUnreadDispatch(t, h, bound, nodes["desktop"], quotaUnreadAnswer(quotaUnreadStale))
	h.executeSpawnTask(t.Context(), refused)
	parked := parkedTask(t, h, task.Request.RequestID)
	want := clock.Add(h.hostRefusalBackoff())
	if parked.ParkReason != "quota_unread" || !parked.NextCheck.Equal(want) || scannedSpawn(t, h, task.Request.RequestID, clock) {
		t.Fatalf("want a timer-only park until %v: reason=%q next=%v outcome=%+v", want, parked.ParkReason, parked.NextCheck, parked.Outcome)
	}
	quotaUnreadNoticeCount(t, h, task, 0)
	h.noteSpawnWake("quota_unread", spawnParkQuota, spawnParkNoEligibleHost)
	h.wakeParkedSpawns(t.Context(), true)
	if got := parkedTask(t, h, task.Request.RequestID); !got.NextCheck.Equal(want) {
		t.Fatalf("event moved the quota unread timer: %v", got.NextCheck)
	}
	clock = want
	if !scannedSpawn(t, h, task.Request.RequestID, clock) {
		t.Fatal("park did not become due")
	}
	bound = quotaUnreadPlace(t, h, parked, "desktop")
	if got := quotaUnreadDispatch(t, h, bound, nodes["desktop"], quotaUnreadLanded(bound)); got.Status != "succeeded" {
		t.Fatalf("recovered account did not start: %+v", got.Outcome)
	}
}

func TestQuotaUnreadParkGivesUpOnce_T10090(t *testing.T) {
	retryHK(t)
	clock := time.Now().UTC().Truncate(time.Second)
	h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, map[string][]string{"desktop": {quotaUnreadA}, "machine-b": {quotaUnreadB}}, nil)
	task := quotaUnreadClaim(t, h, quotaFullRequest())
	bound := quotaUnreadBind(t, h, task, 10096, "desktop", "sonnet", quotaUnreadA)
	refused := quotaUnreadDispatch(t, h, bound, nodes["desktop"], quotaUnreadAnswer(quotaUnreadStale))
	clock = clock.Add(time.Minute)
	bound = quotaUnreadPlace(t, h, refused, "machine-b")
	refused = quotaUnreadDispatch(t, h, bound, nodes["machine-b"], quotaUnreadAnswer(quotaUnreadStale))
	h.executeSpawnTask(t.Context(), refused)
	parked := parkedTask(t, h, task.Request.RequestID)
	if parked.ParkReason != "quota_unread" || parked.NextCheck.UnixMilli() != parked.Exclusions[0].ExpiresMS {
		t.Fatalf("did not park until the earliest expiry: reason=%q next=%v exclusions=%+v", parked.ParkReason, parked.NextCheck, parked.Exclusions)
	}
	clock = task.Expires
	h.executeSpawnTask(t.Context(), parked)
	h.executeSpawnTask(t.Context(), parked)
	givenUp := parkedTask(t, h, task.Request.RequestID)
	if givenUp.Status != "given_up" || !strings.Contains(givenUp.Outcome.Reason, "desktop: account="+quotaUnreadA) ||
		!strings.Contains(givenUp.Outcome.Reason, "machine-b: account="+quotaUnreadB) {
		t.Fatalf("expiry did not name both refusals: status=%s reason=%q", givenUp.Status, givenUp.Outcome.Reason)
	}
	quotaUnreadNoticeCount(t, h, task, 1)
}

func TestQuotaUnreadMixedWithFull_T10090(t *testing.T) {
	for _, third := range []bool{true, false} {
		name := "parks"
		if third {
			name = "starts"
		}
		t.Run(name, func(t *testing.T) {
			retryHK(t)
			clock := time.Now().UTC().Truncate(time.Second)
			holders := map[string][]string{"desktop": {quotaUnreadB}, "machine-b": {quotaUnreadA}}
			if third {
				holders["machine-c"] = []string{quotaUnreadA}
			}
			h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, holders, nil)
			task := quotaUnreadClaim(t, h, quotaFullRequest())
			bound := quotaUnreadBind(t, h, task, 10097, "desktop", "codex-luna", quotaUnreadB)
			full := quotaFullAnswer(time.Time{})
			full["stdout_tail"] = "stderr: quota gate: quota exhausted window=5h"
			refused := quotaUnreadDispatch(t, h, bound, nodes["desktop"], full)
			bound = quotaUnreadBind(t, h, refused, 10098, "machine-b", "sonnet", quotaUnreadA)
			refused = quotaUnreadDispatch(t, h, bound, nodes["machine-b"], quotaUnreadAnswer(quotaUnreadStale))
			if third {
				bound = quotaUnreadPlace(t, h, refused, "machine-c")
				if got := quotaUnreadDispatch(t, h, bound, nodes["machine-c"], quotaUnreadLanded(bound)); got.Status != "succeeded" {
					t.Fatalf("third candidate did not start: %+v", got.Outcome)
				}
				return
			}
			h.executeSpawnTask(t.Context(), refused)
			parked := parkedTask(t, h, task.Request.RequestID)
			if parked.ParkReason != "quota_unread" || parked.Status != "accepted" {
				t.Fatalf("mixed request did not park: status=%s park=%q outcome=%+v", parked.Status, parked.ParkReason, parked.Outcome)
			}
			quotaUnreadNoticeCount(t, h, task, 0)
		})
	}
}

func TestQuotaUnreadSettlesDeadlineExceeded_T10090(t *testing.T) {
	f := newQuotaFullFixture(t, quotaFullRequest())
	bound := quotaUnreadBind(t, f.h, f.stored(t), 10100, "machine-a", "sonnet", quotaUnreadA)
	if err := f.h.notePlacementTrace(bound, fleet.PlacementTrace{Chosen: "machine-a", Profile: "sonnet", AccountKey: quotaUnreadA}, ""); err != nil {
		t.Fatal(err)
	}
	sent := sentSpawnFixture(t, f.h.inbox.store, bound)
	*f.clock = sent.Deadline.Add(time.Second)
	if !f.h.finishSpawnOutcome(sent, hubSpawnOutcome{RC: 124, Stage: "landing", Reason: "timeout"}) {
		t.Fatal("could not store the deadline outcome")
	}
	stale := f.stored(t)
	if stale.Status != "deadline_exceeded" {
		t.Fatalf("want deadline_exceeded before reprobe, got %s", stale.Status)
	}
	got := quotaUnreadDispatch(t, f.h, stale, f.conn, quotaUnreadAnswer(quotaUnreadStale))
	if got.Status != "accepted" || got.Node != nil || got.Attempt != sent.Attempt || len(got.Exclusions) != 1 || got.Exclusions[0].Account != quotaUnreadA {
		t.Fatalf("late unread refusal did not release the binding with its account: status=%s node=%+v exclusions=%+v", got.Status, got.Node, got.Exclusions)
	}
	quotaUnreadNoticeCount(t, f.h, sent, 0)
}

func TestQuotaUnreadParkStillWakesOnHostCapacity_T10090(t *testing.T) {
	f := newQuotaFullFixture(t, quotaFullRequest())
	if _, err := f.node(10101, quotaUnreadAnswer(quotaUnreadStale)); err != nil {
		t.Fatal(err)
	}
	task := f.stored(t)
	tried := []fleet.PlacementCandidateRecord{
		{Host: "machine-a", Outcome: "skipped", Reason: "hub_quota_unread"},
		{Host: "machine-b", Outcome: "skipped", Reason: "task_slots_full"},
	}
	reason := spawnParkReasonFor(80, "no remote candidate completed", tried)
	if !strings.Contains(reason, "quota_unread") || !strings.Contains(reason, spawnParkHostFull) || strings.Contains(reason, "quota_unread,quota") {
		t.Errorf("park reason should name the unread quota and host capacity: %q", reason)
	}
	if !parkNow(t, f.h, task, reason) {
		t.Fatal("park was not stored")
	}
	parked := f.stored(t)
	if !parked.NextCheck.Before(time.UnixMilli(parked.Exclusions[0].ExpiresMS)) {
		t.Errorf("normal recheck did not beat unread expiry: %v", parked.NextCheck)
	}
	f.h.noteSpawnWake(spawnParkHostFull)
	f.h.wakeParkedSpawns(t.Context(), true)
	if !scannedSpawn(t, f.h, task.Request.RequestID, *f.clock) {
		t.Error("freed host capacity did not wake the request")
	}
}
