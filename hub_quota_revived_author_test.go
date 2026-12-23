package panewire

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const revivedAuthorJob = "pw-revived-author"

type revivedAuthorJobs struct {
	*quotaJobs
	t *testing.T
}

func (j revivedAuthorJobs) Claim(context.Context, string, string, string) error {
	j.t.Error("unexpected hk job claim")
	return nil
}

func (j revivedAuthorJobs) Put(context.Context, string, map[string]any) error {
	j.t.Error("unexpected hk job write")
	return nil
}

func revivedAuthorFixture(t *testing.T, path string, hk *handoffkeepRelayClient) *quotaReplaceFixture {
	t.Helper()
	hub, err := NewHubServer(HubServerConfig{
		Tokens:         map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		InboxStorePath: path,
		handoffkeep:    hk,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hub.Close() })
	return &quotaReplaceFixture{hub: hub, job: revivedAuthorJob}
}

func revivedAuthorHK(t *testing.T, readTask func(http.ResponseWriter)) (*fakeHandoffkeep, *handoffkeepRelayClient) {
	t.Helper()
	fake := &fakeHandoffkeep{nextID: 100, status: http.StatusCreated, rows: map[string]*handoffkeepRelayEvent{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/tasks/") {
			if r.Method != http.MethodGet || r.URL.Path != "/v1/tasks/43" || readTask == nil {
				t.Errorf("unexpected hk task request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			readTask(w)
			return
		}
		fake.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: server.URL, Token: "test-token"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return fake, client
}

func connectRevivedAuthorNode(t *testing.T, f *quotaReplaceFixture, record map[string]any) {
	t.Helper()
	f.jobs = &quotaJobs{records: make(map[string]map[string]any)}
	if record != nil {
		f.jobs.records[f.job] = record
	}
	f.hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: revivedAuthorJobs{quotaJobs: f.jobs, t: t}, Out: out, Err: errout}, nil
	}
	server := httptest.NewServer(f.hub.Handler())
	t.Cleanup(server.Close)
	f.node = t14Node(t, f.hub, server, true)
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	for _, capability := range []string{hubCapabilityCloseOps, hubCapabilityHandoverCheck, hubCapabilityCloseOpStopSeq} {
		f.hub.nodes["machine-a"].capabilities[capability] = true
	}
}

func seedRevivedAuthor(t *testing.T, f *quotaReplaceFixture) {
	t.Helper()
	request := quotaHolderRequest("implementer", f.job)
	held, _, err := f.hub.inbox.store.claimSpawn(t.Context(), request, f.job, "parent", f.hub.now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), held, hubSpawnOutcome{
		RC: 0, Stage: "done", Host: "machine-a", Pane: roleHeldPane,
	}, f.hub.now()); err != nil {
		t.Fatal(err)
	}
}

func assertRevivedAuthorOutcome(t *testing.T, f *quotaReplaceFixture, wantStops ...string) {
	t.Helper()
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	items, err := f.hub.inbox.store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	var spawns int
	if err := f.hub.inbox.store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM spawn_operations").Scan(&spawns); err != nil {
		t.Fatal(err)
	}
	if spawns != 1 {
		t.Fatalf("got %d spawn operations, want just the original", spawns)
	}
	if len(rows) != len(wantStops) || len(items) != len(wantStops) {
		t.Fatalf("got %d pool rows and %d owner decisions, want %d of each", len(rows), len(items), len(wantStops))
	}
	for _, stop := range wantStops {
		var matches int
		for _, row := range rows {
			if data := row.Data.Handover; data != nil && data.StopEvent == stop && data.Reason == "author_completed_revived" &&
				row.Data.Kind == poolActionKindRefusal && row.Phase == poolActionDone && row.Data.Owner == "parent" && data.Attempt != "" {
				matches++
			}
		}
		if matches != 1 {
			t.Fatalf("found %d final refusals for %s, want one", matches, stop)
		}
		for _, item := range items {
			if item.Event.EventID != poolStopNoticeID(f.job, stop) {
				continue
			}
			if item.Event.NotifyType != "decision" || item.Event.OwnerLane != "parent" {
				t.Fatalf("unexpected decision routing: %+v", item.Event)
			}
			for _, fact := range []string{f.job, "claude", "2026-11-19T05:59:11Z", "reported READY", "working on findings", "started no successor", "pushed branch or wait for the reset"} {
				if !strings.Contains(item.Event.Text, fact) {
					t.Errorf("decision missing %q: %q", fact, item.Event.Text)
				}
			}
			matches--
		}
		if matches != 0 {
			t.Fatalf("expected one owner decision for %s", stop)
		}
	}
}

func deliverRevivedAuthorStop(t *testing.T, f *quotaReplaceFixture, event hubJobEventPayload, taskRead <-chan struct{}, attempt string, wantSettled int) {
	t.Helper()
	var serve func()
	if taskRead != nil {
		serve = func() {
			if waitUntil(time.Second, func() bool { return len(taskRead) != 0 }) {
				<-taskRead
				cmd := nodeCommandRead(t, f.node)
				if string(cmd["op"]) != `"pane.close_status"` {
					t.Fatalf("unexpected node command %s", cmd["op"])
				}
				nodeCommandReplyTo(t, f.node, cmd, map[string]any{"result": map[string]any{"state": nodeCloseOpNone, "attempt": attempt}})
			}
		}
	}
	if settled, filed := deliver(t, f, event, serve); settled != wantSettled || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want settled=%d and no loss", settled, filed, wantSettled)
	}
}

func TestAnnouncedRevivedAuthorActiveTask(t *testing.T) {
	for _, state := range []string{"developing", "reviewing"} {
		t.Run(state, func(t *testing.T) {
			taskRead := make(chan struct{}, 1)
			fake, hk := revivedAuthorHK(t, func(w http.ResponseWriter) {
				taskRead <- struct{}{}
				writeJSON(w, http.StatusOK, map[string]any{"state": state, "refs": map[string]string{"job_id": revivedAuthorJob}})
			})
			path := filepath.Join(t.TempDir(), "inbox.sqlite3")
			f := revivedAuthorFixture(t, path, hk)
			record := map[string]any{"state": "completed", "pool": "claude", "task_id": float64(43)}
			connectRevivedAuthorNode(t, f, record)
			seedRevivedAuthor(t, f)
			event := stopEvent(f.job, "revived-stop")
			event.OwnerLane = "wrong-lane"
			if state == "reviewing" {
				event.Reason = strings.TrimSuffix(event.Reason, " seq=7")
			}
			deliverRevivedAuthorStop(t, f, event, taskRead, "00002-job.spawned.json", 1)
			assertRevivedAuthorOutcome(t, f, event.EventID)
			deliverRevivedAuthorStop(t, f, event, nil, "", 1)
			assertRevivedAuthorOutcome(t, f, event.EventID)

			if err := f.node.CloseNow(); err != nil {
				t.Fatal(err)
			}
			if err := f.hub.Close(); err != nil {
				t.Fatal(err)
			}
			f = revivedAuthorFixture(t, path, hk)
			// Saved outcomes are answered before consulting the node or task.
			deliverRevivedAuthorStop(t, f, event, nil, "", 1)
			assertRevivedAuthorOutcome(t, f, event.EventID)

			connectRevivedAuthorNode(t, f, record)
			next := stopEvent(f.job, "later-stop")
			deliverRevivedAuthorStop(t, f, next, taskRead, "00005-job.reprompted.json", 1)
			assertRevivedAuthorOutcome(t, f, event.EventID, next.EventID)
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if len(fake.rows) != 2 {
				t.Errorf("got %d hk relay rows, want one per stop", len(fake.rows))
			}
		})
	}
}

func TestAnnouncedRevivedAuthorUnreadableOrUnboundTask(t *testing.T) {
	for _, outcome := range []struct {
		name, state string
		status      int
	}{
		{name: "unreadable", status: http.StatusServiceUnavailable},
		{name: "unbound", state: "merged", status: http.StatusOK},
	} {
		t.Run(outcome.name, func(t *testing.T) {
			_, hk := revivedAuthorHK(t, func(w http.ResponseWriter) {
				writeJSON(w, outcome.status, map[string]string{"state": outcome.state})
			})
			f := revivedAuthorFixture(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
			connectRevivedAuthorNode(t, f, map[string]any{"state": "completed", "pool": "claude", "task_id": "43"})
			seedRevivedAuthor(t, f)
			deliverRevivedAuthorStop(t, f, stopEvent(f.job, "stop"), nil, "", 0)
			assertRevivedAuthorOutcome(t, f)
		})
	}
}

func TestAnnouncedRevivedAuthorReboundTask(t *testing.T) {
	testRevivedAuthorSilentTask(t, "reviewing", "another-job")
}

func TestAnnouncedRevivedAuthorInactiveTask(t *testing.T) {
	testRevivedAuthorSilentTask(t, "merged", revivedAuthorJob)
}

func testRevivedAuthorSilentTask(t *testing.T, state, bound string) {
	t.Helper()
	read := make(chan struct{}, 1)
	_, hk := revivedAuthorHK(t, func(w http.ResponseWriter) {
		read <- struct{}{}
		writeJSON(w, http.StatusOK, map[string]any{"state": state, "refs": map[string]string{"job_id": bound}})
	})
	f := revivedAuthorFixture(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
	connectRevivedAuthorNode(t, f, map[string]any{"state": "completed", "pool": "claude", "task_id": "43"})
	seedRevivedAuthor(t, f)
	event := stopEvent(f.job, "stop")
	event.Reason = strings.TrimSuffix(event.Reason, " seq=7")
	deliverRevivedAuthorStop(t, f, event, nil, "", 1)
	if len(read) != 1 {
		t.Fatal("the hub did not read the task before settling")
	}
	assertRevivedAuthorOutcome(t, f)
}

func TestAnnouncedRevivedAuthorUnavailableAttempt(t *testing.T) {
	read := make(chan struct{}, 1)
	_, hk := revivedAuthorHK(t, func(w http.ResponseWriter) {
		read <- struct{}{}
		writeJSON(w, http.StatusOK, map[string]any{"state": "developing", "refs": map[string]string{"job_id": revivedAuthorJob}})
	})
	f := revivedAuthorFixture(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
	connectRevivedAuthorNode(t, f, map[string]any{"state": "completed", "pool": "claude", "task_id": "43"})
	seedRevivedAuthor(t, f)
	deliverRevivedAuthorStop(t, f, stopEvent(f.job, "stop"), read, "", 0)
	assertRevivedAuthorOutcome(t, f)
}

func TestAnnouncedRevivedAuthorIneligibleJobRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record map[string]any
	}{
		{name: "lost", record: map[string]any{"state": "lost", "pool": "claude", "task_id": "43"}},
		{name: "escalated", record: map[string]any{"state": "escalated", "pool": "claude", "task_id": "43"}},
		{name: "missing"},
		{name: "invalid pool", record: map[string]any{"state": "completed", "pool": "invalid pool", "task_id": "43"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, hk := revivedAuthorHK(t, nil)
			f := revivedAuthorFixture(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
			connectRevivedAuthorNode(t, f, tc.record)
			seedRevivedAuthor(t, f)
			deliverRevivedAuthorStop(t, f, stopEvent(f.job, "stop"), nil, "", 1)
			assertRevivedAuthorOutcome(t, f)
		})
	}
}
