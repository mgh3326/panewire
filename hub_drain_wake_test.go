package panewire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// hk 4473 (operator decision 233): a design lane whose in-flight work drains
// while hk still shows open backlog for its project gets one interrupting
// line, at most once per relay.drain_wake_interval. The lane's project is its
// name without the -design suffix.

const (
	t4473Lane = "handoffkeep-design"
	t4473Pane = "w1:design"
	t4473Line = "2 backlog, 0 in work: dispatch the next batch"
	// t4473PageLimit is the page the hub asks hk for; hk's first page must be
	// full for the cursor to be followed.
	t4473PageLimit = 1000
)

type t4473Task struct {
	ID               int64
	Project          string
	Lane             string
	State            string
	AwaitingDecision bool
	Priority         int
}

// t4473Handler serves GET /v1/tasks from tasks the way hk does, including both
// of hk's list branches: with after_id (even 0) it pages by ID after that
// cursor; without it, it falls back to the queue read, ordered by priority and
// then ID, and takes no cursor. Every other route goes to the relay fake.
func t4473Handler(relay http.Handler, tasks []t4473Task) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/tasks" {
			relay.ServeHTTP(w, r)
			return
		}
		query := r.URL.Query()
		after, _ := strconv.ParseInt(query.Get("after_id"), 10, 64)
		limit, _ := strconv.Atoi(query.Get("limit"))
		page := make([]t4473Task, 0, len(tasks))
		for _, task := range tasks {
			if query.Has("project") && task.Project != query.Get("project") {
				continue
			}
			if query.Has("state") && task.State != query.Get("state") {
				continue
			}
			if query.Has("after_id") && task.ID <= after {
				continue
			}
			if task.Lane == "" {
				task.Lane = task.Project + "-design"
			}
			page = append(page, task)
		}
		if !query.Has("after_id") {
			sort.SliceStable(page, func(i, j int) bool {
				if page[i].Priority != page[j].Priority {
					return page[i].Priority > page[j].Priority
				}
				return page[i].ID < page[j].ID
			})
		}
		if len(page) > limit {
			page = page[:limit]
		}
		out := make([]map[string]any, 0, len(page))
		for _, task := range page {
			lane := task.Lane
			if lane == "" {
				lane = task.Project + "-design"
			}
			out = append(out, map[string]any{"id": task.ID, "project": task.Project, "lane": lane, "state": task.State, "awaiting_decision": task.AwaitingDecision})
		}
		body := map[string]any{"tasks": out}
		if query.Has("project") {
			// hk echoes the requested filter, which is how a client tells a
			// filtered answer from a server that dropped the parameter.
			body["project"] = query.Get("project")
		}
		_ = json.NewEncoder(w).Encode(body)
	})
}

func t4473WaitsServer(status int, body string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/waits" {
				if status != 0 {
					w.WriteHeader(status)
				}
				_, _ = w.Write([]byte(body))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

const t4473EmptyWaits = `{"sections":[{"key":"waiting_on","count":0,"rows":[]},{"key":"needs_operator","count":0,"rows":[]}]}`

// t4473Rig is the inbox-wake rig with an hk whose task list is tasks.
func t4473Rig(t *testing.T, tasks []t4473Task) (*t3602Rig, *t3602Clock) {
	t.Helper()
	return t4473RigWith(t, tasks, nil)
}

// t4473RigWith is t4473Rig with wrap applied to the hk handler, for a server
// that behaves unlike the pinned hk.
func t4473RigWith(t *testing.T, tasks []t4473Task, wrap func(http.Handler) http.Handler) (*t3602Rig, *t3602Clock) {
	t.Helper()
	return t4473RigAt(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), tasks, wrap)
}

// t4473RigAt is t4473RigWith on the inbox store at path, so a test can restart
// the hub on the same store.
func t4473RigAt(t *testing.T, path string, tasks []t4473Task, wrap func(http.Handler) http.Handler) (*t3602Rig, *t3602Clock) {
	t.Helper()
	fake := &fakeHandoffkeep{nextID: 100, status: http.StatusCreated, rows: map[string]*handoffkeepRelayEvent{}}
	var hk http.Handler = t4473Handler(fake, tasks)
	if wrap != nil {
		hk = wrap(hk)
	}
	server := httptest.NewServer(hk)
	t.Cleanup(server.Close)
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: server.URL, Token: "test-token"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	start, _ := time.Parse(time.RFC3339, t3602Start)
	clock := &t3602Clock{now: start}
	return t3602Hub(t, path, "default", fake, client, clock), clock
}

// t4473OldTaskServer models an hk that predates the task project filter: it
// drops the parameter, so it neither filters by project nor echoes it.
func t4473OldTaskServer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tasks" && r.URL.Query().Has("project") {
			u := *r.URL
			query := u.Query()
			query.Del("project")
			u.RawQuery = query.Encode()
			r = r.Clone(r.Context())
			r.URL = &u
		}
		next.ServeHTTP(w, r)
	})
}

// t4473Sweep runs one lane-stall sweep and waits for it, which is where the
// drain-wake check runs. It skips Sweep itself: Sweep pings the rig's agent,
// which has no socket.
func t4473Sweep(rig *t3602Rig) {
	rig.h.startLaneStallSweep(rig.h.now().UTC())
	rig.h.laneStallSweeps.Wait()
}

// t4473SetInFlight replaces the host's active jobs; the node record keeps its
// agent, so the lane stays routable. The host is marked as having reported, as
// its heartbeat would have done.
func t4473SetInFlight(rig *t3602Rig, lane string, count int) {
	active := map[string]HubActiveJob{}
	for i := range count {
		id := "t4473-job-" + strconv.Itoa(i)
		active[id] = HubActiveJob{JobID: id, OwnerLane: lane}
	}
	rig.h.mu.Lock()
	rig.h.nodes["host-a"].activeJobs = active
	rig.h.nodes["host-a"].activeReported = true
	rig.h.mu.Unlock()
}

// t4473Lines drains the relay injects queued so far and returns the drain-wake
// lines among them. Reading a line off the channel stands in for the writer:
// the line counts as written, so its delivery is confirmed.
func t4473Lines(rig *t3602Rig) []string {
	var out []string
	for {
		select {
		case ev := <-rig.agent.relays:
			if ev.Pane == t4473Pane && len(ev.Text) > 0 && ev.Text[0] >= '0' && ev.Text[0] <= '9' {
				out = append(out, ev.Text)
				if ev.Delivered != nil {
					ev.Delivered()
				}
			}
		default:
			return out
		}
	}
}

func t4473DrainEvents(rig *t3602Rig) []fleetEvent {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	var out []fleetEvent
	for _, event := range rig.events {
		if event.Kind == "drain_wake" {
			out = append(out, event)
		}
	}
	return out
}

func TestDrainWakeCountsOnlyDispatchableTasks(t *testing.T) {
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "backlog"},
		{ID: 3, Project: "handoffkeep", State: "unstarted"},
		{ID: 4, Project: "handoffkeep", State: "unstarted"},
		{ID: 5, Project: "handoffkeep", State: "backlog", Lane: "other-design"},
	}
	waits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"wait:2","task_id":2}]},{"key":"needs_operator","count":2,"rows":[{"key":"wait:3","task_id":3},{"key":"decision:4","task_id":4}]}]}`
	rig, _ := t4473RigWith(t, tasks, t4473WaitsServer(0, waits))
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("drain lines=%q, want one line with 1 backlog", got)
	}
}

func TestDrainWakeCountsTaskNamedOnlyByOtherWaitKey(t *testing.T) {
	tasks := []t4473Task{{ID: 6, Project: "handoffkeep", State: "backlog"}}
	waits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"blocks:6","task_id":6}]}]}`
	rig, _ := t4473RigWith(t, tasks, t4473WaitsServer(0, waits))
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("other-key task lines=%q, want one backlog", got)
	}
}

func TestDrainWakeNoDispatchableTasksOwesNone(t *testing.T) {
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
		{ID: 3, Project: "handoffkeep", State: "backlog", Lane: "other-design"},
	}
	waits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"wait:1","task_id":1}]},{"key":"needs_operator","count":1,"rows":[{"key":"decision:2","task_id":2}]}]}`
	rig, _ := t4473RigWith(t, tasks, t4473WaitsServer(0, waits))
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("held backlog sent %q", got)
	}
	if state := rig.h.drainWake[t4473Lane]; state == nil || state.pending {
		t.Fatalf("held backlog state=%+v, want no owed line", state)
	}
	stored, err := rig.h.inbox.store.drainWakeOwed(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state := stored[t4473Lane]; state == nil || state.pending {
		t.Fatalf("stored held-backlog state=%+v, want no phantom obligation", state)
	}
}

func TestDrainWakeWaitsReadFailureRetriesOwedLine(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(http.Handler) http.Handler
	}{
		{"500", t4473WaitsServer(http.StatusInternalServerError, `{"error":"boom"}`)},
		{"404", t4473WaitsServer(http.StatusNotFound, `{"error":"missing"}`)},
		{"no sections", t4473WaitsServer(0, `{"other":[]}`)},
		{"incomplete section", t4473WaitsServer(0, `{"sections":[{"key":"needs_operator","count":1,"rows":[]}]}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failed atomic.Bool
			failed.Store(true)
			wrap := func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && r.URL.Path == "/v1/waits" && failed.Load() {
						tc.wrap(next).ServeHTTP(w, r)
						return
					}
					if r.Method == http.MethodGet && r.URL.Path == "/v1/waits" {
						_, _ = w.Write([]byte(t4473EmptyWaits))
						return
					}
					next.ServeHTTP(w, r)
				})
			}
			rig, _ := t4473RigWith(t, []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}, wrap)
			t4473SetInFlight(rig, t4473Lane, 1)
			t4473Sweep(rig)
			t4473SetInFlight(rig, t4473Lane, 0)
			t4473Sweep(rig)
			if got := t4473Lines(rig); len(got) != 0 {
				t.Fatalf("failed waits read sent %q", got)
			}
			if state := rig.h.drainWake[t4473Lane]; state == nil || !state.pending {
				t.Fatalf("failed waits read state=%+v, want owed line", state)
			}
			failed.Store(false)
			t4473Sweep(rig)
			if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
				t.Fatalf("retry lines=%q, want one", got)
			}
		})
	}
}

func TestDrainWakeStreamsOversizedWaitsResponse(t *testing.T) {
	padding := strings.Repeat("x", 1<<20)
	waits := `{"sections":[{"key":"needs_operator","count":1,"rows":[{"key":"blocks:900","task_id":0,"reason":"` + padding + `"}]}]}`
	rig, _ := t4473RigWith(t, []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}, t4473WaitsServer(0, waits))
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("oversized waits response lines=%q, want one", got)
	}
}

func TestDrainWakeDeduplicatesTaskAcrossOpenStates(t *testing.T) {
	rig, _ := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 1, Project: "handoffkeep", State: "unstarted"},
	})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("cross-state duplicate lines=%q, want one backlog", got)
	}
}

func TestDrainWakeSkipsUnchangedDispatchableBacklog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}, {ID: 2, Project: "handoffkeep", State: "unstarted"}}
	rig, clock := t4473RigAt(t, path, tasks, nil)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("first drain lines=%q, want one", got)
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("unchanged backlog sent %q", got)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 2 || events[1].Outcome != "skipped" || events[1].Reason != "unchanged_backlog" {
		t.Fatalf("drain events=%+v, want one sent and one unchanged_backlog", events)
	}
	stored, err := rig.h.inbox.store.drainWakeOwed(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state := stored[t4473Lane]; state == nil || state.pending {
		t.Fatalf("stored unchanged-backlog state=%+v, want no phantom obligation", state)
	}

	// A task set change at the same count deserves a fresh notice.
	tasks[0].ID = 3
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("changed ids at equal count sent %q, want one", got)
	}
}

func TestDrainWakeChangedBacklogDuringCooldownRemainsOwed(t *testing.T) {
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}
	var taskReads, waitsReads atomic.Int64
	wrap := func(next http.Handler) http.Handler {
		waits := t4473WaitsServer(0, t4473EmptyWaits)(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/tasks" {
				taskReads.Add(1)
			}
			if r.Method == http.MethodGet && r.URL.Path == "/v1/waits" {
				waitsReads.Add(1)
			}
			waits.ServeHTTP(w, r)
		})
	}
	rig, clock := t4473RigWith(t, tasks, wrap)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("first drain lines=%q, want one", got)
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(10 * time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if state := rig.h.drainWake[t4473Lane]; state == nil || !state.pending {
		t.Fatalf("changed backlog during cooldown state=%+v, want owed line", state)
	}
	readsAtEdge := taskReads.Load()
	waitsAtEdge := waitsReads.Load()
	for range 3 {
		t4473Sweep(rig)
	}
	if taskReads.Load() != readsAtEdge || waitsReads.Load() != waitsAtEdge {
		t.Fatalf("cooldown swept hk reads: tasks %d→%d, waits %d→%d", readsAtEdge, taskReads.Load(), waitsAtEdge, waitsReads.Load())
	}
	clock.advance(40 * time.Minute)
	tasks[0].ID = 2
	t4473Sweep(rig)
	if state := rig.h.drainWake[t4473Lane]; state == nil || !state.pending {
		t.Fatalf("changed backlog during cooldown state=%+v, want owed line", state)
	}
	clock.advance(20 * time.Minute)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("changed backlog at cooldown expiry sent %q, want one", got)
	}
}

func TestDrainWakeLateConfirmationUpdatesIDsWithoutClearingNewEdge(t *testing.T) {
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}
	rig, clock := t4473Rig(t, tasks)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	var old hubRelayInjectEvent
	select {
	case old = <-rig.agent.relays:
	default:
		t.Fatal("first drain line was not queued")
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig) // busy again before the writer confirms the first line
	clock.advance(10 * time.Minute)
	tasks[0].ID = 2
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig) // the new edge is owed but still inside the cooldown
	if state := rig.h.drainWake[t4473Lane]; state == nil || !state.pending {
		t.Fatalf("new edge state=%+v, want pending", state)
	}
	old.Delivered()
	clock.advance(time.Hour)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("late confirmation cleared newer edge; lines=%q", got)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 2 || !strings.Contains(events[1].Detail, "owed_by=edge") {
		t.Fatalf("late confirmation drain events=%+v, want new edge send", events)
	}
}

func TestDrainWakeClearedUnconfirmedCauseDoesNotLeakToNewEdge(t *testing.T) {
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}
	rig, clock := t4473Rig(t, tasks)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	var old hubRelayInjectEvent
	select {
	case old = <-rig.agent.relays:
	default:
		t.Fatal("first drain line was not queued")
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	tasks[0].State = "deployed"
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if state := rig.h.drainWake[t4473Lane]; state == nil || state.pending {
		t.Fatalf("empty backlog state=%+v, want cleared obligation", state)
	}
	tasks[0].ID, tasks[0].State = 2, "backlog"
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	old.Delivered() // late confirmation from the old, cleared obligation
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("new independent drain lines=%q, want one", got)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 2 || !strings.Contains(events[1].Detail, "owed_by=edge") {
		t.Fatalf("new independent drain events=%+v, want fresh edge cause", events)
	}
}

func TestDrainWakeUnconfirmedLineRepeatsAfterInterval(t *testing.T) {
	rig, clock := t4473Rig(t, []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig) // deliberately leave the line buffered and unconfirmed
	clock.advance(time.Hour + time.Minute)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 2 {
		t.Fatalf("unconfirmed line retries=%q, want two queued copies", got)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 2 || !strings.Contains(events[0].Detail, "owed_by=edge") || !strings.Contains(events[1].Detail, "owed_by=unconfirmed") {
		t.Fatalf("drain events=%+v, want edge then unconfirmed", events)
	}
}

func TestDrainWakeSentEventReportsSortedDrainedJobs(t *testing.T) {
	rig, _ := t4473Rig(t, []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}})
	t4473SetInFlight(rig, t4473Lane, 7)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	events := t4473DrainEvents(rig)
	want := "owed_by=edge drained_jobs=t4473-job-0,t4473-job-1,t4473-job-2,t4473-job-3,t4473-job-4"
	if len(events) != 1 || !strings.Contains(events[0].Detail, want) {
		t.Fatalf("drain events=%+v, want detail containing %q", events, want)
	}
}

// Drain edge: one line when in-flight falls to zero with open backlog; a second
// drain inside the interval waits, and fires once the interval has passed.
func TestDrainWakeOneLinePerIntervalAfterDrain(t *testing.T) {
	rig, clock := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
		{ID: 3, Project: "other", State: "backlog"},
		// Not in work (hk 4631 counts developing as in work): this test pins the interval.
		{ID: 4, Project: "handoffkeep", State: "deployed"},
	})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a lane with work in flight got a drain line: %q", got)
	}
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("drain lines=%q, want exactly [%q]", got, t4473Line)
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	clock.advance(10 * time.Minute)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a second drain inside the interval sent %q", got)
	}
	clock.advance(time.Hour)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("the unchanged deferred drain sent %q", got)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 2 || events[1].Reason != "unchanged_backlog" {
		t.Fatalf("drain events=%+v, want unchanged_backlog after the interval", events)
	}
}

// The backlog is read page by page in ID order: the project's backlog runs past
// hk's first full page, with the priority order of hk's no-cursor read running
// opposite to ID order, so a first page taken without after_id loses the rows
// below its cursor (hk 4473 review).
func TestDrainWakeReadsBacklogPastFirstPage(t *testing.T) {
	tasks := make([]t4473Task, 0, t4473PageLimit*2+2)
	for id := int64(1); id <= t4473PageLimit; id++ {
		tasks = append(tasks, t4473Task{ID: id, Project: "handoffkeep", State: "backlog"})
	}
	for id := int64(t4473PageLimit + 1); id <= t4473PageLimit*2; id++ {
		tasks = append(tasks, t4473Task{ID: id, Project: "handoffkeep", State: "backlog", Priority: 1})
	}
	tasks = append(tasks,
		t4473Task{ID: t4473PageLimit*2 + 1, Project: "handoffkeep", State: "unstarted"},
		t4473Task{ID: t4473PageLimit*2 + 2, Project: "other", State: "backlog"},
	)
	rig, _ := t4473Rig(t, tasks)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	want := "2001 backlog, 0 in work: dispatch the next batch"
	if got := t4473Lines(rig); len(got) != 1 || got[0] != want {
		t.Fatalf("drain lines=%q, want exactly [%q]", got, want)
	}
}

// An hk that predates the project filter ignores it and cannot echo it. Its
// page does not say whose tasks those are, so counting them would wake this
// lane for another project's backlog: the read fails and sends no line.
func TestDrainWakeRefusesUnfilteredTaskList(t *testing.T) {
	rig, _ := t4473RigWith(t, []t4473Task{
		{ID: 1, Project: "other", State: "backlog"},
		{ID: 2, Project: "other", State: "backlog"},
		{ID: 3, Project: "other", State: "unstarted"},
	}, t4473OldTaskServer)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("an unfiltered task list sent %q", got)
	}
}

// A task waiting on the operator (decision 233) is not open backlog: the drain
// counts only the pre-start tasks nobody is blocked on.
func TestDrainWakeSkipsTasksAwaitingDecision(t *testing.T) {
	rig, _ := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog", AwaitingDecision: true},
		{ID: 2, Project: "handoffkeep", State: "unstarted", AwaitingDecision: true},
		{ID: 3, Project: "handoffkeep", State: "backlog"},
		{ID: 4, Project: "handoffkeep", State: "unstarted"},
	})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	want := "2 backlog, 0 in work: dispatch the next batch"
	if got := t4473Lines(rig); len(got) != 1 || got[0] != want {
		t.Fatalf("drain lines=%q, want exactly [%q]", got, want)
	}
}

// A host that reconnects has a hello that empties its active jobs until the
// first heartbeat. The sweep in that gap must not read the empty set as a drain
// (hk 4567, the medium finding on PR #513); the jobs the heartbeat reports
// decide the next drain.
func TestDrainWakeNoLineWhileHostReconnects(t *testing.T) {
	rig, _ := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
	})
	t4473SetInFlight(rig, t4473Lane, 3)
	t4473Sweep(rig)
	rig.h.connect("host-a", "test", "fixture", rig.agent, true)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a sweep between the hello and the first heartbeat sent %q", got)
	}
	heartbeat := func(count int) {
		active := make([]HubActiveJob, 0, count)
		for i := range count {
			active = append(active, HubActiveJob{JobID: "t4567-job-" + strconv.Itoa(i), OwnerLane: t4473Lane})
		}
		rig.h.observeActiveJobs("host-a", active, rig.clock.now)
	}
	heartbeat(3)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a lane with three jobs reported by the heartbeat got a drain line: %q", got)
	}
	heartbeat(0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != "1 backlog, 0 in work: dispatch the next batch" {
		t.Fatalf("drain lines=%q, want exactly one after the heartbeat reports the drain", got)
	}
}

// A drain owed while the interval holds out must survive a hub restart (hk
// 4567, restart loss): the restarted hub sends it once the interval has passed,
// and the interval itself survives the restart.
func TestDrainWakeOwedLineSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
	}
	rig, clock := t4473RigAt(t, path, tasks, nil)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("first drain lines=%q, want one", got)
	}
	tasks[0].ID = 3
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(10 * time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a drain inside the interval sent %q", got)
	}
	if state := rig.h.drainWake[t4473Lane]; state == nil || !state.pending {
		t.Fatalf("changed backlog state=%+v, want owed line before restart", state)
	}
	hk := rig.h.handoffkeep
	if err := rig.h.Close(); err != nil {
		t.Fatal(err)
	}
	rig = t3602Hub(t, path, "default", rig.fake, hk, clock)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("the restarted hub sent %q before the interval passed", got)
	}
	clock.advance(time.Hour)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("the restarted hub's owed drain lines=%q, want exactly [%q]", got, t4473Line)
	}
	events := t4473DrainEvents(rig)
	if len(events) != 1 || !strings.Contains(events[0].Detail, "owed_by=restored") {
		t.Fatalf("restored drain events=%+v, want owed_by=restored", events)
	}
}

// A line queued but never written (the writer exits with the line still
// buffered) stays owed. A restart in that window must still send it once the
// interval has passed (PR #524 review, hk 4567).
func TestDrainWakeLineDroppedBeforeWriteIsOwedAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
	}
	rig, clock := t4473RigAt(t, path, tasks, nil)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	// The line is queued but never read off the channel: the writer never wrote it.
	hk := rig.h.handoffkeep
	if err := rig.h.Close(); err != nil {
		t.Fatal(err)
	}
	rig = t3602Hub(t, path, "default", rig.fake, hk, clock)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("the restarted hub sent %q before the interval passed", got)
	}
	clock.advance(time.Hour)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("the restarted hub's owed drain lines=%q, want exactly [%q]", got, t4473Line)
	}
}

// The owed state is durable before the line is queued: while the store refuses
// writes, a drain queues nothing; once it recovers, the owed line goes out
// (PR #524 review, hk 4567).
func TestDrainWakeNoLineQueuedBeforeOwedIsSaved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
	}
	rig, _ := t4473RigAt(t, path, tasks, nil)
	db := rig.h.inbox.store.db
	for _, trigger := range []string{
		`CREATE TRIGGER t4567_refuse_insert BEFORE INSERT ON drain_wake_lanes BEGIN SELECT RAISE(ABORT, 'refused'); END`,
		`CREATE TRIGGER t4567_refuse_update BEFORE UPDATE ON drain_wake_lanes BEGIN SELECT RAISE(ABORT, 'refused'); END`,
	} {
		if _, err := db.Exec(trigger); err != nil {
			t.Fatal(err)
		}
	}
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a drain queued %q while its owed state could not be saved", got)
	}
	for _, name := range []string{"t4567_refuse_insert", "t4567_refuse_update"} {
		if _, err := db.Exec(`DROP TRIGGER ` + name); err != nil {
			t.Fatal(err)
		}
	}
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("after the store recovered, drain lines=%q, want exactly [%q]", got, t4473Line)
	}
}

// A restart after a line was sent keeps the interval: the restarted hub does
// not send the same line again before relay.drain_wake_interval has passed
// (PR #524 review, hk 4567). The save that orders the queue time before the
// queue cannot be split from its sweep in this harness, so the ordering itself
// is checked by reading the code and by TestDrainWakeNoLineQueuedBeforeOwedIsSaved.
func TestDrainWakeRestartAfterWriteKeepsInterval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
	}
	rig, clock := t4473RigAt(t, path, tasks, nil)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("first drain lines=%q, want one", got)
	}
	hk := rig.h.handoffkeep
	if err := rig.h.Close(); err != nil {
		t.Fatal(err)
	}
	rig = t3602Hub(t, path, "default", rig.fake, hk, clock)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("the restarted hub sent %q inside the interval", got)
	}
}

// A save that fails must be retried on a later sweep, not forgotten: the drain
// sets pending while the store refuses the write, the store recovers, and a
// restart then still owes the line (PR #524 review, hk 4567).
func TestDrainWakeFailedSaveIsRetried(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
	}
	rig, clock := t4473RigAt(t, path, tasks, nil)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 {
		t.Fatalf("first drain lines=%q, want one", got)
	}
	tasks[0].ID = 3 // changed backlog must remain owed while the store is unavailable
	// Busy again, then the store refuses writes while the next drain marks its line owed.
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	db := rig.h.inbox.store.db
	if _, err := db.Exec(`CREATE TRIGGER t4567_refuse BEFORE INSERT ON drain_wake_lanes BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TRIGGER t4567_refuse_update BEFORE UPDATE ON drain_wake_lanes BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
		t.Fatal(err)
	}
	clock.advance(10 * time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	// The store recovers; a sweep with no drain change must still write the owed line.
	if _, err := db.Exec(`DROP TRIGGER t4567_refuse`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DROP TRIGGER t4567_refuse_update`); err != nil {
		t.Fatal(err)
	}
	t4473Sweep(rig)
	hk := rig.h.handoffkeep
	if err := rig.h.Close(); err != nil {
		t.Fatal(err)
	}
	rig = t3602Hub(t, path, "default", rig.fake, hk, clock)
	t4473SetInFlight(rig, t4473Lane, 0)
	clock.advance(time.Hour)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("after a failed save and a restart, drain lines=%q, want exactly [%q]", got, t4473Line)
	}
}

// hk 4631: the in-work count includes the hk tasks of the lane's project that
// are developing or reviewing, not only the heartbeat's active jobs. The
// heartbeat drops live jobs (its 32-entry cap, its idle retirement), so it can
// read zero while hk still shows claimed work. The line waits until hk shows
// none, then goes out.
func TestDrainWakeWaitsForHkInWork(t *testing.T) {
	busy := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
		{ID: 3, Project: "handoffkeep", State: "developing"},
		{ID: 4, Project: "handoffkeep", State: "developing"},
		{ID: 5, Project: "handoffkeep", State: "reviewing"},
		// Awaiting an operator decision: blocked, so not in work.
		{ID: 6, Project: "handoffkeep", State: "reviewing", AwaitingDecision: true},
		{ID: 7, Project: "other", State: "developing"},
		{ID: 8, Project: "handoffkeep", Lane: "other-design", State: "developing"},
		{ID: 9, Project: "handoffkeep", State: "developing"},
	}
	drainedView := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "unstarted"},
		{ID: 3, Project: "handoffkeep", State: "deployed"},
		{ID: 4, Project: "handoffkeep", State: "deployed"},
		{ID: 5, Project: "handoffkeep", State: "deployed"},
		{ID: 6, Project: "handoffkeep", State: "reviewing", AwaitingDecision: true},
		{ID: 7, Project: "other", State: "developing"},
		{ID: 8, Project: "handoffkeep", Lane: "other-design", State: "deployed"},
		{ID: 9, Project: "handoffkeep", State: "deployed"},
	}
	var drained atomic.Bool
	waits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"wait:9","task_id":9}]}]}`
	// Before drained is set the hk fake answers from busy; after, from drainedView.
	wrap := func(next http.Handler) http.Handler {
		after := t4473Handler(next, drainedView)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if drained.Load() {
				after.ServeHTTP(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	rig, _ := t4473RigWith(t, busy, func(next http.Handler) http.Handler {
		return t4473WaitsServer(0, waits)(wrap(next))
	})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a drain line went out while hk shows three tasks in work: %q", got)
	}
	drained.Store(true)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != t4473Line {
		t.Fatalf("after hk's work finished, drain lines=%q, want exactly [%q]", got, t4473Line)
	}
}

// Nothing open for the project: a drain sends nothing.
func TestDrainWakeSilentWithoutOpenBacklog(t *testing.T) {
	rig, _ := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "developing"},
		{ID: 2, Project: "other", State: "backlog"},
	})
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a drain with no open backlog sent %q", got)
	}
}

// relay.drain_wake_interval and relay.drain_wake_threshold parse and refuse as
// documented: the interval defaults to 1h and is 10m..24h; the threshold is 0..10.
func TestDrainWakeConfig(t *testing.T) {
	base := "default: interrupt\n"
	policy, err := parseDeliveryPolicy([]byte(base))
	if err != nil {
		t.Fatalf("default policy refused: %v", err)
	}
	if policy.Relay.drainWakeInterval != defaultDrainWakeInterval || policy.Relay.DrainWakeThreshold != 0 {
		t.Fatalf("defaults interval=%v threshold=%d, want %v and 0", policy.Relay.drainWakeInterval, policy.Relay.DrainWakeThreshold, defaultDrainWakeInterval)
	}
	for _, good := range []string{
		"relay:\n  drain_wake_interval: 30m\n  drain_wake_threshold: 2\n",
		"relay:\n  drain_wake_interval: 10m\n",
		"relay:\n  drain_wake_interval: 24h\n  drain_wake_threshold: 10\n",
	} {
		if _, err := parseDeliveryPolicy([]byte(base + good)); err != nil {
			t.Fatalf("policy %q refused: %v", good, err)
		}
	}
	for _, bad := range []string{
		"relay:\n  drain_wake_interval: 9m\n",
		"relay:\n  drain_wake_interval: 25h\n",
		"relay:\n  drain_wake_interval: soon\n",
		"relay:\n  drain_wake_threshold: -1\n",
		"relay:\n  drain_wake_threshold: 11\n",
	} {
		if _, err := parseDeliveryPolicy([]byte(base + bad)); err == nil {
			t.Fatalf("policy %q was accepted", bad)
		}
	}
}

// drainWakeConnectAt connects host-a at the clock's now and stamps its connect
// time as a real first hello does. The rig seeds host-a's record with no
// stateSince, and a repeated hello keeps that value, so the test sets it here.
func drainWakeConnectAt(rig *t3602Rig, clock *t3602Clock) {
	rig.h.connect("host-a", "test", "fixture", rig.agent, true)
	rig.h.mu.Lock()
	rig.h.nodes["host-a"].stateSince = clock.Now()
	rig.h.mu.Unlock()
}

// A host that connected 10 s ago and has not yet reported its active jobs is
// inside drainWakeReportGrace (hk 8210): the sweep is skipped (it never reaches
// a lane, so drainWake gains no entry), counts no silent error, and sends no line.
func TestDrainWakeReportGraceYoungUnreportedNoSilentError(t *testing.T) {
	rig, clock := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
	})
	drainWakeConnectAt(rig, clock)
	clock.advance(10 * time.Second)
	t4473Sweep(rig)
	if got := len(rig.h.drainWake); got != 0 {
		t.Fatalf("a sweep 10s after connect, before the first report, reached %d lanes", got)
	}
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("a sweep 10s after connect, before the first report, sent %q", got)
	}
	if got := rig.h.loopSnapshot()[loopLaneStallDrainWake].SilentErrors; got != 0 {
		t.Fatalf("silent errors=%d 10s after connect, want 0", got)
	}
}

// A host still unreported past drainWakeReportGrace since its connect keeps
// the sweep skipped and counts one silent error, as the skip did before the
// grace existed (hk 8210).
func TestDrainWakeReportGraceOverdueCountsSilentError(t *testing.T) {
	rig, clock := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
	})
	drainWakeConnectAt(rig, clock)
	clock.advance(drainWakeReportGrace + time.Second)
	t4473Sweep(rig)
	if got := len(rig.h.drainWake); got != 0 {
		t.Fatalf("an overdue unreported host let the sweep reach %d lanes", got)
	}
	if got := rig.h.loopSnapshot()[loopLaneStallDrainWake].SilentErrors; got != 1 {
		t.Fatalf("silent errors=%d past the grace, want 1", got)
	}
}

// Once every connected host has reported, the sweep runs again (it reaches
// the lane) and the silent streak clears (hk 8210): the next overdue host
// counts afresh.
func TestDrainWakeReportGraceClearsStreakWhenReported(t *testing.T) {
	rig, clock := t4473Rig(t, []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
	})
	drainWakeConnectAt(rig, clock)
	clock.advance(drainWakeReportGrace + time.Second)
	t4473Sweep(rig)
	const key = "hub_drain_wake.go:unreported"
	st := rig.h.loopLedger()
	st.mu.Lock()
	_, streaking := st.silentStreak[key]
	st.mu.Unlock()
	if !streaking {
		t.Fatalf("overdue unreported host did not open a silent streak")
	}
	rig.h.observeActiveJobs("host-a", nil, clock.Now())
	t4473Sweep(rig)
	if got := len(rig.h.drainWake); got == 0 {
		t.Fatalf("sweep did not reach the lane once every host reported")
	}
	st.mu.Lock()
	_, streaking = st.silentStreak[key]
	st.mu.Unlock()
	if streaking {
		t.Fatalf("silent streak still open after every host reported")
	}
}

// hk 9733: a drain that finds no dispatchable task forgets the confirmed ID
// set, so the same ID returning after a hold (released) owes a line.
func TestDrainWakeEmptyDrainClearsRememberedIDs(t *testing.T) {
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}
	holdWaits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"wait:1","task_id":1}]}]}`
	var held atomic.Bool
	wrap := func(next http.Handler) http.Handler {
		hold := t4473WaitsServer(0, holdWaits)(next)
		free := t4473WaitsServer(0, t4473EmptyWaits)(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if held.Load() {
				hold.ServeHTTP(w, r)
				return
			}
			free.ServeHTTP(w, r)
		})
	}
	rig, clock := t4473RigWith(t, tasks, wrap)
	const want = "1 backlog, 0 in work: dispatch the next batch"
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	if got := t4473Lines(rig); len(got) != 1 || got[0] != want {
		t.Fatalf("first drain lines=%q, want [%q]", got, want)
	}

	held.Store(true)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig) // task 1 held: the drain finds nothing to dispatch
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("held drain sent %q", got)
	}
	if state := rig.h.drainWake[t4473Lane]; state == nil || state.pending {
		t.Fatalf("held drain state=%+v, want no owed line", state)
	}

	held.Store(false)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig) // task 1 released: the same ID is dispatchable again
	if got := t4473Lines(rig); len(got) != 1 || got[0] != want {
		t.Fatalf("released drain lines=%q, want [%q]", got, want)
	}
}

// hk 9733: a line for {1} queued but never confirmed, then an empty drain,
// then its late confirmation. The confirmation must not restore {1}, so a later
// drain that sees {1} again owes a line.
func TestDrainWakeLateConfirmationAfterEmptyDrainDoesNotRestoreIDs(t *testing.T) {
	tasks := []t4473Task{{ID: 1, Project: "handoffkeep", State: "backlog"}}
	holdWaits := `{"sections":[{"key":"waiting_on","count":1,"rows":[{"key":"wait:1","task_id":1}]}]}`
	var held atomic.Bool
	wrap := func(next http.Handler) http.Handler {
		hold := t4473WaitsServer(0, holdWaits)(next)
		free := t4473WaitsServer(0, t4473EmptyWaits)(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if held.Load() {
				hold.ServeHTTP(w, r)
				return
			}
			free.ServeHTTP(w, r)
		})
	}
	rig, clock := t4473RigWith(t, tasks, wrap)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	var old hubRelayInjectEvent
	select {
	case old = <-rig.agent.relays:
	default:
		t.Fatal("first drain line was not queued")
	}

	held.Store(true)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig) // empty observation while the first line is unconfirmed
	if got := t4473Lines(rig); len(got) != 0 {
		t.Fatalf("empty drain sent %q", got)
	}

	old.Delivered() // late confirmation of the older line
	t4473Sweep(rig) // the sweep that applies the writer's confirmation

	held.Store(false)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	clock.advance(time.Hour + time.Minute)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	const want = "1 backlog, 0 in work: dispatch the next batch"
	if got := t4473Lines(rig); len(got) != 1 || got[0] != want {
		t.Fatalf("drain after late confirmation lines=%q, want [%q]", got, want)
	}
}
