package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeHandoffkeep records every request in arrival order so a test can assert
// the persist/inject/deliver sequence rather than only its effects.
type fakeHandoffkeep struct {
	mu     sync.Mutex
	calls  []fakeHandoffkeepCall
	nextID int64
	status int
	stored []handoffkeepRelayEvent
	// rows models handoffkeep's idempotency index, keyed by the documented
	// five fields. A POST that collides updates only attempts and replies 200.
	rows       map[string]*handoffkeepRelayEvent
	ownerLane  string
	undelivere []handoffkeepRelayEvent
	// deliveredTo is handoffkeep's delivered_to for each closed row.
	deliveredTo map[int64]string
	// receivedAt, when set, is the received_at the fake stamps on a row it
	// creates, as handoffkeep does (hk 6994).
	receivedAt func() time.Time
	// deliveredStatus, when set, is the reply to every /delivered POST, and
	// a non-200 closes nothing.
	deliveredStatus int
	// deliveredFailIDs fails /delivered for the named row ids only, so a
	// test can make one row's retire write fail while every other write to
	// the store succeeds (#1034).
	deliveredFailIDs map[int64]bool
	// failPostOwnerLane, when set, fails POST /v1/relay/events whose body
	// owner_lane equals it — e.g. the hub/unconfirmed marker lane, to make
	// only the marker write fail (#1034).
	failPostOwnerLane string
	// failGetKind, when set, fails GET /v1/relay/events listings whose kind
	// query equals it and that are not the undelivered listing — the
	// transport-id lookup the unconfirmed mark makes through
	// listRelayEvents, while the by-id re-read (no kind) and the undelivered
	// listing still succeed (#1034).
	failGetKind string
	// getLaneEventStatus, when set, is the reply to GET /v1/relay/events
	// queries filtering kind=lane.event — the contract probe the inbox
	// flush runs at startup. It answers before any listing logic.
	getLaneEventStatus int
	// retiredMarkerStaysUndelivered models a listed row that already carries
	// the retire marker: a /delivered POST whose pane is replay-retired:*
	// persists delivered_to but leaves delivered_at unset, so the row keeps
	// arriving in the undelivered listing. Current handoffkeep writes both
	// columns together and never produces this state; the flag exists so the
	// hub-side marker guard is exercised against a server whose retire write
	// the listing does not observe (#658).
	retiredMarkerStaysUndelivered bool
	// commentStatus, when set, is the reply to every POST /v1/tasks/{id}/comments,
	// so a test can fail the spawn-failure task comment and watch it retry.
	commentStatus int
	// comments records every task comment body in arrival order, keyed by the
	// task id path the POST named.
	comments []fakeHandoffkeepComment
	// observe runs at the start of every request, before any reply, so a test
	// can inspect hub state at the exact moment handoffkeep is called.
	observe func(method, path string)
	// observeQuery runs right after observe and additionally sees the raw
	// query string, so a test can gate calls that differ only in the query
	// — an undelivered listing page versus a one-row re-read (#1034).
	observeQuery func(method, path, rawQuery string)
	// One-time-action wait model (hk 5250): POST /v1/intake anchors,
	// POST /v1/tasks/{id}/waits[/{wait}/clear] waits and GET /v1/waits reads.
	// intakeStatus, waitStatus, clearStatus and waitsStatus, when set to a
	// non-2xx, fail that route; 0 answers success. waitCommitStatus is an
	// ambiguous open: the wait commits, and the reply is this status.
	intakeStatus     int
	waitStatus       int
	waitCommitStatus int
	clearStatus      int
	waitsStatus      int
	// decisionRowTasks lists tasks that also carry an open decision request, which
	// handoffkeep lists under needs_operator as a decision:<ref> row with
	// on_kind operator. waitsPadBytes adds one unrelated decision row of that
	// size ahead of the rows, so the section outgrows any fixed body cap.
	decisionRowTasks map[int64]bool
	waitsPadBytes    int
	intakeTasks      map[string]*fakeHkAnchor
	hkNextTaskID     int64
	hkDeadTasks      map[int64]bool
	hkWaits          []*fakeHkWait
	hkNextWaitID     int64
}

type fakeHandoffkeepCall struct {
	Method string
	Path   string
	Query  string
	Body   map[string]any
}

type fakeHandoffkeepComment struct {
	TaskPath string
	Body     string
}

// fakeHkAnchor is one intake task the fake holds, keyed by (source, source_ref).
type fakeHkAnchor struct {
	ID    int64
	Ref   string
	State string
}

// fakeHkWait is one task_waits row; Cleared models cleared_at being set.
type fakeHkWait struct {
	ID      int64
	TaskID  int64
	OnKind  string
	OnRef   string
	Reason  string
	Cleared bool
}

func newFakeHandoffkeep(t *testing.T) (*fakeHandoffkeep, *handoffkeepRelayClient, func()) {
	t.Helper()
	fake := &fakeHandoffkeep{nextID: 100, status: http.StatusCreated, rows: map[string]*handoffkeepRelayEvent{}}
	server := httptest.NewServer(fake)
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: server.URL, Token: "test-token"}, server.Client())
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	return fake, client, server.Close
}

func (f *fakeHandoffkeep) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/v1/waits" {
		f.serveWaitsRead(w, r)
		return
	}
	body := map[string]any{}
	if raw, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20)); len(raw) > 0 {
		_ = json.Unmarshal(raw, &body)
	}
	f.mu.Lock()
	f.calls = append(f.calls, fakeHandoffkeepCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Body: body})
	status := f.status
	observe := f.observe
	observeQuery := f.observeQuery
	f.mu.Unlock()
	if observe != nil {
		observe(r.Method, r.URL.Path)
	}
	if observeQuery != nil {
		observeQuery(r.Method, r.URL.Path, r.URL.RawQuery)
	}
	switch {
	case r.Method == http.MethodGet:
		f.mu.Lock()
		query := r.URL.Query()
		if f.getLaneEventStatus != 0 && query.Get("kind") == "lane.event" {
			f.mu.Unlock()
			w.WriteHeader(f.getLaneEventStatus)
			return
		}
		if f.failGetKind != "" && query.Get("kind") == f.failGetKind && query.Get("undelivered") == "" {
			f.mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
			return
		}
		var pending []handoffkeepRelayEvent
		if query.Get("undelivered") != "" {
			for _, seeded := range f.undelivere {
				// A seeded row closed since (delivered or retired) leaves
				// the undelivered listing, as handoffkeep's own does.
				if row := f.rows[fakeHandoffkeepStoredKey(seeded)]; row == nil || row.DeliveredAt == "" {
					listed := seeded
					if row != nil {
						// The durable row is the listing's source of truth:
						// a marker written after seeding (delivered_to) is
						// on it, not on the seed.
						listed.DeliveredAt, listed.DeliveredTo = row.DeliveredAt, row.DeliveredTo
					}
					pending = append(pending, listed)
				}
			}
			if len(f.undelivere) == 0 {
				for _, row := range f.rows {
					if row.DeliveredAt == "" {
						pending = append(pending, *row)
					}
				}
			}
		} else {
			for _, row := range f.rows {
				pending = append(pending, *row)
			}
		}
		kind := query.Get("kind")
		lane := query.Get("lane")
		afterID, _ := strconv.ParseInt(query.Get("after_id"), 10, 64)
		limit, _ := strconv.Atoi(query.Get("limit"))
		if limit <= 0 {
			limit = handoffkeepReplayLimit
		}
		filtered := pending[:0]
		for _, record := range pending {
			if (kind != "" && record.Kind != kind) || (lane != "" && record.OwnerLane != lane) || record.ID <= afterID {
				continue
			}
			filtered = append(filtered, record)
		}
		sort.Slice(filtered, func(i, j int) bool { return filtered[i].ID < filtered[j].ID })
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		pending = filtered
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"events": pending})
	case strings.HasSuffix(r.URL.Path, "/delivered"):
		f.mu.Lock()
		deliveredStatus := f.deliveredStatus
		failIDs := f.deliveredFailIDs
		f.mu.Unlock()
		idText := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/relay/events/"), "/delivered")
		id, idErr := strconv.ParseInt(idText, 10, 64)
		if deliveredStatus != 0 && deliveredStatus != http.StatusOK {
			w.WriteHeader(deliveredStatus)
			return
		}
		if idErr == nil && failIDs[id] {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if idErr == nil {
			f.mu.Lock()
			for _, row := range f.rows {
				if row.ID == id {
					// First-write-wins like the real store: a row that is
					// already delivered keeps its first delivered_to and
					// delivered_at; the second /delivered still answers 200.
					if row.DeliveredAt == "" {
						row.DeliveredTo = asString(body["machine"]) + "/" + asString(body["pane"])
						if !(f.retiredMarkerStaysUndelivered && strings.HasPrefix(asString(body["pane"]), "replay-retired:")) {
							row.DeliveredAt = "2026-09-05T00:00:00Z"
						}
						if f.deliveredTo == nil {
							f.deliveredTo = map[int64]string{}
						}
						f.deliveredTo[id] = row.DeliveredTo
					}
					break
				}
			}
			f.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/comments"):
		f.mu.Lock()
		reply := f.commentStatus
		count := len(f.comments)
		if reply == 0 {
			f.comments = append(f.comments, fakeHandoffkeepComment{TaskPath: r.URL.Path, Body: asString(body["body"])})
			count = len(f.comments)
		}
		f.mu.Unlock()
		if reply == 0 {
			reply = http.StatusCreated
		}
		w.WriteHeader(reply)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": count, "task_id": 0, "body": asString(body["body"]), "author": "svc-panewire"})

	case r.Method == http.MethodPost && r.URL.Path == "/v1/intake":
		f.mu.Lock()
		reply := f.intakeStatus
		if reply == 0 || reply == http.StatusOK || reply == http.StatusCreated {
			if f.intakeTasks == nil {
				f.intakeTasks = map[string]*fakeHkAnchor{}
			}
			ref := asString(body["source_ref"])
			key := asString(body["source"]) + "\x00" + ref
			anchor, exists := f.intakeTasks[key]
			created := false
			if !exists {
				f.hkNextTaskID++
				anchor = &fakeHkAnchor{ID: f.hkNextTaskID, Ref: ref, State: "triage"}
				f.intakeTasks[key] = anchor
				created = true
			}
			status := http.StatusOK
			if created {
				status = http.StatusCreated
			}
			payload := map[string]any{"created": created, "task": map[string]any{
				"id": anchor.ID, "state": anchor.State, "lane": asString(body["lane"]),
				"title": asString(body["title"]), "body_doc": asString(body["body"]),
			}}
			f.mu.Unlock()
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
			return
		}
		f.mu.Unlock()
		w.WriteHeader(reply)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
		return
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/waits"):
		taskID, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/tasks/"), "/waits"), 10, 64)
		f.mu.Lock()
		reply := f.waitStatus
		if reply == 0 || reply == http.StatusOK || reply == http.StatusCreated {
			if f.hkDeadTasks[taskID] {
				f.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"error":"not_found"}`)
				return
			}
			var open *fakeHkWait
			for _, wait := range f.hkWaits {
				if wait.TaskID == taskID && wait.OnKind == asString(body["on_kind"]) && wait.OnRef == asString(body["on_ref"]) && !wait.Cleared {
					open = wait
					break
				}
			}
			if open == nil {
				f.hkNextWaitID++
				open = &fakeHkWait{ID: f.hkNextWaitID, TaskID: taskID, OnKind: asString(body["on_kind"]), OnRef: asString(body["on_ref"])}
				f.hkWaits = append(f.hkWaits, open)
			}
			open.Reason = asString(body["reason"])
			payload := map[string]any{"id": open.ID, "task_id": taskID, "on_kind": open.OnKind, "on_ref": open.OnRef, "reason": open.Reason}
			commitReply := f.waitCommitStatus
			f.mu.Unlock()
			if commitReply == 0 {
				commitReply = http.StatusOK
			}
			w.WriteHeader(commitReply)
			_ = json.NewEncoder(w).Encode(payload)
			return
		}
		f.mu.Unlock()
		w.WriteHeader(reply)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
		return
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/clear"):
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		var taskID, waitID int64
		if len(parts) == 6 {
			taskID, _ = strconv.ParseInt(parts[2], 10, 64)
			waitID, _ = strconv.ParseInt(parts[4], 10, 64)
		}
		f.mu.Lock()
		reply := f.clearStatus
		if reply == 0 {
			if f.hkDeadTasks[taskID] {
				f.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"error":"not_found"}`)
				return
			}
			var found *fakeHkWait
			for _, wait := range f.hkWaits {
				if wait.ID == waitID && wait.TaskID == taskID {
					found = wait
					break
				}
			}
			if found == nil {
				f.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"error":"task_wait_not_found"}`)
				return
			}
			changed := !found.Cleared
			found.Cleared = true
			payload := map[string]any{"changed": changed, "wait": map[string]any{"id": found.ID, "task_id": taskID}}
			f.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(payload)
			return
		}
		f.mu.Unlock()
		w.WriteHeader(reply)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
		return
	default:
		if status != http.StatusCreated && status != http.StatusOK {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
			return
		}
		f.mu.Lock()
		failLane := f.failPostOwnerLane
		f.mu.Unlock()
		if failLane != "" && asString(body["owner_lane"]) == failLane {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
			return
		}
		f.mu.Lock()
		key := fakeHandoffkeepBodyKey(body)
		row, duplicate := f.rows[key]
		if duplicate {
			// The documented contract: a duplicate POST updates only attempts
			// and returns the original row with 200.
			row.Attempts++
			status = http.StatusOK
		} else {
			f.nextID++
			row = &handoffkeepRelayEvent{ID: f.nextID, Kind: asString(body["kind"]), JobID: asString(body["job_id"]),
				Epoch: asInt(body["epoch"]), OwnerLane: asString(body["owner_lane"]), ReportPath: asString(body["report_path"]), ReportLastLine: asString(body["report_last_line"]),
				Question: asString(body["question"]), Machine: asString(body["machine"]), PaneID: asString(body["pane_id"]), Head: asString(body["head"]), PR: asString(body["pr"]),
				Reason: asString(body["reason"]), EventID: asString(body["event_id"]), Text: asString(body["text"]), EventTime: asString(body["event_time"]), Attempts: 1}
			if f.receivedAt != nil {
				row.ReceivedAt = f.receivedAt().UTC().Format(time.RFC3339Nano)
			}
			if f.ownerLane != "" {
				row.OwnerLane = f.ownerLane
			}
			f.rows[key] = row
			f.stored = append(f.stored, *row)
		}
		stored := *row
		f.mu.Unlock()
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(stored)
	}
}

// fakeHandoffkeepRowKey is handoffkeep's idempotency key, in the field order
// the node outbox and the hub dedupe key both use.
func fakeHandoffkeepRowKey(kind, jobID string, epoch int, reportPath, reason string) string {
	return kind + "\x00" + jobID + "\x00" + strconv.Itoa(epoch) + "\x00" + reportPath + "\x00" + reason
}

func fakeHandoffkeepLaneEventKey(lane, eventID string) string {
	return "lane.event\x00" + lane + "\x00" + eventID
}

func fakeHandoffkeepBodyKey(body map[string]any) string {
	if asString(body["kind"]) == "lane.event" {
		return fakeHandoffkeepLaneEventKey(asString(body["owner_lane"]), asString(body["event_id"]))
	}
	return fakeHandoffkeepRowKey(asString(body["kind"]), asString(body["job_id"]), asInt(body["epoch"]), asString(body["report_path"]), asString(body["reason"]))
}

func fakeHandoffkeepStoredKey(row handoffkeepRelayEvent) string {
	if row.Kind == "lane.event" {
		return fakeHandoffkeepLaneEventKey(row.OwnerLane, row.EventID)
	}
	return fakeHandoffkeepRowKey(row.Kind, row.JobID, row.Epoch, row.ReportPath, row.Reason)
}

// seedUndelivered puts rows handoffkeep already holds behind both the
// undelivered listing and the idempotency index, so a hub that re-POSTs one of
// them gets 200 with attempts+1 rather than a new row.
func (f *fakeHandoffkeep) seedUndelivered(records ...handoffkeepRelayEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, record := range records {
		row := record
		f.rows[fakeHandoffkeepStoredKey(row)] = &row
		f.undelivere = append(f.undelivere, row)
		if row.ID > f.nextID {
			f.nextID = row.ID
		}
	}
}

// attemptsFor reports the durable attempt counter for one row.
func (f *fakeHandoffkeep) attemptsFor(kind, jobID string, epoch int, reportPath, reason string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, exists := f.rows[fakeHandoffkeepRowKey(kind, jobID, epoch, reportPath, reason)]
	if !exists {
		return -1
	}
	return row.Attempts
}

func (f *fakeHandoffkeep) laneAttemptsFor(lane, eventID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, exists := f.rows[fakeHandoffkeepLaneEventKey(lane, eventID)]
	if !exists {
		return -1
	}
	return row.Attempts
}

func (f *fakeHandoffkeep) queries(path string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []string{}
	for _, call := range f.calls {
		if call.Method == http.MethodGet && call.Path == path {
			out = append(out, call.Query)
		}
	}
	return out
}

// rowCount is how many distinct rows handoffkeep holds. A resend or an attempt
// bump must never change it.
func (f *fakeHandoffkeep) rowCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.rows)
}

// oneTimeAnchors lists the intake anchors whose source_ref is ref or a
// dead-anchor descendant of it (ref+"/d<id>" chains).
func (f *fakeHandoffkeep) oneTimeAnchors(ref string) []*fakeHkAnchor {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*fakeHkAnchor
	for _, anchor := range f.intakeTasks {
		if anchor.Ref == ref || strings.HasPrefix(anchor.Ref, ref+"/d") {
			out = append(out, anchor)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// openOperatorWaits lists the uncleaned operator waits.
func (f *fakeHandoffkeep) openOperatorWaits() []*fakeHkWait {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*fakeHkWait
	for _, wait := range f.hkWaits {
		if wait.OnKind == "operator" && !wait.Cleared {
			out = append(out, wait)
		}
	}
	return out
}

// allWaits lists every wait row, cleared or not.
func (f *fakeHandoffkeep) allWaits() []*fakeHkWait {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*fakeHkWait, len(f.hkWaits))
	copy(out, f.hkWaits)
	return out
}

// serveWaitsRead answers GET /v1/waits the way handoffkeep does: every section
// is listed, and each carries its count and rows. Only the needs_operator
// section holds the fake's open operator waits, since that is the kind a hand
// wait with on_kind "operator" sorts into. waitsStatus fails the read.
func (f *fakeHandoffkeep) serveWaitsRead(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	reply := f.waitsStatus
	rows := []map[string]any{}
	if f.waitsPadBytes > 0 {
		rows = append(rows, map[string]any{"key": "decision:dr-pad", "task_id": int64(999999), "on_kind": "operator", "reason": strings.Repeat("x", f.waitsPadBytes), "section": "needs_operator"})
	}
	for taskID := range f.decisionRowTasks {
		rows = append(rows, map[string]any{"key": "decision:dr-" + strconv.FormatInt(taskID, 10), "task_id": taskID, "on_kind": "operator", "section": "needs_operator"})
	}
	for _, wait := range f.hkWaits {
		if wait.OnKind == "operator" && !wait.Cleared {
			rows = append(rows, map[string]any{"key": "wait:" + strconv.FormatInt(wait.ID, 10), "task_id": wait.TaskID, "on_kind": wait.OnKind, "section": "needs_operator"})
		}
	}
	f.mu.Unlock()
	if reply != 0 && reply != http.StatusOK {
		w.WriteHeader(reply)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
		return
	}
	sections := []map[string]any{
		{"key": "needs_operator", "count": len(rows), "rows": rows},
		{"key": "failed_start", "count": 0, "rows": []any{}},
		{"key": "waiting_on", "count": 0, "rows": []any{}},
		{"key": "idle_started", "count": 0, "rows": []any{}},
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"section": r.URL.Query().Get("section"), "sections": sections})
}

// settleOneTimeAnchor moves every anchor under ref to a settled state,
// modelling the desk declining or closing it.
func (f *fakeHandoffkeep) settleOneTimeAnchor(ref, state string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, anchor := range f.intakeTasks {
		if anchor.Ref == ref || strings.HasPrefix(anchor.Ref, ref+"/d") {
			anchor.State = state
		}
	}
}

// dropOneTimeAnchor removes the anchor's intake row and marks its task dead,
// modelling handoffkeep losing the task: re-intake then creates a fresh one.
func (f *fakeHandoffkeep) dropOneTimeAnchor(ref string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hkDeadTasks == nil {
		f.hkDeadTasks = map[int64]bool{}
	}
	for key, anchor := range f.intakeTasks {
		if anchor.Ref == ref || strings.HasPrefix(anchor.Ref, ref+"/d") {
			f.hkDeadTasks[anchor.ID] = true
			delete(f.intakeTasks, key)
			for _, wait := range f.hkWaits {
				if wait.TaskID == anchor.ID {
					wait.Cleared = true
				}
			}
		}
	}
}

// oneTimeCallCount counts requests whose path ends with suffix.
func (f *fakeHandoffkeep) oneTimeCallCount(method, suffix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, call := range f.calls {
		if call.Method == method && strings.HasSuffix(call.Path, suffix) {
			total++
		}
	}
	return total
}

func asString(value any) string {
	text, _ := value.(string)
	return text
}

func asInt(value any) int {
	number, _ := value.(float64)
	return int(number)
}

func (f *fakeHandoffkeep) sequence() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.calls))
	for _, call := range f.calls {
		out = append(out, call.Method+" "+call.Path)
	}
	return out
}

func (f *fakeHandoffkeep) count(method, path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, call := range f.calls {
		if call.Method == method && call.Path == path {
			total++
		}
	}
	return total
}

func r20LanesFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "lanes.json")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func r20Hub(t *testing.T, lanes string, handoffkeep *handoffkeepRelayClient, logs io.Writer) *HubServer {
	t.Helper()
	logger := slog.Default()
	if logs != nil {
		logger = slog.New(slog.NewTextHandler(logs, nil))
	}
	hub, err := NewHubServer(HubServerConfig{
		Tokens:          map[string]string{"operator": "op", "host-a": "node"},
		ReportRelayPath: r20LanesFile(t, lanes),
		Logger:          logger,
		handoffkeep:     handoffkeep,
	})
	if err != nil {
		t.Fatal(err)
	}
	return hub
}

// TE1 walks the whole cursor: emit file, node socket push, hub receipt,
// persistence, injection, node acknowledgement, delivery marking.
func TestR20EmitToDeliveredCursorInOrder(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"}}}`, client, nil)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}

	// A worker emits: the file lands first, then the daemon queue carries it.
	inbox := t.TempDir()
	if code := runEmitCLI([]string{"--kind", "job.completed", "--job", "r20-cursor", "--report", "report.md", "--owner-lane", "lane-a", "--label", "agent-a", "--host", "host-a", "--report-last-line", "VERDICT: DONE", "--inbox-root", inbox}, io.Discard, io.Discard, CLIConfig{SocketPath: filepath.Join(t.TempDir(), "absent.sock")}); code != ExitOK {
		t.Fatalf("emit code=%d", code)
	}
	node := &HubClient{jobsInboxRoot: inbox, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{}, assignedJobs: map[string]uint64{}, events: make(chan hubClientEvent, 4)}
	queued := node.jobCompletionEvents()
	if len(queued) != 1 {
		t.Fatalf("node produced %d relay events", len(queued))
	}
	completion, ok := decodeHubJobCompletionPayload(queued[0].Payload)
	if !ok {
		t.Fatalf("payload=%s", queued[0].Payload)
	}

	// The relay path is synchronous, so an injection queued before the POST is
	// visible on the agent channel at the moment handoffkeep is called.
	injectedBeforePersist := -1
	fake.mu.Lock()
	fake.observe = func(method, path string) {
		if method == http.MethodPost && path == "/v1/relay/events" {
			injectedBeforePersist = len(agent.relays)
		}
	}
	fake.mu.Unlock()

	hub.relayJobCompletion(completion)

	if injectedBeforePersist != 0 {
		t.Fatalf("relay.inject queued before POST /v1/relay/events (relays pending at persist time = %d, want 0)", injectedBeforePersist)
	}
	select {
	case directive := <-agent.relays:
		if directive.Pane != "w1:p1" {
			t.Fatalf("directive=%+v", directive)
		}
	case <-time.After(time.Second):
		t.Fatal("relay was not injected")
	}
	select {
	case persisted := <-agent.persisted:
		if persisted.EventID == 0 || persisted.Kind != "job.completed" {
			t.Fatalf("persisted=%+v", persisted)
		}
	case <-time.After(time.Second):
		t.Fatal("node was not told the record is persisted")
	}
	acknowledged := hub.acknowledgeRelayPendingForTest(t, "host-a", relayAckPayload{JobID: "r20-cursor", Pane: "w1:p1"})
	hub.markRelayEventDelivered(acknowledged)

	got := fake.sequence()
	want := []string{"POST /v1/relay/events", "POST /v1/relay/events/101/delivered"}
	if len(got) != len(want) {
		t.Fatalf("handoffkeep calls=%v want=%v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("handoffkeep call %d = %q, want %q (full sequence %v)", index, got[index], want[index], got)
		}
	}
	// The POST must precede the injection, not merely accompany it.
	fake.mu.Lock()
	body := fake.calls[0].Body
	fake.mu.Unlock()
	if body["owner_lane"] != "lane-a" || body["machine"] != "host-a" || body["pane_id"] != "w1:p1" {
		t.Fatalf("persisted body=%v", body)
	}
}

func (h *HubServer) acknowledgeRelayPendingForTest(t *testing.T, machine string, ack relayAckPayload) relayPending {
	t.Helper()
	pending, ok := h.acknowledgeRelayPending(machine, ack)
	if !ok {
		t.Fatal("relay acknowledgement was not matched to a pending injection")
	}
	return pending
}

// TE2: a hub that could not persist must not inject.
func TestR20PersistFailureSkipsInject(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	fake.status = http.StatusInternalServerError
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"}}}`, client, nil)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscriber := &hubEventSubscriber{ctx: ctx, cancel: cancel, messages: make(chan hubSubscriptionMessage, 4)}
	hub.subscribers[subscriber] = struct{}{}

	hub.relayJobCompletion(hubJobEventPayload{JobID: "r20-fail", Epoch: 1, OwnerLane: "lane-a", Label: "agent-a", Host: "host-a", ReportPath: "report.md", ReportLastLine: "done"})

	select {
	case directive := <-agent.relays:
		t.Fatalf("unpersisted relay was injected anyway: %+v", directive)
	default:
	}
	unpersisted := 0
	for len(subscriber.messages) > 0 {
		message := <-subscriber.messages
		if message.event != nil && message.event.Kind == "relay.unpersisted" {
			unpersisted++
			var payload struct {
				JobID  string `json:"job_id"`
				Reason string `json:"reason"`
			}
			if json.Unmarshal(message.event.Payload, &payload) != nil || payload.JobID != "r20-fail" || payload.Reason != "persist_failed" {
				t.Fatalf("payload=%s", message.event.Payload)
			}
		}
	}
	if unpersisted != 1 {
		t.Fatalf("relay.unpersisted broadcasts=%d, want 1", unpersisted)
	}
	if hub.UnpersistedRelayEventCount() != 1 {
		t.Fatalf("counter=%d", hub.UnpersistedRelayEventCount())
	}
	if fake.count(http.MethodPost, "/v1/relay/events") != 1 {
		t.Fatalf("persist attempts=%d", fake.count(http.MethodPost, "/v1/relay/events"))
	}
	// The record stays resendable: the node still owns it.
	if _, blocked := hub.relayDedupe[relayEventDedupeKey("job.completed", hubJobEventPayload{JobID: "r20-fail", Epoch: 1, ReportPath: "report.md"})]; blocked {
		t.Fatal("a failed persist left the record blocked by the hub dedupe")
	}
}

// TE3: a restarted hub re-injects what handoffkeep still holds as undelivered.
func TestR20StartupReinjectsUndelivered(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	fake.seedUndelivered(
		handoffkeepRelayEvent{ID: 7, Kind: "job.completed", JobID: "r20-one", Epoch: 1, OwnerLane: "lane-a", ReportPath: "one.md", ReportLastLine: "done one"},
		handoffkeepRelayEvent{ID: 9, Kind: "job.completed", JobID: "r20-two", Epoch: 1, OwnerLane: "lane-b", ReportPath: "two.md", ReportLastLine: "done two"},
	)
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"},"lane-b":{"machine":"host-a","pane":"w1:p2"}}}`, client, nil)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}

	hub.replayUndeliveredRelayEvents(context.Background())

	panes := map[string]string{}
	for i := 0; i < 2; i++ {
		select {
		case directive := <-agent.relays:
			panes[directive.JobID] = directive.Pane
		case <-time.After(time.Second):
			t.Fatalf("only %d undelivered events were re-injected", i)
		}
	}
	if panes["r20-one"] != "w1:p1" || panes["r20-two"] != "w1:p2" {
		t.Fatalf("replayed panes=%v", panes)
	}
	select {
	case directive := <-agent.relays:
		t.Fatalf("a delivered event was re-injected: %+v", directive)
	default:
	}
	// Startup replay must never re-persist a row that already exists. R20T5
	// re-POSTs each replayed row, but only as the attempt bump the contract
	// has no other endpoint for: the row count is what "not re-persisted"
	// means, and it must not move.
	if fake.rowCount() != 2 {
		t.Fatalf("startup replay created rows: handoffkeep holds %d, want the 2 it started with", fake.rowCount())
	}
	if posts := fake.count(http.MethodPost, "/v1/relay/events"); posts != 2 {
		t.Fatalf("startup replay POSTed %d times, want one attempt bump per replayed row", posts)
	}
	for _, row := range []struct {
		job  string
		path string
	}{{"r20-one", "one.md"}, {"r20-two", "two.md"}} {
		if got := fake.attemptsFor("job.completed", row.job, 1, row.path, ""); got != 1 {
			t.Fatalf("%s attempts=%d after replay, want 1", row.job, got)
		}
	}
}

func TestR20StartupReplayAdvancesDurableCursor(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	seed := make([]handoffkeepRelayEvent, 0, handoffkeepReplayLimit+1)
	for id := 1; id <= handoffkeepReplayLimit+1; id++ {
		seed = append(seed, handoffkeepRelayEvent{ID: int64(id), Kind: "job.completed", JobID: "cursor-job-" + strconv.Itoa(id), Epoch: 1, OwnerLane: "lane-a", ReportPath: "report.md"})
	}
	fake.seedUndelivered(seed...)
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"}}}`, client, nil)
	hub.relayControl.relayAckTimeout = time.Hour
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, handoffkeepReplayLimit+2), persisted: make(chan hubRelayPersistedEvent, handoffkeepReplayLimit+2)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}
	hub.replayUndeliveredRelayEvents(context.Background())
	if injections := drainRelays(agent); injections != handoffkeepReplayLimit+1 {
		t.Fatalf("startup replay injections=%d", injections)
	}
	queries := fake.queries("/v1/relay/events")
	// The first page is the #1002 unconfirmed-mark scan (kind=lane.event);
	// the replay walk itself still advances the durable cursor after it.
	if len(queries) != 3 {
		t.Fatalf("startup replay pages=%d queries=%v", len(queries), queries)
	}
	marks, err := url.ParseQuery(queries[0])
	if err != nil {
		t.Fatal(err)
	}
	if marks.Get("kind") != "lane.event" {
		t.Fatalf("unconfirmed mark scan did not filter to lane.event: %q", queries[0])
	}
	first, err := url.ParseQuery(queries[1])
	if err != nil {
		t.Fatal(err)
	}
	second, err := url.ParseQuery(queries[2])
	if err != nil {
		t.Fatal(err)
	}
	if first.Get("after_id") != "" || second.Get("after_id") != strconv.Itoa(handoffkeepReplayLimit) {
		t.Fatalf("startup cursor did not advance: first=%q second=%q", queries[1], queries[2])
	}
}

// TE9: without --handoffkeep-env the hub keeps its pre-R20 behavior exactly.
func TestR20WithoutHandoffkeepEnvNoCallsAndStillInjects(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	_ = client
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"}}}`, nil, nil)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}
	hub.relayJobCompletion(hubJobEventPayload{JobID: "r20-compat", Epoch: 1, OwnerLane: "lane-a", Label: "agent-a", Host: "host-a", ReportPath: "report.md", ReportLastLine: "done"})
	select {
	case <-agent.relays:
	case <-time.After(time.Second):
		t.Fatal("a hub without handoffkeep stopped injecting")
	}
	select {
	case <-agent.persisted:
		t.Fatal("a hub without handoffkeep sent relay.persisted")
	default:
	}
	hub.replayUndeliveredRelayEvents(context.Background())
	if len(fake.sequence()) != 0 {
		t.Fatalf("handoffkeep was called %v times without the flag", fake.sequence())
	}
}

// AC24: the idempotency key excludes owner_lane, so a 200 can name another
// lane. That is one warning line, never a routing change.
func TestR20OwnerLaneMismatchOnDuplicateWarnsOnce(t *testing.T) {
	fake, client, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	fake.status = http.StatusOK
	fake.ownerLane = "lane-b"
	var logs bytes.Buffer
	hub := r20Hub(t, `{"lanes":{"lane-a":{"machine":"host-a","pane":"w1:p1"},"lane-b":{"machine":"host-a","pane":"w1:p2"}}}`, client, &logs)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	hub.nodes["host-a"] = &hubNodeRecord{agent: agent}

	hub.relayJobCompletion(hubJobEventPayload{JobID: "r20-lane", Epoch: 1, OwnerLane: "lane-a", Label: "agent-a", Host: "host-a", ReportPath: "report.md", ReportLastLine: "done"})

	select {
	case directive := <-agent.relays:
		if directive.Pane != "w1:p1" {
			t.Fatalf("the stored owner_lane changed routing: %+v", directive)
		}
	case <-time.After(time.Second):
		t.Fatal("relay was not injected")
	}
	if got := strings.Count(logs.String(), "persisted relay event reports a different owner lane"); got != 1 {
		t.Fatalf("owner lane mismatch warnings=%d\n%s", got, logs.String())
	}
}

// AC8: the flag reads a mode-0600 file and no error may echo a token.
func TestR20HandoffkeepEnvIsMode0600AndErrorsCarryNoToken(t *testing.T) {
	const secret = "hk-secret-value-do-not-log"
	dir := t.TempDir()
	loose := filepath.Join(dir, "loose.env")
	if err := os.WriteFile(loose, []byte("HANDOFFKEEP_URL=https://example.invalid\nHANDOFFKEEP_TOKEN="+secret+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHubHandoffkeepEnv(loose); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("mode-0644 env err=%v", err)
	}
	partial := filepath.Join(dir, "partial.env")
	if err := os.WriteFile(partial, []byte("HANDOFFKEEP_TOKEN="+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHubHandoffkeepEnv(partial); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("missing URL err=%v", err)
	}
	good := filepath.Join(dir, "good.env")
	if err := os.WriteFile(good, []byte("HANDOFFKEEP_URL=https://example.invalid\nHANDOFFKEEP_TOKEN="+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	env, err := loadHubHandoffkeepEnv(good)
	if err != nil || env.Token != secret {
		t.Fatalf("env=%+v err=%v", hubHandoffkeepEnv{URL: env.URL}, err)
	}
	authFile := filepath.Join(dir, "auth.env")
	if err := os.WriteFile(authFile, []byte("HUB_TOKEN_operator=op\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hub, _, code, err := newHubServerForCLI([]string{"--hub-auth", authFile, "--handoffkeep-env", good}, slog.Default())
	if hub == nil || code != ExitOK || err != nil || hub.handoffkeep == nil {
		t.Fatalf("hub=%v code=%d err=%v", hub != nil, code, err)
	}
	if _, _, code, err := newHubServerForCLI([]string{"--hub-auth", authFile, "--handoffkeep-env", loose}, slog.Default()); code != ExitConditionInvalid || err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("code=%d err=%v", code, err)
	}
}
