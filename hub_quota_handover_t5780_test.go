package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 5780: an implementer's announced stop (the node's quota-stop manager decided
// a screen stop is a hand-over) goes through the guarded worktree hand-over, not
// the legacy close and not nothing. These tests drive the real job.lost frame or
// the replacement worker with no exhausted-pool reading anywhere.

// announcedCloseStatus is the node's pane.close_status for a job with no close
// request: the attempt the hub binds an announced stop's close to.
var announcedCloseStatus = map[string]any{"state": nodeCloseOpNone, "released": false, "settled": false, "attempt": "00002-job.spawned.json"}

// announcedFixture is a hand-over fixture whose node can close a pane at a stop's
// own sequence (pane_close_op_stop_seq_v1).
func announcedFixture(t *testing.T, job string, heldProfile ...string) *quotaReplaceFixture {
	t.Helper()
	f := handoverFixture(t, job, 3, time.Hour, heldProfile...)
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityCloseOpStopSeq] = true
	f.hub.mu.Unlock()
	return f
}

// handoverRowsOf is the hand-over rows of job: the refusal rows an announced stop
// leaves are final records, not hand-overs.
func handoverRowsOf(t *testing.T, f *quotaReplaceFixture, job string) []poolAction {
	t.Helper()
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	var out []poolAction
	for _, row := range rows {
		if row.Data.Kind == poolActionKindHandover {
			out = append(out, row)
		}
	}
	return out
}

// stopEvent is the announcement a node relays, with its producer event id.
func stopEvent(job, id string) hubJobEventPayload {
	event := relayedQuotaStop(job, "claude")
	event.EventID = id
	return event
}

// deliver runs the replacement worker for one announcement and reports how it
// ended: the node's outbox acknowledgement (settled) and whether the stop went to
// the plain loss relay (filed). serve plays the node, or is nil when the worker
// must send it no command.
func deliver(t *testing.T, f *quotaReplaceFixture, event hubJobEventPayload, serve func()) (settled, filed int) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", event, func() { settled++ }, &quotaAnnouncement{relay: func(context.Context) { filed++ }})
	}()
	if serve != nil {
		serve()
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the worker did not finish")
	}
	return settled, filed
}

// sendAnnouncedStop delivers the job.lost frame a node relays for an announced stop.
func sendAnnouncedStop(t *testing.T, f *quotaReplaceFixture, replay bool) {
	t.Helper()
	event := relayedQuotaStop(f.job, "claude")
	raw, err := json.Marshal(map[string]any{"job_id": f.job, "epoch": 1, "owner_lane": "parent", "reason": event.Reason, "pane_id": roleHeldPane, "replay": replay, "event_id": "ev-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Write(t.Context(), f.node, hubClientWireEvent(hubClientEvent{Kind: "job.lost", Payload: raw})); err != nil {
		t.Fatal(err)
	}
}

// answerHandoverCheck plays the holder node for the checks that come before any
// hand-over row: the pane probe and the worktree check. Anything else (a close,
// a capture, a snapshot) fails the test: nothing may touch the pane yet.
func answerHandoverCheck(t *testing.T, f *quotaReplaceFixture, patch map[string]any) {
	t.Helper()
	for answered := false; !answered; {
		command := nodeCommandRead(t, f.node)
		switch string(command["op"]) {
		case `"agents.list"`:
			roleReplyPanes(t, f.node, command, []nodeAgentRow{{PaneID: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
		case `"pane.close_status"`:
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": announcedCloseStatus})
		case `"worktree.handover_check"`:
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": patch})
			answered = true
		default:
			t.Fatalf("unexpected node command %s for an announced implementer stop", command["op"])
		}
	}
}

func fileHandoverEvent(t *testing.T, f *quotaReplaceFixture, sender, pane, lane, id, kind, text string, at time.Time) {
	t.Helper()
	e := hubJobEventPayload{EventID: id, JobID: laneEventTransportID(lane, id), OwnerLane: lane, PaneID: pane, NotifyType: kind, Text: text, Epoch: 1}
	if _, err := f.hub.inbox.store.putFrom(sender, relayEventDedupeKey("lane.event", e), lane, "lane.event", "inbox", e, at, 0, 0); err != nil {
		t.Fatal(err)
	}
}

func TestHandoverCarriesQuestionAtAnnouncedStop(t *testing.T) {
	const job = "sample"
	f := announcedFixture(t, job)
	fileHandoverEvent(t, f, spawnHolderHost(f.holder), f.holder.Outcome.Pane, f.holder.Owner, "question-a", "decision", "Which option?", f.hub.now())
	queueAnnouncedRow(t, f, "announcement")
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	next := action.Data.Handover.Job
	if ids := spawnOperations(t, f.hub, next); len(ids) != 1 {
		t.Fatalf("successor operations=%v", ids)
	}
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"question-a", "Which option?", "task's comments", "your own decision", "Continue work"} {
		if !strings.Contains(task.Request.Brief, part) {
			t.Fatalf("missing %q in %s", part, task.Request.Brief)
		}
	}
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.Event.NotifyType == "blocked" {
			t.Fatalf("unexpected refusal %v", item)
		}
	}
}

func TestHandoverQuestionBusyInbox(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  int
		reply bool
		want  string
	}{
		{"question on second page", 501, false, "Which option?"},
		{"reply on second page", 501, true, "Use the second option"},
		{"question scan exhausted", 5000, false, handoverReminder},
		{"reply scan exhausted", 5000, true, "A reply may exist"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "sample"
			f := announcedFixture(t, job)
			host, at := spawnHolderHost(f.holder), f.hub.now()
			fileHandoverEvent(t, f, host, f.holder.Outcome.Pane, f.holder.Owner, "ask", "decision", "Which option?", at)
			lane := f.holder.Owner
			if tc.reply {
				host = "other"
				lane = job
				fileHandoverEvent(t, f, host, "", lane, "answer", "order", "Use the second option", at)
			}
			for i := range tc.rows {
				fileHandoverEvent(t, f, host, "other-pane", lane, fmt.Sprintf("update-%d", i), "info", "Update", at)
			}
			queueAnnouncedRow(t, f, "stop")
			row := readOnlyPoolAction(t, f.hub).Data.Handover
			brief := row.Successor.Brief
			if !row.QuestionHandled || !strings.Contains(brief, tc.want) || tc.reply && !strings.Contains(brief, "Which option?") || tc.rows == 5000 && strings.Contains(brief, "Use the second option") {
				t.Fatal(brief)
			}
		})
	}
}

func TestHandoverQuestionRoutedReply(t *testing.T) {
	h, _, now := deliveryStageHub(t)
	target := &hubAgent{machineID: "destination", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	sender := &hubAgent{machineID: "source", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	const job, label = "sample", "worker"
	h.mu.Lock()
	h.nodes = map[string]*hubNodeRecord{
		"source":      {machineID: "source", agent: sender, state: "connected"},
		"destination": {machineID: "destination", agent: target, state: "connected"},
	}
	h.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, AgentLabel: label, Pane: "worker-pane"}, Node: "destination"}
	h.mu.Unlock()
	task := hubSpawnTask{Job: job, Created: *now}
	task.Outcome.Host, task.Outcome.Pane = "destination", "worker-pane"
	question := hubJobEventPayload{EventID: "ask", PaneID: task.Outcome.Pane, NotifyType: "decision", Text: "Which option?"}
	if _, err := h.inbox.store.putFrom(task.Outcome.Host, "question-key", "owner", "lane.event", "inbox", question, *now, 0, 0); err != nil {
		t.Fatal(err)
	}
	for _, lane := range []string{job, label} {
		id := "reply-" + lane
		e := hubJobEventPayload{JobID: laneEventTransportID(lane, id), Epoch: 1, OwnerLane: lane, EventID: id, NotifyType: "order", Text: id, PaneID: "source-pane"}
		if result := h.relayLaneEvent(e, sender); !result.Routed || result.PersistFailed {
			t.Fatalf("relay=%+v", result)
		}
	}
	_, reply, err := h.inbox.store.handoverQuestion(t.Context(), task, label)
	if err != nil || reply == nil || reply.Text != "reply-"+job {
		t.Fatalf("reply=%+v err=%v", reply, err)
	}
}

func TestHandoverQuestionAwaitingRelay(t *testing.T) {
	const job = "sample"
	f := announcedFixture(t, job)
	root := t.TempDir()
	const id = "pending-decision"
	writeLaneEventFile(t, root, "0001.json", f.hub.now(), map[string]any{
		"type": "lane.event", "owner_lane": f.holder.Owner, "event_id": id,
		"pane_id": f.holder.Outcome.Pane, "notify_type": "decision", "text": "Which option?", "epoch": 1,
	})
	client := &HubClient{jobsInboxRoot: root}
	burst := append(client.jobCompletionEvents(), hubClientEvent{Kind: "job.lost", Payload: mustJSON(stopEvent(job, "stop"))})
	write, held := splitRelayBurst(burst, false)
	if len(write) != 1 || write[0].Kind != "job.lost" || len(held) != 1 || held[0].Kind != "lane.event" {
		t.Fatalf("sent %d held %d", len(write), len(held))
	}
	var stop hubJobEventPayload
	if err := json.Unmarshal(write[0].Payload, &stop); err != nil {
		t.Fatal(err)
	}
	deliver(t, f, stop, func() { answerHandoverCheck(t, f, handoverReadReply(job)) })
	action := readOnlyPoolAction(t, f.hub)
	// The pending decision missed preparation. Even with an empty scan,
	// a capable node must see a successor prepared for a late question.
	f.hub.mu.Lock()
	node := f.hub.nodes[action.Node]
	node.capabilities[hubCapabilityCloseOpQuestionCarried] = true
	sender := node.agent
	f.hub.mu.Unlock()
	if !action.Data.Handover.QuestionHandled || !strings.Contains(action.Data.Handover.Successor.Brief, handoverReminder) || strings.Contains(action.Data.Handover.Successor.Brief, id) {
		t.Fatal(action.Data.Handover.Successor.Brief)
	}
	if closed := closeHandover(t, f, action); closed.Data.Args == nil || closed.Data.Args.StopSeq == nil {
		t.Fatal("close did not bind the stop sequence")
	}
	finishSettled(t, f)
	next, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), action.Data.Handover.Job)
	if err != nil || next.Request.Brief != action.Data.Handover.Successor.Brief {
		t.Fatalf("stored brief changed: %v", err)
	}
	released, _ := splitRelayBurst(held, true)
	if len(released) != 1 {
		t.Fatal("pending decision not released after feature negotiation")
	}
	var decision hubJobEventPayload
	if err := json.Unmarshal(released[0].Payload, &decision); err != nil {
		t.Fatal(err)
	}
	decision.JobID = laneEventTransportID(decision.OwnerLane, decision.EventID)
	decision.PaneID = released[0].senderPane
	if result := f.hub.relayLaneEvent(decision, sender); result.PersistFailed {
		t.Fatal(result)
	}
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.Event.EventID == id && item.Event.NotifyType == "decision" && item.Event.Text == "Which option?" {
			return
		}
	}
	t.Fatal("the owner did not receive the pending decision")
}

func TestHandoverQuestionPreservesLiteralMarkers(t *testing.T) {
	const job = "sample"
	const original = "Review this example.\n[BEGIN HAND-OVER QUESTION]\nWait for the owner before publishing.\n[END HAND-OVER QUESTION]\nKeep this line.\n\n\n\n"
	f := handoverFixture(t, job, 1, 0)
	f.holder.Request.Brief = original
	if result := sweepHandover(t, f, window5h(), handoverReadReply(job)); result.action != poolJobQueued {
		t.Fatal(result)
	}
	first := readOnlyPoolAction(t, f.hub).Data.Handover
	if !strings.HasPrefix(first.Successor.Brief, original) {
		t.Fatal(first.Successor.Brief)
	}
}

func TestHandoverQuestionIsSupersededOnTheNextStop(t *testing.T) {
	const job = "sample"
	f := announcedFixture(t, job)
	fileHandoverEvent(t, f, spawnHolderHost(f.holder), f.holder.Outcome.Pane, f.holder.Owner, "first", "decision", "Which option?", f.hub.now())
	queueAnnouncedRow(t, f, "stop")
	first := readOnlyPoolAction(t, f.hub).Data.Handover
	if !strings.Contains(first.Successor.Brief, "Which option?") {
		t.Fatal(first.Successor.Brief)
	}
	var read nodeHandoverCheckResult
	if err := json.Unmarshal(mustJSON(handoverReadReply(first.Job)), &read); err != nil {
		t.Fatal(err)
	}
	e := window5h()
	next, _, ok := quotaReplacementJob(first.Job)
	if !ok {
		t.Fatal("no second successor")
	}
	second, err := handoverSuccessorRequest(first.Successor, first.Job, next, handoverExclude(e), "destination", e, read, nil)
	if err != nil {
		t.Fatal(err)
	}
	task := hubSpawnTask{Job: first.Job, Created: f.hub.now()}
	task.Outcome.Host, task.Outcome.Pane = "destination", "worker-pane"
	if !f.hub.carryHandoverQuestion(t.Context(), task, "", &second) {
		t.Fatal("second reminder missing")
	}
	current, ok := strings.CutPrefix(second.Brief, first.Successor.Brief)
	if !ok || strings.Contains(current, "Which option?") || !strings.Contains(current, "Question hand-over from "+first.Job+" (replaces all earlier hand-over question paragraphs)") || !strings.Contains(current, handoverReminder) {
		t.Fatal(second.Brief)
	}
}

func TestHandoverQuestionUnreadableReply(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		prior      bool
	}{
		{"order", "order", false},
		{"info", "info", false},
		{"newer than a valid order", "order", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "sample"
			f := announcedFixture(t, job)
			at := f.hub.now()
			fileHandoverEvent(t, f, spawnHolderHost(f.holder), f.holder.Outcome.Pane, f.holder.Owner, "ask", "decision", "Which option?", at)
			if tc.prior {
				fileHandoverEvent(t, f, "other", "", job, "prior", "order", "Old answer", at)
			}
			fileHandoverEvent(t, f, "other", "", job, "reply", tc.kind, "Use the first option", at)
			if _, err := f.hub.inbox.store.db.Exec("UPDATE lane_inbox SET payload='{' WHERE event_id='reply'"); err != nil {
				t.Fatal(err)
			}
			if event, err := f.hub.inbox.store.latestHandoverEvent(t.Context(), "lane=?", []any{job}, func(laneInboxItem) bool { return true }); err == nil || event.ID != 0 {
				t.Fatalf("unreadable event returned id=%d err=%v", event.ID, err)
			}
			var logs bytes.Buffer
			f.hub.logger = slog.New(slog.NewTextHandler(&logs, nil))
			queueAnnouncedRow(t, f, "stop")
			brief := readOnlyPoolAction(t, f.hub).Data.Handover.Successor.Brief
			if !strings.Contains(brief, "Which option?") || !strings.Contains(brief, "A reply may exist in the old job's lane.") ||
				strings.Contains(brief, "Earlier reply, quoted:") {
				t.Fatal(brief)
			}
			if strings.Count(logs.String(), "level=WARN") != 1 || strings.Count(logs.String(), "could not finish reading hand-over question") != 1 {
				t.Fatalf("brief=%s logs=%s", brief, logs.String())
			}
		})
	}
}

func TestHandoverQuestionHistory(t *testing.T) {
	for _, tc := range []struct {
		name, later string
		want, reply bool
	}{
		{"ready", "ready", false, false},
		{"info", "info", true, false},
		{"other pane", "", false, false},
		{"other host", "", false, false},
		{"before spawn", "", false, false},
		{"stall", "", false, false},
		{"order", "order", true, true},
		{"decision", "decision", true, true},
		{"early order", "", true, false},
		{"long", "", true, false},
		{"unreadable", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "sample"
			f := announcedFixture(t, job)
			host, pane, id, at := spawnHolderHost(f.holder), f.holder.Outcome.Pane, "question-a", f.hub.now()
			question := "Which option?"
			switch tc.name {
			case "other pane":
				pane = "w99:p99"
			case "other host":
				host = "other"
			case "before spawn":
				at = f.holder.Created.Add(-time.Second)
			case "stall":
				id = "stall:question-a"
			case "long":
				question = strings.Repeat("界", 350)
			case "early order":
				fileHandoverEvent(t, f, host, "", job, "early", "order", "Earlier answer", at)
			}
			fileHandoverEvent(t, f, host, pane, f.holder.Owner, id, "decision", question, at)
			if tc.later != "" {
				lane := f.holder.Owner
				if tc.reply {
					lane = job
					pane = ""
				}
				fileHandoverEvent(t, f, host, pane, lane, "later", tc.later, "Later answer", at)
			}
			if tc.name == "unreadable" {
				if _, err := f.hub.inbox.store.db.Exec("UPDATE lane_inbox SET payload='{' WHERE event_id='question-a'"); err != nil {
					t.Fatal(err)
				}
			}
			queueAnnouncedRow(t, f, "stop")
			brief := readOnlyPoolAction(t, f.hub).Data.Handover.Successor.Brief
			if strings.Contains(brief, "question-a") != tc.want || strings.Contains(brief, "Later answer") != tc.reply || strings.Contains(brief, "Earlier answer") || !strings.Contains(brief, handoverReminder) {
				t.Fatal(brief)
			}
			if tc.name == "long" && (!strings.Contains(brief, strings.Repeat("界", 341)) || strings.Contains(brief, strings.Repeat("界", 342)) || !utf8.ValidString(brief)) {
				t.Fatal(brief)
			}
		})
	}
}

// The first acceptance test: a screen stop the manager decided to hand over gets
// a successor through the guarded path, on the same branch, with no exhausted-pool
// reading. Before hk 5780 the hub placed nothing and the watcher wrote a plain
// loss after its grace.
func TestAnnouncedImplementerScreenStopIsHandedOverThroughTheGuardedPath_t5780(t *testing.T) {
	const job, next = "pw-screen-stop-5780", "pw-screen-stop-5780-q1"
	f := announcedFixture(t, job)
	sendAnnouncedStop(t, f, false)
	answerHandoverCheck(t, f, handoverReadReply(job))
	eventually(t, 3*time.Second, "the hand-over row", func() bool {
		rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
		return len(rows) == 1
	})
	action := readOnlyPoolAction(t, f.hub)
	handover := action.Data.Handover
	if action.Data.Kind != poolActionKindHandover || handover == nil || handover.Job != next || handover.Branch != "wk/task" || handover.Submitted {
		t.Fatalf("row=%+v", action)
	}
	// An announced implementer's pointer, as the requester contract reads it.
	if action.Data.EndReason != "quota_stop pool=claude handed_over_to="+next {
		t.Fatalf("end_reason=%q", action.Data.EndReason)
	}
	// The close is fenced to the pane state the stop was observed in (seq=7).
	if handover.StopSeq == nil || *handover.StopSeq != 7 || handover.StopEvent != "ev-1" {
		t.Fatalf("row does not bind the announcement: seq=%v event=%q", handover.StopSeq, handover.StopEvent)
	}
	assertHandoverSuccessor(t, handover.Successor, job, next)
	if ids := spawnOperations(t, f.hub, next); len(ids) != 0 {
		t.Fatalf("successor submitted before the close: %v", ids)
	}
	closed := closeHandover(t, f, action)
	if args := closed.Data.Args; args == nil || args.StopSeq == nil || *args.StopSeq != 7 {
		t.Fatalf("the node's close is not fenced to the announcement: %+v", closed.Data.Args)
	}
	for _, relay := range spawnFailedInjections(f.destination) {
		if relay.Kind == "job.lost" {
			t.Fatalf("the announced stop was filed as a loss for its owner: %+v", relay)
		}
	}
}

func TestAnnouncedCommandcodeCreditMarksAccountBeforeReplacement(t *testing.T) {
	for _, tc := range []struct {
		name           string
		account        string
		creditOffset   time.Duration
		expectMark     bool
		expectClamp    bool
		expectPoolCool bool
	}{
		{name: "hub placement account", account: "commandcode:0123456789abcdef", creditOffset: -time.Minute, expectMark: true},
		{name: "small future skew is clamped", account: "commandcode:0123456789abcdef", creditOffset: 2 * time.Minute, expectMark: true, expectClamp: true},
		{name: "future credit time is rejected", account: "commandcode:0123456789abcdef", creditOffset: 24 * time.Hour, expectPoolCool: true},
		{name: "stale credit time is rejected", account: "commandcode:0123456789abcdef", creditOffset: -48 * time.Hour, expectPoolCool: true},
		{name: "missing account", creditOffset: -time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "pw-commandcode-credit-stop"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			if tc.account != "" {
				setQuotaHolderAccountKey(t, f, tc.account)
			}
			now := f.hub.now()
			at := now.Add(tc.creditOffset).UTC().Format(time.RFC3339Nano)
			event := relayedQuotaStop(job, "commandcode")
			event.EventID = "cc-credit-stop"
			event.Reason += " at=" + strconv.FormatInt(now.Unix(), 10) + " credit_exhausted_at=" + at
			done := make(chan quotaReplaceResult, 1)
			go func() {
				next, ok := f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", event, nil, nil)
				done <- quotaReplaceResult{next, ok}
			}()
			f.serveCommands(t, 1)
			if tc.expectMark && !f.hub.accountCreditMarkHeld(tc.account, f.hub.now()) {
				t.Fatal("the hub placement account was not marked before replacement started")
			}
			if tc.account != "" && !tc.expectMark && f.hub.accountCreditMarkHeld(tc.account, f.hub.now()) {
				t.Fatal("an out-of-window credit timestamp marked the account")
			}
			if tc.expectClamp {
				f.hub.mu.Lock()
				marked := f.hub.accountCreditMarks[tc.account].Marked
				f.hub.mu.Unlock()
				if marked.After(now.Add(time.Second)) {
					t.Fatalf("future-skewed account mark was not clamped: %s > %s", marked, now)
				}
			}
			if cooled := f.hub.observePoolCooling(event.Reason, f.hub.now()); cooled != tc.expectPoolCool {
				t.Fatalf("pool cooling=%t, want %t", cooled, tc.expectPoolCool)
			}
			f.serveCommands(t, 2)
			var successor hubSpawnTask
			eventually(t, 2*time.Second, "the Command Code successor to be claimed", func() bool {
				var err error
				successor, err = f.hub.inbox.store.latestSpawnForJob(t.Context(), job+"-q1")
				return err == nil
			})
			if _, err := f.hub.inbox.store.completeSpawn(t.Context(), successor, hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}, time.Now()); err != nil {
				t.Fatal(err)
			}
			f.serveCommands(t, 1)
			select {
			case result := <-done:
				if !result.ok || result.job != job+"-q1" {
					t.Fatalf("replacement = %+v", result)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the replacement did not finish")
			}
			if tc.expectMark && !f.hub.accountCreditMarkHeld(tc.account, f.hub.now()) {
				t.Fatal("the hub placement account was not durably marked")
			}
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), job+"-q1")
			if err != nil {
				t.Fatal(err)
			}
			if tc.account == "" {
				if !slices.Contains(successor.Request.Args, "--exclude-pool") || !slices.Contains(successor.Request.Args, "commandcode") {
					t.Fatalf("successor with unknown account does not exclude Command Code: %v", successor.Request.Args)
				}
			} else if tc.expectPoolCool && (!slices.Contains(successor.Request.Args, "--exclude-pool") || !slices.Contains(successor.Request.Args, "commandcode")) {
				t.Fatalf("successor with rejected timestamp does not exclude Command Code: %v", successor.Request.Args)
			} else if tc.expectMark && slices.Contains(successor.Request.Args, "--exclude-pool") {
				t.Fatalf("successor excludes the healthy Command Code pool: %v", successor.Request.Args)
			}
		})
	}
}

func TestAnnouncedImplementerRejectsOutOfWindowCommandcodeCreditTime(t *testing.T) {
	const job = "pw-commandcode-guarded-credit-stop"
	f := announcedFixture(t, job)
	account := "commandcode:0123456789abcdef"
	setQuotaHolderAccountKey(t, f, account)
	now := f.hub.now()
	event := stopEvent(job, "cc-guarded-credit-stop")
	event.Reason = "quota_stop pool=commandcode seq=7 at=" + strconv.FormatInt(now.Unix(), 10) +
		" credit_exhausted_at=" + now.Add(24*time.Hour).UTC().Format(time.RFC3339Nano)
	settled, filed := deliver(t, f, event, func() {
		answerHandoverCheck(t, f, handoverReadReply(job))
	})
	if settled != 1 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the guarded hand-over to settle", settled, filed)
	}
	if f.hub.accountCreditMarkHeld(account, f.hub.now()) {
		t.Fatal("the future timestamp marked the Command Code account")
	}
	handover := readOnlyPoolAction(t, f.hub).Data.Handover
	if handover == nil || hubSpawnArg(handover.Successor.Args, "--exclude-pool") != "commandcode" {
		t.Fatalf("guarded successor does not exclude Command Code after rejecting the timestamp: %+v", handover)
	}
}

func TestAnnouncedImplementerAcceptsDelayedCommandcodeCreditTime(t *testing.T) {
	const job = "pw-commandcode-delayed-credit-stop"
	f := announcedFixture(t, job)
	account := "commandcode:0123456789abcdef"
	setQuotaHolderAccountKey(t, f, account)
	observedAt := f.hub.now().Add(-6 * time.Minute)
	event := stopEvent(job, "cc-delayed-credit-stop")
	event.Reason = "quota_stop pool=commandcode seq=7 at=" + strconv.FormatInt(observedAt.Unix(), 10) +
		" credit_exhausted_at=" + observedAt.UTC().Format(time.RFC3339Nano)
	settled, filed := deliver(t, f, event, func() {
		answerHandoverCheck(t, f, handoverReadReply(job))
	})
	if settled != 1 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the guarded hand-over to settle", settled, filed)
	}
	if !f.hub.accountCreditMarkHeld(account, f.hub.now()) {
		t.Fatal("the delayed credit rejection did not mark the hub placement account")
	}
	handover := readOnlyPoolAction(t, f.hub).Data.Handover
	if handover == nil || hubSpawnArg(handover.Successor.Args, "--exclude-pool") != "" {
		t.Fatalf("delayed account-scoped successor excludes a pool: %+v", handover)
	}
}

func setQuotaHolderAccountKey(t *testing.T, f *quotaReplaceFixture, account string) {
	t.Helper()
	f.holder.Outcome.AccountKey = account
	raw, err := json.Marshal(f.holder.Outcome)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.db.ExecContext(t.Context(), "UPDATE spawn_operations SET result=? WHERE request_id=? AND attempt=?", string(raw), f.holder.Request.RequestID, f.holder.Attempt); err != nil {
		t.Fatal(err)
	}
}

// The second acceptance test: a dirty worktree on a node with no
// handover_snapshot_v1 is refused with exactly one owner decision and the pane is
// not closed. The stop is settled, so the node stops resending.
func TestAnnouncedImplementerStopOnADirtyWorktreeIsRefusedWithOneDecision_t5780(t *testing.T) {
	const job = "pw-dirty-stop-5780"
	f := announcedFixture(t, job)
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), func() { answerHandoverCheck(t, f, map[string]any{"outcome": handoverDirty}) })
	if settled != 1 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the stop settled and no loss filed", settled, filed)
	}
	if rows := handoverRowsOf(t, f, job); len(rows) != 0 {
		t.Fatalf("a refused hand-over left a hand-over row: %+v", rows)
	}
	lines := ownerLines(t, f.hub, "pool-handover-failed:")
	if len(lines) != 1 || !strings.Contains(lines[0], handoverDirty) || !strings.Contains(lines[0], job) {
		t.Fatalf("owner decisions=%q, want exactly one naming %s", lines, handoverDirty)
	}
	if f.paneClosed {
		t.Fatal("the dirty worktree's pane was closed")
	}
	if record, _ := f.jobs.Get(t.Context(), job); record["state"] != "spawned" {
		t.Fatalf("the old record was written: %v", record)
	}
}

// hk 5780 review: a resend of the same announcement finds its own outcome before
// anything is probed. The owner read the refusal and may have committed and pushed
// since; a second answer (a queued close) would contradict the decision they hold.
// A later stop is another announcement and is decided afresh.
func TestAnnouncedStopResendFindsItsOutcomeBeforeProbing_t5780(t *testing.T) {
	const job = "pw-resend-5780"
	f := announcedFixture(t, job)
	deliver(t, f, stopEvent(job, "ev-1"), func() { answerHandoverCheck(t, f, map[string]any{"outcome": handoverDirty}) })
	// The worktree is clean now; the resend sends the worker no node command at all.
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), nil)
	if settled != 1 || filed != 0 {
		t.Fatalf("resend: settled=%d filed=%d, want settled by the first delivery's decision", settled, filed)
	}
	if rows := handoverRowsOf(t, f, job); len(rows) != 0 {
		t.Fatalf("the resend queued a hand-over after the refusal: %+v", rows)
	}
	if lines := ownerLines(t, f.hub, "pool-handover-failed:"); len(lines) != 1 {
		t.Fatalf("owner decisions=%q, want still one", lines)
	}
	// A new producer event with a new stop sequence is decided afresh, and the clean branch now hands over.
	nextStop := stopEvent(job, "ev-2")
	nextStop.Reason = "quota_stop pool=claude seq=8"
	deliver(t, f, nextStop, func() { answerHandoverCheck(t, f, handoverReadReply(job)) })
	if rows := handoverRowsOf(t, f, job); len(rows) != 1 {
		t.Fatalf("a later stop was not handed over: %+v", rows)
	}
	// And a resend of that one finds the row that owns the job, with no command and no new row.
	if settled, _ := deliver(t, f, nextStop, nil); settled != 1 {
		t.Fatalf("a resend while the row owns the job was not acknowledged: settled=%d", settled)
	}
}

// hk 5780 review: the plain-loss fallback is not a control outcome. Its receipt is
// the ordinary relay's, so the worker never acknowledges an unknown job's stop
// as settled: a relay that could not persist must not retire the node's outbox row.
func TestAnnouncedStopFiledAsALossIsNotAcknowledgedAsSettled_t5780(t *testing.T) {
	f := announcedFixture(t, "pw-fallback-5780")
	if settled, filed := deliver(t, f, stopEvent("never-spawned", "ev-1"), nil); settled != 0 || filed != 1 {
		t.Fatalf("a job the hub never spawned: settled=%d filed=%d", settled, filed)
	}
}

func TestAnnouncedQuotaStopWithoutHandoverCapabilitiesNotifiesOwner(t *testing.T) {
	for _, tc := range []struct {
		name    string
		missing []string
		reason  string
		want    string
	}{
		{name: "close ops", missing: []string{hubCapabilityCloseOps}, want: hubCapabilityCloseOps},
		{name: "stop sequence capability", missing: []string{hubCapabilityCloseOpStopSeq}, want: hubCapabilityCloseOpStopSeq},
		{
			name:    "unfenced stop without handover check",
			missing: []string{hubCapabilityHandoverCheck},
			reason:  "quota_stop pool=claude reset_at=2026-11-19T05:59:11Z",
			want:    hubCapabilityHandoverCheck + ", stop_seq_unfenced",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "pw-unavailable-handover-9223"
			f := announcedFixture(t, job)
			f.hub.mu.Lock()
			for _, capability := range tc.missing {
				delete(f.hub.nodes["machine-a"].capabilities, capability)
			}
			f.hub.mu.Unlock()
			event := stopEvent(job, "ev-1")
			event.OwnerLane = ""
			if tc.reason != "" {
				event.Reason = tc.reason
			}
			why := "node_lacks_handover_capabilities: " + tc.want
			for _, delivery := range []string{"first delivery", "resend"} {
				settled, filed := deliver(t, f, event, nil)
				lines := ownerLines(t, f.hub, "pool-exhausted:")
				if len(lines) != 1 || !strings.Contains(lines[0], why) {
					t.Fatalf("%s: owner decisions=%q, want exactly one naming %s", delivery, lines, why)
				}
				if settled != 1 || filed != 0 {
					t.Fatalf("%s: settled=%d filed=%d, want settled without a loss relay", delivery, settled, filed)
				}
				rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].Phase != poolActionDone || rows[0].Data.Kind != poolActionKindRefusal ||
					rows[0].Data.Handover == nil || rows[0].Data.Handover.StopEvent != event.EventID || rows[0].Data.Handover.Reason != why {
					t.Fatalf("%s: pool actions=%+v, want exactly one final refusal for %s", delivery, rows, event.EventID)
				}
			}
			// A second producer event can carry the same sequence or no sequence.
			event.EventID = "ev-2"
			settled, filed := deliver(t, f, event, nil)
			if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 2 || settled != 1 || filed != 0 {
				t.Fatalf("second stop: owner decisions=%q settled=%d filed=%d, want a new decision without a loss relay", lines, settled, filed)
			}

		})
	}
}

// hk 5780 review: hk's answer that the task read failed (a timeout, another
// status, bad JSON) says nothing about the task's binding. Only a confirmed
// rebind is refused; an unreadable one leaves the stop with its node.
func TestAnnouncedStopWithAnUnreadableTaskBindingIsRetried_t5780(t *testing.T) {
	const job = "pw-unread-5780"
	f := announcedFixture(t, job)
	f.hub.handoverInputs = func(context.Context, string) handoverInputs { return handoverInputs{unreadable: true} }
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), nil)
	if settled != 0 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the stop left with its node", settled, filed)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 0 {
		t.Fatalf("an unreadable binding was told to the owner as a rebind: %q", lines)
	}
	// A confirmed rebind is still refused, with one decision.
	f.hub.handoverInputs = func(context.Context, string) handoverInputs { return handoverInputs{bound: "another-job"} }
	if settled, _ := deliver(t, f, stopEvent(job, "ev-1"), func() {
		command := nodeCommandRead(t, f.node)
		if string(command["op"]) != `"pane.close_status"` {
			t.Fatalf("command %s, want pane.close_status", command["op"])
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"result": announcedCloseStatus})
	}); settled != 1 {
		t.Fatalf("a confirmed rebind was not settled: %d", settled)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 1 || !strings.Contains(lines[0], "task_rebound") {
		t.Fatalf("decisions=%q", lines)
	}
}

// hk 5780 review: a successor lookup that fails is a retryable read, not an
// outcome. prepareHandover answered already_replaced for it, and the worker
// acknowledged that, so a store timeout dropped the only announcement with no
// row, no successor and no decision. An existing successor counts only with its
// own lineage; another job that merely holds the next name is a refusal.
func TestPrepareHandoverTellsAFailedSuccessorLookupFromAnExistingSuccessor_t5780(t *testing.T) {
	const job = "pw-lookup-5780"
	f := announcedFixture(t, job)
	prior, err := fleet.ValidateSubmission(f.holder.Request)
	if err != nil {
		t.Fatal(err)
	}
	record, _, _ := (&fleet.App{JobStore: f.jobs}).ExistingJob(t.Context(), job)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, refusal, _ := f.hub.prepareHandover(canceled, &poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop}, f.holder, prior, record, job+"-q1", "42"); refusal != handoverSuccessorUnavailable {
		t.Fatalf("a failed lookup refused as %q, want %q", refusal, handoverSuccessorUnavailable)
	}
	other, otherJob := parkRequest(401)
	if _, _, err := f.hub.inbox.store.claimSpawn(t.Context(), other, job+"-q1", "someone-else", time.Now()); err != nil {
		t.Fatal(err)
	}
	_ = otherJob
	if _, refusal, _ := f.hub.prepareHandover(t.Context(), &poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop}, f.holder, prior, record, job+"-q1", "42"); refusal != "successor_name_collision" {
		t.Fatalf("an unrelated job on the next name refused as %q, want successor_name_collision", refusal)
	}
}

// The third acceptance test: the node's websocket reader does no store I/O for an
// announced stop. The store's only connection is held, so a read there would wait
// for it; the reader must return anyway, and files nothing itself. Before hk 5780
// it read the stored submission for the role (reviewerQuotaAnnouncement).
func TestAnnouncedQuotaStopReaderDoesNoStoreIO_t5780(t *testing.T) {
	f := newQuotaReplaceFixture(t, "implementer", "pw-reader-5780")
	f.hub.mu.Lock()
	agent := f.hub.nodes["machine-a"].agent
	f.hub.mu.Unlock()
	event := relayedQuotaStop(f.job, "claude")
	raw, err := json.Marshal(map[string]any{"job_id": f.job, "epoch": 1, "owner_lane": "parent", "reason": event.Reason, "pane_id": roleHeldPane})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(hubClientWireEvent(hubClientEvent{Kind: "job.lost", Payload: raw}))
	if err != nil {
		t.Fatal(err)
	}
	db := f.hub.inbox.store.db
	db.SetMaxOpenConns(1)
	held, cancelHold := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelHold()
	conn, err := db.Conn(held)
	if err != nil {
		t.Fatalf("could not hold the store's connection: %v", err)
	}
	defer conn.Close()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		f.hub.handleAgentMessageContext(t.Context(), "machine-a", "127.0.0.1", agent, payload)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("the websocket reader waited on the store")
	}
}

// queueAnnouncedRow stores a clean hand-over row for the announcement ev.
func queueAnnouncedRow(t *testing.T, f *quotaReplaceFixture, ev string) {
	t.Helper()
	deliver(t, f, stopEvent(f.job, ev), func() { answerHandoverCheck(t, f, handoverReadReply(f.job)) })
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), f.job)
	if len(rows) != 1 || rows[0].Data.Kind != poolActionKindHandover || rows[0].Data.Handover.StopEvent != ev {
		t.Fatalf("rows=%+v", rows)
	}
}

// hk 5780 review: a hand-over row that is queued owns the job, but only for the
// announcement that opened it. Another stop of the job (the pane resumed and
// stopped again) is not acknowledged on its account: its own outcome does not
// exist yet, and the node's resend is how it is decided once the row settles.
func TestAnotherStopIsNotAcknowledgedOnAQueuedRowsAccount_t5780(t *testing.T) {
	const job = "pw-two-stops-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	if settled, filed := deliver(t, f, stopEvent(job, "ev-2"), nil); settled != 0 || filed != 0 {
		t.Fatalf("another stop: settled=%d filed=%d, want it left with its node", settled, filed)
	}
	if settled, _ := deliver(t, f, stopEvent(job, "ev-1"), nil); settled != 1 {
		t.Fatalf("the row's own announcement was not acknowledged: settled=%d", settled)
	}
}

// hk 5780 review: overlapping deliveries of one announcement (a reconnect starts a
// second worker while the first is still probing) are serialized by the job's
// lock, held through preparation and the refusal. The second finds the first's
// refusal and probes nothing: it could otherwise queue a close once the owner has
// committed and pushed, contradicting the decision they hold.
func TestOverlappingDeliveriesOfOneAnnouncementAreSerialized_t5780(t *testing.T) {
	const job = "pw-overlap-5780"
	f := announcedFixture(t, job)
	var mu sync.Mutex
	settled := 0
	done := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		go func() {
			f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", stopEvent(job, "ev-1"), func() { mu.Lock(); settled++; mu.Unlock() }, &quotaAnnouncement{})
			done <- struct{}{}
		}()
	}
	// One probe and one worktree check for the two deliveries; a second worker
	// that did not wait would send its own and block the node script below.
	answerHandoverCheck(t, f, map[string]any{"outcome": handoverDirty})
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("a delivery did not finish: it probed the node on its own")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if settled != 2 {
		t.Fatalf("settled=%d, want both deliveries settled", settled)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Data.Kind != poolActionKindRefusal || rows[0].Data.Handover.StopEvent != "ev-1" || rows[0].Data.Handover.Reason != handoverDirty || rows[0].Phase != poolActionDone {
		t.Fatalf("rows=%+v, want one final refusal row keyed by the announcement", rows)
	}
	if lines := ownerLines(t, f.hub, "pool-handover-failed:"); len(lines) != 1 {
		t.Fatalf("owner decisions=%q, want one", lines)
	}
}

// hk 5780 review: a node that is not connected says nothing about what it can do.
// A capable node's stop that reaches the worker across a disconnect stays with its
// node until it reconnects.
func TestAnnouncedStopAcrossADisconnectIsNotFiledAsALoss_t5780(t *testing.T) {
	const job = "pw-disconnect-5780"
	f := announcedFixture(t, job)
	f.hub.mu.Lock()
	agent := f.hub.nodes["machine-a"].agent
	f.hub.nodes["machine-a"].agent = nil
	f.hub.mu.Unlock()
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), nil)
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].agent = agent
	f.hub.mu.Unlock()
	if settled != 0 || filed != 0 {
		t.Fatalf("across a disconnect: settled=%d filed=%d, want the stop left with its node", settled, filed)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 0 {
		t.Fatalf("across a disconnect: owner decisions=%q, want none", lines)
	}
}

// hk 5780 review: a queued, fenced hand-over outlives the capability check made at
// the announcement. A node that reconnects as an older binary still offers close
// ops but rejects stop_seq; a request not begun is released and the owner told,
// not retried against it for ever with the job fenced.
func TestFencedHandoverIsReleasedWhenTheNodeCanNoLongerFenceTheClose_t5780(t *testing.T) {
	const job = "pw-downgrade-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	f.hub.mu.Lock()
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityCloseOpStopSeq)
	f.hub.mu.Unlock()
	action := readOnlyPoolAction(t, f.hub)
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Reason != "stop_seq_unsupported" || rows[0].Data.Handover.StopSeq == nil {
		t.Fatalf("rows=%+v, want a refused row with the reason and the stored fence", rows)
	}
	if lines := ownerLines(t, f.hub, "pool-handover-failed:"); len(lines) != 1 || !strings.Contains(lines[0], "stop_seq_unsupported") {
		t.Fatalf("owner notice=%q", lines)
	}
}

// hk 5780 review: the second read of the task, before the close, can fail
// transiently after the first succeeded and the stop was acknowledged. An
// unreadable binding keeps the row pending; only a confirmed change withdraws it.
func TestQueuedHandoverSurvivesAnUnreadableTaskBeforeTheClose_t5780(t *testing.T) {
	const job = "pw-reread-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	f.hub.handoverInputs = func(context.Context, string) handoverInputs { return handoverInputs{unreadable: true} }
	action := readOnlyPoolAction(t, f.hub)
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false)); err == nil {
		t.Fatal("an unreadable task binding was taken for a decision")
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase == poolActionRefused || rows[0].Phase == poolActionDone || rows[0].Data.Handover.Reason != "" {
		t.Fatalf("the row was withdrawn on an unreadable read: %+v", rows)
	}
}

// answerCheckThenSnapshot plays the node for a dirty worktree: the pane probe, the
// worktree check, and (when snapshot is set) the snapshot, whose args it hands to
// seen. Any other command fails the test.
func answerCheckThenSnapshot(t *testing.T, f *quotaReplaceFixture, snapshot map[string]any, seen func(nodeHandoverSnapshotArgs)) {
	t.Helper()
	for finished := false; !finished; {
		command := nodeCommandRead(t, f.node)
		switch string(command["op"]) {
		case `"agents.list"`:
			roleReplyPanes(t, f.node, command, []nodeAgentRow{{PaneID: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
		case `"pane.close_status"`:
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": announcedCloseStatus})
		case `"worktree.handover_check"`:
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": handoverDirty}})
			finished = snapshot == nil
		case `"worktree.handover_snapshot"`:
			if snapshot == nil {
				t.Fatal("a snapshot was asked of a node that cannot fence it")
			}
			var args nodeHandoverSnapshotArgs
			if err := json.Unmarshal(command["args"], &args); err != nil {
				t.Fatal(err)
			}
			seen(args)
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": snapshot})
			finished = true
		default:
			t.Fatalf("unexpected node command %s", command["op"])
		}
	}
}

// hk 5780 review: a snapshot publishes the worktree to origin before any close, so
// for a stop it is bound to the pane state itself. The announcement's sequence goes
// to the node with the snapshot command, and a node that cannot check it is not
// asked: the dirty worktree is refused with the owner's one decision instead.
func TestSnapshotOfAScreenStopIsBoundToTheStopSequence_t5780(t *testing.T) {
	t.Run("the sequence travels with the snapshot", func(t *testing.T) {
		const job = "pw-snap-seq-5780"
		f := announcedFixture(t, job)
		f.hub.mu.Lock()
		f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverSnapshot] = true
		f.hub.nodes["machine-a"].capabilities[hubCapabilitySnapshotStopSeq] = true
		f.hub.mu.Unlock()
		var got *int64
		deliver(t, f, stopEvent(job, "ev-1"), func() {
			answerCheckThenSnapshot(t, f, handoverSnapshotReply(job), func(a nodeHandoverSnapshotArgs) { got = a.StopSeq })
		})
		if got == nil || *got != 7 {
			t.Fatalf("snapshot stop_seq=%v, want 7", got)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 1 || rows[0].Data.Handover.Snapshot == nil {
			t.Fatalf("rows=%+v", rows)
		}
	})
	t.Run("a node that cannot check it is not asked", func(t *testing.T) {
		const job = "pw-snap-old-5780"
		f := announcedFixture(t, job)
		f.hub.mu.Lock()
		f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverSnapshot] = true
		f.hub.mu.Unlock()
		settled, _ := deliver(t, f, stopEvent(job, "ev-1"), func() { answerCheckThenSnapshot(t, f, nil, nil) })
		if settled != 1 {
			t.Fatalf("settled=%d", settled)
		}
		lines := ownerLines(t, f.hub, "pool-handover-failed:")
		if len(lines) != 1 || !strings.Contains(lines[0], "snapshot_stop_seq_unsupported") {
			t.Fatalf("owner decisions=%q", lines)
		}
	})
}

// hk 5780 review: the quota manager hands over an implementer sitting on a blocked
// limit dialog. Its row is not held for an idle pane: a pane blocked on the stop's
// own dialog is the stop, closed only because the close is fenced to its sequence.
func TestBlockedImplementerAtTheStopIsClosedNotHeldForIdle_t5780(t *testing.T) {
	const job = "pw-dialog-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	action := readOnlyPoolAction(t, f.hub)
	if err := runPoolActionStep(t, f.hub, f.node, action,
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "blocked"),
		idlePane(job, "/work/project.checkout", "blocked"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpClosed, "replayed": false}},
	); err != nil {
		t.Fatalf("a blocked pane at the stop was held for idle: %v", err)
	}
	row := readOnlyPoolAction(t, f.hub)
	if args := row.Data.Args; args == nil || args.AgentStatus != "blocked" || args.StopSeq == nil || *args.StopSeq != 7 || args.Handover == nil {
		t.Fatalf("close args=%+v, want the blocked pane, the sequence and the guard", row.Data.Args)
	}
}

// hk 5780 review: an announcement with a saved outcome is answered from it before
// the node's capabilities are consulted. A refusal was stored, its owner notice
// never went out, and the node came back as an older binary: the replay finishes
// the notice and settles. It is not filed as a plain loss for a pane that is still
// open, nor acknowledged by the ordinary relay with the decision unsent.
func TestSavedRefusalIsReplayedBeforeAnyCapabilityFallback_t5780(t *testing.T) {
	const job = "pw-saved-5780"
	f := announcedFixture(t, job)
	row := poolAction{ID: "refusal-row-1", Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionDone, Data: poolActionData{
		Owner: "parent", Kind: poolActionKindRefusal,
		Handover: &poolHandover{Pool: "claude", Cause: poolCauseQuotaStop, StopEvent: "ev-1", Outcome: handoverFailed, Reason: handoverDirty},
	}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.hub.mu.Lock()
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityCloseOpStopSeq)
	f.hub.mu.Unlock()
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), nil)
	if settled != 1 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the saved refusal answered and no loss filed", settled, filed)
	}
	if lines := ownerLines(t, f.hub, "pool-handover-failed:"); len(lines) != 1 || !strings.Contains(lines[0], handoverDirty) {
		t.Fatalf("the stored refusal's notice was not finished: %q", lines)
	}
}

// hk 5780 review: unavailable evidence is not a refusal. A pane list cut short, or a
// node that does not answer the worktree check (it dropped, or timed out), leaves
// the announcement retryable with no final row and no notice; the same stop then
// hands over once the node answers.
func TestAnnouncedStopTransportFailuresStayRetryable_t5780(t *testing.T) {
	const job = "pw-transport-5780"
	f := announcedFixture(t, job)
	serveUntil := func(stopAt string, reply func(command map[string]json.RawMessage)) func() {
		return func() {
			for {
				command := nodeCommandRead(t, f.node)
				op := strings.Trim(string(command["op"]), `"`)
				switch op {
				case "pane.close_status":
					nodeCommandReplyTo(t, f.node, command, map[string]any{"result": announcedCloseStatus})
				case "agents.list":
					if stopAt == op {
						reply(command)
						return
					}
					roleReplyPanes(t, f.node, command, []nodeAgentRow{{PaneID: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
				case "worktree.handover_check":
					reply(command)
					return
				default:
					t.Fatalf("unexpected node command %s", op)
				}
			}
		}
	}
	// A pane list cut short (panes_ok false): the pane is not known gone.
	settled, filed := deliver(t, f, stopEvent(job, "ev-1"), serveUntil("agents.list", func(command map[string]json.RawMessage) {
		roleReplyPanes(t, f.node, command, []nodeAgentRow{}, false)
	}))
	if settled != 0 || filed != 0 {
		t.Fatalf("a cut pane list: settled=%d filed=%d, want the stop left with its node", settled, filed)
	}
	// The worktree check that gets no answer.
	settled, filed = deliver(t, f, stopEvent(job, "ev-1"), serveUntil("", func(command map[string]json.RawMessage) {
		nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "herdr_failed"})
	}))
	if settled != 0 || filed != 0 {
		t.Fatalf("an unanswered worktree check: settled=%d filed=%d", settled, filed)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 0 {
		t.Fatalf("unavailable evidence was stored as an outcome: %+v", rows)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 0 {
		t.Fatalf("the owner was told of a refusal that was never proved: %q", lines)
	}
	// The same stop, once the node answers, hands over.
	deliver(t, f, stopEvent(job, "ev-1"), func() { answerHandoverCheck(t, f, handoverReadReply(job)) })
	if rows := handoverRowsOf(t, f, job); len(rows) != 1 {
		t.Fatalf("the retried stop was not handed over: %+v", rows)
	}
}

// hk 5780 review: the row's close is bound to the attempt the stop was admitted
// in. A job re-prompted since has another attempt, and its close is released (the
// owner told), not run.
func TestHandoverCloseIsBoundToTheAdmittedAttempt_t5780(t *testing.T) {
	const job = "pw-attempt-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	action := readOnlyPoolAction(t, f.hub)
	if action.Data.TargetAttempt != "00002-job.spawned.json" || action.Data.Handover.Attempt != "00002-job.spawned.json" {
		t.Fatalf("row not bound to the admitted attempt: target=%q", action.Data.TargetAttempt)
	}
	moved := poolActionReply{op: nodeCommandPaneCloseStatus, result: map[string]any{"state": nodeCloseOpNone, "released": false, "settled": false, "attempt": "00009-job.reprompted.json"}}
	if err := runPoolActionStep(t, f.hub, f.node, action, moved, releasedReply); err != nil {
		t.Fatal(err)
	}
	if rows := handoverRowsOf(t, f, job); len(rows) != 1 || rows[0].Phase != poolActionRefused {
		t.Fatalf("the re-prompted job's close was not released: %+v", rows)
	}
}

// hk 5780 round 4, hk 5798: a close the node journaled as closing, on a node that
// came back without the close fence, with the pane still present. Nothing is sent
// that could close unfenced and no retry row is made: the original row is withdrawn
// (it keeps the job's fence), the owner gets exactly one notice, and no successor
// is started. The withdrawal's recovery is in hub_pool_action_withdrawn_t5798_test.go.
func TestClosingFencedHandoverOnADowngradedNodeIsGivenUpNotReplayed_t5780(t *testing.T) {
	const job = "pw-closing-5780"
	f, action := closingOnDowngradedNode(t, job)
	// The only command: the status read. A close (pane.close_op), a release or a
	// probe for a retry would fail the script.
	if err := runPoolActionStep(t, f.hub, f.node, action, closingStatus); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].ID != action.ID || rows[0].Phase != poolActionPending || !rows[0].Data.Withdrawn || rows[0].Data.Handover.Outcome != handoverFailed || rows[0].Data.Handover.Reason != "stop_seq_unsupported" || rows[0].Data.Handover.StopSeq == nil {
		t.Fatalf("rows=%+v, want the original row withdrawn with its fence recorded and no retry row", rows)
	}
	lines := ownerLines(t, f.hub, "pool-handover-failed:")
	if len(lines) != 1 || !strings.Contains(lines[0], "unsettled after a node downgrade") || !strings.Contains(lines[0], roleHeldPane) {
		t.Fatalf("owner notices=%q, want exactly one naming the pane", lines)
	}
	if ids := spawnOperations(t, f.hub, job+"-q1"); len(ids) != 0 {
		t.Fatalf("a successor was started: %v", ids)
	}
	if owns, _ := f.hub.inbox.store.poolActionOwns(t.Context(), job); owns != action.ID {
		t.Fatalf("the withdrawn row does not hold the job's fence: %q", owns)
	}
}

// hk 5780 round 4: the worker exits before the first close and leaves a plain shell
// in the same pane and cwd. The shell has no closable agent status, so the row
// must not wait on it: the job's ended state is read before any wait on the pane,
// the unstarted request is released, and a manual respawn meets no role conflict.
func TestHandoverOfAnEndedJobIsReleasedNotHeldForAShell_t5780(t *testing.T) {
	const job = "pw-shell-5780"
	f := announcedFixture(t, job)
	queueAnnouncedRow(t, f, "ev-1")
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"] = "lost"
	f.jobs.mu.Unlock()
	action := readOnlyPoolAction(t, f.hub)
	// No pane probe at all: the shell is never looked at.
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
		t.Fatal(err)
	}
	rows := handoverRowsOf(t, f, job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Reason != "job_ended" {
		t.Fatalf("rows=%+v, want the row released as job_ended", rows)
	}
	if owns, _ := f.hub.inbox.store.poolActionOwns(t.Context(), job); owns != "" {
		t.Fatalf("the row still owns the job (a respawn would meet a role conflict): %s", owns)
	}
}

// hk 5780 review: already_replaced needs the lineage the successor's claim wrote
// (replaced_from with its reason, the owner and --parent-job), not just a name and
// a flag, which an unrelated submission can also carry.
func TestAlreadyReplacedNeedsClaimWrittenLineage_t5780(t *testing.T) {
	prepare := func(t *testing.T, claim func(f *quotaReplaceFixture, row poolAction)) string {
		const job = "pw-lineage-5780"
		f := announcedFixture(t, job)
		queueAnnouncedRow(t, f, "ev-1")
		row := readOnlyPoolAction(t, f.hub)
		prior, err := fleet.ValidateSubmission(f.holder.Request)
		if err != nil {
			t.Fatal(err)
		}
		record, _, _ := (&fleet.App{JobStore: f.jobs}).ExistingJob(t.Context(), job)
		claim(f, row)
		_, refusal, _ := f.hub.prepareHandover(t.Context(), &poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop}, f.holder, prior, record, row.Data.Handover.Job, "42")
		return refusal
	}
	t.Run("a plain spawn that carries the next name", func(t *testing.T) {
		refusal := prepare(t, func(f *quotaReplaceFixture, row poolAction) {
			lookAlike, _ := parkRequest(402)
			if _, _, err := f.hub.inbox.store.claimSpawn(t.Context(), lookAlike, row.Data.Handover.Job, f.holder.Owner, time.Now()); err != nil {
				t.Fatal(err)
			}
		})
		if refusal != "successor_name_collision" {
			t.Fatalf("a look-alike was taken for the hand-over's successor: %q", refusal)
		}
	})
	t.Run("the successor the hand-over claimed", func(t *testing.T) {
		refusal := prepare(t, func(f *quotaReplaceFixture, row poolAction) {
			if _, _, err := f.hub.inbox.store.claimHandoverSuccessor(t.Context(), row.Data.Handover.Successor, row.Data.Handover.Job, row.Data.Owner, row.Data.SpawnRequest, row.Job, time.Now()); err != nil {
				t.Fatal(err)
			}
		})
		if refusal != "already_replaced" {
			t.Fatalf("the hand-over's own successor refused as %q", refusal)
		}
	})
	t.Run("a successor whose lineage the claim did not write", func(t *testing.T) {
		// Same name, owner and --parent-job, but the lineage is only derived from the
		// job's name (the startup backfill), not written by the claim.
		refusal := prepare(t, func(f *quotaReplaceFixture, row poolAction) {
			task, _, err := f.hub.inbox.store.claimHandoverSuccessor(t.Context(), row.Data.Handover.Successor, row.Data.Handover.Job, row.Data.Owner, row.Data.SpawnRequest, row.Job, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.hub.inbox.store.db.ExecContext(t.Context(), f.hub.inbox.store.q(`UPDATE spawn_operations SET replaced_reason='' WHERE request_id=?`), task.Request.RequestID); err != nil {
				t.Fatal(err)
			}
		})
		if refusal != "successor_name_collision" {
			t.Fatalf("a name-derived lineage was taken for the claim's: %q", refusal)
		}
	})
}

func TestQuotaStopGuardedWeeklyDevinHandOverExcludesCatalogPool(t *testing.T) {
	for _, tc := range []struct {
		name, profile, want string
	}{
		{"free rung", "devin-swe21", "devin"},
		{"paid rung", "devin-ds41", "devin-paid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "pw-devin-weekly"
			f := announcedFixture(t, job, tc.profile)
			f.jobs.records[job]["pool"] = "devin"
			event := stopEvent(job, "ev-weekly")
			event.Reason = "quota_stop pool=devin seq=7 window=7d"
			settled, filed := deliver(t, f, event, func() {
				answerHandoverCheck(t, f, handoverReadReply(job))
			})
			if settled != 1 || filed != 0 {
				t.Fatalf("settled=%d filed=%d, want one settled hand-over", settled, filed)
			}
			action := readOnlyPoolAction(t, f.hub)
			if action.Data.Handover == nil {
				t.Fatalf("missing hand-over: %+v", action)
			}
			if got := hubSpawnArg(action.Data.Handover.Successor.Args, "--exclude-pool"); got != tc.want {
				t.Fatalf("--exclude-pool=%q, want %q", got, tc.want)
			}
		})
	}
}

func TestAnnouncedQuotaStopCapabilityRefusalSurvivesOwnerNotifyFinal(t *testing.T) {
	const job = "pw-final-only-9223"
	f := newQuotaReplaceFixtureWith(t, "implementer", job, func(request *fleet.Submission) {
		request.Args = append(request.Args, fleet.OwnerNotifyArg, fleet.OwnerNotifyFinal)
	})
	event := stopEvent(job, "ev-final")
	event.OwnerLane = ""
	for _, delivery := range []string{"first delivery", "resend"} {
		settled, filed := deliver(t, f, event, nil)
		items, err := f.hub.inbox.store.list("parent", false)
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 1 || items[0].Event.NotifyType != "decision" ||
			!strings.Contains(items[0].Event.Text, hubCapabilityCloseOps) || settled != 1 || filed != 0 {
			t.Fatalf("%s: owner inbox=%+v settled=%d filed=%d, want one actionable capability refusal", delivery, items, settled, filed)
		}
	}
}

func TestAnnouncedQuotaStopLegacyCapabilityRefusalHasItsOwnIdentity(t *testing.T) {
	const job = "pw-legacy-stop-9223"
	f := newQuotaReplaceFixture(t, "implementer", job)
	sweep := poolExhaustion{Pool: "claude", Cause: poolCauseQuotaStop}
	if result := f.hub.notifyPoolExhaustedAs(t.Context(), sweep, f.holder, "implementer", "", poolStopNoticeID(job, "")); !result.acted() {
		t.Fatalf("could not seed the sweep notice: %+v", result)
	}
	event := stopEvent(job, "")
	for _, delivery := range []string{"first delivery", "resend"} {
		settled, filed := deliver(t, f, event, nil)
		lines := ownerLines(t, f.hub, "pool-exhausted:")
		rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
		if err != nil {
			t.Fatal(err)
		}
		if len(lines) != 2 || len(rows) != 1 || rows[0].Data.Handover == nil || rows[0].Data.Handover.StopEvent == "" ||
			rows[0].Data.Kind != poolActionKindRefusal || settled != 1 || filed != 0 {
			t.Fatalf("%s: owner notices=%q actions=%+v settled=%d filed=%d, want a separate durable refusal", delivery, lines, rows, settled, filed)
		}
	}
}

func TestAnnouncedQuotaStopCapabilityNoticeRequiresVerifyingTheStop(t *testing.T) {
	for _, pool := range []string{"claude", ""} {
		t.Run("pool="+pool, func(t *testing.T) {
			const job = "pw-unverified-stop-9223"
			f := newQuotaReplaceFixture(t, "implementer", job)
			event := stopEvent(job, "ev-verify")
			if pool == "" {
				event.Reason = "quota_stop seq=7"
			}
			deliver(t, f, event, nil)
			lines := ownerLines(t, f.hub, "pool-exhausted:")
			if len(lines) != 1 || !strings.Contains(lines[0], "Verify the job is still stopped before closing it") ||
				strings.Contains(lines[0], "panewire job close") {
				t.Fatalf("owner notices=%q, want a verification requirement without a close command", lines)
			}
			want := "Quota stop reported for job " + job
			if pool != "" {
				want += " in pool " + pool
			}
			rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(lines[0], want+".") || len(rows) != 1 ||
				rows[0].Data.Handover == nil || rows[0].Data.Handover.Pool != pool {
				t.Fatalf("owner notices=%q actions=%+v, want %q and stored pool %q", lines, rows, want, pool)
			}
		})
	}
}

func TestAnnouncedQuotaStopCapabilityRefusalUsesSubmissionOwner(t *testing.T) {
	const job = "mwr-9-p1"
	f := newQuotaReplaceFixture(t, "implementer", job)
	event := stopEvent(job, "ev-owner")
	event.OwnerLane = ""
	for _, delivery := range []string{"first delivery", "resend"} {
		settled, filed := deliver(t, f, event, nil)
		parent := ownerLines(t, f.hub, "pool-exhausted:")
		mergewake, err := f.hub.inbox.store.list("mergewake", false)
		if err != nil {
			t.Fatal(err)
		}
		if len(parent) != 1 || len(mergewake) != 0 || settled != 1 || filed != 0 {
			t.Fatalf("%s: parent=%q mergewake=%+v settled=%d filed=%d, want only the submission owner's decision", delivery, parent, mergewake, settled, filed)
		}
	}
}

func TestAnnouncedQuotaStopCapabilityRefusalRetriesFailedInboxWrite(t *testing.T) {
	const job = "pw-inbox-outage-9223"
	f := newQuotaReplaceFixture(t, "implementer", job)
	store := f.hub.inbox.store
	if _, err := store.db.ExecContext(t.Context(), `CREATE TRIGGER refuse_quota_decision BEFORE INSERT ON lane_inbox
		BEGIN SELECT RAISE(ABORT, 'fixture inbox outage'); END`); err != nil {
		t.Fatal(err)
	}
	event := stopEvent(job, "ev-outage")
	settled, filed := deliver(t, f, event, nil)
	rows, err := store.poolActionsOf(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); settled != 0 || filed != 0 || len(rows) != 1 || len(lines) != 0 {
		t.Fatalf("during outage: settled=%d filed=%d refusal rows=%+v notices=%q, want a saved refusal without a receipt", settled, filed, rows, lines)
	}
	if attempts := f.relay.laneAttemptsFor("parent", poolStopNoticeID(job, event.EventID)); attempts != -1 {
		t.Fatalf("during outage: Handoffkeep delivery attempts=%d, want no relay record", attempts)
	}
	if _, err := store.db.ExecContext(t.Context(), `DROP TRIGGER refuse_quota_decision`); err != nil {
		t.Fatal(err)
	}
	settled, filed = deliver(t, f, event, nil)
	items, err := store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = store.poolActionsOf(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	if settled != 1 || filed != 0 || len(rows) != 1 || len(items) != 1 || items[0].Event.NotifyType != "decision" {
		t.Fatalf("after retry: settled=%d filed=%d refusal rows=%+v inbox=%+v, want one refusal and one decision", settled, filed, rows, items)
	}
}

func TestAnnouncedQuotaStopCapabilityRefusalAcceptsStoredDecisionWithDifferentText(t *testing.T) {
	for _, tc := range []struct {
		name, class string
		relayDown   bool
	}{
		{name: "inbox", class: "inbox"},
		{name: "interrupt", class: "interrupt"},
		{name: "interrupt with relay outage", class: "interrupt", relayDown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "pw-stored-decision-9237"
			f := newQuotaReplaceFixture(t, "implementer", job)
			store := f.hub.inbox.store
			event := stopEvent(job, "ev-stored-decision")
			id := poolStopNoticeID(job, event.EventID)
			decision := hubJobEventPayload{
				EventID: id, JobID: laneEventTransportID("parent", id), OwnerLane: "parent",
				Host: "hub", Epoch: 1, NotifyType: "decision",
				Text: "An earlier refusal decision. Verify the job is still stopped before closing it.",
			}
			stored, err := store.put(relayEventDedupeKey("lane.event", decision), "parent", "lane.event", tc.class, decision, f.hub.now(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}

			if tc.relayDown {
				f.relay.mu.Lock()
				f.relay.status = http.StatusServiceUnavailable
				f.relay.mu.Unlock()
			}
			settled, filed := deliver(t, f, event, nil)
			items, err := store.list("parent", false)
			if err != nil {
				t.Fatal(err)
			}
			if settled != 1 || filed != 0 || len(items) != 1 || items[0].ID != stored.ID || items[0].Event.Text != decision.Text {
				t.Fatalf("settled=%d filed=%d inbox=%+v, want the original decision %d to settle the stop", settled, filed, items, stored.ID)
			}
			if tc.class == "interrupt" && !tc.relayDown {
				f.relay.mu.Lock()
				defer f.relay.mu.Unlock()
				row := f.relay.rows[fakeHandoffkeepLaneEventKey("parent", id)]
				if row == nil || row.Text != decision.Text {
					t.Fatalf("relay record=%+v, want the stored decision text", row)
				}
			}
		})
	}
}

func TestAnnouncedQuotaStopCapabilityRefusalRejectsProducerDecision(t *testing.T) {
	const job = "pw-producer-decision-9237"
	f := newQuotaReplaceFixture(t, "implementer", job)
	event := stopEvent(job, "ev-producer-decision")
	id := poolStopNoticeID(job, event.EventID)
	decision := hubJobEventPayload{
		EventID: id, JobID: laneEventTransportID("parent", id), OwnerLane: "parent",
		Epoch: 1, NotifyType: "decision", Text: "A node decision.",
	}
	store := f.hub.inbox.store
	if _, err := store.putFrom("machine-a", relayEventDedupeKey("lane.event", decision), "parent", "lane.event", "inbox", decision, f.hub.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if settled, filed := deliver(t, f, event, nil); settled != 0 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want the stop to remain unsettled", settled, filed)
	}
}
