package panewire

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNodeCommandPaneCloseQuestionReply(t *testing.T) {
	const cwd = "/work/a"
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	questionAt := now.Add(-5 * time.Minute)

	tests := []struct {
		name   string
		events []struct {
			at       time.Time
			typeName string
			text     string
		}
		reply      string
		replyAt    time.Time
		delivery   bool
		prompt     bool
		noStore    bool
		failedRead bool
		noComplete bool
		waiting    bool
		resumed    bool
		wantClose  bool
	}{
		{name: "order reply", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, wantClose: true},
		{name: "decision reply", reply: "decision", replyAt: now.Add(-time.Minute), delivery: true, wantClose: true},
		{name: "proven prompt", prompt: true, replyAt: now.Add(-time.Minute), wantClose: true},
		{name: "no delivery"},
		{name: "blocked notice", reply: "blocked", replyAt: now.Add(-time.Minute), delivery: true},
		{name: "findings notice", reply: "findings", replyAt: now.Add(-time.Minute), delivery: true},
		{name: "info notice", reply: "info", replyAt: now.Add(-time.Minute), delivery: true},
		{name: "ready notice", reply: "ready", replyAt: now.Add(-time.Minute), delivery: true},
		{name: "untyped delivery", replyAt: now.Add(-time.Minute), delivery: true},
		{name: "order before question", reply: "order", replyAt: questionAt.Add(-time.Second), delivery: true},
		{name: "recent order", reply: "order", replyAt: now.Add(-59 * time.Second), delivery: true},
		{name: "new question after order", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, events: []struct {
			at       time.Time
			typeName string
			text     string
		}{{at: now.Add(-30 * time.Second), typeName: "decision", text: "One more?"}}},
		{name: "unproven prompt", prompt: true, replyAt: now.Add(-time.Minute)},
		{name: "no store", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, noStore: true},
		{name: "failed read", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, failedRead: true},
		{name: "not completed", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, noComplete: true},
		{name: "waiting decision", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, waiting: true},
		{name: "resumed another question", reply: "order", replyAt: now.Add(-time.Minute), delivery: true, resumed: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inbox := t.TempDir()
			jobEvents := []map[string]any{
				map[string]any{"kind": "job.claimed", "created_at": questionAt.Add(-2 * time.Minute).Format(time.RFC3339Nano), "payload": map[string]any{"role": "reviewer"}},
				map[string]any{"kind": "job.spawned", "created_at": questionAt.Add(-time.Minute).Format(time.RFC3339Nano), "payload": map[string]any{"pane_id": "w1:p1", "role": "reviewer"}},
			}
			if tc.waiting {
				jobEvents = append(jobEvents, map[string]any{"kind": "job.waiting_decision", "created_at": questionAt.Add(30 * time.Second).Format(time.RFC3339Nano), "payload": map[string]any{"event_id": "other-question"}})
			}
			if tc.resumed {
				jobEvents = append(jobEvents, map[string]any{"kind": "job.decision_resumed", "created_at": questionAt.Add(45 * time.Second).Format(time.RFC3339Nano), "payload": map[string]any{"event_id": "other-question"}})
			}
			if !tc.noComplete {
				jobEvents = append(jobEvents, map[string]any{"kind": "job.completed", "created_at": questionAt.Add(time.Minute).Format(time.RFC3339Nano)})
			}
			markLostJobEvents(t, inbox, "job-a", jobEvents...)
			writeLaneEventFile(t, inbox, "0001.json", questionAt, map[string]any{"kind": "lane.event", "pane_id": "w1:p1", "event_id": "q1", "notify_type": "decision", "text": "Question?"})
			for i, event := range tc.events {
				writeLaneEventFile(t, inbox, fmt.Sprintf("%04d.json", i+2), event.at, map[string]any{"kind": "lane.event", "pane_id": "w1:p1", "event_id": fmt.Sprintf("q%d", i+2), "notify_type": event.typeName, "text": event.text})
			}
			var store *Store
			if !tc.noStore {
				var err error
				store, err = OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
				if err != nil {
					t.Fatal(err)
				}
				defer store.db.Close()
				if tc.delivery {
					if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", 1, "w1:p1", "answer", tc.reply, tc.replyAt); err != nil {
						t.Fatal(err)
					}
				}
				if tc.prompt {
					result := "proven"
					if tc.name == "unproven prompt" {
						result = "unproven"
					}
					if _, err := store.db.Exec(`INSERT INTO deliveries(delivery_id,resolved_pane_id,completed_at_ms,submission_result) VALUES('d1','w1:p1',?,?)`, tc.replyAt.UnixMilli(), result); err != nil {
						t.Fatal(err)
					}
				}
				if tc.failedRead {
					if err := store.db.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "done", cwd))}, read: nodeReapScreen("❯ ")}
			client := &HubClient{jobsInboxRoot: inbox, outbox: store, now: func() time.Time { return now }, nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}
			args := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd, "question_job": "job-a"}
			result, code := nodeRun(t, client, nodeCommandPaneClose, args)
			closed := code == "" && result["outcome"] == nodePaneClosed
			if closed != tc.wantClose || (tc.wantClose && fake.called("pane", "close") != 1) || (!tc.wantClose && (code != "" || result["outcome"] != nodePaneQuestionOpen || fake.called("pane", "close") != 0)) {
				t.Fatalf("result=%v code=%q closes=%d, wantClose=%t", result, code, fake.called("pane", "close"), tc.wantClose)
			}
		})
	}
}

func TestNodeCommandPaneCloseQuestionBlockedNoticeThenOrder(t *testing.T) {
	const cwd = "/work/a"
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	questionAt := now.Add(-3 * time.Minute)
	inbox := t.TempDir()
	markLostJobEvents(t, inbox, "job-a", map[string]any{"kind": "job.spawned", "created_at": questionAt.Add(-time.Minute).Format(time.RFC3339Nano), "payload": map[string]any{"pane_id": "w1:p1"}}, map[string]any{"kind": "job.completed", "created_at": questionAt.Add(time.Minute).Format(time.RFC3339Nano)})
	writeLaneEventFile(t, inbox, "0001.json", questionAt, map[string]any{"kind": "lane.event", "pane_id": "w1:p1", "event_id": "q1", "notify_type": "decision", "text": "Question?"})
	store, err := OpenStore(filepath.Join(t.TempDir(), "store.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "done", cwd))}, read: nodeReapScreen("❯ ")}
	client := &HubClient{jobsInboxRoot: inbox, outbox: store, now: func() time.Time { return now }, nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}
	args := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd, "question_job": "job-a"}
	if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", 1, "w1:p1", "blocked review notice", "blocked", questionAt.Add(15*time.Second)); err != nil {
		t.Fatal(err)
	}
	result, code := nodeRun(t, client, nodeCommandPaneClose, args)
	if code != "" || result["outcome"] != nodePaneQuestionOpen || fake.called("pane", "close") != 0 {
		t.Fatalf("between notice and order: result=%v code=%q closes=%d", result, code, fake.called("pane", "close"))
	}
	if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", 2, "w1:p1", "answer", "order", questionAt.Add(66*time.Second)); err != nil {
		t.Fatal(err)
	}
	now = questionAt.Add(186 * time.Second)
	result, code = nodeRun(t, client, nodeCommandPaneClose, args)
	if code != "" || result["outcome"] != nodePaneClosed || fake.called("pane", "close") != 1 {
		t.Fatalf("two minutes after order: result=%v code=%q closes=%d", result, code, fake.called("pane", "close"))
	}
}

// writeLaneEventFile writes one lane-event record and stamps the mtime the
// question was asked at.
func writeLaneEventFile(t *testing.T, inbox, name string, at time.Time, event map[string]any) {
	t.Helper()
	dir := filepath.Join(inbox, "events-lane")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// A pane.close that names a question_job refuses while the job's own lane-event
// records hold an unanswered question. The documented form is
// `--type decision` with ordinary text; the answer is a later event from the
// same pane. Every uncertainty keeps the pane.
func TestNodeCommandPaneCloseQuestionOpen(t *testing.T) {
	const cwd = "/work/a"
	at := time.Now().Add(-time.Minute)
	jobEvent := func(kind string, payload map[string]any) map[string]any {
		return map[string]any{"kind": kind, "created_at": at.Add(-time.Minute).Format(time.RFC3339Nano), "payload": payload}
	}
	inbox := t.TempDir()
	markLostJobEvents(t, inbox, "job-a",
		jobEvent("job.claimed", map[string]any{"role": "reviewer"}),
		jobEvent("job.spawned", map[string]any{"pane_id": "w1:p1", "role": "reviewer"}),
	)
	question := func(id string, when time.Time, notifyType, text string) map[string]any {
		return map[string]any{"kind": "lane.event", "pane_id": "w1:p1", "event_id": id, "notify_type": notifyType, "text": text}
	}
	writeLaneEventFile(t, inbox, "0001.json", at, question("q1", at, "decision", "Which finding should I keep?"))

	args := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd, "question_job": "job-a"}
	client := func() (*HubClient, *nodeFakeHerdr) {
		fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "done", cwd))}, read: nodeReapScreen("❯ ")}
		return &HubClient{jobsInboxRoot: inbox, nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}, fake
	}

	t.Run("an open question refuses the close", func(t *testing.T) {
		client, fake := client()
		result, code := nodeRun(t, client, nodeCommandPaneClose, args)
		if code != "" || result["outcome"] != nodePaneQuestionOpen {
			t.Fatalf("result=%v code=%q", result, code)
		}
		if closes := fake.called("pane", "close"); closes != 0 {
			t.Fatalf("closed an open question: closes=%d", closes)
		}
	})

	t.Run("a later lane event answers it", func(t *testing.T) {
		writeLaneEventFile(t, inbox, "0002.json", at.Add(10*time.Second), question("q2", at.Add(10*time.Second), "progress", "kept both"))
		client, fake := client()
		result, code := nodeRun(t, client, nodeCommandPaneClose, args)
		if code != "" || result["outcome"] != nodePaneClosed || fake.called("pane", "close") != 1 {
			t.Fatalf("result=%v code=%q calls=%v", result, code, fake.calls)
		}
	})

	t.Run("no question_job keeps the old behaviour", func(t *testing.T) {
		writeLaneEventFile(t, inbox, "0003.json", at.Add(20*time.Second), question("q3", at.Add(20*time.Second), "decision", "Another question"))
		plain := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd}
		client, fake := client()
		result, code := nodeRun(t, client, nodeCommandPaneClose, plain)
		if code != "" || result["outcome"] != nodePaneClosed || fake.called("pane", "close") != 1 {
			t.Fatalf("result=%v code=%q", result, code)
		}
	})

	t.Run("a job whose spawned pane differs is refused", func(t *testing.T) {
		other := t.TempDir()
		markLostJobEvents(t, other, "job-a",
			jobEvent("job.claimed", map[string]any{"role": "reviewer"}),
			jobEvent("job.spawned", map[string]any{"pane_id": "w1:p9", "role": "reviewer"}),
		)
		writeLaneEventFile(t, other, "0001.json", at, question("q1", at, "decision", "Which?"))
		fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "done", cwd))}, read: nodeReapScreen("❯ ")}
		client := &HubClient{jobsInboxRoot: other, nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}
		result, code := nodeRun(t, client, nodeCommandPaneClose, args)
		if code != "" || result["outcome"] != nodePaneChanged || fake.called("pane", "close") != 0 {
			t.Fatalf("result=%v code=%q", result, code)
		}
	})

	t.Run("an unset jobs root is refused", func(t *testing.T) {
		fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "job-a", "done", cwd))}, read: nodeReapScreen("❯ ")}
		client := &HubClient{nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}
		if _, code := nodeRun(t, client, nodeCommandPaneClose, args); code != "jobs_root_unset" || fake.called("pane", "close") != 0 {
			t.Fatalf("code=%q", code)
		}
	})

	t.Run("question_job travels beside allow_unnamed", func(t *testing.T) {
		unnamed := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd, "allow_unnamed": true, "question_job": "job-a"}
		fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON("w1:p1", "", "done", cwd))}, read: nodeReapScreen("❯ ")}
		client := &HubClient{jobsInboxRoot: inbox, nodeCloseSettle: time.Millisecond, nodeHerdr: fake.run}
		if _, code := nodeRun(t, client, nodeCommandPaneClose, unnamed); code != "" {
			t.Fatalf("combined optional fields refused: %q", code)
		}
	})

	t.Run("an invalid question_job is refused", func(t *testing.T) {
		bad := map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "done", "cwd": cwd, "question_job": "../job-a"}
		client, fake := client()
		if _, code := nodeRun(t, client, nodeCommandPaneClose, bad); code != "invalid_args" || len(fake.calls) != 0 {
			t.Fatalf("code=%q calls=%v", code, fake.calls)
		}
	})
}
