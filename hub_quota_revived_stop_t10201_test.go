package panewire

import (
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// revivedStopFixture is a hub holding one completed, still bound implementer,
// with its log captured. taskRead gets one token per task read.
func revivedStopFixture(t *testing.T, path string) (*quotaReplaceFixture, *fakeHandoffkeep, *handoffkeepRelayClient, chan struct{}, *lockedBuffer) {
	t.Helper()
	taskRead := make(chan struct{}, 4)
	fake, hk := revivedAuthorHK(t, func(w http.ResponseWriter) {
		taskRead <- struct{}{}
		writeJSON(w, http.StatusOK, map[string]any{"state": "developing", "refs": map[string]string{"job_id": revivedAuthorJob}})
	})
	f := revivedAuthorFixture(t, path, hk)
	logs := &lockedBuffer{}
	// Set before the server starts: the node session reads it on its own goroutine.
	f.hub.logger = slog.New(slog.NewTextHandler(logs, nil))
	connectRevivedAuthorNode(t, f, map[string]any{"state": "completed", "pool": "claude", "task_id": "43"})
	seedRevivedAuthor(t, f)
	return f, fake, hk, taskRead, logs
}

// deliverRevivedStop delivers event and plays the node's one close status
// answer; a node older than hk 10201 sends no completed.
func deliverRevivedStop(t *testing.T, f *quotaReplaceFixture, event hubJobEventPayload, taskRead <-chan struct{}, attempt, completed string) {
	t.Helper()
	settled, filed := deliver(t, f, event, func() {
		if !waitUntil(time.Second, func() bool { return len(taskRead) != 0 }) {
			return
		}
		<-taskRead
		command := nodeCommandRead(t, f.node)
		if string(command["op"]) != `"pane.close_status"` {
			t.Fatalf("unexpected node command %s", command["op"])
		}
		result := map[string]any{"state": nodeCloseOpNone, "attempt": attempt}
		if completed != "" {
			result["completed"] = completed
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"result": result})
	})
	if settled != 1 || filed != 0 {
		t.Fatalf("settled=%d filed=%d, want settled=1 and no loss", settled, filed)
	}
}

// hk 10201: only a stop between the job's newest completion and nothing but the
// current attempt's start, completion < attempt < stop, is a stop of the
// running revived attempt.
func TestAnnouncedRevivedAuthorStopSequence(t *testing.T) {
	for _, tc := range []struct {
		name, completed, attempt, stop string
		decision                       bool
	}{
		{"running revived attempt", "00003-job.completed.json", "00005-job.reprompted.json", "00007-job.lost.json", true},
		{"sequence is numeric", "99999-job.completion.json", "100000-job.reprompted.json", "100001-job.lost.json", true},
		{"original attempt, revived since", "00005-job.completed.json", "00007-job.reprompted.json", "00003-job.lost.json", false},
		{"original attempt, not revived", "00006-job.completed.json", "00002-job.spawned.json", "00004-job.lost.json", false},
		{"earlier revived attempt", "00003-job.completed.json", "00007-job.reprompted.json", "00005-job.lost.json", false},
		{"older node sends no completion", "", "00007-job.reprompted.json", "00003-job.lost.json", true},
		{"unparsed completion", "job.completed.json", "00007-job.reprompted.json", "00003-job.lost.json", true},
		{"unparsed attempt", "00005-job.completed.json", "attempt-1", "00003-job.lost.json", true},
		{"unparsed stop", "00005-job.completed.json", "00007-job.reprompted.json", "revived-stop", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, fake, _, taskRead, logs := revivedStopFixture(t, filepath.Join(t.TempDir(), "inbox.sqlite3"))
			event := stopEvent(f.job, tc.stop)
			deliverRevivedStop(t, f, event, taskRead, tc.attempt, tc.completed)
			var stops []string
			var skips int
			if tc.decision {
				stops = []string{event.EventID}
			} else {
				skips = 1
			}
			assertRevivedAuthorOutcome(t, f, stops...)
			fake.mu.Lock()
			relayed := len(fake.rows)
			fake.mu.Unlock()
			if relayed != len(stops) {
				t.Errorf("got %d hk relay rows, want %d", relayed, len(stops))
			}
			if got := strings.Count(logs.String(), "quota-stop hand-over skipped"); got != skips {
				t.Fatalf("got %d skip lines, want %d:\n%s", got, skips, logs.String())
			}
			if skips == 1 {
				want := "reason=stop_not_of_revived_attempt completed=" + tc.completed + " attempt=" + tc.attempt + " stop=" + tc.stop
				if !strings.Contains(logs.String(), want) {
					t.Errorf("log lacks %q:\n%s", want, logs.String())
				}
			}
		})
	}
}

// The decision is stored once: a resend and a hub rebuilt on the same store
// add no row and no notice, and a notice built again from the stored row has
// the same text. A stop with no observed reset names no reset time.
func TestAnnouncedRevivedAuthorStopDecidedOnce(t *testing.T) {
	const opening = "Job " + revivedAuthorJob + " had reported READY and was working on findings when it stopped on the quota limit for pool claude."
	const unknown = opening + " The reset time is unknown. The hub started no successor. Start one from the pushed branch or wait until the pool has quota again."
	for _, tc := range []struct{ name, reason, text string }{
		{"observed reset", "quota_stop pool=claude reset_at=2026-11-19T05:59:11Z reset_observed=1 seq=7",
			opening + " The pool resets at 2026-11-19T05:59:11Z. The hub started no successor. Start one from the pushed branch or wait for the reset."},
		{"unobserved reset", "quota_stop pool=claude reset_at=2026-11-19T05:59:11Z seq=7", unknown},
		{"no reset", "quota_stop pool=claude seq=7", unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "inbox.sqlite3")
			f, _, hk, taskRead, _ := revivedStopFixture(t, path)
			event := stopEvent(f.job, "00007-job.lost.json")
			event.Reason = tc.reason
			notice := func() {
				t.Helper()
				rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), f.job)
				if err != nil {
					t.Fatal(err)
				}
				items, err := f.hub.inbox.store.list("parent", false)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || len(items) != 1 {
					t.Fatalf("got %d rows and %d notices, want one of each", len(rows), len(items))
				}
				if items[0].Event.Text != tc.text {
					t.Fatalf("decision text\n got %q\nwant %q", items[0].Event.Text, tc.text)
				}
			}
			deliverRevivedStop(t, f, event, taskRead, "00005-job.reprompted.json", "00003-job.completed.json")
			notice()
			// A saved outcome is answered without the node.
			deliverResend := func() {
				t.Helper()
				if settled, filed := deliver(t, f, event, nil); settled != 1 || filed != 0 {
					t.Fatalf("resend settled=%d filed=%d", settled, filed)
				}
				notice()
			}
			deliverResend()
			if err := f.node.CloseNow(); err != nil {
				t.Fatal(err)
			}
			if err := f.hub.Close(); err != nil {
				t.Fatal(err)
			}
			f = revivedAuthorFixture(t, path, hk)
			deliverResend()
			// The row outlived its notice: the resend builds it from the row.
			if _, err := f.hub.inbox.store.db.ExecContext(t.Context(), f.hub.inbox.store.q(`DELETE FROM lane_inbox WHERE lane=?`), "parent"); err != nil {
				t.Fatal(err)
			}
			deliverResend()
		})
	}
}
