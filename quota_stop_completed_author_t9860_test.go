package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type completedAuthorTestRig struct {
	*idleWakeTestRig
	q       *quotaStopManager
	root    string
	logs    bytes.Buffer
	relayed []hubScannedRelayEvent
}

func newCompletedAuthorTestRig(t *testing.T) *completedAuthorTestRig {
	t.Helper()
	rig := &completedAuthorTestRig{idleWakeTestRig: newIdleWakeTestRig(t, time.Second)}
	// The quota-stop manager scans only jobs inside the active window; use the
	// real clock as the other role fixtures do.
	rig.now = time.Now().UTC().Truncate(time.Second)
	rig.root = rig.manager.inboxRoot
	q, err := newQuotaStopManager(rig.store, rig.root, false, slog.New(slog.NewTextHandler(&rig.logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	rig.q = q
	rig.manager.quota = q
	q.enqueue = func(e hubScannedRelayEvent) bool {
		rig.relayed = append(rig.relayed, e)
		return true
	}
	q.hk = quotaStopHKFixture(quotaPolicyAnswer("## Values\n- default_expected: 1d\n- urgent_priorities: [1, 2]\n- max_waits: 1\n- resume_text: \"continue\"\n"), `{"tasks":[]}`, nil)
	return rig
}

func (r *completedAuthorTestRig) writeJob(t *testing.T, job, pane, owner string, completed bool) {
	t.Helper()
	dir := filepath.Join(r.root, "jobs", job, "events")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	started := r.now.Add(-time.Hour).UTC().Format(time.RFC3339)
	writeMode0600(t, dir, "00001-job.claimed.json", fmt.Sprintf(
		`{"kind":"job.claimed","type":"job.claimed","created_at":%q,"agent_label":"worker-synthetic","owner_lane":%q,"role":"implementer","task_id":"42","epoch":1,"payload":{"owner_lane":%q,"agent_label":"worker-synthetic","role":"implementer","task_id":"42","epoch":1}}`, started, owner, owner))
	writeMode0600(t, dir, "00002-job.spawned.json", fmt.Sprintf(
		`{"kind":"job.spawned","type":"job.spawned","created_at":%q,"pane_id":%q,"role":"implementer","task_id":"42","payload":{"pane_id":%q,"role":"implementer","task_id":"42"}}`, started, pane, pane))
	if completed {
		writeMode0600(t, dir, "00003-job.completed.json", fmt.Sprintf(
			`{"kind":"job.completed","type":"job.completed","created_at":%q,"payload":{}}`, started))
	}
}

func (r *completedAuthorTestRig) insertDecision(t *testing.T, eventID, job, pane, owner, pool, reset, decision, reason string, due int64) {
	t.Helper()
	attempt, err := fleet.CurrentAttempt(filepath.Join(r.root, "jobs"), job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.db.Exec(`INSERT INTO quota_stop_decisions(event_id,job,pane,label,pool,reset,decision,reason,created,due,attempted,hk_recorded,action_recorded,action_retry,role,owner,attempt,herdr_seq,observed_seq) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		eventID, job, pane, "worker-synthetic", pool, reset, decision, reason, r.now.UnixMilli(), due, 0, 1, 0, 0, "implementer", owner, attempt, 0, 0); err != nil {
		t.Fatal(err)
	}
}

func (r *completedAuthorTestRig) decisionState(t *testing.T, eventID string) (action int, retry int64, result string) {
	t.Helper()
	if err := r.store.db.QueryRow(`SELECT action_recorded,action_retry,result FROM quota_stop_decisions WHERE event_id=?`, eventID).Scan(&action, &retry, &result); err != nil {
		t.Fatal(err)
	}
	return action, retry, result
}

// laneEventRecords reads the durable lane records under events-lane; a missing
// directory is no records.
func laneEventRecords(t *testing.T, root string) []emitRecord {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, "events-lane"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []emitRecord
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, "events-lane", entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var record emitRecord
		if err := json.Unmarshal(b, &record); err != nil {
			t.Fatal(err)
		}
		out = append(out, record)
	}
	return out
}

func completedAuthorNoticeText(job, pool, pane, reset string) string {
	return fmt.Sprintf("[%s] BLOCKED | stopped on a %s usage limit after READY; nothing resumes or replaces a completed job | pane=%s reset=%s | if its PR still needs work: prompt it after the reset, or spawn a successor on the PR branch", job, pool, pane, reset)
}

func checkCompletedAuthorNotice(t *testing.T, r *completedAuthorTestRig, eventID, job, pool, pane, reset string) {
	t.Helper()
	records := laneEventRecords(t, r.root)
	if len(records) != 1 {
		t.Fatalf("lane records = %d, want exactly one blocked notice: %+v", len(records), records)
	}
	rec := records[0]
	if rec.Type != "lane.event" || rec.OwnerLane != "pane-owner" || rec.NotifyType != "blocked" || rec.EventID != "quota-stop-completed:"+eventID || rec.PaneID != pane || rec.Notice != nil {
		t.Fatalf("lane record = %+v, want a blocked lane.event to pane-owner with event id quota-stop-completed:%s, pane %s and no notice", rec, eventID, pane)
	}
	want := completedAuthorNoticeText(job, pool, pane, reset)
	if rec.Text != want {
		t.Fatalf("lane text = %q, want %q", rec.Text, want)
	}
	for _, needle := range []string{job, pool, pane, reset} {
		if !strings.Contains(rec.Text, needle) {
			t.Fatalf("lane text %q does not name %q", rec.Text, needle)
		}
	}
	if len(r.relayed) != 1 || r.relayed[0].OwnerLane != "pane-owner" || r.relayed[0].NotifyType != "blocked" || r.relayed[0].EventID != "quota-stop-completed:"+eventID {
		t.Fatalf("relayed events = %+v, want one blocked event for the owner", r.relayed)
	}
}

func ledgerHasJobLost(t *testing.T, root, job string) bool {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, "jobs", job, "events"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.Contains(entry.Name(), "job.lost") {
			return true
		}
	}
	return false
}

// Acceptance 3 (hk 9860): a handover row for a completed implementer gives the
// owner exactly one blocked lane record, retires the row as author_completed,
// and neither a second pass nor a manager restart adds another record.
func TestQuotaStopCompletedAuthorHandoverNotifiesOwnerOnce_t9860(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-handover"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)

	r.q.tick(context.Background(), r.now, false)
	checkCompletedAuthorNotice(t, r, id, job, pool, pane, reset)
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("row after hand-over: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
	if ledgerHasJobLost(t, r.root, job) {
		t.Fatal("a completed author's hand-over wrote job.lost")
	}

	r.q.tick(context.Background(), r.now.Add(time.Minute), false)
	if records := laneEventRecords(t, r.root); len(records) != 1 {
		t.Fatalf("second pass wrote another lane record: %+v", records)
	}

	restarted, err := newQuotaStopManager(r.store, r.root, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	restarted.hk = r.q.hk
	restarted.tick(context.Background(), r.now.Add(2*time.Minute), false)
	if records := laneEventRecords(t, r.root); len(records) != 1 {
		t.Fatalf("manager restart wrote another lane record: %+v", records)
	}
}

// Acceptance 4 (hk 9860): a wait row whose job completed becomes a hand-over at
// its due time and gives the owner the same single blocked event.
func TestQuotaStopCompletedAuthorWaitRowNotifiesOwnerOnce_t9860(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed-wait", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	r.q.read = func(context.Context, string) (string, error) { return "", errQuotaPassScreen }
	resetAt := r.now.Add(time.Minute)
	reset := resetAt.UTC().Format(time.RFC3339)
	id := "wake-completed-wait"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "wait", "reset_within_expected", resetAt.UnixMilli())

	r.q.tick(context.Background(), r.now, false)
	if records := laneEventRecords(t, r.root); len(records) != 0 {
		t.Fatalf("wait row notified before its due time: %+v", records)
	}
	// At the due time the resume finds no live job and fails the row over to a
	// hand-over; the next pass handles that hand-over.
	r.q.tick(context.Background(), resetAt, false)
	r.q.tick(context.Background(), resetAt, false)
	checkCompletedAuthorNotice(t, r, id, job, pool, pane, reset)
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("wait row after due time: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
	if ledgerHasJobLost(t, r.root, job) {
		t.Fatal("a completed author's wait hand-over wrote job.lost")
	}
}

// Acceptance 5 (hk 9860): a lane-record write failure backs the row off with
// action_recorded still 0; a later pass with a working record store writes the
// event once and retires the row.
func TestQuotaStopCompletedAuthorNoticeWriteFailureRetries_t9860(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-completed-write-fail", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-write-fail"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)
	blocked := filepath.Join(r.root, "events-lane")
	if err := os.WriteFile(blocked, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}

	r.q.tick(context.Background(), r.now, false)
	action, retry, result := r.decisionState(t, id)
	if action != 0 || retry <= r.now.UnixMilli() || result != "" {
		t.Fatalf("row after failed record write: action_recorded=%d action_retry=%d result=%q, want action_recorded=0, a later action_retry and no result", action, retry, result)
	}
	if len(r.relayed) != 0 {
		t.Fatalf("failed record write still relayed: %+v", r.relayed)
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}

	// Still inside the backoff: no retry yet.
	r.q.tick(context.Background(), r.now.Add(time.Second), false)
	if action, _, _ := r.decisionState(t, id); action != 0 {
		t.Fatalf("row acted inside the backoff: action_recorded=%d", action)
	}
	r.q.tick(context.Background(), r.now.Add(2*time.Minute), false)
	checkCompletedAuthorNotice(t, r, id, job, pool, pane, reset)
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("row after retry: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
	r.q.tick(context.Background(), r.now.Add(3*time.Minute), false)
	if records := laneEventRecords(t, r.root); len(records) != 1 {
		t.Fatalf("retry wrote more than one lane record: %+v", records)
	}
}

// Acceptance 6 (hk 9860): a completed author's row with no owner sends no lane
// event, logs one WARN naming the job, and is retired.
func TestQuotaStopCompletedAuthorEmptyOwnerWarnsAndRetires_t9860(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, pool := "job-completed-no-owner", "workspace:pane-1", "claude"
	r.writeJob(t, job, pane, "", true)
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-completed-no-owner"
	r.insertDecision(t, id, job, pane, "", pool, reset, "handover", "reset_too_late", 0)

	r.q.tick(context.Background(), r.now, false)
	if records := laneEventRecords(t, r.root); len(records) != 0 {
		t.Fatalf("no-owner completed author sent lane records: %+v", records)
	}
	if len(r.relayed) != 0 {
		t.Fatalf("no-owner completed author relayed events: %+v", r.relayed)
	}
	if action, _, result := r.decisionState(t, id); action != 1 || result != "author_completed" {
		t.Fatalf("row without owner: action_recorded=%d result=%q, want 1 author_completed", action, result)
	}
	logs := r.logs.String()
	if got := strings.Count(logs, "level=WARN"); got != 1 {
		t.Fatalf("no-owner completed author logged %d WARN lines, want one: %s", got, logs)
	}
	if !strings.Contains(logs, job) {
		t.Fatalf("the WARN does not name the job: %s", logs)
	}
}

// Acceptance 7 (hk 9860): a live implementer's hand-over still writes job.lost
// and sends no blocked lane event.
func TestQuotaStopLiveImplementerHandoverStillAnnouncesNoBlockedEvent_t9860(t *testing.T) {
	r := newCompletedAuthorTestRig(t)
	job, pane, owner, pool := "job-live", "workspace:pane-1", "pane-owner", "claude"
	r.writeJob(t, job, pane, owner, false)
	// A watcher already holds the job, so AnnounceQuotaStop does not try to
	// start a real watcher process during this unit test.
	writeMode0600(t, filepath.Join(r.root, "jobs", job), "completion-sentinel.pid", "1")
	reset := r.now.Add(time.Hour).UTC().Format(time.RFC3339)
	id := "wake-live-handover"
	r.insertDecision(t, id, job, pane, owner, pool, reset, "handover", "reset_too_late", 0)

	r.q.tick(context.Background(), r.now, false)
	if !ledgerHasJobLost(t, r.root, job) {
		t.Fatal("a live implementer's hand-over wrote no job.lost")
	}
	if records := laneEventRecords(t, r.root); len(records) != 0 {
		t.Fatalf("a live implementer's hand-over sent a lane record: %+v", records)
	}
	if len(r.relayed) != 0 {
		t.Fatalf("a live implementer's hand-over relayed an event: %+v", r.relayed)
	}
	if action, _, _ := r.decisionState(t, id); action != 1 {
		t.Fatalf("live implementer's row action_recorded=%d, want 1", action)
	}
}
