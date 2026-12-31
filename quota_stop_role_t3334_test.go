package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// roleStopRig is an implementer job on a quota stop screen, with the
// quota-stop manager in SHADOW mode (--quota-stop-act off): hk 3334 has the
// manager act for these roles regardless.
type roleStopRig struct {
	*idleWakeTestRig
	q         *quotaStopManager
	logs      bytes.Buffer
	sends     int
	announce  []quotastop.Stop
	announced []string
	owner     []hubScannedRelayEvent
}

func newRoleStopRig(t *testing.T, role string, startedAgo time.Duration, task string) *roleStopRig {
	return newRoleStopRigScreen(t, role, startedAgo, task, "testdata/quota-stop/devin.txt", "")
}

// newRoleStopRigScreen is newRoleStopRig with the stop screen and the profile
// the job.spawned receipt names; an empty profile leaves the receipt without
// one, as an older spawn record does.
func newRoleStopRigScreen(t *testing.T, role string, startedAgo time.Duration, task, screenPath, profile string) *roleStopRig {
	t.Helper()
	rig := &roleStopRig{idleWakeTestRig: newIdleWakeTestRig(t, time.Second)}
	// Jobs older than the active window are not found, so the rig runs on the
	// real clock.
	rig.now = time.Now().UTC().Truncate(time.Second)
	root := rig.manager.inboxRoot
	events := filepath.Join(root, "jobs", "job-active", "events")
	if err := os.MkdirAll(events, 0700); err != nil {
		t.Fatal(err)
	}
	started := rig.now.Add(-startedAgo).UTC().Format(time.RFC3339)
	spawned := `{"kind":"job.spawned","type":"job.spawned","created_at":"` + started + `","pane_id":"workspace:pane-1","role":"` + role + `","task_id":"42"`
	if profile != "" {
		spawned += `,"profile":"` + profile + `"`
	}
	spawned += `}`
	for name, body := range map[string]string{
		"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":"` + started + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","task_id":"42","epoch":1}`,
		"00002-job.spawned.json": spawned} {
		if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	q, err := newQuotaStopManager(rig.store, root, false, slog.New(slog.NewTextHandler(&rig.logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	rig.q = q
	rig.manager.quota = q
	q.enqueue = func(e hubScannedRelayEvent) bool {
		rig.owner = append(rig.owner, e)
		return true
	}
	screen, err := os.ReadFile(screenPath)
	if err != nil {
		t.Fatal(err)
	}
	q.read = func(context.Context, string) (string, error) { return string(screen), nil }
	policy := "## Values\n- default_expected: 1d\n- urgent_priorities: [1, 2]\n- max_waits: 1\n- resume_text: \"continue\"\n"
	q.hk = quotaStopHKFixture(quotaPolicyAnswer(policy), task, nil)
	q.send = func(_ context.Context, pane, pool, text string) relayInjectResult {
		rig.sends++
		return relayInjectResult{Outcome: relayInjectDelivered, Evidence: "visible:nonce_echo", Proven: relayNoncesIn(text)}
	}
	q.announce = func(_ context.Context, job, pane, _ string, stop quotastop.Stop) error {
		rig.announce = append(rig.announce, stop)
		rig.announced = append(rig.announced, job+" "+pane)
		return nil
	}
	return rig
}

// run takes the pane through working -> idle on the stop screen and ticks past
// its reset.
func (rig *roleStopRig) run() {
	rig.observe("working", 1, rig.now)
	rig.observe("idle", 2, rig.now.Add(time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(3*time.Second))
	rig.route(0, "owner")
	rig.manager.Tick(context.Background(), rig.now.Add(4*time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(5*time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(3*time.Minute))
}

func (rig *roleStopRig) decision(t *testing.T) (decision, reason string) {
	t.Helper()
	if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE decision<>'' ORDER BY created LIMIT 1`).Scan(&decision, &reason); err != nil {
		t.Fatal(err)
	}
	return
}

const roleStopTask = `{"tasks":[{"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}]}`

// (b) hk 3334: an implementer whose reset is inside its expected time
// waits, is resumed once at the reset, and the job is not lost, with
// --quota-stop-act off.
func TestQuotaStopWorkerWithinExpectedWaitsAndResumesOnce(t *testing.T) {
	for _, role := range []string{"implementer"} {
		t.Run(role, func(t *testing.T) {
			rig := newRoleStopRig(t, role, time.Hour, roleStopTask)
			rig.run()
			if d, reason := rig.decision(t); d != "wait" || reason != "reset_within_expected" {
				t.Fatalf("decision=%s reason=%s", d, reason)
			}
			if rig.sends != 1 || len(rig.announce) != 0 {
				t.Fatalf("sends=%d announced=%d, want one resume and no hand-over (the job is not lost)", rig.sends, len(rig.announce))
			}
			rig.manager.Tick(context.Background(), rig.now.Add(10*time.Minute))
			if rig.sends != 1 {
				t.Fatalf("resumed more than once: %d", rig.sends)
			}
			var info int
			for _, e := range rig.owner {
				if e.OwnerLane == "owner" && e.NotifyType == "info" && strings.Contains(e.Text, "resumed job-active") {
					info++
				}
			}
			if info != 1 {
				t.Fatalf("owner info events=%d, want one: %+v", info, rig.owner)
			}
		})
	}
}

// (c) A worker whose reset is beyond its expected time, or is urgent, is
// handed over (a task with no expected time is judged on the policy's default,
// hk 5349): job.lost is announced for the hub to
// replace it. The same job is not resumed.
func TestQuotaStopWorkerBeyondExpectedIsHandedOver(t *testing.T) {
	for name, tc := range map[string]struct {
		startedAgo time.Duration
		task       string
		reason     string
	}{
		"reset after start plus expected": {5 * time.Hour, roleStopTask, "reset_too_late"},
		"priority 1":                      {time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`, "urgent"},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", tc.startedAgo, tc.task)
			rig.run()
			if d, reason := rig.decision(t); d != "handover" || reason != tc.reason {
				t.Fatalf("decision=%s reason=%s, want handover %s", d, reason, tc.reason)
			}
			if rig.sends != 0 || len(rig.announce) != 1 || rig.announced[0] != "job-active workspace:pane-1" || rig.announce[0].Pool != "devin-free" {
				t.Fatalf("sends=%d announced=%v %+v", rig.sends, rig.announced, rig.announce)
			}
			rig.manager.Tick(context.Background(), rig.now.Add(10*time.Minute))
			if len(rig.announce) != 1 {
				t.Fatalf("hand-over announced again: %d", len(rig.announce))
			}
		})
	}
}

// Consults stay observe-only in shadow mode: no input, no hand-over. The claim
// says worker for every spawned job; the spawn receipt's role decides. A
// reviewer is acted on since hk 5355 (quota_stop_reviewer_t5355_test.go).
func TestQuotaStopOtherRolesStayShadow(t *testing.T) {
	for _, role := range []string{"consult"} {
		t.Run("role="+role, func(t *testing.T) {
			rig := newRoleStopRig(t, role, 5*time.Hour, roleStopTask)
			rig.run()
			if rig.sends != 0 || len(rig.announce) != 0 {
				t.Fatalf("shadow mode acted for role %q: sends=%d announced=%d", role, rig.sends, len(rig.announce))
			}
		})
	}
}

// A screen the manager could not read is no proof of a stop: a worker is
// never handed over on it, even though the manager acts for workers.
func TestQuotaStopWorkerReadFailureIsNotHandedOver(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.read = func(context.Context, string) (string, error) { return "", os.ErrNotExist }
	rig.run()
	if len(rig.announce) != 0 || rig.sends != 0 {
		t.Fatalf("acted without a quota screen: sends=%d announced=%d", rig.sends, len(rig.announce))
	}
}

// A replacement implementer inherits its parent's task: the task is bound to the parent's job,
// so the manager finds it through the claim's task_inherited_from and decides
// on its expected time, not task_unavailable (review finding).
func TestQuotaStopImplementerFindsItsInheritedTask(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":3,"expected":"4h","refs":{"job_id":"builder-job"}}]}`)
	events := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events")
	started := rig.now.Add(-time.Hour).UTC().Format(time.RFC3339)
	claim := `{"kind":"job.claimed","type":"job.claimed","created_at":"` + started + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","task_inherited_from":"builder-job","epoch":1}`
	if err := os.WriteFile(filepath.Join(events, "00001-job.claimed.json"), []byte(claim), 0600); err != nil {
		t.Fatal(err)
	}
	rig.run()
	if d, reason := rig.decision(t); d != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%s reason=%s, want wait reset_within_expected", d, reason)
	}
	if rig.sends != 1 || len(rig.announce) != 0 {
		t.Fatalf("sends=%d announced=%d", rig.sends, len(rig.announce))
	}
}

func TestQuotaStopManagerAnnouncesWeeklyDevinWindow(t *testing.T) {
	screen := filepath.Join(t.TempDir(), "devin-weekly.txt")
	if err := os.WriteFile(screen, []byte("Quota exhausted — Your weekly usage quota has been exhausted\n"), 0600); err != nil {
		t.Fatal(err)
	}
	rig := newRoleStopRigScreen(t, "reviewer", time.Minute, roleStopTask, screen, "devin-swe21")
	rig.run()
	if len(rig.announce) != 1 || rig.announce[0].Pool != "devin" || rig.announce[0].Window != "7d" {
		t.Fatalf("announcements = %+v, want one devin weekly stop", rig.announce)
	}
}

func TestQuotaStopAfterResume(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Minute, roleStopTask)
	events := filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events")
	const resume = "00004-job.reprompted.json"
	writeRigEvent(t, events, "00003-job.lost.json", `{"kind":"job.lost","payload":{"reason":"quota_stop","pane_id":"workspace:pane-1"}}`)
	writeRigEvent(t, events, resume, `{"kind":"job.reprompted","payload":{"reason":"quota_stop_resumed","pane_id":"workspace:pane-1"}}`)
	rig.q.read = func(context.Context, string) (string, error) {
		return "Reached free model rate limit · reset in 5 hours", nil
	}
	announce := rig.q.announce
	rig.q.announce = func(ctx context.Context, job, pane, attempt string, stop quotastop.Stop) error {
		if attempt != resume {
			t.Errorf("announcement attempt = %q, want %q", attempt, resume)
		}
		return announce(ctx, job, pane, attempt, stop)
	}
	for i, status := range []string{"working", "idle"} {
		state := quotaPassObservation("workspace:pane-1", status, int64(i+3))
		if err := rig.manager.ObserveSnapshot(t.Context(), []HerdrAgentState{state}, rig.now.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	rig.manager.Tick(t.Context(), rig.now.Add(3*time.Second))
	rig.route(0, "owner")
	rig.manager.Tick(t.Context(), rig.now.Add(4*time.Second))
	rig.manager.Tick(t.Context(), rig.now.Add(5*time.Second))
	var rows int
	const decisions = `SELECT count(*) FROM quota_stop_decisions
		WHERE event_id=? AND decision='handover' AND reason='reset_too_late' AND attempt=?`
	if err := rig.store.db.QueryRow(decisions, rig.requests[0].EventID, resume).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("handover rows = %d, err = %v, logs = %s", rows, err, rig.logs.String())
	}
	if len(rig.announce) != 1 || rig.announce[0].PaneSeq != 4 || rig.announce[0].Pool != "devin-free" || rig.announced[0] != "job-active workspace:pane-1" {
		t.Fatalf("announcements = %v %+v", rig.announced, rig.announce)
	}
}

func TestQuotaStopSkippedOncePerWake(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	var logs strings.Builder
	q.logger = slog.New(slog.NewTextHandler(&logs, nil))
	quotaPassJob(t, q, quotaPassPane1, "job-ended")
	events := filepath.Join(q.root, "jobs", "job-ended", "events")
	writeRigEvent(t, events, "00003-job.lost.json", `{"kind":"job.lost","reason":"other"}`)
	for _, pane := range []string{quotaPassPane1, quotaPassPane2} {
		quotaPassAssign(t, rig, quotaPassCandidate(t, rig, pane, 2, rig.now, true))
	}
	at := rig.now.Add(3 * time.Second)
	rig.manager.Tick(t.Context(), at)
	rig.manager.Tick(t.Context(), at.Add(quotaNoJobRetry))
	got := logs.String()
	if strings.Count(got, "quota-stop observation skipped") != 1 || strings.Contains(got, quotaPassPane2) {
		t.Fatalf("skip log over two passes = %q", got)
	}
	if !strings.Contains(got, "level=INFO") || !strings.Contains(got, "pane="+quotaPassPane1) || !strings.Contains(got, "job=job-ended") || !strings.Contains(got, "reason=no_active_job") {
		t.Fatalf("skip log over two passes = %q", got)
	}
}
