package panewire

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// The verbatim Claude usage-limit lines from the post-READY author pane that
// stopped on its 5-hour limit while handling mergewake findings (hk 9397).
const postReadyClaudeLimitScreen = "You've hit your 5-hour limit · resets 7am (Asia/Seoul)\n" +
	"\n" +
	"● Usage limit reached · set to continue automatically at 7am\n" +
	"✻ Crunched for 1m 30s · done 6:26 PM\n" +
	"  ⚠ Usage limit reached · limit resets 7am · clau.de/wrap-up\n" +
	"    Continuing automatically at 7am · Esc to cancel · /usage-credits to continue now\n" +
	"────────────────────────────────────────\n" +
	"❯ \n" +
	"────────────────────────────────────────\n"

const postReadyRunningLimitScreen = "  ⚠ Usage limit reached · limit resets in 10 minutes\n" +
	"────────────────────────────────────────\n" +
	"❯ \n" +
	"────────────────────────────────────────\n"

type postReadyQuotaRig struct {
	*idleWakeTestRig
	q         *quotaStopManager
	reads     int
	notes     int
	sends     int
	showCalls int
	owner     []hubScannedRelayEvent
	announce  []string
}

func postReadyTaskJSON(state string, priority int) string {
	return fmt.Sprintf(`{"id":42,"state":%q,"priority":%d,"expected":"4h","refs":{"job_id":"job-post-ready","pr":"https://github.com/mgh3326/panewire/pull/1110"}}`, state, priority)
}

func newPostReadyQuotaRig(t *testing.T, completed bool, taskJSON, screen string) *postReadyQuotaRig {
	t.Helper()
	rig := &postReadyQuotaRig{idleWakeTestRig: newIdleWakeTestRig(t, time.Second)}
	rig.now = time.Now().UTC().Truncate(time.Second)
	root := rig.manager.inboxRoot
	events := filepath.Join(root, "jobs", "job-post-ready", "events")
	if err := os.MkdirAll(events, 0700); err != nil {
		t.Fatal(err)
	}
	claimAt := rig.now.Add(-time.Hour)
	spawnedAt := claimAt.Add(time.Minute)
	completedAt := spawnedAt.Add(time.Minute)
	files := map[string]string{
		"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":"` + claimAt.Format(time.RFC3339) + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","task_id":"42","epoch":1}`,
		"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":"` + spawnedAt.Format(time.RFC3339) + `","pane_id":"workspace:pane-1","role":"implementer","task_id":"42"}`,
	}
	if completed {
		files["00003-job.completed.json"] = `{"kind":"job.completed","type":"job.completed","created_at":"` + completedAt.Format(time.RFC3339) + `","pane_id":"workspace:pane-1"}`
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	q, err := newQuotaStopManager(rig.store, root, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	rig.q = q
	rig.manager.quota = q
	q.enqueue = func(event hubScannedRelayEvent) bool {
		rig.owner = append(rig.owner, event)
		return true
	}
	q.read = func(context.Context, string) (string, error) {
		rig.reads++
		return screen, nil
	}
	q.show = func(_ context.Context, _, value string, _ time.Duration) error {
		if value != "" {
			rig.showCalls++
		}
		return nil
	}
	policy := `## Values
- default_expected: 1d
- urgent_priorities: [1, 2]
- max_waits: 1
- max_wait: 1h
- resume_text: "continue"
`
	q.hk = quotaStopHKFixture(quotaPolicyAnswer(policy), `{"tasks":[`+taskJSON+`]}`, &rig.notes)
	q.send = func(context.Context, string, string, string) relayInjectResult {
		rig.sends++
		return relayInjectResult{Outcome: relayInjectDelivered, Evidence: "visible:nonce_echo", Proven: relayNoncesIn("continue")}
	}
	q.announce = func(_ context.Context, job, pane, _ string, _ quotastop.Stop) error {
		rig.announce = append(rig.announce, job+" "+pane)
		return nil
	}
	return rig
}

func (rig *postReadyQuotaRig) settle(status string) idleWakeRouteRequest {
	rig.t.Helper()
	rig.observe("working", 1, rig.now)
	transition := rig.now.Add(time.Second)
	rig.observe(status, 11, transition)
	tickAt := transition.Add(2 * time.Second)
	rig.now = tickAt
	rig.manager.Tick(context.Background(), tickAt)
	if len(rig.requests) != 1 {
		rig.t.Fatalf("settled route requests = %d, want 1", len(rig.requests))
	}
	return rig.requests[0]
}

func (rig *postReadyQuotaRig) routeSuppressed(request idleWakeRouteRequest, at time.Time) {
	rig.t.Helper()
	rig.manager.ApplyRoute(context.Background(), hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane, Eligible: false, Reason: idleWakeReasonAmbiguous})
	rig.manager.Tick(context.Background(), at)
}

func (rig *postReadyQuotaRig) routeAssigned(request idleWakeRouteRequest, at time.Time) {
	rig.t.Helper()
	rig.manager.ApplyRoute(context.Background(), hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane, Eligible: true, Lane: "owner", Text: idleWakeRouteText(request, idleWakeOwnerResolution{Lane: "owner"})})
	rig.manager.Tick(context.Background(), at)
}

func (rig *postReadyQuotaRig) decisionRows(t *testing.T) int {
	t.Helper()
	var rows int
	if err := rig.store.db.QueryRow(`SELECT count(*) FROM quota_stop_decisions WHERE decision<>''`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func (rig *postReadyQuotaRig) blockedEvents() []hubScannedRelayEvent {
	var blocked []hubScannedRelayEvent
	for _, event := range rig.owner {
		if event.NotifyType == "blocked" {
			blocked = append(blocked, event)
		}
	}
	return blocked
}

func postReadyNextSevenAM(now time.Time) string {
	localNow := now.In(time.Local)
	reset := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 7, 0, 0, 0, time.Local)
	if reset.Before(now) {
		reset = reset.AddDate(0, 0, 1)
	}
	return reset.UTC().Format(time.RFC3339)
}

// (a) A completed author job whose task is still reviewing and whose done pane
// shows Claude's limit lines gets one quota decision and one blocked lane event
// to the owner lane, naming job, pane, task, PR, reset and policy row. Neither
// a resume nor a successor is started, and a repeated observation adds nothing.
func TestQuotaStopPostReadyReviewingTaskEmitsOneBlockedNotice_hk9397(t *testing.T) {
	for _, mode := range []string{"suppressed", "assigned"} {
		t.Run(mode, func(t *testing.T) {
			rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
			request := rig.settle("done")
			observeAt := rig.now
			if mode == "suppressed" {
				rig.routeSuppressed(request, observeAt.Add(time.Second))
			} else {
				rig.routeAssigned(request, observeAt.Add(time.Second))
			}
			rig.observe("done", 11, observeAt.Add(500*time.Millisecond))
			rig.manager.Tick(context.Background(), observeAt.Add(2*time.Second))

			if rows := rig.decisionRows(t); rows != 1 {
				t.Fatalf("quota decisions = %d, want 1; blocked events=%d", rows, len(rig.blockedEvents()))
			}
			blocked := rig.blockedEvents()
			if len(blocked) != 1 {
				t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
			}
			event := blocked[0]
			if event.OwnerLane != "owner" || event.EventID == "" {
				t.Fatalf("blocked event owner=%q id=%q, want owner and a stable id", event.OwnerLane, event.EventID)
			}
			for _, want := range []string{
				"job=job-post-ready",
				"pane=workspace:pane-1",
				"task=42",
				"pr=https://github.com/mgh3326/panewire/pull/1110",
				"reset=" + postReadyNextSevenAM(observeAt),
				"policy=hand over",
			} {
				if !strings.Contains(event.Text, want) {
					t.Fatalf("blocked event text %q does not name %q", event.Text, want)
				}
			}
			if rig.sends != 0 || len(rig.announce) != 0 {
				t.Fatalf("post-READY stop resumed or handed over: sends=%d announced=%v", rig.sends, rig.announce)
			}

			// Repeating the same observation, route and tick sends nothing more and
			// keeps the same event id.
			if mode == "suppressed" {
				rig.routeSuppressed(request, observeAt.Add(3*time.Second))
			} else {
				rig.routeAssigned(request, observeAt.Add(3*time.Second))
			}
			rig.observe("done", 11, observeAt.Add(3500*time.Millisecond))
			rig.manager.Tick(context.Background(), observeAt.Add(4*time.Second))
			if rows := rig.decisionRows(t); rows != 1 {
				t.Fatalf("quota decisions after repeat = %d, want 1", rows)
			}
			again := rig.blockedEvents()
			if len(again) != 1 || again[0].EventID != event.EventID {
				t.Fatalf("blocked events after repeat = %+v, want one with id %q", again, event.EventID)
			}
		})
	}
}

// (b) The same screen with the task in merged keeps the completed job exempt:
// no quota decision and no blocked event.
func TestQuotaStopPostReadyMergedTaskYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("merged", 2), postReadyClaudeLimitScreen)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rows := rig.decisionRows(t); rows != 0 {
		t.Fatalf("quota decisions = %d, want 0", rows)
	}
	if blocked := rig.blockedEvents(); len(blocked) != 0 {
		t.Fatalf("blocked events = %d, want 0: %+v", len(blocked), blocked)
	}
}

// (c) A running job's limit stop keeps today's policy decision and action; it
// is not turned into a post-READY notice.
func TestQuotaStopPostReadyRunningJobKeepsDecision_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, false, postReadyTaskJSON("developing", 3), postReadyRunningLimitScreen)
	request := rig.settle("idle")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	var decision, reason string
	if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE decision<>'' ORDER BY created LIMIT 1`).Scan(&decision, &reason); err != nil {
		t.Fatal(err)
	}
	if decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("running job decision=%s reason=%s, want wait reset_within_expected", decision, reason)
	}
	if blocked := rig.blockedEvents(); len(blocked) != 0 {
		t.Fatalf("running job emitted blocked events: %+v", blocked)
	}
	if len(rig.announce) != 0 {
		t.Fatalf("running job was handed over: %v", rig.announce)
	}
}

// (d) A done pane that shows no limit text yields no decision and no event.
func TestQuotaStopPostReadyDonePaneWithoutLimitTextYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), "❯ \n")
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rig.reads != 1 {
		t.Fatalf("screen reads = %d, want 1 (the completed reviewing-task pane was not examined)", rig.reads)
	}
	if rows := rig.decisionRows(t); rows != 0 {
		t.Fatalf("quota decisions = %d, want 0", rows)
	}
	if blocked := rig.blockedEvents(); len(blocked) != 0 {
		t.Fatalf("blocked events = %d, want 0: %+v", len(blocked), blocked)
	}
}

// A stop whose policy row is wait is still only a notice: the owner lane gets
// the row in the blocked event, and the manager neither resumes the pane nor
// advertises a wait token for it.
func TestQuotaStopPostReadyWaitPolicyStillOnlyNotices_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 3), postReadyRunningLimitScreen)
	request := rig.settle("done")
	observeAt := rig.now
	rig.routeSuppressed(request, observeAt.Add(time.Second))
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	wantReset := observeAt.Add(10 * time.Minute).UTC().Format(time.RFC3339)
	for _, want := range []string{"policy=wait", "reset=" + wantReset} {
		if !strings.Contains(blocked[0].Text, want) {
			t.Fatalf("blocked event text %q does not name %q", blocked[0].Text, want)
		}
	}
	var decision, reason string
	if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE decision<>''`).Scan(&decision, &reason); err != nil || decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("decision=%q reason=%q err=%v, want wait reset_within_expected", decision, reason, err)
	}
	if rig.sends != 0 || len(rig.announce) != 0 || rig.showCalls != 0 {
		t.Fatalf("post-READY wait notice acted: sends=%d announced=%v tokenReports=%d", rig.sends, rig.announce, rig.showCalls)
	}
}
