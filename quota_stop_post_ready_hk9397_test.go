package panewire

import (
	"context"
	"errors"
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
	return postReadyTaskJSONParts(state, "", priority, `"job_id":"job-post-ready","pr":"https://github.com/mgh3326/panewire/pull/1110"`)
}

func postReadyTaskJSONParts(state, category string, priority int, refs string) string {
	categoryPart := ""
	if category != "" {
		categoryPart = fmt.Sprintf(`"category":%q,`, category)
	}
	return fmt.Sprintf(`{"id":42,"state":%q,%s"priority":%d,"expected":"4h","refs":{%s}}`, state, categoryPart, priority, refs)
}

func newPostReadyQuotaRig(t *testing.T, completed bool, taskJSON, screen string) *postReadyQuotaRig {
	return newPostReadyQuotaRigEvents(t, completed, taskJSON, screen, "42", false)
}

func newPostReadyQuotaRigEvents(t *testing.T, completed bool, taskJSON, screen, eventTaskID string, revive bool) *postReadyQuotaRig {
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
	taskPart := ""
	if eventTaskID != "" {
		taskPart = `,"task_id":"` + eventTaskID + `"`
	}
	files := map[string]string{
		"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":"` + claimAt.Format(time.RFC3339) + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer"` + taskPart + `,"epoch":1}`,
		"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":"` + spawnedAt.Format(time.RFC3339) + `","pane_id":"workspace:pane-1","role":"implementer"` + taskPart + `}`,
	}
	if completed {
		files["00003-job.completed.json"] = `{"kind":"job.completed","type":"job.completed","created_at":"` + completedAt.Format(time.RFC3339) + `","pane_id":"workspace:pane-1"}`
	}
	if revive {
		at := rig.now.Add(-30 * time.Minute).UTC().Format(time.RFC3339)
		files["00004-job.reprompted.json"] = `{"kind":"job.reprompted","type":"job.reprompted","created_at":"` + at + `","reason":"completed_pane_busy","pane_id":"workspace:pane-1"}`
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

// A completed-pane revive (job.reprompted reason completed_pane_busy) restores
// the job to the active set; a still-reviewing author's stop must remain the
// owner-lane notice, never a wait or replacement.
func TestQuotaStopPostReadyRevivedAuthorOnlyNotices_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRigEvents(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen, "42", true)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rows := rig.decisionRows(t); rows != 1 {
		t.Fatalf("quota decisions = %d, want 1", rows)
	}
	blocked := rig.blockedEvents()
	if len(blocked) != 1 || !strings.Contains(blocked[0].Text, "policy=hand over") {
		t.Fatalf("blocked events = %+v, want one hand-over notice", blocked)
	}
	if rig.sends != 0 || len(rig.announce) != 0 {
		t.Fatalf("revived post-READY author acted: sends=%d announced=%v", rig.sends, rig.announce)
	}
}

// A reviewing-task lookup that outlives the two-second scan budget still gets a
// fresh reservation budget and reads the pane.
func TestQuotaStopPostReadySlowTaskLookupStillReserves_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	original := rig.q.hk.task
	rig.q.hk.task = func(ctx context.Context, id string) ([]byte, error) {
		time.Sleep(2100 * time.Millisecond)
		return original(ctx, id)
	}
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rows := rig.decisionRows(t); rows != 1 {
		t.Fatalf("quota decisions after slow task lookup = %d, want 1", rows)
	}
	blocked := rig.blockedEvents()
	if len(blocked) != 1 || rig.reads != 1 {
		t.Fatalf("blocked events=%d screen reads=%d, want one each", len(blocked), rig.reads)
	}
}

// A transient screen-read failure on a completed reviewing job is retryable on
// every wake path; it never records a spurious hand-over or consumes the wake.
func TestQuotaStopPostReadyScreenReadFailureRetries_hk9397(t *testing.T) {
	for _, mode := range []string{"suppressed", "assigned"} {
		t.Run(mode, func(t *testing.T) {
			rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
			calls := 0
			rig.q.read = func(context.Context, string) (string, error) {
				calls++
				if calls == 1 {
					return "", errors.New("screen unavailable")
				}
				return postReadyClaudeLimitScreen, nil
			}
			request := rig.settle("done")
			at := rig.now.Add(time.Second)
			if mode == "suppressed" {
				rig.routeSuppressed(request, at)
			} else {
				rig.routeAssigned(request, at)
			}
			if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
				t.Fatalf("first failed observation reads=%d decisions=%d blocked=%d, want 1, 0 and 0", calls, rig.decisionRows(t), len(rig.blockedEvents()))
			}
			// The retry has its own backoff and does not run before its due time.
			rig.manager.Tick(context.Background(), rig.now.Add(time.Minute+2*time.Second))
			if calls != 2 {
				t.Fatalf("screen reads = %d, want 2 (one failed, one retry)", calls)
			}
			if rows := rig.decisionRows(t); rows != 1 {
				t.Fatalf("quota decisions = %d, want 1", rows)
			}
			if blocked := rig.blockedEvents(); len(blocked) != 1 {
				t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
			}
			if len(rig.announce) != 0 || rig.sends != 0 {
				t.Fatalf("read failure handed over or resumed: sends=%d announced=%v", rig.sends, rig.announce)
			}
		})
	}

	t.Run("blocked", func(t *testing.T) {
		rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
		calls := 0
		rig.q.read = func(context.Context, string) (string, error) {
			calls++
			if calls == 1 {
				return "", errors.New("screen unavailable")
			}
			return postReadyClaudeLimitScreen, nil
		}
		rig.observe("working", 1, rig.now.Add(-time.Second))
		rig.observe("blocked", 12, rig.now)
		rig.manager.Tick(context.Background(), rig.now.Add(2*time.Second))
		if calls != 1 || rig.decisionRows(t) != 0 {
			t.Fatalf("first blocked tick reads=%d decisions=%d, want 1 and 0", calls, rig.decisionRows(t))
		}
		var dueAt int64
		if err := rig.store.db.QueryRow(`SELECT due_at FROM quota_observations WHERE event_id LIKE 'quota-blocked:%'`).Scan(&dueAt); err != nil {
			t.Fatal(err)
		}
		if dueAt <= rig.now.Add(2*time.Second).UnixMilli() {
			t.Fatalf("failed blocked wake due_at=%d, want a bounded future retry after %d", dueAt, rig.now.Add(2*time.Second).UnixMilli())
		}
		rig.manager.Tick(context.Background(), rig.now.Add(3*time.Second))
		if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
			t.Fatalf("failed blocked wake retried before its due time: reads=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
		}
		rig.manager.Tick(context.Background(), rig.now.Add(time.Minute+3*time.Second))
		if calls != 2 {
			t.Fatalf("screen reads = %d, want 2", calls)
		}
		if rows := rig.decisionRows(t); rows != 1 {
			t.Fatalf("quota decisions = %d, want 1", rows)
		}
		if blocked := rig.blockedEvents(); len(blocked) != 1 {
			t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
		}
	})
}

// A reviewing task in hk's canceled category is already ended and keeps the
// completed-job exemption.
func TestQuotaStopPostReadyCanceledReviewingTaskYieldsNothing_hk9397(t *testing.T) {
	task := postReadyTaskJSONParts("reviewing", "canceled", 2, `"job_id":"job-post-ready","pr":"https://github.com/mgh3326/panewire/pull/1110"`)
	rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if rig.reads != 0 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("canceled task was examined: reads=%d decisions=%d blocked=%d", rig.reads, rig.decisionRows(t), len(rig.blockedEvents()))
	}
}

// A numeric refs.pr is named in the notice, not pr=unknown.
func TestQuotaStopPostReadyNumericPRRef_hk9397(t *testing.T) {
	task := postReadyTaskJSONParts("reviewing", "", 2, `"job_id":"job-post-ready","pr":7`)
	rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	if !strings.Contains(blocked[0].Text, "pr=7") || strings.Contains(blocked[0].Text, "pr=unknown") {
		t.Fatalf("blocked event text %q does not name pr=7", blocked[0].Text)
	}
}

// A transient hk task lookup failure keeps the wake retryable for completed
// and revived authors; it never falls through to live-job wait/handover.
func TestQuotaStopPostReadyTransientTaskLookupRetries_hk9397(t *testing.T) {
	for _, tc := range []struct {
		name   string
		revive bool
	}{
		{name: "completed"},
		{name: "revived", revive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPostReadyQuotaRigEvents(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen, "42", tc.revive)
			original := rig.q.hk.task
			calls := 0
			rig.q.hk.task = func(ctx context.Context, id string) ([]byte, error) {
				calls++
				if calls == 1 {
					return nil, errors.New("temporary hk task failure")
				}
				return original(ctx, id)
			}
			request := rig.settle("done")
			observeAt := rig.now
			rig.manager.ApplyRoute(context.Background(), hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane, Eligible: false, Reason: idleWakeReasonAmbiguous})
			if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 || len(rig.announce) != 0 || rig.sends != 0 {
				t.Fatalf("first transient lookup consumed wake: calls=%d decisions=%d blocked=%d sends=%d announced=%v", calls, rig.decisionRows(t), len(rig.blockedEvents()), rig.sends, rig.announce)
			}
			rig.manager.Tick(context.Background(), observeAt.Add(2*time.Second))
			if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
				t.Fatalf("failed observation retried before its backoff due: calls=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
			}
			rig.manager.Tick(context.Background(), observeAt.Add(time.Minute+2*time.Second))
			if calls != 2 || rig.decisionRows(t) != 1 || len(rig.blockedEvents()) != 1 || len(rig.announce) != 0 || rig.sends != 0 {
				t.Fatalf("retry did not deliver one notice: calls=%d decisions=%d blocked=%d sends=%d announced=%v", calls, rig.decisionRows(t), len(rig.blockedEvents()), rig.sends, rig.announce)
			}
		})
	}
}

// An assigned wake kept pending after a read error skips the quota read once
// its pane has moved to a new episode, while still delivering its idle-wake
// event.
func TestQuotaStopPostReadyAssignedRetrySkipsStalePane_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	rig.q.read = func(context.Context, string) (string, error) {
		rig.reads++
		if rig.reads == 1 {
			return "", errors.New("screen unavailable")
		}
		return postReadyClaudeLimitScreen, nil
	}
	request := rig.settle("done")
	rig.manager.ApplyRoute(context.Background(), hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane, Eligible: true, Lane: "owner", Text: idleWakeRouteText(request, idleWakeOwnerResolution{Lane: "owner"})})
	if rig.reads != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("first failed assignment reads=%d decisions=%d blocked=%d, want 1, 0 and 0", rig.reads, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	rig.observe("working", 13, rig.now.Add(time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(2*time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(time.Minute+2*time.Second))
	if rig.reads != 1 {
		t.Fatalf("stale assigned wake was read again: reads=%d", rig.reads)
	}
	if rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("stale assigned wake acted: decisions=%d blocked=%d", rig.decisionRows(t), len(rig.blockedEvents()))
	}
	if len(rig.emitted) != 1 || rig.emitted[0].NotifyType != "idle-wake" || rig.emitted[0].EventID != request.EventID {
		t.Fatalf("assigned idle-wake event was not preserved: %+v", rig.emitted)
	}
}

// A completed job whose events omit task_id still finds its unique reviewing
// task through the paginated lookup and names that task in the notice.
func TestQuotaStopPostReadyListLookupCarriesTaskID_hk9397(t *testing.T) {
	task := postReadyTaskJSONParts("reviewing", "", 2, `"job_id":"job-post-ready","pr":"https://github.com/mgh3326/panewire/pull/1110"`)
	rig := newPostReadyQuotaRigEvents(t, true, task, postReadyClaudeLimitScreen, "", false)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	if !strings.Contains(blocked[0].Text, "task=42") || strings.Contains(blocked[0].Text, "task=unknown") {
		t.Fatalf("blocked event text %q does not name task=42", blocked[0].Text)
	}
}

// The same stop observed through a second wake id (done then blocked) produces
// one blocked notice, not two.
func TestQuotaStopPostReadyDistinctWakeIDsDeduplicateOneStop_hk9397(t *testing.T) {
	anchor := time.Now().AddDate(0, 0, 2)
	screen := "  ⚠ Usage limit reached · limit resets " + anchor.In(time.Local).Format("Jan 2, 3:04pm") + " · clau.de/wrap-up\n" +
		"────────────────────────────────────────\n" +
		"❯ \n" +
		"────────────────────────────────────────\n"
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), screen)
	request := rig.settle("done")
	observeAt := rig.now
	rig.routeSuppressed(request, observeAt.Add(time.Second))
	first := rig.blockedEvents()
	if len(first) != 1 || rig.decisionRows(t) != 1 {
		t.Fatalf("first stop blocked=%d decisions=%d, want 1 and 1", len(first), rig.decisionRows(t))
	}
	blockedAt := observeAt.Add(2 * time.Second)
	rig.observe("blocked", 12, blockedAt)
	rig.manager.Tick(context.Background(), blockedAt.Add(2*time.Second))
	if rows := rig.decisionRows(t); rows != 1 {
		t.Fatalf("quota decisions after blocked wake = %d, want 1", rows)
	}
	again := rig.blockedEvents()
	if len(again) != 1 || again[0].EventID != first[0].EventID {
		t.Fatalf("blocked events after blocked wake = %+v, want one with id %q", again, first[0].EventID)
	}
}
