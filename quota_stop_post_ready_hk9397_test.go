package panewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	logs      bytes.Buffer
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
	logger := slog.New(slog.NewTextHandler(&rig.logs, nil))
	q, err := newQuotaStopManager(rig.store, root, false, logger)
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

func (rig *postReadyQuotaRig) candidate(request idleWakeRouteRequest) idleWakeCandidate {
	changed, err := time.Parse(time.RFC3339Nano, request.ChangedAt)
	if err != nil {
		rig.t.Fatal(err)
	}
	return idleWakeCandidate{EventID: request.EventID, PaneID: request.Pane, WorkspaceID: request.WorkspaceID, Label: request.Label, Status: request.State, StateChangeSeq: request.StateChangeSeq, ChangedAt: changed}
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
// shows Claude's limit lines gets one blocked lane event to the owner lane,
// naming job, pane, task, PR, reset and policy row. Neither a resume nor a
// successor is started, and repeating the same observation adds nothing.
func TestQuotaStopPostReadyAuthorNotice_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	request := rig.settle("done")
	c := rig.candidate(request)
	now := rig.now
	if noJob := rig.q.observeBounded(context.Background(), c, now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true (main's no-job return)", noJob)
	}
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	event := blocked[0]
	if event.OwnerLane != "owner" || event.EventID != "quota-stop-blocked:"+c.EventID {
		t.Fatalf("blocked event owner=%q id=%q, want owner and stable id", event.OwnerLane, event.EventID)
	}
	for _, want := range []string{
		"job=job-post-ready",
		"pane=workspace:pane-1",
		"task=42",
		"pr=https://github.com/mgh3326/panewire/pull/1110",
		"reset=" + postReadyNextSevenAM(now),
	} {
		if !strings.Contains(event.Text, want) {
			t.Fatalf("blocked event text %q does not name %q", event.Text, want)
		}
	}
	if !strings.Contains(event.Text, "policy=hand over") && !strings.Contains(event.Text, "policy=wait") {
		t.Fatalf("blocked event text %q does not name a policy row", event.Text)
	}
	if rows := rig.decisionRows(t); rows != 0 {
		t.Fatalf("best-effort notice wrote quota decisions = %d, want 0", rows)
	}
	if rig.sends != 0 || len(rig.announce) != 0 || rig.showCalls != 0 {
		t.Fatalf("post-READY notice acted: sends=%d announced=%v tokens=%d", rig.sends, rig.announce, rig.showCalls)
	}

	// Repeating the same observation keeps one event and the same event id.
	if noJob := rig.q.observeBounded(context.Background(), c, now); !noJob {
		t.Fatalf("second observe returned noJob=%v, want true", noJob)
	}
	again := rig.blockedEvents()
	if len(again) != 1 || again[0].EventID != event.EventID {
		t.Fatalf("blocked events after repeat = %+v, want one with id %q", again, event.EventID)
	}
}

// (b) The same screen with the task state merged yields no event.
func TestQuotaStopPostReadyAuthorMergedTaskYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("merged", 2), postReadyClaudeLimitScreen)
	request := rig.settle("done")
	if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true", noJob)
	}
	if len(rig.blockedEvents()) != 0 || rig.reads != 0 {
		t.Fatalf("merged task produced notice: events=%d reads=%d", len(rig.blockedEvents()), rig.reads)
	}
}

// (c) A running job's limit stop keeps today's decision and action; it never
// becomes a post-READY notice.
func TestQuotaStopPostReadyAuthorRunningJobKeepsDecision_hk9397(t *testing.T) {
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
	if len(rig.blockedEvents()) != 0 {
		t.Fatalf("running job emitted blocked events: %+v", rig.blockedEvents())
	}
	if len(rig.announce) != 0 {
		t.Fatalf("running job was handed over: %v", rig.announce)
	}
}

// (d) A done pane with no limit text yields no event.
func TestQuotaStopPostReadyAuthorDoneWithoutLimitYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), "❯ \n")
	request := rig.settle("done")
	if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true", noJob)
	}
	if len(rig.blockedEvents()) != 0 {
		t.Fatalf("done pane without limit emitted events: %+v", rig.blockedEvents())
	}
}

// (e) An hk lookup error logs one warning, emits nothing, and leaves the
// caller's no-job result unchanged.
func TestQuotaStopPostReadyAuthorLookupErrorYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	rig.q.hk.task = func(context.Context, string) ([]byte, error) {
		return nil, errors.New("hk unavailable")
	}
	request := rig.settle("done")
	if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true", noJob)
	}
	if len(rig.blockedEvents()) != 0 {
		t.Fatalf("hk error emitted events: %+v", rig.blockedEvents())
	}
	if warns := strings.Count(rig.logs.String(), "level=WARN"); warns != 1 {
		t.Fatalf("warnings = %d, want 1:\n%s", warns, rig.logs.String())
	}
}

// (f) A newer job bound to the same pane owns the reuse; the older completed
// author gets no notice.
func TestQuotaStopPostReadyAuthorNewerPaneOwnerYieldsNothing_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	events := filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events")
	oldAt := rig.now.Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	writeRigEvent(t, events, "00000-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+oldAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
	newAt := rig.now.Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	newEvents := filepath.Join(rig.manager.inboxRoot, "jobs", "job-new-owner", "events")
	if err := os.MkdirAll(newEvents, 0700); err != nil {
		t.Fatal(err)
	}
	writeRigEvent(t, newEvents, "00001-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+newAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
	request := rig.settle("done")
	if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true", noJob)
	}
	if len(rig.blockedEvents()) != 0 || rig.reads != 0 {
		t.Fatalf("newer pane owner produced notice: events=%+v reads=%d", rig.blockedEvents(), rig.reads)
	}
}

// pr comes from refs.pr when present (number or string), else unknown.
func TestQuotaStopPostReadyAuthorPRRef_hk9397(t *testing.T) {
	for _, tc := range []struct {
		name string
		refs string
		want string
	}{
		{name: "numeric", refs: `"job_id":"job-post-ready","pr":7`, want: "pr=7"},
		{name: "string", refs: `"job_id":"job-post-ready","pr":"https://github.com/mgh3326/panewire/pull/1110"`, want: "pr=https://github.com/mgh3326/panewire/pull/1110"},
		{name: "missing", refs: `"job_id":"job-post-ready"`, want: "pr=unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := postReadyTaskJSONParts("reviewing", "", 2, tc.refs)
			rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
			request := rig.settle("done")
			if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
				t.Fatalf("observe returned noJob=%v, want true", noJob)
			}
			blocked := rig.blockedEvents()
			if len(blocked) != 1 || !strings.Contains(blocked[0].Text, tc.want) {
				t.Fatalf("blocked events = %+v, want one containing %q", blocked, tc.want)
			}
		})
	}
}

// A failed notice policy lookup must neither keep an expired notice deadline
// nor poison the manager's shared policy cache used by the running-job path.
func TestQuotaStopPostReadyPolicyFailureDoesNotPoisonRunningPath_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 3), postReadyClaudeLimitScreen)
	originalPolicy := rig.q.hk.policy
	calls := 0
	rig.q.hk.policy = func(ctx context.Context) ([]byte, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("hk policy unavailable")
		}
		return originalPolicy(ctx)
	}
	request := rig.settle("done")
	if noJob := rig.q.observeBounded(context.Background(), rig.candidate(request), rig.now); !noJob {
		t.Fatalf("notice observe returned noJob=%v, want true", noJob)
	}
	if len(rig.blockedEvents()) != 0 || calls != 1 {
		t.Fatalf("failed notice policy lookup produced events=%+v calls=%d, want none and 1", rig.blockedEvents(), calls)
	}
	// The same job is live again: the running path uses the shared policy cache.
	if err := os.Remove(filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events", "00003-job.completed.json")); err != nil {
		t.Fatal(err)
	}
	rig.q.read = func(context.Context, string) (string, error) { return postReadyRunningLimitScreen, nil }
	c := rig.candidate(request)
	c.Status = "idle"
	c.EventID += "-running"
	if noJob := rig.q.observeBounded(context.Background(), c, rig.now); noJob {
		t.Fatalf("running observe returned noJob=true, want main's active path")
	}
	var decision, reason string
	if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE event_id=?`, c.EventID).Scan(&decision, &reason); err != nil {
		t.Fatal(err)
	}
	if decision != "wait" || reason != "reset_within_expected" || calls != 2 {
		t.Fatalf("running decision=%s reason=%s policy calls=%d, want wait reset_within_expected after fresh fetch", decision, reason, calls)
	}
}

// A completed author is selected by its observed herdr session and pane, not
// the newest binding of the same bare pane ID in another session; the reuse
// check, screen read and agent lookup use that same session.
func TestQuotaStopPostReadyAuthorSelectsObservedSessionPane_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
	request := rig.settle("done")
	eventsA := filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events")
	oldAt := rig.now.Add(-2 * time.Hour).UTC().Format(time.RFC3339)
	writeRigEvent(t, eventsA, "00000-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+oldAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)

	eventsB := filepath.Join(rig.manager.inboxRoot, "jobs", "job-other-session", "events")
	if err := os.MkdirAll(eventsB, 0700); err != nil {
		t.Fatal(err)
	}
	claimB := rig.now.Add(-50 * time.Minute).UTC().Format(time.RFC3339)
	spawnB := rig.now.Add(-49 * time.Minute).UTC().Format(time.RFC3339)
	completedB := rig.now.Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	writeRigEvent(t, eventsB, "00001-job.claimed.json", `{"kind":"job.claimed","type":"job.claimed","created_at":"`+claimB+`","agent_label":"worker-synthetic","owner_lane":"owner-b","role":"implementer","task_id":"42","epoch":1}`)
	writeRigEvent(t, eventsB, "00002-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+spawnB+`","pane_id":"workspace:pane-1","role":"implementer","task_id":"42","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-b"}}`)
	writeRigEvent(t, eventsB, "00003-job.completed.json", `{"kind":"job.completed","type":"job.completed","created_at":"`+completedB+`","pane_id":"workspace:pane-1"}`)

	readSession := ""
	sessionDuringRead := ""
	rig.q.read = func(ctx context.Context, _ string) (string, error) {
		if session, ok := relaySessionFrom(ctx); ok {
			readSession = session
		}
		sessionDuringRead = rig.q.session("", "workspace:pane-1")
		rig.reads++
		return postReadyClaudeLimitScreen, nil
	}
	ctx := withRelaySession(context.Background(), "sess-a")
	if noJob := rig.q.observeBounded(ctx, rig.candidate(request), rig.now); !noJob {
		t.Fatalf("observe returned noJob=%v, want true", noJob)
	}
	blocked := rig.blockedEvents()
	if len(blocked) != 1 || blocked[0].OwnerLane != "owner" || !strings.Contains(blocked[0].Text, "job=job-post-ready") {
		t.Fatalf("blocked events = %+v, want one notice for job-post-ready owner", blocked)
	}
	if readSession != "sess-a" {
		t.Fatalf("screen read session = %q, want observed sess-a", readSession)
	}
	if sessionDuringRead != "sess-b" {
		t.Fatalf("q.session during read = %q, want unchanged sess-b", sessionDuringRead)
	}
}

// A job rebound to the same session and pane while the hk task or policy
// request is in flight invalidates the completed author before a screen read or
// before publishing the notice.
func TestQuotaStopPostReadyAuthorRebindsDuringLookup_hk9397(t *testing.T) {
	for _, stage := range []string{"task", "policy"} {
		t.Run(stage, func(t *testing.T) {
			rig := newPostReadyQuotaRig(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen)
			request := rig.settle("done")
			eventsA := filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events")
			oldAt := rig.now.Add(-2 * time.Hour).UTC().Format(time.RFC3339)
			writeRigEvent(t, eventsA, "00000-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+oldAt+`","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
			added := false
			rebind := func() {
				if added {
					return
				}
				added = true
				dir := filepath.Join(rig.manager.inboxRoot, "jobs", "job-inflight")
				if err := os.MkdirAll(filepath.Join(dir, "events"), 0700); err != nil {
					t.Fatal(err)
				}
				at := rig.now.UTC().Format(time.RFC3339)
				writeRigEvent(t, filepath.Join(dir, "events"), "00001-job.claimed.json", `{"kind":"job.claimed","type":"job.claimed","created_at":"`+at+`","agent_label":"worker-synthetic","owner_lane":"owner-new","role":"implementer","task_id":"42","epoch":1}`)
				writeRigEvent(t, filepath.Join(dir, "events"), "00002-job.spawned.json", `{"kind":"job.spawned","type":"job.spawned","created_at":"`+at+`","pane_id":"workspace:pane-1","role":"implementer","task_id":"42","payload":{"pane_id":"workspace:pane-1","herdr_session":"sess-a"}}`)
			}
			if stage == "task" {
				original := rig.q.hk.task
				rig.q.hk.task = func(ctx context.Context, id string) ([]byte, error) {
					rebind()
					return original(ctx, id)
				}
			} else {
				original := rig.q.hk.policy
				rig.q.hk.policy = func(ctx context.Context) ([]byte, error) {
					rebind()
					return original(ctx)
				}
			}
			ctx := withRelaySession(context.Background(), "sess-a")
			if noJob := rig.q.observeBounded(ctx, rig.candidate(request), rig.now); !noJob {
				t.Fatalf("observe returned noJob=%v, want true", noJob)
			}
			if len(rig.blockedEvents()) != 0 {
				t.Fatalf("%s-stage rebind emitted events: %+v", stage, rig.blockedEvents())
			}
			if stage == "task" && rig.reads != 0 {
				t.Fatalf("task-stage rebind read screen %d times, want 0", rig.reads)
			}
			if stage == "policy" && rig.reads != 1 {
				t.Fatalf("policy-stage rebind screen reads=%d, want 1 (read happened before policy gap)", rig.reads)
			}
		})
	}
}

// A revived completed job takes today's running path and never emits the
// post-READY notice.
func TestQuotaStopPostReadyAuthorRevivedJobTakesRunningPath_hk9397(t *testing.T) {
	rig := newPostReadyQuotaRigEvents(t, true, postReadyTaskJSON("reviewing", 2), postReadyClaudeLimitScreen, "42", true)
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if len(rig.blockedEvents()) != 0 {
		t.Fatalf("revived job emitted post-READY notice: %+v", rig.blockedEvents())
	}
	if rows := rig.decisionRows(t); rows == 0 {
		t.Fatalf("revived job did not take the running decision path")
	}
}
