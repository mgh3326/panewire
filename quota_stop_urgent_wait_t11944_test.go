package panewire

import (
	"context"
	"os"
	"testing"
	"time"
)

// hk 11944: with the policy's urgent_wait line, an urgent implementer or
// reviewer whose reset is over, or at most that far ahead, is judged like a
// non-urgent one: it waits and is resumed once in its pane, and a second stop
// hands it over.

func TestQuotaUrgentWaitDecisionTable(t *testing.T) {
	now := time.Date(2026, 11, 19, 2, 0, 0, 0, time.UTC)
	started := now.Add(-5 * time.Minute)
	cases := []struct {
		name     string
		reset    time.Time
		waits    int
		choice   bool
		decision string
		// reason for an implementer; a reviewer's differs only for a reset ahead.
		reason   string
		reviewer string
	}{
		{"reset 52s ago", now.Add(-52 * time.Second), 0, false, "wait", "reset_passed", "reset_passed"},
		{"reset 1s ago", now.Add(-time.Second), 0, false, "wait", "reset_passed", "reset_passed"},
		{"reset now", now, 0, false, "wait", "reset_passed", "reset_passed"},
		{"reset 120s ahead", now.Add(120 * time.Second), 0, false, "wait", "reset_within_expected", "reset_within_reviewer_wait"},
		{"reset 121s ahead", now.Add(121 * time.Second), 0, false, "handover", "urgent", "urgent"},
		{"reset unknown", time.Time{}, 0, false, "handover", "urgent", "urgent"},
		{"reset 1s ago, one wait used", now.Add(-time.Second), 1, false, "handover", "resume_limit", "resume_limit"},
		{"reset 1s ago, choice dialog", now.Add(-time.Second), 0, true, "handover", "choice_dialog", "choice_dialog"},
	}
	for _, line := range []string{"urgent_wait: 2m", ""} {
		var lines []string
		if line != "" {
			lines = []string{line}
		}
		policy, ok := parseQuotaPolicy(quotaMaxWaitDoc(lines...))
		if !ok {
			t.Fatalf("policy with %q rejected", line)
		}
		for _, tc := range cases {
			name := "with urgent_wait/"
			if line == "" {
				name = "without the line/"
			}
			t.Run(name+tc.name, func(t *testing.T) {
				decision, implementer, reviewer := tc.decision, tc.reason, tc.reviewer
				if line == "" {
					decision, implementer, reviewer = "handover", "urgent", "urgent"
				}
				stop := quotaStop{Pool: "devin-free", Reset: tc.reset, Choice: tc.choice}
				if got, reason := quotaDecisionJob(policy, true, 1, time.Hour, started, tc.waits, stop, now); got != decision || reason != implementer {
					t.Errorf("implementer = (%s, %s), want (%s, %s)", got, reason, decision, implementer)
				}
				if got, reason := quotaDecisionReviewer(policy, true, 1, started, time.Hour, tc.waits, stop, now); got != decision || reason != reviewer {
					t.Errorf("reviewer = (%s, %s), want (%s, %s)", got, reason, decision, reviewer)
				}
				// Every other role keeps handing an urgent stop over.
				if got, reason := quotaDecision(policy, true, 1, time.Hour, tc.waits, stop, now); got != "handover" || reason != "urgent" {
					t.Errorf("generic = (%s, %s), want (handover, urgent)", got, reason)
				}
			})
		}
	}
}

func TestQuotaUrgentWaitPolicyLine(t *testing.T) {
	for _, tc := range []struct {
		name  string
		lines []string
		ok    bool
		want  time.Duration
	}{
		{"absent", nil, true, 0},
		{"2m", []string{"urgent_wait: 2m"}, true, 2 * time.Minute},
		{"45m counts as 10m", []string{"urgent_wait: 45m"}, true, 10 * time.Minute},
		{"zero", []string{"urgent_wait: 0"}, false, 0},
		{"unreadable", []string{"urgent_wait: x"}, false, 0},
		{"twice", []string{"urgent_wait: 2m", "urgent_wait: 2m"}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, ok := parseQuotaPolicy(quotaMaxWaitDoc(tc.lines...))
			if ok != tc.ok || policy.UrgentWait != tc.want {
				t.Fatalf("ok=%v UrgentWait=%s, want ok=%v %s", ok, policy.UrgentWait, tc.ok, tc.want)
			}
		})
	}
}

// An urgent implementer stopped 11 s after its reset is resumed in its pane,
// and no hand-over is announced; its second stop is announced as one.
func TestQuotaUrgentWaitImplementerResumesOnceThenHandsOver(t *testing.T) {
	const task = `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`
	rig := newRoleStopRig(t, "implementer", time.Hour, task)
	rig.q.hk = quotaStopHKFixture(quotaPolicyAnswer(quotaMaxWaitDoc("urgent_wait: 2m")), task, nil)
	screen, err := os.ReadFile("testdata/quota-stop/devin.txt")
	if err != nil {
		t.Fatal(err)
	}
	// The manager's own look finds no stop, which reserves the wake; the first
	// stop is then decided directly, with its reset 11 s before.
	rig.q.read = func(context.Context, string) (string, error) { return "idle\n", nil }
	rig.observe("working", 1, rig.now)
	rig.observe("idle", 2, rig.now.Add(time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(3*time.Second))
	rig.route(0, "owner")
	rig.manager.Tick(context.Background(), rig.now.Add(4*time.Second))
	request := rig.requests[0]
	candidate := idleWakeCandidate{EventID: request.EventID, PaneID: request.Pane, WorkspaceID: request.WorkspaceID, Label: request.Label, Status: "idle"}
	job := HubActiveJob{JobID: "job-active", AgentLabel: "worker-synthetic", OwnerLane: "owner", Role: "implementer", StartedAt: rig.now.Add(-time.Hour).UTC().Format(time.RFC3339)}
	stopped := rig.now.Add(5 * time.Second)
	stop := quotaStop{Pool: "devin-free", Reset: stopped.Add(-11 * time.Second)}
	if err := rig.q.actOnQuotaStop(context.Background(), candidate, job, "", "42", stop, "structured", stopped); err != nil {
		t.Fatal(err)
	}
	if d, reason := decisionFor(t, rig, request.EventID); d != "wait" || reason != "reset_passed" {
		t.Fatalf("decision=%s reason=%s, want wait reset_passed", d, reason)
	}
	rig.q.read = func(context.Context, string) (string, error) { return string(screen), nil }
	rig.manager.Tick(context.Background(), rig.now.Add(10*time.Second))
	rig.manager.Tick(context.Background(), rig.now.Add(20*time.Second))
	if rig.sends != 1 || len(rig.announce) != 0 {
		t.Fatalf("sends=%d announced=%d, want one resume and no hand-over", rig.sends, len(rig.announce))
	}

	// The pane works on and stops again; the screen's reset is 29 s ahead,
	// inside urgent_wait, so only the used wait hands it over.
	second := rig.now.Add(time.Minute)
	rig.observe("working", 3, second)
	rig.observe("idle", 4, second.Add(time.Second))
	rig.manager.Tick(context.Background(), second.Add(3*time.Second))
	rig.route(1, "owner")
	rig.manager.Tick(context.Background(), second.Add(4*time.Second))
	rig.manager.Tick(context.Background(), second.Add(5*time.Second))
	rig.manager.Tick(context.Background(), second.Add(3*time.Minute))
	if d, reason := decisionFor(t, rig, rig.requests[1].EventID); d != "handover" || reason != "resume_limit" {
		t.Fatalf("second stop: decision=%s reason=%s, want handover resume_limit", d, reason)
	}
	if rig.sends != 1 || len(rig.announce) != 1 || rig.announced[0] != "job-active workspace:pane-1" {
		t.Fatalf("sends=%d announced=%v, want one resume and one hand-over", rig.sends, rig.announced)
	}
}
