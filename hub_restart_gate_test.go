package panewire

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRestartGate(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	deadline := start.Add(10 * time.Minute)
	for _, tc := range []struct {
		name, state, reviewerRole, reviewerLabel string
		nodeState                                string
		nodeConfigured                           bool
		nodeReported                             bool
		unresolvedReviewer                       bool
		age                                      time.Duration
		ended, unreadable                        bool
		args                                     []string
		code                                     int
		wantText                                 string
		wantReason                               string
		wantUnreported, wantOffline              []string
	}{
		{name: "quiet", state: "succeeded", ended: true, reviewerRole: "reviewer", age: 5 * time.Minute},
		{name: "connected node unreported", nodeState: "connected", nodeConfigured: true, code: ExitTimeout, wantReason: "nodes_unreported", wantUnreported: []string{"node-a"}},
		{name: "connected node reported", nodeState: "connected", nodeConfigured: true, nodeReported: true},
		{name: "reported node with reviewer", nodeState: "connected", nodeConfigured: true, nodeReported: true, reviewerRole: "reviewer", age: 5 * time.Minute, code: ExitTimeout},
		{name: "reported unresolved reviewer", nodeState: "connected", nodeConfigured: true, nodeReported: true, unresolvedReviewer: true, reviewerRole: "reviewer", age: 5 * time.Minute, code: ExitTimeout},
		{name: "offline node", nodeConfigured: true, wantOffline: []string{"node-a"}},
		{name: "spawn-in-deadline", state: "dispatching_grant", age: 5 * time.Minute, code: ExitTimeout},
		{name: "spawn-past-deadline", state: "dispatching_grant", age: 11 * time.Minute},
		{name: "reviewer-role", reviewerRole: "reviewer", age: 5 * time.Minute, code: ExitTimeout},
		{name: "reviewer-label", reviewerLabel: "mwr-review", age: 5 * time.Minute, code: ExitTimeout},
		{name: "reviewer-overdue", reviewerRole: "reviewer", age: 16 * time.Minute},
		{name: "text", reviewerLabel: "mwr-review", age: 5 * time.Minute, code: ExitTimeout, wantText: "wait\nlive_reviewer job=\"review\" host=\"node-a\" age=300s\n"},
		{name: "unreadable", unreadable: true, code: ExitFailure},
		{name: "bad-flag", args: []string{"--bogus"}, code: ExitUsage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inboxPath := ""
			tokens := map[string]string{"operator": t441OperatorToken}
			if tc.nodeConfigured {
				tokens["node-a"] = pw2NodeAToken
			}
			if !tc.unreadable {
				inboxPath = filepath.Join(t.TempDir(), "hub.sqlite3")
			}
			h, err := NewHubServer(HubServerConfig{
				Tokens:         tokens,
				Now:            func() time.Time { return start.Add(tc.age) },
				InboxStorePath: inboxPath,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = h.Close() })
			if tc.state != "" {
				_, err := h.inbox.store.db.ExecContext(t.Context(), `INSERT INTO spawn_operations
					(request_id,job,owner,fingerprint,payload,status,created_ms,deadline_ms,node_id,node_payload)
					VALUES ('req-1','build','operator','fixture','{"request_id":"req-1"}',?,?,?,'node-req','{"machine":"node-a"}')`,
					tc.state, start.UnixMilli(), deadline.UnixMilli())
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc.nodeState != "" {
				h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: tc.nodeState}
			}
			var active []HubActiveJob
			if tc.reviewerRole != "" || tc.reviewerLabel != "" {
				job := HubActiveJob{
					JobID: "review", Role: tc.reviewerRole, AgentLabel: tc.reviewerLabel,
					StartedAt: start.Format(time.RFC3339),
				}
				normalizeHubActiveJobMetadata(&job)
				if tc.unresolvedReviewer {
					h.nodes["node-a"].activeJobs = map[string]HubActiveJob{job.JobID: job}
					h.nodes["node-a"].activeReported = true
				} else {
					h.jobs[job.JobID] = &hubJobRecord{HubActiveJob: job, Node: "node-a", Completed: tc.ended}
				}
				if tc.nodeReported && !tc.unresolvedReviewer {
					active = append(active, job)
				}
			}
			if tc.nodeReported && !tc.unresolvedReviewer {
				h.observeActiveJobs("node-a", active, start)
			}
			server := httptest.NewServer(h.Handler())
			t.Cleanup(server.Close)
			token, cf := t441Envs(t)
			t.Setenv("PANEWIRE_HUB_TOKEN_ENV", token)
			t.Setenv("PANEWIRE_HUB_CF_ENV", cf)
			t.Setenv("PANEWIRE_HUB_URL", server.URL)
			args := tc.args
			if args == nil && tc.wantText == "" {
				args = []string{"--json"}
			}
			var out, stderr bytes.Buffer
			code := runHubRestartGateCLI(args, &out, &stderr, t441Deps(server))
			if code != tc.code {
				t.Fatalf("exit=%d want %d, stdout=%q stderr=%q", code, tc.code, out.String(), stderr.String())
			}
			if code == ExitFailure || code == ExitUsage {
				if out.Len() != 0 || stderr.Len() == 0 {
					t.Fatalf("stdout=%q stderr=%q", out.String(), stderr.String())
				}
				return
			}
			if tc.wantText != "" {
				if out.String() != tc.wantText {
					t.Fatalf("stdout=%q want %q", out.String(), tc.wantText)
				}
				return
			}
			var result struct {
				Decision        string                `json:"decision"`
				Reason          string                `json:"reason"`
				ExecutingSpawns []restartGateSpawn    `json:"executing_spawns"`
				LiveReviewers   []restartGateReviewer `json:"live_reviewers"`
				OverdueReviewer []restartGateReviewer `json:"overdue_reviewer"`
				UnreportedNodes []string              `json:"unreported_nodes"`
				Offline         []string              `json:"offline"`
			}
			if err := json.Unmarshal(out.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if code == ExitOK && (result.Decision != "go" || len(result.ExecutingSpawns)+len(result.LiveReviewers) != 0) {
				t.Fatalf("expected go without blockers, got %s", out.String())
			}
			if code == ExitTimeout && result.Decision != "wait" {
				t.Fatalf("expected wait, got %s", out.String())
			}
			if result.Reason != tc.wantReason || !slices.Equal(result.UnreportedNodes, tc.wantUnreported) || !slices.Equal(result.Offline, tc.wantOffline) {
				t.Fatalf("reason=%q unreported=%v offline=%v", result.Reason, result.UnreportedNodes, result.Offline)
			}
			switch tc.name {
			case "spawn-in-deadline":
				if len(result.ExecutingSpawns) != 1 {
					t.Fatalf("expected one spawn, got %s", out.String())
				}
				got := result.ExecutingSpawns[0]
				if got.RequestID != "req-1" || got.Job != "build" || got.Host != "node-a" || got.State != "dispatching" || !got.Deadline.Equal(deadline) {
					t.Fatalf("unexpected spawn: %+v", got)
				}
			case "reviewer-role", "reviewer-label", "reported unresolved reviewer":
				checkRestartGateReviewer(t, result.LiveReviewers, 300)
			case "reviewer-overdue":
				checkRestartGateReviewer(t, result.OverdueReviewer, 960)
			}
		})
	}
}

func checkRestartGateReviewer(t *testing.T, jobs []restartGateReviewer, age int64) {
	t.Helper()
	if len(jobs) != 1 || jobs[0].Job != "review" || jobs[0].Host != "node-a" || jobs[0].AgeSeconds == nil || *jobs[0].AgeSeconds != age {
		t.Fatalf("expected reviewer aged %d seconds, got %+v", age, jobs)
	}
}

func TestRestartGateRejectsNodeCredential(t *testing.T) {
	_, server := pw2Hub(t, nil, "", nil)
	status, _ := (pw2Caller{"node", "node-a", pw2NodeAToken}).do(t, server, http.MethodGet, hubRestartGatePath, "")
	if status != http.StatusUnauthorized {
		t.Fatalf("status=%d want %d", status, http.StatusUnauthorized)
	}
}

func TestRestartGateSnapshotKeepsNodeAndReviewerStateTogether(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	h, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": t441OperatorToken, "node-a": pw2NodeAToken, "node-b": pw2NodeBToken},
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })

	reviewer := HubActiveJob{JobID: "review", Role: "reviewer", StartedAt: now.Format(time.RFC3339)}
	normalizeHubActiveJobMetadata(&reviewer)
	h.mu.Lock()
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "connected", activeReported: true}
	h.jobs[reviewer.JobID] = &hubJobRecord{HubActiveJob: reviewer, Node: "node-a"}
	h.mu.Unlock()

	unreported, offline, reviewers := h.restartGateSnapshot(now)
	if len(unreported) != 0 || !slices.Equal(offline, []string{"node-b"}) || len(reviewers) != 1 || reviewers[0].reviewer.Job != "review" {
		t.Fatalf("unexpected first snapshot: unreported=%v offline=%v reviewers=%+v", unreported, offline, reviewers)
	}

	h.mu.Lock()
	delete(h.jobs, reviewer.JobID)
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", state: "connected"}
	h.mu.Unlock()

	unreported, offline, reviewers = h.restartGateSnapshot(now)
	if !slices.Equal(unreported, []string{"node-b"}) || !slices.Equal(offline, nil) || len(reviewers) != 0 {
		t.Fatalf("unexpected second snapshot: unreported=%v offline=%v reviewers=%+v", unreported, offline, reviewers)
	}
}

func TestRestartGateRejectsInvalidHubDecision(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != hubRestartGatePath {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"decision":"go","executing_spawns":[],"live_reviewers":[{"job":"review"}],"overdue_reviewer":[],"unreported_nodes":[],"offline":[]}`))
	}))
	t.Cleanup(server.Close)
	token, cf := t441Envs(t)
	t.Setenv("PANEWIRE_HUB_TOKEN_ENV", token)
	t.Setenv("PANEWIRE_HUB_CF_ENV", cf)
	t.Setenv("PANEWIRE_HUB_URL", server.URL)
	var out, stderr bytes.Buffer
	if code := runHubRestartGateCLI([]string{"--json"}, &out, &stderr, t441Deps(server)); code != ExitFailure || out.Len() != 0 || !strings.Contains(stderr.String(), "invalid hub decision") {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, out.String(), stderr.String())
	}
}
