package panewire

import (
	"strings"
	"testing"
	"time"
)

// A launch that failed and kept its pane leaves no job.spawned receipt: its
// ledger names the pane in job.cleanup_pending (and job.cleanup_refused, which
// also carries the label), and the claim names the agent label. These tests
// pin what `jobs close` does with that ledger (hk 8057).

func jobsCloseCleanupPending(pane string) map[string]any {
	return map[string]any{"kind": "job.cleanup_pending", "payload": map[string]any{"pane_id": pane, "reason": "pane_or_resources_unverified"}}
}

func jobsCloseCleanupRefused(pane, label string) map[string]any {
	return map[string]any{"kind": "job.cleanup_refused", "payload": map[string]any{"pane_id": pane, "label": label, "kind": "claude", "reason": "harness never started"}}
}

// jobsClosePaneRow is one `herdr pane list` row: it carries a label and no
// agent, which is what a pane whose harness never started looks like.
func jobsClosePaneRow(pane, label, cwd string) string {
	return `{"pane_id":"` + pane + `","label":"` + label + `","cwd":"` + cwd + `"}`
}

func jobsClosePaneList(rows ...string) string {
	return `{"result":{"panes":[` + strings.Join(rows, ",") + `]}}`
}

// TestJobsCloseKeptFailedLaunchPane is the hk 8057 case table. It runs the
// node's job.reap over a failed launch's ledger against a fake herdr.
func TestJobsCloseKeptFailedLaunchPane(t *testing.T) {
	const labelRow = "job-a"
	cases := []struct {
		name    string
		events  []map[string]any
		agents  string // the `agent list` answer
		panes   string // the `pane list` answer; "" makes it unreadable
		force   bool
		outcome string
		code    string
		pane    string
		closes  int
	}{
		// Acceptance 1: a pane that exists and matches the failed launch is
		// closed by a forced close.
		{
			name:    "cleanup_pending pane that matches closes with force",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			force:   true,
			outcome: nodeJobReapClosed,
			pane:    "w1:p1",
			closes:  1,
		},
		{
			name:    "cleanup_refused pane that matches closes with force",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupRefused("w1:p1", labelRow)},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			force:   true,
			outcome: nodeJobReapClosed,
			pane:    "w1:p1",
			closes:  1,
		},
		{
			name:    "a pane that is only a plain shell is not settled without force",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			outcome: nodeJobReapPaneChanged,
			pane:    "w1:p1",
		},
		{
			name:    "a failed launch's agent that is working needs force",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(nodeAgentJSON("w1:p1", labelRow, "working", "/work/a")),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			outcome: nodeJobReapJobWorking,
			pane:    "w1:p1",
		},
		{
			name:    "the newest failed launch names the pane",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w8:p8"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			force:   true,
			outcome: nodeJobReapClosed,
			pane:    "w1:p1",
			closes:  1,
		},
		{
			name:    "a receipt outranks a later failed launch",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), nodeJobReapSpawn("lane-a", false), jobsCloseCleanupPending("w9:p9")},
			agents:  nodeAgentList(nodeAgentJSON("w1:p1", labelRow, "idle", "/work/a")),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			outcome: nodeJobReapClosed,
			pane:    "w1:p1",
			closes:  1,
		},
		// A pane-list row may carry the label under "name" with no "label"
		// (review 4764282226): the label must still be read.
		{
			name:    "pane-list row that names the label as name closes with force",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(),
			panes:   `{"result":{"panes":[{"pane_id":"w1:p1","name":"job-a","cwd":"/work/a"}]}}`,
			force:   true,
			outcome: nodeJobReapClosed,
			pane:    "w1:p1",
			closes:  1,
		},
		// A receipted job keeps its base reading: an agent that exited and left a
		// plain shell on the receipt's pane is still pane-gone, not pane-changed
		// (review 4764282232).
		{
			name:    "receipted job whose agent exited reads gone even if a shell holds its pane",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), nodeJobReapSpawn("lane-a", false)},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			force:   true,
			outcome: nodeJobReapPaneGone,
			pane:    "w1:p1",
		},
		// Acceptance 2: a pane whose identity cannot be confirmed is never
		// closed and never reported as gone.
		{
			name:    "pane id reused by another label is unconfirmed",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupRefused("w1:p1", labelRow)},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", "job-other", "/work/other")),
			force:   true,
			outcome: nodeJobReapIdentityUnconfirmed,
			pane:    "w1:p1",
		},
		{
			name:    "agent row with another label is unconfirmed",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w1:p1")},
			agents:  nodeAgentList(nodeAgentJSON("w1:p1", "job-other", "idle", "/work/other")),
			force:   true,
			outcome: nodeJobReapIdentityUnconfirmed,
			pane:    "w1:p1",
		},
		// Acceptance 3: a pane that both lists lack is truly gone, and the
		// node says so with the pane it looked for.
		{
			name:    "failed launch pane absent from herdr is gone",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w9:p9")},
			agents:  nodeAgentList(),
			panes:   jobsClosePaneList(jobsClosePaneRow("w1:p1", labelRow, "/work/a")),
			force:   true,
			outcome: nodeJobReapPaneGone,
			pane:    "w9:p9",
		},
		// A pane list that cannot be read proves nothing: the close refuses
		// rather than reading an unlisted pane as gone.
		{
			name:    "unreadable pane list never reads as gone",
			events:  []map[string]any{nodeJobReapClaim("lane-a"), jobsCloseCleanupPending("w9:p9")},
			agents:  nodeAgentList(),
			panes:   "",
			force:   true,
			code:    "herdr_failed",
			outcome: "",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			inbox := t.TempDir()
			markLostJobEvents(t, inbox, "job-a", test.events...)
			fake := &nodeFakeHerdr{agents: []string{test.agents}, panes: test.panes, read: nodeReapScreen("❯ ")}
			client := &HubClient{jobsInboxRoot: inbox, nodeHerdr: fake.run, nodeCloseSettle: time.Millisecond}
			result, code := nodeRun(t, client, nodeCommandJobReap, nodeJobReapArgs{Job: "job-a", Lane: "lane-a", Force: test.force})
			if code != test.code {
				t.Fatalf("code=%q want %q (result=%v)", code, test.code, result)
			}
			if test.code == "" && (result["outcome"] != test.outcome || result["pane"] != test.pane) {
				t.Fatalf("result=%v want outcome=%s pane=%s", result, test.outcome, test.pane)
			}
			if closes := fake.called("pane", "close"); closes != test.closes {
				t.Fatalf("closes=%d want %d (result=%v)", closes, test.closes, result)
			}
		})
	}
}
