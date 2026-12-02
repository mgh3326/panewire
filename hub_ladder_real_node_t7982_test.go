package panewire

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/jobowner"
)

// realLadderNode answers the hub fixture's ladder frames from a real node: its
// journal (ladderStore), its request and K fences (nodeLadderFence), its
// skew-aware final admission gate and its ownership lock all run as in
// production. Only herdr is a fake. The node's clock is the hub fixture's
// clock, shifted by skew, so a test moves both together or apart.
type realLadderNode struct {
	f       *ladderCloseFixture
	client  *HubClient
	fake    *nodeFakeHerdr
	root    string
	attempt string
	skew    time.Duration
}

func (n *realLadderNode) start(t *testing.T) {
	t.Helper()
	n.client = &HubClient{nodeHerdr: n.fake.run, nodeCloseSettle: time.Millisecond, jobsInboxRoot: n.root, machineID: "machine-a",
		now: func() time.Time { return n.f.hub.now().Add(n.skew) }}
}

// restart is a node restart: a new client over the same journal and job
// directory.
func (n *realLadderNode) restart(t *testing.T) { n.start(t) }

func (n *realLadderNode) paneCloses() int {
	n.fake.mu.Lock()
	defer n.fake.mu.Unlock()
	count := 0
	for _, call := range n.fake.calls {
		if len(call) >= 2 && call[0] == "pane" && call[1] == "close" {
			count++
		}
	}
	return count
}

// run delivers a frame to the real node and returns the hub-visible reply.
func (n *realLadderNode) run(op string, raw json.RawMessage) map[string]any {
	result, code := n.client.runNodeCommand(context.Background(), op, raw)
	if code != "" {
		return map[string]any{"error": code}
	}
	return map[string]any{"result": result}
}

// useRealNode routes the fixture's pane.ladder_close and pane.ladder_close_fence
// frames to a real node whose job directory, ownership grant and receipt match
// the hub fixture's job (epoch 3, pane roleHeldPane, label = job).
func (f *ladderCloseFixture) useRealNode(t *testing.T) *realLadderNode {
	t.Helper()
	root := t.TempDir()
	jobs := filepath.Join(root, "jobs")
	events := filepath.Join(jobs, f.job, "events")
	if err := os.MkdirAll(events, 0o700); err != nil {
		t.Fatal(err)
	}
	attempt := "00002-job.spawned.json"
	for name, body := range map[string]string{
		"00001-job.claim.json": `{"kind":"job.claim","created_at":"2026-11-14T00:00:00Z","payload":{"owner_lane":"owner"}}`,
		attempt:                `{"kind":"job.spawned","created_at":"2026-11-14T00:00:01Z","payload":{"pane_id":"` + roleHeldPane + `","label":"` + f.job + `","role":"implementer","herdr_session":"fleet","epoch":"3"}}`,
	} {
		if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := jobowner.Assign(jobs, f.job, 3); err != nil {
		t.Fatal(err)
	}
	fake := &nodeFakeHerdr{agents: []string{nodeAgentList(nodeAgentJSON(roleHeldPane, f.job, "idle", "/work/"+f.job+"-checkout"))}, read: nodeReapScreen("❯ ")}
	n := &realLadderNode{f: f, fake: fake, root: root, attempt: attempt}
	n.start(t)
	inner := f.extraReply
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		switch op {
		case nodeCommandPaneCloseStatus:
			return map[string]any{"result": nodeCloseOpStatusResult{State: nodeCloseOpNone, Attempt: n.attempt}}
		case nodeCommandLadderClose, nodeCommandLadderFence:
			// The fixture still records the frame the hub sent (closeArgs,
			// stageAtSend); its own answer is replaced by the node's.
			inner(op, command)
			reply := n.run(op, command["args"])
			if n.paneCloses() > 0 {
				f.update(func() { f.paneAbsent = true })
			}
			return reply
		}
		return inner(op, command)
	}
	return n
}

// stageScopedStage stages the successor of the fixture's live author with a
// request-scoped binding for the owed step's original cutoff, as a first close
// that bound and stopped leaves it. requestID names the binding's request and
// age how long ago the stage was staged (older than its deadline is expired).
func (f *ladderCloseFixture) stageScopedStage(t *testing.T, n *realLadderNode, row ladderDeferral, requestID string, age time.Duration) fleet.LadderCloseBinding {
	t.Helper()
	id := f.stageUnboundSuccessor(t, f.hub.now().Add(-age))
	cutoff := row.deadline().UnixMilli()
	binding := fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: requestID, Node: "machine-a", Epoch: 3, Attempt: n.attempt,
		Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout", ActBeforeMS: &cutoff, RequestOnly: true}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), id, binding); err != nil {
		t.Fatal(err)
	}
	return binding
}
