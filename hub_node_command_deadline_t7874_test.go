package panewire

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
)

// The hub's deadline admission path (hk 7874): the cutoff is checked after the
// writer slot is acquired on the connection selected for the deadline
// capability, an admitted frame keeps the existing dead-peer timeout, and a
// reconnect to an old agent inherits nothing.

func ladderDeadlineHub(agent *hubAgent, clock *ladderTestClock) *HubServer {
	return &HubServer{now: clock.now, nodes: map[string]*hubNodeRecord{
		"machine-a": {agent: agent, state: "connected", capabilities: map[string]bool{hubCapabilityLadderDeadline: true}},
	}}
}

// With the writer slot held across the cutoff, the timed frame is refused and
// never written; the same connection still carries a later ordinary frame.
func TestHubLadderDeadlineHeldWriterWritesNoFrame(t *testing.T) {
	agent, peer := hubWriterPipe(t)
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	h := ladderDeadlineHub(agent, clock)
	cutoff := ladderTestBase.Add(time.Hour)
	agent.writeMu.Lock()
	type outcome struct {
		state string
		sent  bool
	}
	result := make(chan outcome, 1)
	go func() {
		_, _, state, sent := h.sendNodeCommandActBefore(context.Background(), "machine-a", nodeCommandLadderClose, json.RawMessage(`{}`), cutoff.UnixMilli())
		result <- outcome{state: state, sent: sent}
	}()
	// Simulated queueing: the send waits on the writer slot while the clock
	// reaches the cutoff.
	time.Sleep(20 * time.Millisecond)
	clock.set(cutoff)
	agent.writeMu.Unlock()
	got := <-result
	if got.sent || got.state != hubNodeCommandActBeforePassed {
		t.Fatalf("held writer state=%q sent=%v", got.state, got.sent)
	}
	// No frame was written: the next frame on the connection is the ordinary
	// one, not the refused command.
	written := make(chan error, 1)
	go func() { written <- agent.writeJSONContext(t.Context(), map[string]any{"op": "later"}) }()
	readCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var frame map[string]any
	if err := wsjson.Read(readCtx, peer, &frame); err != nil {
		t.Fatalf("ordinary frame after a refused admission: %v", err)
	}
	if frame["op"] != "later" {
		t.Fatalf("first frame after refusal = %v, want op=later", frame)
	}
	if err := <-written; err != nil {
		t.Fatalf("ordinary frame failed: %v", err)
	}
}

// A frame admitted before the cutoff is not cancelled when the cutoff passes:
// it finishes under the existing dead-peer write budget.
func TestHubLadderDeadlineAdmittedFrameKeepsWriteBudget(t *testing.T) {
	agent, peer := hubWriterPipe(t)
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	h := ladderDeadlineHub(agent, clock)
	cutoff := ladderTestBase.Add(time.Hour)
	done := make(chan bool, 1)
	go func() {
		_, _, _, sent := h.sendNodeCommandActBefore(context.Background(), "machine-a", nodeCommandLadderClose, json.RawMessage(`{}`), cutoff.UnixMilli())
		done <- sent
	}()
	// Simulated socket latency: the peer does not read, so the admitted frame
	// is mid-write when the cutoff passes.
	time.Sleep(200 * time.Millisecond)
	clock.set(ladderTestBase.Add(2 * time.Hour))
	readCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var frame map[string]any
	if err := wsjson.Read(readCtx, peer, &frame); err != nil {
		t.Fatalf("admitted frame was cancelled at the cutoff: %v", err)
	}
	if frame["op"] != nodeCommandLadderClose {
		t.Fatalf("frame = %v, want op=%s", frame, nodeCommandLadderClose)
	}
	if sent := <-done; !sent {
		t.Fatal("admitted frame reported not sent")
	}
}

// A reconnect to a node without the capability cannot inherit the previous
// agent's positive check, and sends nothing.
func TestHubLadderDeadlineCapabilityIsPerConnection(t *testing.T) {
	h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"}, InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	h.now = clock.now
	capable, _ := hubWriterPipe(t)
	old, _ := hubWriterPipe(t)
	h.connect("machine-a", "v", "addr", capable, true, []string{hubCapabilityLadderDeadline})
	if !h.nodeHasCapability("machine-a", hubCapabilityLadderDeadline) {
		t.Fatal("the capable connection was not recorded")
	}
	h.connect("machine-a", "v", "addr", old, true)
	if h.nodeHasCapability("machine-a", hubCapabilityLadderDeadline) {
		t.Fatal("a reconnect to an old agent inherited the previous capability")
	}
	cutoff := ladderTestBase.Add(time.Hour).UnixMilli()
	_, _, state, sent := h.sendNodeCommandActBefore(t.Context(), "machine-a", nodeCommandLadderClose, json.RawMessage(`{}`), cutoff)
	if sent || state != hubNodeCommandCapabilityMissing {
		t.Fatalf("old connection state=%q sent=%v", state, sent)
	}
	if _, _, state, sent := h.sendNodeCommandActBefore(t.Context(), "machine-a", nodeCommandLadderClose, json.RawMessage(`{}`), 0); sent || state != hubNodeCommandInvalidArgs {
		t.Fatalf("invalid cutoff state=%q sent=%v", state, sent)
	}
}
