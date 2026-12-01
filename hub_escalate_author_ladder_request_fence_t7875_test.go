package panewire

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The hub half of the request-scoped ladder close fence (hk 7875): normal
// traffic keeps the legacy shape, and the extension is selected only on the
// exact connection that advertised ladder_close_recovery_v1, independent of
// the deadline capability.

func hubLadderRequestFenceServer(t *testing.T) *HubServer {
	t.Helper()
	h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"}, InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func requestFenceBound() fleet.LadderCloseBinding {
	return fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: ladderRequest, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, Pane: "w1:p1", Name: "job-a", AgentStatus: "idle", Cwd: "/work/a"}
}

func requestFenceArgs() nodeLadderFenceArgs {
	requestOnly := true
	return nodeLadderFenceArgs{RequestID: ladderRequest, Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1", RequestOnly: &requestOnly}
}

type requestFenceSend struct {
	state    string
	sent     bool
	admitted bool
}

func sendRequestFenceAsync(h *HubServer, queue chan<- requestFenceSend) {
	go func() {
		_, _, state, sent, admitted := h.sendNodeCommandLadderFence(context.Background(), "machine-a", requestFenceArgs())
		queue <- requestFenceSend{state: state, sent: sent, admitted: admitted}
	}()
}

func readNodeCommandFrame(t *testing.T, peer *websocket.Conn) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var frame map[string]any
	if err := wsjson.Read(ctx, peer, &frame); err != nil {
		t.Fatalf("reading a node command frame: %v", err)
	}
	return frame
}

func frameArgs(t *testing.T, frame map[string]any) map[string]any {
	t.Helper()
	args, ok := frame["args"].(map[string]any)
	if !ok {
		t.Fatalf("frame args = %v", frame["args"])
	}
	return args
}

// Marshal of the legacy shapes carries no request_only, and the extended one
// carries exactly request_only:true with the K.
func TestHubLadderFenceRequestOnlyWireShape(t *testing.T) {
	raw, err := json.Marshal(nodeLadderFenceArgs{RequestID: ladderRequest})
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"request_id":"`+ladderRequest+`"}` {
		t.Fatalf("request-id-only shape changed: %s", raw)
	}
	raw, err = json.Marshal(nodeLadderFenceArgs{RequestID: ladderRequest, Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1"})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, found := fields["request_only"]; found {
		t.Fatalf("the legacy full-K shape gained request_only: %s", raw)
	}
	if len(fields) != 6 {
		t.Fatalf("legacy full-K shape = %s", raw)
	}
	raw, err = json.Marshal(requestFenceArgs())
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["request_only"]) != "true" {
		t.Fatalf("extended shape = %s", raw)
	}
}

// The extension goes only to the exact capable connection: a reconnect to an
// old agent neither inherits the capability nor receives request_only.
func TestHubLadderRequestFenceExtensionIsPerConnection(t *testing.T) {
	h := hubLadderRequestFenceServer(t)
	capable, capablePeer := hubWriterPipe(t)
	h.connect("machine-a", "v", "addr", capable, true, []string{hubCapabilityLadderRecovery})
	sent := make(chan requestFenceSend, 1)
	sendRequestFenceAsync(h, sent)
	// net.Pipe writes complete only while the peer reads.
	frame := readNodeCommandFrame(t, capablePeer)
	if got := <-sent; !got.sent {
		t.Fatalf("the capable connection did not select the extension: state=%q capability=%v", got.state, h.nodeHasCapability("machine-a", hubCapabilityLadderRecovery))
	}
	if frame["op"] != nodeCommandLadderFence {
		t.Fatalf("frame op = %v", frame["op"])
	}
	args := frameArgs(t, frame)
	if args["request_only"] != true || args["request_id"] != ladderRequest || args["job"] != closeOpJob || args["pane_id"] != "w1:p1" {
		t.Fatalf("extended frame args = %v", args)
	}

	old, oldPeer := hubWriterPipe(t)
	h.connect("machine-a", "v", "addr", old, true)
	oldSent := make(chan requestFenceSend, 1)
	sendRequestFenceAsync(h, oldSent)
	// The concurrent read observes a frame only if one is written; closing the
	// peer afterwards unblocks it when nothing was.
	oldRead := make(chan error, 1)
	go func() {
		readCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var staleFrame map[string]any
		oldRead <- wsjson.Read(readCtx, oldPeer, &staleFrame)
	}()
	if got := <-oldSent; got.sent {
		t.Fatalf("a downgraded connection received the extension: state=%q", got.state)
	}
	_ = oldPeer.CloseNow()
	if err := <-oldRead; err == nil {
		t.Fatal("the downgraded connection received a frame")
	}
	// The production selection path refuses too.
	if _, dispatch := h.fenceLadderCloseRequest(t.Context(), closeOpJob, requestFenceBound()); dispatch.selected {
		t.Fatal("the request fence was selected for a downgraded connection")
	}
}

// A frame admitted before the caller's deadline is possibly delivered: the
// dispatch reports it selected but unresolved, never unsupported.
func TestHubLadderRequestFenceAdmittedButUnansweredIsUnresolved(t *testing.T) {
	h := hubLadderRequestFenceServer(t)
	agent, _ := hubWriterPipe(t)
	h.connect("machine-a", "v", "addr", agent, true, []string{hubCapabilityLadderRecovery})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	verdict, dispatch := h.fenceLadderCloseRequest(ctx, closeOpJob, requestFenceBound())
	if !dispatch.selected || dispatch.resolved || verdict.answered {
		t.Fatalf("verdict=%+v dispatch=%+v, want selected and unresolved", verdict, dispatch)
	}
}

// The deadline and fence capabilities are selected alone and together.
func TestHubLadderExtensionsAreSelectedIndependently(t *testing.T) {
	for _, test := range []struct {
		name     string
		caps     []string
		fence    bool
		deadline bool
	}{
		{"deadline only", []string{hubCapabilityLadderDeadline}, false, true},
		{"fence only", []string{hubCapabilityLadderRecovery}, true, false},
		{"both", []string{hubCapabilityLadderRecovery, hubCapabilityLadderDeadline}, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := hubLadderRequestFenceServer(t)
			agent, peer := hubWriterPipe(t)
			h.connect("machine-a", "v", "addr", agent, true, test.caps)
			fenceSent := make(chan requestFenceSend, 1)
			sendRequestFenceAsync(h, fenceSent)
			var fenceFrame map[string]any
			if test.fence {
				fenceFrame = readNodeCommandFrame(t, peer)
			}
			got := <-fenceSent
			if got.sent != test.fence {
				t.Fatalf("fence sent=%v state=%q caps=%v, want %v", got.sent, got.state, test.caps, test.fence)
			}
			if test.fence && (fenceFrame["op"] != nodeCommandLadderFence || frameArgs(t, fenceFrame)["request_only"] != true) {
				t.Fatalf("fence frame = %v", fenceFrame)
			}
			cutoff := time.Now().Add(time.Hour).UnixMilli()
			deadlineSent := make(chan requestFenceSend, 1)
			go func() {
				_, _, state, sent := h.sendNodeCommandActBefore(context.Background(), "machine-a", nodeCommandLadderClose, json.RawMessage(`{}`), cutoff)
				deadlineSent <- requestFenceSend{state: state, sent: sent}
			}()
			var deadlineFrame map[string]any
			if test.deadline {
				deadlineFrame = readNodeCommandFrame(t, peer)
			}
			got = <-deadlineSent
			if got.sent != test.deadline {
				t.Fatalf("deadline sent=%v state=%q caps=%v, want %v", got.sent, got.state, test.caps, test.deadline)
			}
			if test.deadline {
				if deadlineFrame["op"] != nodeCommandLadderClose {
					t.Fatalf("deadline frame = %v", deadlineFrame)
				}
			} else if got.state != hubNodeCommandCapabilityMissing {
				t.Fatalf("deadline refusal state=%q", got.state)
			}
		})
	}
}
