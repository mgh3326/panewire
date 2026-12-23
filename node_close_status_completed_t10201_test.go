package panewire

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/mgh3326/panewire/internal/fleet"
)

func addCompletion(t *testing.T, inbox, name, at string) {
	t.Helper()
	addCloseOpEvent(t, inbox, name, `{"kind":"job.completed","created_at":"`+at+`","payload":{}}`)
}

// hk 10201: completed is the newest completion by sequence over the whole
// ledger, across attempts, whatever the events' clocks say.
func TestCloseStatusCompletedIsTheNewestCompletionBySequence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		events    map[string]string
		attempt   string
		completed string
	}{
		{name: "no completion", attempt: closeOpAttempt},
		{
			name: "later event, earlier clock",
			events: map[string]string{
				"00003-job.completed.json":  `{"kind":"job.completed","created_at":"2026-11-14T09:00:00Z","payload":{}}`,
				"00004-job.reprompted.json": `{"kind":"job.reprompted","payload":{}}`,
				"00005-job.completion.json": `{"kind":"job.completion","created_at":"2026-11-14T08:00:00Z","payload":{}}`,
				"00006-job.reprompted.json": `{"kind":"job.reprompted","payload":{}}`,
			},
			attempt: "00006-job.reprompted.json", completed: "00005-job.completion.json",
		},
		{
			name: "numeric order, not name order",
			events: map[string]string{
				"99999-job.completed.json":  `{"kind":"job.completed","payload":{}}`,
				"100000-job.completed.json": `{"kind":"job.completed","payload":{}}`,
			},
			attempt: closeOpAttempt, completed: "100000-job.completed.json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inbox := t.TempDir()
			client := closeOpNode(t, inbox, idlePaneHerdr())
			for name, body := range tc.events {
				addCloseOpEvent(t, inbox, name, body)
			}
			result, code := nodeRun(t, client, nodeCommandPaneCloseStatus, closeOpRef("unknown-op"))
			completed, sent := result["completed"]
			if code != "" || result["attempt"] != tc.attempt || sent != (tc.completed != "") || sent && completed != tc.completed {
				t.Fatalf("status=%v code=%q, want attempt %s completed %q", result, code, tc.attempt, tc.completed)
			}
		})
	}
}

// Every answer that fills attempt fills completed, for a request the node
// knows and for one it does not.
func TestCloseStatusCompletedInEveryAnswerWithAnAttempt(t *testing.T) {
	const completion = "00009-job.completed.json"
	plain := func(t *testing.T) (*HubClient, string) {
		inbox := t.TempDir()
		return closeOpNode(t, inbox, idlePaneHerdr()), inbox
	}
	for _, tc := range []struct {
		name, op, request, state string
		settled                  bool
		node                     func(*testing.T) (*HubClient, string)
	}{
		{name: "unknown request status", op: nodeCommandPaneCloseStatus, request: "unknown-op", state: nodeCloseOpNone, node: plain},
		{name: "unknown request release", op: nodeCommandPaneCloseRelease, request: "unknown-op", state: fleet.CloseOpCancelled, node: plain},
		{name: "registered", op: nodeCommandPaneCloseStatus, request: "known-op", state: fleet.CloseOpRegistered,
			node: func(t *testing.T) (*HubClient, string) {
				client, inbox := plain(t)
				seedNodeCloseOp(t, inbox, "known-op", fleet.CloseOpRegistered)
				return client, inbox
			}},
		{name: "superseded", op: nodeCommandPaneCloseStatus, request: "unknown-op", state: nodeCloseOpSuperseded,
			node: func(t *testing.T) (*HubClient, string) { return unknownCloseNode(t, true) }},
		{name: "intent cancelled", op: nodeCommandPaneCloseStatus, request: "unknown-op", state: nodeCloseIntentCancelled,
			node: func(t *testing.T) (*HubClient, string) { return cancelledUnknownNode(t, "unknown-op") }},
		{name: "settled", op: nodeCommandPaneCloseStatus, request: "unknown-op", state: fleet.CloseOpUnknown, settled: true,
			node: func(t *testing.T) (*HubClient, string) {
				client, inbox := cancelledUnknownNode(t, "unknown-op")
				addCloseOpEvent(t, inbox, "00005-job.lost.json", `{"kind":"job.lost","payload":{"reason":"hub_close","final":true,"request_id":"other-op"}}`)
				return client, inbox
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, inbox := tc.node(t)
			addCompletion(t, inbox, completion, "2026-11-14T00:00:09Z")
			result, code := nodeRun(t, client, tc.op, closeOpRef(tc.request))
			if code != "" || result["state"] != tc.state || result["settled"] != tc.settled || result["attempt"] == "" || result["completed"] != completion {
				t.Fatalf("result=%v code=%q, want state %s settled=%v completed %s", result, code, tc.state, tc.settled, completion)
			}
		})
	}
}

// closeAnswerOverPeer runs a close status or release the way a hub's
// node.command reaches the node, and returns the result bytes off the socket.
func closeAnswerOverPeer(t *testing.T, client *HubClient, op string, advertise func(*hubClientConnection)) string {
	t.Helper()
	replies := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		if _, payload, err := conn.Read(r.Context()); err == nil {
			replies <- payload
		}
	}))
	defer server.Close()
	conn, _, err := websocket.Dial(t.Context(), r6WSURL(server.URL, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	peer := &hubClientConnection{connection: conn}
	advertise(peer)
	args, err := json.Marshal(closeOpRef("unknown-op"))
	if err != nil {
		t.Fatal(err)
	}
	client.handleNodeCommand(t.Context(), peer, hubOutboundMessage{Type: "node.command", RequestID: "cmd-1", CommandOp: op, CommandArgs: args})
	select {
	case payload := <-replies:
		var reply nodeCommandReply
		if err := json.Unmarshal(payload, &reply); err != nil || reply.Error != "" {
			t.Fatalf("reply=%s err=%v", payload, err)
		}
		return string(reply.Result)
	case <-time.After(10 * time.Second):
		t.Fatal("node sent no node.command.result")
	}
	return ""
}

// A hub before hk 10201 decodes these answers strictly, so it gets the bytes it
// always got; completed goes only to a hub that listed the feature.
func TestNodeCloseStatusCompletedOnlyForAHubThatAdvertisedIt(t *testing.T) {
	for op, base := range map[string]string{
		nodeCommandPaneCloseStatus:  `{"state":"none","released":false,"settled":false,"attempt":"00002-job.spawned.json"}`,
		nodeCommandPaneCloseRelease: `{"state":"cancelled","released":true,"settled":false,"attempt":"00002-job.spawned.json"}`,
	} {
		for name, advertised := range map[string]bool{"older hub": false, "hub with the feature": true} {
			t.Run(op+"/"+name, func(t *testing.T) {
				inbox := t.TempDir()
				client := closeOpNode(t, inbox, idlePaneHerdr())
				addCompletion(t, inbox, "00003-job.completed.json", "2026-11-14T00:00:03Z")
				got := closeAnswerOverPeer(t, client, op, func(peer *hubClientConnection) { peer.acceptsCloseStatusCompleted.Store(advertised) })
				want := base
				if advertised {
					want = base[:len(base)-1] + `,"completed":"00003-job.completed.json"}`
				}
				if got != want {
					t.Fatalf("result\n got %s\nwant %s", got, want)
				}
			})
		}
	}
}

func TestHubDecodesCloseStatusWithAndWithoutCompleted(t *testing.T) {
	for _, op := range []string{nodeCommandPaneCloseStatus, nodeCommandPaneCloseRelease} {
		body := `"state":"cancelled","released":true,"settled":false,"attempt":"00002-job.spawned.json"`
		for _, result := range []string{`{` + body + `}`, `{` + body + `,"completed":"00003-job.completed.json"}`} {
			parsed, ok := parseHubNodeCommandResult([]byte(`{"type":"node.command.result","request_id":"cmd-1","op":"` + op + `","result":` + result + `}`))
			if !ok || string(parsed.Result) != result {
				t.Fatalf("%s: hub result=%s ok=%v, want %s carried", op, parsed.Result, ok, result)
			}
		}
		refused := `{` + body + `,"completed":"../events"}`
		if _, ok := parseHubNodeCommandResult([]byte(`{"type":"node.command.result","request_id":"cmd-1","op":"` + op + `","result":` + refused + `}`)); ok {
			t.Fatalf("%s: hub accepted %s", op, refused)
		}
	}
}

// New hub and new node end to end: the hub advertises, the node records it on
// that connection, and the close status the hub reads carries completed.
func TestHubReadsCloseStatusCompletedEndToEnd(t *testing.T) {
	if event := hubFeaturesFrame(); !slices.Contains(event.Features, "close_status_completed") {
		t.Fatalf("hub.features=%v, want close_status_completed", event.Features)
	}
	hub, server := fsHub(t, "")
	inbox := t.TempDir()
	local := closeOpNode(t, inbox, idlePaneHerdr())
	addCompletion(t, inbox, "00003-job.completed.json", "2026-11-14T00:00:03Z")
	fsRunNode(t, server.URL, func(client *HubClient) {
		client.jobsInboxRoot, client.nodeHerdr, client.nodeHubClose = inbox, local.nodeHerdr, local.nodeHubClose
	})
	eventually(t, 10*time.Second, "the hub read completed", func() bool {
		var status nodeCloseOpStatusResult
		return hub.nodeCall(t.Context(), "node-a", nodeCommandPaneCloseStatus, nodeCloseOpRefArgs{RequestID: "unknown-op", Job: closeOpJob}, 5*time.Second, &status) &&
			status.Attempt == closeOpAttempt && status.Completed == "00003-job.completed.json"
	})
}
