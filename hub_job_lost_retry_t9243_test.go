package panewire

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// hk 9243: a final job.lost the hub could not settle (the job's assignment lock
// wait was refused) is neither filed for its owner lane nor acknowledged, so the
// node's outbox sends it again.

// t9243Lane is the owner lane: a design lane, which is inbox-only, so the hub
// stores the owner notice and acknowledges the node without a handoffkeep.
const t9243Lane = "panewire-design"

type t9243Fixture struct {
	hub    *HubServer
	node   *websocket.Conn
	held   hubSpawnTask
	store  *Store
	client *HubClient
}

// newT9243Fixture is the hk 5351 settle fixture with the loss coming from a real
// node outbox, so an acknowledgement is what stamps the outbox row.
func newT9243Fixture(t *testing.T) *t9243Fixture {
	t.Helper()
	hub, _, node, _, held := t5351Settle(t, "lost")
	hub.mu.Lock()
	hub.jobs["test-job"].OwnerLane = t9243Lane
	hub.mu.Unlock()
	inbox := t.TempDir()
	r20WriteEvent(t, inbox, "test-job", "00001-job.lost.json", `{"kind":"job.lost","payload":{"reason":"hub_close","final":true,"owner_lane":"`+t9243Lane+`","pane_id":"`+roleHeldPane+`"}}`, time.Time{})
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	return &t9243Fixture{hub: hub, node: node, held: held, store: store, client: r20Node(inbox, store)}
}

// send writes what the node's outbox owes the hub, which must be the one final
// loss, and returns it.
func (f *t9243Fixture) send(t *testing.T) hubClientEvent {
	t.Helper()
	events := f.client.jobCompletionEvents()
	if len(events) != 1 || events[0].Kind != "job.lost" || !events[0].finalLost {
		t.Fatalf("the node owes %+v, want the final job.lost", events)
	}
	f.write(t, events[0])
	f.client.commitRelaySent(events[0])
	return events[0]
}

func (f *t9243Fixture) write(t *testing.T, event hubClientEvent) {
	t.Helper()
	peer := &hubClientConnection{}
	peer.acceptsFinalLost.Store(true)
	if err := wsjson.Write(t.Context(), f.node, peer.relayWire(event)); err != nil {
		t.Fatal(err)
	}
}

// drain sends a completion of another job behind the loss and reads until the
// hub acknowledges it, handing every acknowledgement to the node's outbox. The
// hub reads a node's frames in order, so by then it has finished the loss.
func (f *t9243Fixture) drain(t *testing.T, sentinel string) {
	t.Helper()
	payload := json.RawMessage(`{"job_id":"` + sentinel + `","epoch":1,"agent_label":"` + sentinel + `","owner_lane":"sentinel-design"}`)
	if err := wsjson.Write(t.Context(), f.node, hubClientWireEvent(hubClientEvent{Kind: "job.completed", Payload: payload})); err != nil {
		t.Fatal(err)
	}
	// A hub without the hold waits for the lock twice before it goes on.
	ctx, cancel := context.WithTimeout(t.Context(), 4*nodeLoopHKTimeout)
	defer cancel()
	for {
		_, raw, err := f.node.Read(ctx)
		if err != nil {
			t.Fatalf("no acknowledgement of %s: %v", sentinel, err)
		}
		frame, valid := parseHubOutbound(raw)
		if !valid || frame.Type != "relay.persisted" && frame.Type != "pool.cooling.ack" {
			continue
		}
		if frame.JobID == sentinel {
			return
		}
		f.client.recordRelayPersisted(frame)
	}
}

func (f *t9243Fixture) acknowledged(t *testing.T, key relayOutboxKey) bool {
	t.Helper()
	state, err := f.store.RelayOutboxState(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	return state.Persisted
}

// notices counts the owner notices the hub stored for test-job.
func (f *t9243Fixture) notices(t *testing.T) int {
	t.Helper()
	items, err := f.hub.inbox.store.list(t9243Lane, false)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, item := range items {
		if item.Event.JobID == "test-job" {
			count++
		}
	}
	return count
}

// sendRefused sends the loss while another holder has the job's assignment lock,
// so the hub's wait for it is refused.
func (f *t9243Fixture) sendRefused(t *testing.T) hubClientEvent {
	t.Helper()
	unlock, err := f.hub.poolActionLocks.lock(t.Context(), "test-job")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	event := f.send(t)
	f.drain(t, "sentinel-refused")
	return event
}

func TestJobLostRefusedSettleIsNotFiledOrAcknowledged(t *testing.T) {
	f := newT9243Fixture(t)
	key := f.sendRefused(t).relayKey
	if got := f.notices(t); got != 0 {
		t.Errorf("owner notices stored=%d, want 0", got)
	}
	if f.acknowledged(t, key) {
		t.Error("the node's outbox entry was acknowledged")
	}
	f.hub.mu.Lock()
	job := *f.hub.jobs["test-job"]
	f.hub.mu.Unlock()
	if job.Completed || job.LostSettled {
		t.Errorf("job completed=%v lost=%v, want it still active", job.Completed, job.LostSettled)
	}
	if !t5351Held(t, f.hub, f.held.Request.RequestID) {
		t.Error("the task role was released")
	}
}

func TestJobLostResentAfterRefusedSettleSettlesAndFilesOneNotice(t *testing.T) {
	f := newT9243Fixture(t)
	key := f.sendRefused(t).relayKey
	// The node's own resend: the row is past its backoff and still unpersisted.
	if err := f.store.RecordRelaySent(t.Context(), key, time.Now().Add(-2*relayOutboxBackoff)); err != nil {
		t.Fatal(err)
	}
	resent := f.send(t)
	f.drain(t, "sentinel-resent")
	if !t5351JobSettled(f.hub) {
		t.Fatal("the resent loss did not settle the job")
	}
	if t5351Reserved(t, f.hub) {
		t.Fatal("the settle did not release the task role")
	}
	if !f.acknowledged(t, key) {
		t.Fatal("the settled loss was not acknowledged")
	}
	if got := f.notices(t); got != 1 {
		t.Fatalf("owner notices stored=%d, want 1", got)
	}
	// A further copy, as after a lost acknowledgement, is deduplicated by its
	// event id: it files nothing new.
	f.write(t, resent)
	f.drain(t, "sentinel-again")
	if got := f.notices(t); got != 1 {
		t.Fatalf("owner notices after another copy=%d, want 1", got)
	}
}

// A final job.lost with nothing to end is filed and acknowledged as before, an
// already completed job included when its lock wait is refused.
func TestStaleFinalJobLostIsFiledAndAcknowledged(t *testing.T) {
	for _, test := range []struct {
		name   string
		stale  func(*hubJobRecord)
		locked bool
	}{
		{name: "other epoch", stale: func(job *hubJobRecord) { job.Epoch = 2 }},
		{name: "other node", stale: func(job *hubJobRecord) { job.Node = "machine-b" }},
		{name: "already completed, lock refused", stale: func(job *hubJobRecord) { job.Completed = true }, locked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newT9243Fixture(t)
			f.hub.mu.Lock()
			test.stale(f.hub.jobs["test-job"])
			f.hub.mu.Unlock()
			var key relayOutboxKey
			if test.locked {
				key = f.sendRefused(t).relayKey
			} else {
				key = f.send(t).relayKey
				f.drain(t, "sentinel-stale")
			}
			if got := f.notices(t); got != 1 {
				t.Fatalf("owner notices stored=%d, want 1", got)
			}
			if !f.acknowledged(t, key) {
				t.Fatal("the node's outbox entry was not acknowledged")
			}
			if t5351JobSettled(f.hub) {
				t.Fatal("a stale loss settled the job")
			}
		})
	}
}
