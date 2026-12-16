package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// hk 9243: a final job.lost the hub could not settle (the job's assignment lock
// wait was refused, or a store read or write failed) is neither filed for its
// owner lane nor acknowledged, so the node's outbox sends it again.

// t9243Lane is the owner lane: a design lane, which is inbox-only, so the hub
// stores the owner notice and acknowledges the node without a handoffkeep.
const t9243Lane = "panewire-design"

type t9243Fixture struct {
	hub    *HubServer
	node   *websocket.Conn
	jobs   *roleJobs
	held   hubSpawnTask
	store  *Store
	client *HubClient
}

// newT9243Fixture is the hk 5351 settle fixture with the loss coming from a real
// node outbox, so an acknowledgement is what stamps the outbox row.
func newT9243Fixture(t *testing.T) *t9243Fixture {
	t.Helper()
	hub, _, node, jobs, held := t5351Settle(t, "lost")
	hub.mu.Lock()
	hub.jobs["test-job"].OwnerLane = t9243Lane
	hub.mu.Unlock()
	inbox := t.TempDir()
	// The claim gives the loss its agent label, which late registration needs.
	r20WriteEvent(t, inbox, "test-job", "00000-job.claim.json", `{"kind":"job.claim","payload":{"agent_label":"test-job"}}`, time.Time{})
	r20WriteEvent(t, inbox, "test-job", "00001-job.lost.json", `{"kind":"job.lost","payload":{"reason":"hub_close","final":true,"owner_lane":"`+t9243Lane+`","pane_id":"`+roleHeldPane+`"}}`, time.Time{})
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	return &t9243Fixture{hub: hub, node: node, jobs: jobs, held: held, store: store, client: r20Node(inbox, store)}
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

// keptForResend checks that the hub neither filed nor acknowledged the loss and
// left the role held.
func (f *t9243Fixture) keptForResend(t *testing.T, key relayOutboxKey) {
	t.Helper()
	if got := f.notices(t); got != 0 {
		t.Errorf("owner notices stored=%d, want 0", got)
	}
	if f.acknowledged(t, key) {
		t.Error("the node's outbox entry was acknowledged")
	}
	if !t5351Held(t, f.hub, f.held.Request.RequestID) {
		t.Error("the task role was released")
	}
}

// resendSettles is the node's own resend once the hub can settle: the row is
// past its backoff and still unpersisted. The job is settled, its role released
// and one notice filed, also after one more copy.
func (f *t9243Fixture) resendSettles(t *testing.T, key relayOutboxKey) {
	t.Helper()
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

func TestJobLostRefusedSettleIsNotFiledOrAcknowledged(t *testing.T) {
	f := newT9243Fixture(t)
	key := f.sendRefused(t).relayKey
	f.keptForResend(t, key)
	f.hub.mu.Lock()
	job := *f.hub.jobs["test-job"]
	f.hub.mu.Unlock()
	if job.Completed || job.LostSettled {
		t.Errorf("job completed=%v lost=%v, want it still active", job.Completed, job.LostSettled)
	}
}

func TestJobLostResentAfterRefusedSettleSettlesAndFilesOneNotice(t *testing.T) {
	f := newT9243Fixture(t)
	f.resendSettles(t, f.sendRefused(t).relayKey)
}

// A hub with no record of the job (just restarted) settles the loss through late
// registration. A failure there keeps the loss too, as does a failed write of
// the end or an open reassignment for a registered job.
func TestJobLostUnsettledByAFailureIsResent(t *testing.T) {
	// failWrite makes the assignment read as absent and its write fail, for
	// any user: the directory is a dangling symlink.
	failWrite := func(t *testing.T, f *t9243Fixture) func() {
		t.Helper()
		f.hub.ownerTransferDir = t.TempDir()
		link := filepath.Join(f.hub.ownerTransferDir, "_assignments")
		if err := os.Symlink(filepath.Join(f.hub.ownerTransferDir, "missing", "dir"), link); err != nil {
			t.Fatal(err)
		}
		return func() {
			if err := os.Remove(link); err != nil {
				t.Fatal(err)
			}
		}
	}
	failHK := func(t *testing.T, f *t9243Fixture) func() {
		set := func(errs map[string]error) {
			f.jobs.mu.Lock()
			defer f.jobs.mu.Unlock()
			f.jobs.getErr = errs
		}
		set(map[string]error{"test-job": errors.New("hk unavailable")})
		return func() { set(nil) }
	}
	// openTransfer saves the grant and a transfer journal that is not reconciled.
	openTransfer := func(t *testing.T, f *t9243Fixture) func() {
		t.Helper()
		intent := t9243Transfer(t, f)
		return func() {
			if err := f.hub.removeOwnerTransfer(intent); err != nil {
				t.Fatal(err)
			}
		}
	}
	// partialOwner is an hk record whose owner cannot be decoded.
	partialOwner := func(t *testing.T, f *t9243Fixture) func() {
		set := func(update func(map[string]any)) {
			f.jobs.mu.Lock()
			defer f.jobs.mu.Unlock()
			update(f.jobs.records["test-job"])
		}
		set(func(record map[string]any) { record["owner_node"] = "machine-a" })
		return func() { set(func(record map[string]any) { delete(record, "owner_node") }) }
	}
	reassigning := func(t *testing.T, f *t9243Fixture) func() {
		set := func(value bool) {
			f.hub.mu.Lock()
			defer f.hub.mu.Unlock()
			f.hub.jobs["test-job"].Reassigning = value
		}
		set(true)
		return func() { set(false) }
	}
	for _, test := range []struct {
		name         string
		unregistered bool
		locked       bool
		fail         func(*testing.T, *t9243Fixture) func()
	}{
		{name: "unregistered, lock refused", unregistered: true, locked: true},
		{name: "unregistered, hk unreadable", unregistered: true, fail: failHK},
		{name: "unregistered, end not written", unregistered: true, fail: failWrite},
		{name: "registered, end not written", fail: failWrite},
		{name: "unregistered, transfer pending", unregistered: true, fail: openTransfer},
		{name: "unregistered, owner fields partial", unregistered: true, fail: partialOwner},
		{name: "registered, reassigning", fail: reassigning},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newT9243Fixture(t)
			if test.unregistered {
				f.hub.mu.Lock()
				delete(f.hub.jobs, "test-job")
				f.hub.mu.Unlock()
			}
			var key relayOutboxKey
			if test.locked {
				key = f.sendRefused(t).relayKey
			} else {
				restore := test.fail(t, f)
				key = f.send(t).relayKey
				f.drain(t, "sentinel-failed")
				restore()
			}
			f.keptForResend(t, key)
			f.resendSettles(t, key)
		})
	}
}

// t9243Transfer saves machine-a's grant of test-job and an open transfer of it.
func t9243Transfer(t *testing.T, f *t9243Fixture) hubOwnerTransfer {
	t.Helper()
	if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: "test-job", Node: "machine-a", Epoch: 1}, false); err != nil {
		t.Fatal(err)
	}
	intent := hubOwnerTransfer{Job: "test-job", From: "machine-a", To: "machine-b", Epoch: 1}
	if err := f.hub.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}
	return intent
}

// A transfer left open for a job hk no longer has can never commit, so it does
// not hold the loss: the saved grant settles.
func TestJobLostWithATransferOfAMissingRecordSettles(t *testing.T) {
	f := newT9243Fixture(t)
	f.hub.mu.Lock()
	delete(f.hub.jobs, "test-job")
	f.hub.mu.Unlock()
	t9243Transfer(t, f)
	f.jobs.mu.Lock()
	delete(f.jobs.records, "test-job")
	f.jobs.mu.Unlock()
	key := f.send(t).relayKey
	f.drain(t, "sentinel-missing")
	if !t5351JobSettled(f.hub) || t5351Reserved(t, f.hub) {
		t.Fatal("the loss did not settle the job and release its role")
	}
	if !f.acknowledged(t, key) || f.notices(t) != 1 {
		t.Fatalf("acknowledged=%v notices=%d, want the loss filed once", f.acknowledged(t, key), f.notices(t))
	}
}

// A heartbeat that no longer lists an orphaned job marks it completed, but ends
// no assignment: the final loss still has the job to end, so a refused lock
// keeps it.
func TestJobLostAfterInferredCompletionIsResent(t *testing.T) {
	f := newT9243Fixture(t)
	f.hub.mu.Lock()
	f.hub.jobs["test-job"].Orphaned = true
	f.hub.mu.Unlock()
	f.hub.observeActiveJobs("machine-a", nil, time.Now())
	f.hub.mu.Lock()
	job := *f.hub.jobs["test-job"]
	f.hub.mu.Unlock()
	if !job.Completed || job.LostSettled {
		t.Fatalf("job completed=%v lost=%v, want the inferred completion", job.Completed, job.LostSettled)
	}
	key := f.sendRefused(t).relayKey
	f.keptForResend(t, key)
	f.resendSettles(t, key)
}

// A final job.lost with nothing to end is filed and acknowledged as before, an
// already completed job included when its lock wait is refused.
func TestStaleFinalJobLostIsFiledAndAcknowledged(t *testing.T) {
	for _, test := range []struct {
		name   string
		stale  func(*hubJobRecord)
		locked bool
		// otherOwner drops the record and saves another node's assignment.
		otherOwner bool
	}{
		{name: "other epoch", stale: func(job *hubJobRecord) { job.Epoch = 2 }},
		{name: "other node", stale: func(job *hubJobRecord) { job.Node = "machine-b" }},
		{name: "already completed, lock refused", stale: func(job *hubJobRecord) { job.Completed = true }, locked: true},
		{name: "unregistered, another owner", otherOwner: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newT9243Fixture(t)
			if test.otherOwner {
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: "test-job", Node: "machine-b", Epoch: 1}, false); err != nil {
					t.Fatal(err)
				}
			}
			f.hub.mu.Lock()
			if test.otherOwner {
				delete(f.hub.jobs, "test-job")
			} else {
				test.stale(f.hub.jobs["test-job"])
			}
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

// A missing hk record does not widen the epoch-1 fallback: an epoch-2 final
// loss settles only when the durable assignment proves that node and epoch.
func TestJobLostMissingRecordEpoch2SettlesOnlyWithOwnershipProof(t *testing.T) {
	for _, tc := range []struct {
		name       string
		assignment bool
		wantSettle bool
	}{
		{"matching epoch 2 assignment", true, true},
		{"no ownership proof", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub, _, node, jobs, _ := t5351Settle(t, "lost")
			hub.ownerTransferDir = t.TempDir()
			hub.mu.Lock()
			delete(hub.jobs, "test-job")
			hub.mu.Unlock()
			jobs.mu.Lock()
			delete(jobs.records, "test-job")
			jobs.mu.Unlock()
			if tc.assignment {
				if err := hub.saveOwnerAssignment(hubOwnerAssignment{Job: "test-job", Node: "machine-a", Epoch: 2}, false); err != nil {
					t.Fatal(err)
				}
			}
			payload := t5351FinalLost(2)
			payload["agent_label"] = "test-job"
			t5351SendJobLost(t, node, payload)
			if tc.wantSettle {
				eventually(t, 2*time.Second, "the epoch-2 final loss settles with ownership proof", func() bool { return t5351JobSettled(hub) })
				return
			}
			// Proves nothing more happens: the hub ingests the frame asynchronously, so
			// this window lets a settle that would happen land before the check.
			time.Sleep(300 * time.Millisecond)
			if t5351JobSettled(hub) {
				t.Fatal("an epoch-2 final loss settled without ownership proof")
			}
		})
	}
}
