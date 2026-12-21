package panewire

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 9640: a job whose pane the hub closed to hand it over or to replace it
// stayed "active" in the hub's records, beside its successor, because no final
// job.lost of the old job ever reached the hub.

// t9640NodeEndsClose runs the node's own settlement of action's close on a node
// ledger, then delivers to the hub exactly the job.lost frames the node's relay
// scan yields from that ledger.
func t9640NodeEndsClose(t *testing.T, f *quotaReplaceFixture, action poolAction) {
	t.Helper()
	inbox := t.TempDir()
	jobs := filepath.Join(inbox, "jobs")
	events := filepath.Join(jobs, f.job, "events")
	if err := os.MkdirAll(events, 0o700); err != nil {
		t.Fatal(err)
	}
	const attempt = "00002-job.spawned.json"
	now := time.Now().UTC().Format(time.RFC3339)
	for name, body := range map[string]string{
		"00001-job.claim.json": `{"kind":"job.claim","created_at":"` + now + `","payload":{"owner_lane":"parent","agent_label":"` + f.job + `"}}`,
		attempt:                `{"kind":"job.spawned","created_at":"` + now + `","payload":{"pane_id":"` + roleHeldPane + `","label":"` + f.job + `","role":"implementer","owner_lane":"parent","herdr_session":"fleet"}}`,
	} {
		if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	intent := fleet.HubCloseIntent{RequestID: action.ID, Attempt: attempt, Epoch: action.Epoch, Pane: roleHeldPane, Label: f.job, EndReason: action.Data.EndReason}
	if err := fleet.RecordHubCloseIntent(t.Context(), jobs, f.job, intent); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(filepath.Join(jobs, f.job))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := fleet.WriteCloseOp(root, fleet.CloseOp{RequestID: action.ID, Attempt: attempt, PaneID: roleHeldPane, State: fleet.CloseOpClosed}); err != nil {
		t.Fatal(err)
	}
	store := func() (fleet.JobStore, error) { return f.jobs, nil }
	settlement := fleet.NewHubCloseSettlement(jobs, t.TempDir(), store, time.Now, nil, io.Discard)
	if state, err := settlement.Settle(t.Context(), f.job); err != nil || state != fleet.HubCloseSettled {
		t.Fatalf("node settlement: state=%v err=%v", state, err)
	}
	recorded, err := filepath.Glob(filepath.Join(events, "*-job.lost.json"))
	if err != nil || len(recorded) != 1 {
		t.Fatalf("node recorded job.lost files %v err=%v, want the settlement's one", recorded, err)
	}
	client := &HubClient{jobsInboxRoot: inbox}
	sent := 0
	for _, scanned := range scanHubRelayEvents(inbox) {
		if scanned.Kind != "job.lost" {
			continue
		}
		event, ok := client.relayEventForSend(scanned)
		if !ok {
			continue
		}
		if err := wsjson.Write(t.Context(), f.node, hubClientWireEvent(event)); err != nil {
			t.Fatal(err)
		}
		sent++
	}
	body, err := os.ReadFile(recorded[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("node ledger: %s", body)
	t.Logf("job.lost frames the node sends the hub: %d", sent)
}

// t9640Seed gives the hub a live record of job on node, as a heartbeat does.
func t9640Seed(f *quotaReplaceFixture, job, node, pane string) {
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, AgentLabel: job, OwnerLane: "parent", Epoch: 1, Pane: pane}, Node: node, LastSeen: time.Now(), FencedNodes: map[string]uint64{}}
}

// t9640AssertEnded asserts job ended as a final job.lost ends a job.
func t9640AssertEnded(t *testing.T, hub *HubServer, job string) {
	t.Helper()
	state := ""
	for _, own := range hub.ownJobs("parent") {
		if own.JobID == job {
			state = own.State
		}
	}
	if state != "completed" {
		t.Fatalf("predecessor %s ownJobs state=%q, want completed", job, state)
	}
	hub.mu.Lock()
	defer hub.mu.Unlock()
	record := hub.jobs[job]
	if !record.LostSettled || !record.PaneGone || record.PaneGoneReason != "job_lost" {
		t.Fatalf("predecessor %s lost_settled=%v pane_gone=%v reason=%q", job, record.LostSettled, record.PaneGone, record.PaneGoneReason)
	}
	entries := 0
	for _, event := range hub.uiEvents {
		if event.Kind == "job" && event.Phase == "lost" && event.JobID == job {
			entries++
		}
	}
	if entries != 1 {
		t.Fatalf("predecessor %s has %d job lost console entries, want 1", job, entries)
	}
}

// t9640AssertLive asserts the successor's record was not touched.
func t9640AssertLive(t *testing.T, hub *HubServer, job string) {
	t.Helper()
	hub.mu.Lock()
	defer hub.mu.Unlock()
	record := hub.jobs[job]
	if record == nil || hubJobState(record) != "active" || record.LostSettled || record.PaneGone {
		t.Fatalf("successor %s record=%+v, want active and untouched", job, record)
	}
}

func TestPoolHandoverEndsThePredecessorRecord_T9640(t *testing.T) {
	const job, next = "ft9640-criterion-mock", "ft9640-criterion-mock-q1"
	f := handoverFixture(t, job, 1, 3*time.Hour)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	routes := loadReportRelayRoutes(f.hub.reportRelayPath)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	t9640NodeEndsClose(t, f, action)
	finishSettled(t, f)
	// The record ends with the close, before the successor is even placed.
	t9640AssertEnded(t, f.hub, job)
	placeSuccessor(t, f, next)
	t9640Seed(f, next, "machine-b", "w9:p1")
	finishSettled(t, f)
	t9640AssertEnded(t, f.hub, job)
	t9640AssertLive(t, f.hub, next)
	successor := action.Data.Handover.Successor.RequestID
	if role := taskRoleOf(t, f.hub, successor); role != "42:implementer" {
		t.Fatalf("successor task role=%q, want 42:implementer", role)
	}
	// With the row final, a release on the predecessor still cannot free it.
	f.hub.releaseEndedJobRole(t.Context(), job)
	if role := taskRoleOf(t, f.hub, successor); role != "42:implementer" {
		t.Fatalf("successor task role after release=%q, want 42:implementer", role)
	}
	if got := loadReportRelayRoutes(f.hub.reportRelayPath); !reflect.DeepEqual(got, routes) {
		t.Fatalf("lane routes changed: %+v, want %+v", got, routes)
	}
}

// The quota replacement closes with pane.close and job.mark_lost, which write
// no ledger event, and the old job's watcher ends it without one
// (TestWatcherReleasesQuotaWhenTheHubClosedTheHandedOverPane): the node has no
// final job.lost to send.
func TestQuotaReplacementEndsThePredecessorRecord_T9640(t *testing.T) {
	for _, role := range []string{"reviewer", "implementer"} {
		t.Run(role, func(t *testing.T) {
			const job, next = "mwr-9640-p1", "mwr-9640-p1-q1"
			f := newQuotaReplaceFixture(t, role, job)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
			if result, _ := f.run(t, placed, 4); !result.ok || result.job != next {
				t.Fatalf("replacement=%+v", result)
			}
			t9640AssertEnded(t, f.hub, job)
			t9640Seed(f, next, "machine-b", "w9:p1")
			t9640AssertLive(t, f.hub, next)
			if role != "implementer" {
				return
			}
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
			if err != nil {
				t.Fatal(err)
			}
			f.hub.releaseEndedJobRole(t.Context(), job)
			if got := taskRoleOf(t, f.hub, successor.Request.RequestID); got != "42:implementer" {
				t.Fatalf("successor task role=%q, want 42:implementer", got)
			}
		})
	}
}

// The reconcile pass writes a pointer a replacement did not get to write (a hub
// restart between the claim and the write): that end ends the record too.
func TestQuotaReplacementReconcileEndsThePredecessorRecord_T9640(t *testing.T) {
	const job, next = "mwr-9641-p1", "mwr-9641-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	request, err := quotaReplacementRequest(f.holder.Request, job, next, "claude", "claude", "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.hub.inbox.store.releaseCompletedSpawnRole(t.Context(), f.holder.Request.RequestID, "42:reviewer:p1"); err != nil {
		t.Fatal(err)
	}
	task, _, err := f.hub.inbox.store.claimSpawnFrom(t.Context(), request, next, "parent", time.Now().Add(-quotaReplaceBudget-time.Minute), job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	wrote := make(chan int, 1)
	go func() { wrote <- f.hub.reconcileQuotaReplacements(t.Context()) }()
	// The old pane is already gone (the hub closed it before it stopped).
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case n := <-wrote:
		if n != 1 {
			t.Fatalf("wrote %d records, want 1", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the reconcile pass did not finish")
	}
	t9640AssertEnded(t, f.hub, job)
}

// The end is fenced to the assignment the close ran against: a record on
// another node, at another epoch or under reassignment stays as it is.
func TestFinalLossClosedPredecessorKeepsAMovedRecord_T9640(t *testing.T) {
	const job = "pa-9640-moved"
	for name, move := range map[string]func(*hubJobRecord){
		"another node":  func(r *hubJobRecord) { r.Node = "machine-b" },
		"another epoch": func(r *hubJobRecord) { r.Epoch = 3 },
		"reassigning":   func(r *hubJobRecord) { r.Reassigning = true },
	} {
		t.Run(name, func(t *testing.T) {
			f := newQuotaReplaceFixture(t, "reviewer", job)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			f.hub.mu.Lock()
			move(f.hub.jobs[job])
			f.hub.mu.Unlock()
			f.hub.settleClosedPredecessor(job, "machine-a", 1)
			t9640AssertLive(t, f.hub, job)
			if _, found, err := f.hub.ownerAssignment(job); err != nil || found {
				t.Fatalf("owner assignment found=%v err=%v, want none written", found, err)
			}
		})
	}
}
