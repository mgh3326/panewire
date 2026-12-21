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
	t9640Seed(f, next, "machine-b", "w9:p1")
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	t9640NodeEndsClose(t, f, action)
	finishSettled(t, f)
	// The record ends with the close, before the successor is even placed.
	t9640AssertEnded(t, f.hub, job)
	t9640AssertLive(t, f.hub, next)
	placeSuccessor(t, f, next)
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
			t9640Seed(f, next, "machine-b", "w9:p1")
			placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
			if result, _ := f.run(t, placed, 4); !result.ok || result.job != next {
				t.Fatalf("replacement=%+v", result)
			}
			t9640AssertEnded(t, f.hub, job)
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

// t9640Placed is a successor that landed.
var t9640Placed = hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}

// t9640PlaceSuccessor claims and places job's reviewer replacement without
// writing the replacement pointer.
func t9640PlaceSuccessor(t *testing.T, f *quotaReplaceFixture, job, next string, outcome hubSpawnOutcome) {
	t.Helper()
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
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, outcome, time.Now()); err != nil {
		t.Fatal(err)
	}
}

// t9640ReconcileWrite places job's successor, then runs the reconcile pass that
// writes the replacement pointer.
func t9640ReconcileWrite(t *testing.T, f *quotaReplaceFixture, job, next string) {
	t.Helper()
	t9640PlaceSuccessor(t, f, job, next, t9640Placed)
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
}

// The reconcile pass writes a pointer a replacement did not get to write (a hub
// restart between the claim and the write): that end ends the record too.
func TestQuotaReplacementReconcileEndsThePredecessorRecord_T9640(t *testing.T) {
	const job, next = "mwr-9641-p1", "mwr-9641-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9640ReconcileWrite(t, f, job, next)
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

// t9640BreakAssignment makes job's assignment record unreadable and unwritable
// (a directory in its place, which also fails for root) and returns the repair.
func t9640BreakAssignment(t *testing.T, hub *HubServer, job string) func() {
	t.Helper()
	path, err := hub.ownerAssignmentPath(job)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := os.ReadFile(path)
	if readErr != nil && !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if readErr == nil {
			if err := os.WriteFile(path, body, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A predecessor end whose assignment write failed is retried by the pool-action
// loop: by then the hand-over row or the replacement is finished, so no caller
// comes back for it.
func TestFinalLossClosedPredecessorRetriesAFailedEnd_T9640(t *testing.T) {
	// Each path runs to its end with job's assignment store broken, and returns
	// the successor's spawn request, "" where the path holds no task role.
	paths := map[string]func(t *testing.T, job, next string) (*quotaReplaceFixture, func(), string){
		"hand-over": func(t *testing.T, job, next string) (*quotaReplaceFixture, func(), string) {
			f := handoverFixture(t, job, 1, 3*time.Hour)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			sweepHandover(t, f, window5h(), handoverReadReply(job))
			t9640Seed(f, next, "machine-b", "w9:p1")
			action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
			t9640NodeEndsClose(t, f, action)
			repair := t9640BreakAssignment(t, f.hub, job)
			finishSettled(t, f)
			placeSuccessor(t, f, next)
			finishSettled(t, f)
			return f, repair, action.Data.Handover.Successor.RequestID
		},
		"quota replacement": func(t *testing.T, job, next string) (*quotaReplaceFixture, func(), string) {
			f := newQuotaReplaceFixture(t, "implementer", job)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			t9640Seed(f, next, "machine-b", "w9:p1")
			repair := t9640BreakAssignment(t, f.hub, job)
			placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
			if result, _ := f.run(t, placed, 4); !result.ok || result.job != next {
				t.Fatalf("replacement=%+v", result)
			}
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
			if err != nil {
				t.Fatal(err)
			}
			return f, repair, successor.Request.RequestID
		},
		"reconcile": func(t *testing.T, job, next string) (*quotaReplaceFixture, func(), string) {
			f := newQuotaReplaceFixture(t, "reviewer", job)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			t9640Seed(f, next, "machine-b", "w9:p1")
			repair := t9640BreakAssignment(t, f.hub, job)
			t9640ReconcileWrite(t, f, job, next)
			return f, repair, ""
		},
	}
	for name, run := range paths {
		t.Run(name, func(t *testing.T) {
			const job, next = "mwr-9642-p1", "mwr-9642-p1-q1"
			f, repair, successor := run(t, job, next)
			role := ""
			if successor != "" {
				role = taskRoleOf(t, f.hub, successor)
			}
			// No pool row is left to run the settle again: only the retry can.
			if actions, err := f.hub.inbox.store.activePoolActions(t.Context()); err != nil || len(actions) != 0 {
				t.Fatalf("open pool actions=%+v err=%v, want none", actions, err)
			}
			// Still broken: the pass cannot end the record and keeps the retry.
			f.hub.reconcilePoolActions(t.Context())
			t9640AssertLive(t, f.hub, job)
			repair()
			f.hub.reconcilePoolActions(t.Context())
			t9640AssertEnded(t, f.hub, job)
			t9640AssertLive(t, f.hub, next)
			if assignment, found, err := f.hub.ownerAssignment(job); err != nil || !found || !assignment.Ended || !assignment.Lost {
				t.Fatalf("assignment=%+v found=%v err=%v, want ended and lost", assignment, found, err)
			}
			if successor != "" && (role == "" || taskRoleOf(t, f.hub, successor) != role) {
				t.Fatalf("successor task role=%q, was %q before the retry", taskRoleOf(t, f.hub, successor), role)
			}
		})
	}
}

// A retry is dropped once the record is no longer the closed assignment's.
func TestFinalLossClosedPredecessorDropsARetryOfAMovedRecord_T9640(t *testing.T) {
	const job = "pa-9643-moved"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	repair := t9640BreakAssignment(t, f.hub, job)
	f.hub.settleClosedPredecessor(job, "machine-a", 1)
	repair()
	f.hub.mu.Lock()
	f.hub.jobs[job].Epoch = 3
	f.hub.mu.Unlock()
	f.hub.reconcilePoolActions(t.Context())
	// Moved back, the old epoch is not retried again.
	f.hub.mu.Lock()
	f.hub.jobs[job].Epoch = 1
	f.hub.mu.Unlock()
	f.hub.reconcilePoolActions(t.Context())
	t9640AssertLive(t, f.hub, job)
	if _, found, err := f.hub.ownerAssignment(job); err != nil || found {
		t.Fatalf("owner assignment found=%v err=%v, want none written", found, err)
	}
}

// job.mark_lost can commit and lose its reply: hk then holds the pointer and
// refuses to take it again, so the replayed stop and the reconcile pass end the
// hub's record from the committed one.
func TestQuotaReplacementCommittedPointerEndsThePredecessorRecord_T9640(t *testing.T) {
	const job, next, other = "mwr-9644-p1", "mwr-9644-p1-q1", "mwr-9644-p1-q9"
	replay := func(t *testing.T, f *quotaReplaceFixture) bool {
		acked := false
		f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { acked = true }, nil)
		return acked
	}
	for _, path := range []string{"replay", "reconcile"} {
		for name, c := range map[string]struct {
			pointer string
			// failed is a successor that ended after its pointer committed.
			failed bool
			// epoch is the record's, above 1 once the job was reassigned.
			epoch uint64
			// inferred is a record a reconnect completed without the pane.
			inferred bool
		}{"this successor": {pointer: next}, "a successor that then failed": {pointer: next, failed: true}, "another job": {pointer: other},
			"a reassigned job": {pointer: next, epoch: 3}, "an inferred completion": {pointer: next, inferred: true}} {
			// The reconcile pass reads nothing for a successor that ended: a lost
			// reply is settled on the first pass (the test below).
			if path == "reconcile" && c.failed {
				continue
			}
			t.Run(path+" pointer names "+name, func(t *testing.T) {
				f := newQuotaReplaceFixture(t, "reviewer", job)
				t9640Seed(f, job, "machine-a", roleHeldPane)
				f.hub.mu.Lock()
				record := f.hub.jobs[job]
				record.Epoch, record.Completed, record.EndInferred = max(c.epoch, 1), c.inferred, c.inferred
				f.hub.mu.Unlock()
				outcome := t9640Placed
				if c.failed {
					outcome = hubSpawnOutcome{RC: 1, Stage: "failed", Host: quotaPlaced}
				}
				t9640PlaceSuccessor(t, f, job, next, outcome)
				f.jobs.mu.Lock()
				f.jobs.records[job]["state"] = "lost"
				f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", c.pointer)
				f.jobs.mu.Unlock()
				acked := false
				if path == "replay" {
					acked = replay(t, f)
				} else if n := f.hub.reconcileQuotaReplacements(t.Context()); n != 0 {
					t.Fatalf("wrote %d records, want none", n)
				}
				if c.pointer != next || c.epoch > 1 {
					// Another job's pointer is not this replacement's end, and a
					// later epoch is not the assignment its close ran against.
					t9640AssertLive(t, f.hub, job)
					return
				}
				if c.inferred {
					// The console already showed it ended: only the loss is new.
					if assignment, found, err := f.hub.ownerAssignment(job); err != nil || !found || !assignment.Ended || !assignment.Lost {
						t.Fatalf("assignment=%+v found=%v err=%v, want ended and lost", assignment, found, err)
					}
				} else {
					t9640AssertEnded(t, f.hub, job)
				}
				if path == "replay" && !acked {
					t.Fatal("the replayed stop was not acknowledged")
				}
			})
		}
	}
}

// A mark_lost whose reply is lost on the first pass is acknowledged, so the hub
// ends the record itself: at once, or, while hk cannot be read, from a later
// quota pass that does not need the successor in its scan.
func TestQuotaReplacementLostMarkReplyEndsThePredecessorAtOnce_T9640(t *testing.T) {
	for name, unreadable := range map[string]bool{"hk readable": false, "hk unreadable then": true} {
		t.Run(name, func(t *testing.T) { t9640LostMarkReply(t, unreadable) })
	}
}

func t9640LostMarkReply(t *testing.T, unreadable bool) {
	const job, next = "mwr-9645-p1", "mwr-9645-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	f.hub.quotaMarkBackoff = time.Millisecond
	t9640Seed(f, job, "machine-a", roleHeldPane)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.hub.replaceQuotaStopped(t.Context(), "machine-a", quotaStopEvent(job, "claude"))
	}()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
	nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodeCaptureScreen, "saved": "/jobs/" + job + "/pane-screen.txt"}})
	nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodePaneClosed}})
	var successor hubSpawnTask
	eventually(t, 2*time.Second, "the successor to be claimed", func() bool {
		var err error
		successor, err = f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
		return err == nil
	})
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), successor, t9640Placed, time.Now()); err != nil {
		t.Fatal(err)
	}
	for attempt := range quotaMarkAttempts {
		command := nodeCommandRead(t, f.node)
		if attempt == 0 {
			// The node commits the pointer; hk refuses every later write.
			f.jobs.mu.Lock()
			f.jobs.records[job]["state"] = "lost"
			f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
			f.jobs.mu.Unlock()
		}
		if unreadable && attempt == quotaMarkAttempts-1 {
			f.jobs.mu.Lock()
			f.jobs.failGets = 1
			f.jobs.mu.Unlock()
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "mark_lost_failed"})
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the replacement did not finish")
	}
	if unreadable {
		t9640AssertLive(t, f.hub, job)
		// The successor has left the rows the quota pass scans.
		if _, err := f.hub.inbox.store.db.ExecContext(t.Context(), f.hub.inbox.store.q(`UPDATE spawn_operations SET replaced_from=NULL WHERE job=?`), next); err != nil {
			t.Fatal(err)
		}
		f.hub.reconcileQuotaReplacements(t.Context())
	}
	t9640AssertEnded(t, f.hub, job)
}

// The pass reads no hk record for a successor that ended: such reads would come
// before the pointer writes still pending.
func TestQuotaReplacementReconcileReadsNothingForAnEndedSuccessor_T9640(t *testing.T) {
	const job, next = "mwr-9646-p1", "mwr-9646-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9640PlaceSuccessor(t, f, job, next, hubSpawnOutcome{RC: 1, Stage: "failed", Host: quotaPlaced})
	reads := 0
	f.jobs.mu.Lock()
	f.jobs.afterGet = func(string) { reads++ }
	f.jobs.mu.Unlock()
	f.hub.reconcileQuotaReplacements(t.Context())
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	if reads != 0 {
		t.Fatalf("the pass read %d records for an ended successor, want none", reads)
	}
}

// A pointer write that fails adds no hk read ahead of the writes still pending:
// the confirmation is queued for the end of the pass.
func TestQuotaReplacementFailedWriteConfirmsAfterTheScan_T9640(t *testing.T) {
	const job, next = "mwr-9647-p1", "mwr-9647-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9640PlaceSuccessor(t, f, job, next, t9640Placed)
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	app, err := f.hub.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	wrote := make(chan bool, 1)
	go func() { wrote <- f.hub.reconcileQuotaReplacement(t.Context(), app, successor, job) }()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	command := nodeCommandRead(t, f.node)
	reads := 0
	f.jobs.mu.Lock()
	f.jobs.afterGet = func(string) { reads++ }
	f.jobs.mu.Unlock()
	nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "mark_lost_failed"})
	select {
	case ok := <-wrote:
		if ok {
			t.Fatal("a failed write was reported written")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the reconcile did not finish")
	}
	f.jobs.mu.Lock()
	inline := reads
	// The node committed the pointer after all.
	f.jobs.records[job]["state"] = "lost"
	f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
	f.jobs.mu.Unlock()
	if inline != 0 {
		t.Fatalf("the failed write read %d records inside the scan, want none", inline)
	}
	f.hub.retryClosedPredecessors(t.Context(), app)
	t9640AssertEnded(t, f.hub, job)
}

// The queued confirmations of one pass share a time budget, so an hk outage
// cannot hold the quota loop for every one of them; the rest wait.
func TestQuotaReplacementQueuedConfirmationsShareABudget_T9640(t *testing.T) {
	f := newQuotaReplaceFixture(t, "reviewer", "mwr-9648-p1")
	f.hub.quotaRetryBudget = 50 * time.Millisecond
	for _, job := range []string{"mwr-9648-a", "mwr-9648-b", "mwr-9648-c"} {
		f.jobs.mu.Lock()
		f.jobs.records[job] = map[string]any{"state": "claimed", "pool": "claude"}
		f.jobs.mu.Unlock()
		f.hub.keepUnendedPredecessor(hubClosedAssignment{job: job, node: "machine-a", epoch: 1}, job+"-q1")
	}
	app, err := f.hub.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	reads := 0
	f.jobs.mu.Lock()
	// Simulated hk latency, longer than the whole budget.
	f.jobs.afterGet = func(string) { reads++; time.Sleep(100 * time.Millisecond) }
	f.jobs.mu.Unlock()
	f.hub.retryClosedPredecessors(t.Context(), app)
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	if reads != 1 || len(f.hub.unendedPredecessors) != 3 {
		t.Fatalf("reads=%d kept=%d, want 1 read and all 3 kept", reads, len(f.hub.unendedPredecessors))
	}
}

// A confirmed end whose save failed is not downgraded by a later attempt that
// could not read hk.
func TestQuotaReplacementConfirmedEndStaysConfirmed_T9640(t *testing.T) {
	f := newQuotaReplaceFixture(t, "reviewer", "mwr-9649-p1")
	closed := hubClosedAssignment{job: "mwr-9649-p1", node: "machine-a", epoch: 1}
	f.hub.keepUnendedPredecessor(closed, "")
	f.hub.keepUnendedPredecessor(closed, "mwr-9649-p1-q1")
	if successor := f.hub.unendedPredecessors[closed]; successor != "" {
		t.Fatalf("kept successor=%q, want the confirmed entry", successor)
	}
}
