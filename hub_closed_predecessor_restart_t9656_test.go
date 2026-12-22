package panewire

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func t9656SettledHandover(t *testing.T, job string) (*quotaReplaceFixture, poolAction) {
	t.Helper()
	f := handoverFixture(t, job, 1, 3*time.Hour)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	return f, closeHandover(t, f, readOnlyPoolAction(t, f.hub))
}

func t9656SaveAssignment(t *testing.T, h *HubServer, job, node string, epoch uint64) {
	t.Helper()
	if err := h.saveOwnerAssignment(hubOwnerAssignment{Job: job, Node: node, Epoch: epoch}, false); err != nil {
		t.Fatal(err)
	}
}

func t9656AssertAssignment(t *testing.T, h *HubServer, job, node string, epoch uint64, ended bool) {
	t.Helper()
	got, found, err := h.ownerAssignment(job)
	if err != nil || !found || got.Node != node || got.Epoch != epoch || got.Ended != ended || got.Lost != ended {
		t.Fatalf("assignment=%+v found=%v err=%v, want %s epoch %d ended=%v lost=%v", got, found, err, node, epoch, ended, ended)
	}
}

func t9656AssertPhase(t *testing.T, h *HubServer, job, phase string) {
	t.Helper()
	rows, err := h.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || rows[0].Phase != phase {
		t.Fatalf("pool actions=%+v err=%v, want one %s action", rows, err, phase)
	}
}

func t9656AssertRoutes(t *testing.T, h *HubServer, want map[string]reportRelayRoute) {
	t.Helper()
	if got := loadReportRelayRoutes(h.reportRelayPath); !reflect.DeepEqual(got, want) {
		t.Fatalf("lane routes=%+v, want %+v", got, want)
	}
}

func TestPoolHandoverClosedPredecessorReplaysOnRestart_T9656(t *testing.T) {
	const job, next = "ft9656-restart", "ft9656-restart-q1"
	f, action := t9656SettledHandover(t, job)
	old := f.hub
	routes := loadReportRelayRoutes(old.reportRelayPath)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	h, err := NewHubServer(HubServerConfig{
		Tokens:          map[string]string{"operator": t14OperatorToken},
		InboxStorePath:  strings.TrimSuffix(old.ownerTransferDir, ".job-owner-transfers"),
		ReportRelayPath: old.reportRelayPath,
		Logger:          old.logger,
		handoffkeep:     old.handoffkeep,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	h.spawnNewApp = old.spawnNewApp
	f.hub = h
	if h.jobs[job] != nil {
		t.Fatal("restart unexpectedly seeded the predecessor")
	}
	t9640Seed(f, next, "machine-b", "w9:p1")
	h.reconcilePoolActions(t.Context())
	t9656AssertAssignment(t, h, job, action.Node, action.Epoch, true)
	t9640AssertEnded(t, h, job)
	placeSuccessor(t, f, next)
	h.reconcilePoolActions(t.Context())
	t9656AssertPhase(t, h, job, poolActionDone)
	t9640AssertEnded(t, h, job)
	t9640AssertLive(t, h, next)
	if role := taskRoleOf(t, h, action.Data.Handover.Successor.RequestID); role != "42:implementer" {
		t.Fatalf("successor role=%q, want 42:implementer", role)
	}
	t9656AssertRoutes(t, h, routes)
}

func TestPoolHandoverClosedPredecessorKeepsActionOnWriteFailure_T9656(t *testing.T) {
	const job, next = "ft9656-retry", "ft9656-retry-q1"
	f, action := t9656SettledHandover(t, job)
	h := f.hub
	routes := loadReportRelayRoutes(h.reportRelayPath)
	// A successor already placed by the previous hub must keep its role
	// while the replay settles the predecessor.
	successor := action.Data.Handover.Successor
	if _, _, err := h.inbox.store.claimHandoverSuccessor(t.Context(), successor, next, action.Data.Owner, action.Data.SpawnRequest, job, h.now()); err != nil {
		t.Fatal(err)
	}
	placeSuccessor(t, f, next)
	t9640Seed(f, next, "machine-b", "w9:p1")
	// Fit the readable assignment just under the size limit, so adding
	// Ended and Lost fails the save. A short record stands in for repair.
	assignment := hubOwnerAssignment{Job: job, Node: action.Node, Epoch: action.Epoch, Fenced: []string{"z"}}
	body, err := json.Marshal(assignment)
	if err != nil {
		t.Fatal(err)
	}
	for range (hubOwnerAssignmentMaxBytes - len(body)) / len(`,"z"`) {
		assignment.Fenced = append(assignment.Fenced, "z")
	}
	if err := h.saveOwnerAssignment(assignment, false); err != nil {
		t.Fatal(err)
	}
	t9656AssertAssignment(t, h, job, action.Node, action.Epoch, false)
	h.reconcilePoolActions(t.Context())
	t9656AssertPhase(t, h, job, poolActionSettled)
	t9640AssertLive(t, h, job)
	t9640AssertLive(t, h, next)
	assignment.Fenced = []string{"z"}
	if err := h.saveOwnerAssignment(assignment, false); err != nil {
		t.Fatal(err)
	}
	h.reconcilePoolActions(t.Context())
	t9656AssertPhase(t, h, job, poolActionDone)
	t9656AssertAssignment(t, h, job, action.Node, action.Epoch, true)
	t9640AssertEnded(t, h, job)
	t9640AssertLive(t, h, next)
	if role := taskRoleOf(t, h, successor.RequestID); role != "42:implementer" {
		t.Fatalf("successor role=%q, want 42:implementer", role)
	}
	t9656AssertRoutes(t, h, routes)
}

func TestPoolHandoverWithdrawnClosedPredecessorSettlesBeforeRefusal_T9656(t *testing.T) {
	for _, state := range []string{"intended loss", "retry", "unreadable", "unreadable then restart", "absent", "bad owner", "moved node", "moved epoch", "not lost", "other reason"} {
		t.Run(state, func(t *testing.T) {
			const job, next = "ft9656-withdrawn", "ft9656-withdrawn-q1"
			f, action := closingOnDowngradedNode(t, job)
			h := f.hub
			routes := loadReportRelayRoutes(h.reportRelayPath)
			t9640Seed(f, job, "machine-a", roleHeldPane)
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			if err := runPoolActionStep(t, h, f.node, action, closingStatus); err != nil {
				t.Fatal(err)
			}
			unreadable := strings.HasPrefix(state, "unreadable")
			f.jobs.mu.Lock()
			record := f.jobs.records[job]
			record["state"] = "lost"
			record["end_reason"] = action.Data.EndReason
			switch state {
			case "unreadable", "unreadable then restart":
				f.jobs.failGets = 1
			case "absent":
				delete(f.jobs.records, job)
			case "bad owner":
				record["owner_node"], record["owner_epoch"] = action.Node, "one"
			case "moved node":
				record["owner_node"], record["owner_epoch"] = "machine-b", float64(action.Epoch)
			case "moved epoch":
				record["owner_node"], record["owner_epoch"] = action.Node, float64(action.Epoch+1)
			case "not lost":
				record["state"] = "spawned"
			case "other reason":
				record["end_reason"] = "another end"
			}
			f.jobs.mu.Unlock()
			var repair func()
			if state == "retry" {
				repair = t9640BreakAssignment(t, h, job)
			}
			// A pass that could not finish keeps the row, its fence and the live
			// assignment, and spawns nothing.
			assertPending := func() {
				t.Helper()
				t9656AssertPhase(t, h, job, poolActionPending)
				if owns, err := h.inbox.store.poolActionOwns(t.Context(), job); err != nil || owns != action.ID {
					t.Fatalf("the job fence=%q err=%v, want %s", owns, err, action.ID)
				}
				if ids := spawnOperations(t, h, next); len(ids) != 0 {
					t.Fatalf("a pending withdrawal spawned a successor: %v", ids)
				}
			}
			settled := statusOf(fleet.CloseOpClosed, false, true)
			err := runPoolActionStep(t, h, f.node, readOnlyPoolAction(t, h), settled)
			if repair != nil {
				if err == nil {
					t.Fatal("withdrawal retired despite the failed predecessor end")
				}
				assertPending()
				repair()
				h.reconcilePoolActions(t.Context())
				err = nil
			}
			if unreadable {
				assertPending()
				if err == nil || !strings.Contains(err.Error(), "hk unavailable") {
					t.Fatalf("failed read error=%v, want it wrapped", err)
				}
				t9656AssertAssignment(t, h, job, action.Node, action.Epoch, false)
				t9640AssertLive(t, h, job)
				if state == "unreadable then restart" {
					restartPoolActionHub(t, f)
					acceptSuccessorHost(f)
					h = f.hub
					assertPending()
					t9656AssertAssignment(t, h, job, action.Node, action.Epoch, false)
				}
				err = runPoolActionStep(t, h, f.node, readOnlyPoolAction(t, h), settled)
			}
			if err != nil {
				t.Fatal(err)
			}
			ended := state == "intended loss" || state == "retry" || unreadable
			t9656AssertAssignment(t, h, job, action.Node, action.Epoch, ended)
			if ended {
				t9640AssertEnded(t, h, job)
			} else {
				t9640AssertLive(t, h, job)
			}
			t9656AssertPhase(t, h, job, poolActionRefused)
			if ids := spawnOperations(t, h, next); len(ids) != 0 {
				t.Fatalf("withdrawal spawned a successor: %v", ids)
			}
			if role := taskRoleOf(t, h, f.holder.Request.RequestID); role != "42:implementer" {
				t.Fatalf("predecessor role=%q, want 42:implementer", role)
			}
			if lines := ownerLines(t, h, "pool-handover:"); len(lines) != 1 {
				t.Fatalf("owner notices=%q, want one withdrawal notice", lines)
			}
			t9656AssertRoutes(t, h, routes)
		})
	}
}

func TestQuotaReplaceImplementerLostReplyContinuesFromCommittedMark_T9656(t *testing.T) {
	testQuotaImplementerLostReply(t, false)
}

func testQuotaImplementerLostReply(t *testing.T, restart bool) {
	t.Helper()
	for _, state := range []string{"committed", "matching owner", "moved owner", "moved epoch", "other reason", "unreadable"} {
		t.Run(state, func(t *testing.T) {
			const job, next = "mwr-9656-p1", "mwr-9656-p1-q1"
			f := newQuotaReplaceFixture(t, "implementer", job)
			h := f.hub
			epoch := uint64(1)
			if restart {
				epoch = 3
			}
			t9656SaveAssignment(t, h, job, "machine-a", epoch)
			if restart {
				restartPoolActionHub(t, f)
				h = f.hub
				if h.jobs[job] != nil {
					t.Fatal("restart has a predecessor record")
				}
				h.quotaReplacePoll, h.quotaMarkBackoff = 5*time.Millisecond, time.Millisecond
				h.mu.Lock()
				h.nodes["machine-a"].capabilities[hubCapabilityCloseStopSeq] = true
				h.mu.Unlock()
			} else {
				t9640Seed(f, job, "machine-a", roleHeldPane)
			}
			committed := state == "committed" || state == "matching owner"
			if strings.HasPrefix(state, "moved ") {
				h.quotaWait = 250 * time.Millisecond
			}
			routes := loadReportRelayRoutes(h.reportRelayPath)
			t9640Seed(f, next, "machine-b", "w9:p1")
			type result struct {
				job       string
				ok, acked bool
			}
			done := make(chan result, 1)
			go func() {
				acked := false
				job, ok := h.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { acked = true }, nil)
				done <- result{job, ok, acked}
			}()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
			nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodeCaptureScreen, "saved": "/jobs/" + job + "/pane-screen.txt"}})
			nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodePaneClosed}})
			for attempt := range quotaMarkAttempts {
				command := nodeCommandRead(t, f.node)
				var args nodeJobMarkLostArgs
				want := fleet.QuotaStopEndReason("claude", time.Time{}, "handed_over_to", next)
				if err := json.Unmarshal(command["args"], &args); err != nil || args.EndReason != want {
					t.Fatalf("job.mark_lost args=%+v err=%v, want reason %q", args, err, want)
				}
				f.jobs.mu.Lock()
				if attempt == 0 {
					f.jobs.records[job]["state"] = "lost"
					f.jobs.records[job]["end_reason"] = args.EndReason
					if state == "matching owner" || strings.HasPrefix(state, "moved ") {
						f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = "machine-a", epoch
						if state == "moved owner" {
							f.jobs.records[job]["owner_node"] = "machine-b"
						}
						if state == "moved epoch" {
							f.jobs.records[job]["owner_epoch"] = epoch + 1
						}
					}
					if state == "other reason" {
						f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "handed_over_to", next+"0")
					}
				}
				if state == "unreadable" && attempt == quotaMarkAttempts-1 {
					f.jobs.failGets = 1
				}
				f.jobs.mu.Unlock()
				nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "mark_lost_failed"})
			}
			if committed {
				eventually(t, 2*time.Second, "the successor to be claimed after the committed mark", func() bool {
					return len(spawnOperations(t, h, next)) == 1
				})
				placeSuccessor(t, f, next)
			}
			select {
			case got := <-done:
				want := result{acked: true}
				if committed {
					want = result{next, true, true}
				}
				if got != want {
					t.Fatalf("replacement=%+v, want %+v", got, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the replacement did not finish")
			}
			t9640AssertLive(t, h, next)
			t9656AssertRoutes(t, h, routes)
			t9656AssertAssignment(t, h, job, "machine-a", epoch, committed)
			if !committed {
				if !restart {
					t9640AssertLive(t, h, job)
				} else if h.jobs[job] != nil {
					t.Fatal("mismatched proof registered a predecessor")
				}
				if ids := spawnOperations(t, h, next); len(ids) != 0 {
					t.Fatalf("successor claimed without the committed mark: %v", ids)
				}
				return
			}
			t9640AssertEnded(t, h, job)
			successor, err := h.inbox.store.latestSpawnForJob(t.Context(), next)
			if err != nil {
				t.Fatal(err)
			}
			if role := taskRoleOf(t, h, successor.Request.RequestID); role != "42:implementer" {
				t.Fatalf("successor role=%q, want 42:implementer", role)
			}
		})
	}
}

func TestPoolHandoverClosedPredecessorFences_T9656(t *testing.T) {
	for _, fence := range []string{"another node", "another epoch", "durable owner", "durable owner without row", "reassigning"} {
		t.Run(fence, func(t *testing.T) {
			const job = "ft9656-fenced"
			f, action := t9656SettledHandover(t, job)
			h := f.hub
			node, epoch := action.Node, action.Epoch
			h.mu.Lock()
			switch fence {
			case "another node":
				h.jobs[job].Node = "machine-b"
			case "another epoch":
				h.jobs[job].Epoch++
			case "durable owner without row":
				delete(h.jobs, job)
			case "reassigning":
				h.jobs[job].Reassigning = true
			}
			h.mu.Unlock()
			if strings.HasPrefix(fence, "durable owner") {
				node, epoch = "machine-b", epoch+1
				t9656SaveAssignment(t, h, job, node, epoch)
			}
			h.reconcilePoolActions(t.Context())
			t9656AssertAssignment(t, h, job, node, epoch, false)
			if strings.HasPrefix(fence, "durable owner") {
				if role := taskRoleOf(t, h, action.Data.SpawnRequest); role != "42:implementer" {
					t.Fatalf("moved predecessor role=%q, want 42:implementer", role)
				}
				if ids := spawnOperations(t, h, action.Data.Handover.Job); len(ids) != 0 {
					t.Fatalf("moved predecessor gained a new successor: %v", ids)
				}
			}
			switch fence {
			case "durable owner without row":
				if rows := h.ownJobs("parent"); len(rows) != 0 {
					t.Fatalf("old assignment registered a loss after its owner moved: %+v", rows)
				}
			case "reassigning":
				t9640AssertLive(t, h, job)
				t9656AssertPhase(t, h, job, poolActionSettled)
				h.mu.Lock()
				h.jobs[job].Reassigning = false
				h.mu.Unlock()
				h.reconcilePoolActions(t.Context())
				t9656AssertAssignment(t, h, job, node, epoch, true)
			default:
				t9640AssertLive(t, h, job)
			}
		})
	}
}

func TestPoolHandoverClosedPredecessorReconcilesProvenObsoleteTransfer_T9656(t *testing.T) {
	const job = "ft9656-transfer"
	f, action := t9656SettledHandover(t, job)
	h := f.hub
	intent := hubOwnerTransfer{Job: job, From: action.Node, To: "offline-node", Epoch: action.Epoch}
	if err := h.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}

	// A legacy record without an owner cannot disprove the open transfer.
	h.reconcilePoolActions(t.Context())
	t9656AssertAssignment(t, h, job, action.Node, action.Epoch, false)
	t9656AssertPhase(t, h, job, poolActionSettled)
	if found, err := h.hasOwnerTransfer(intent); err != nil || !found {
		t.Fatalf("unresolved transfer was cleared: found=%v err=%v", found, err)
	}

	// HK now proves the close's owner ended the job. The destination never
	// connects and cannot be relied on to recover this obsolete intent.
	f.jobs.mu.Lock()
	f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = action.Node, action.Epoch
	f.jobs.mu.Unlock()
	h.reconcilePoolActions(t.Context())
	t9656AssertAssignment(t, h, job, action.Node, action.Epoch, true)
	t9640AssertEnded(t, h, job)
	if found, err := h.hasOwnerTransfer(intent); err != nil || found {
		t.Fatalf("obsolete transfer remained: found=%v err=%v", found, err)
	}
	if ids := spawnOperations(t, h, action.Data.Handover.Job); len(ids) != 1 {
		t.Fatalf("successor claims=%v, want one", ids)
	}
}

func TestPoolHandoverClosedPredecessorRestoresSpawnOwner_T9656(t *testing.T) {
	const job = "mwr-9656-owner-p1"
	f, action := t9656SettledHandover(t, job)
	if action.Data.Owner != "mergewake" || f.holder.Owner != "parent" {
		t.Fatalf("notice owner=%q spawn owner=%q, want distinct lanes", action.Data.Owner, f.holder.Owner)
	}
	restartPoolActionHub(t, f)
	f.hub.reconcilePoolActions(t.Context())
	t9640AssertEnded(t, f.hub, job)
	if rows := f.hub.ownJobs("mergewake"); len(rows) != 0 {
		t.Fatalf("notice lane listed predecessor as its own: %+v", rows)
	}
}

func TestPoolHandoverDurableMoveKeepsAClaimedSuccessor_T9656(t *testing.T) {
	const job = "ft9656-durable-move"
	f, action := t9656SettledHandover(t, job)
	h := f.hub
	successor := action.Data.Handover
	if _, _, err := h.inbox.store.claimHandoverSuccessor(t.Context(), successor.Successor, successor.Job, action.Data.Owner, action.Data.SpawnRequest, job, h.now()); err != nil {
		t.Fatal(err)
	}
	// The claim landed before Submitted was saved. Only the on-disk
	// assignment shows the owner's move after the hub restarted.
	restartPoolActionHub(t, f)
	h = f.hub
	t9656SaveAssignment(t, h, job, "machine-b", action.Epoch+1)
	h.reconcilePoolActions(t.Context())
	t9656AssertPhase(t, h, job, poolActionSettled)
	if saved := readOnlyPoolAction(t, h); !saved.Data.Handover.Submitted {
		t.Fatal("the moved hand-over did not resume tracking the existing claim")
	}
	placeSuccessor(t, f, successor.Job)
	h.reconcilePoolActions(t.Context())
	t9656AssertPhase(t, h, job, poolActionDone)
	t9656AssertAssignment(t, h, job, "machine-b", action.Epoch+1, false)
	if lines := ownerLines(t, h, "pool-handover:"); len(lines) != 1 || !strings.Contains(lines[0], "handed "+job+" over to "+successor.Job) {
		t.Fatalf("owner notices=%q, want the claimed successor's outcome", lines)
	}
}
