package panewire

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestQuotaScanOrder(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	task := func(job, status string, age time.Duration) hubSpawnTask {
		return hubSpawnTask{Job: job, Status: status, Created: now.Add(-age)}
	}
	dispatching := task("dispatching", "dispatching", 30*time.Second)
	dispatching.Node = &hubSpawnRequest{}
	// The store lists newest first.
	successors := []hubSpawnTask{
		dispatching,
		task("queued", "accepted", time.Minute),
		task("visited-first", "succeeded", time.Minute),
		task("never-newer", "succeeded", 3*time.Minute),
		task("never-older", "succeeded", 4*time.Minute),
		task("visited-last", "succeeded", 5*time.Minute),
		task("at-grace", "succeeded", 10*time.Minute),
		task("past-grace", "succeeded", 10*time.Minute+time.Millisecond),
	}
	h := &HubServer{now: func() time.Time { return now }, quotaVisited: map[string]time.Time{
		"visited-first": now.Add(-4 * time.Minute),
		"visited-last":  now.Add(-2 * time.Minute),
		"gone":          now.Add(-2 * time.Minute),
	}}
	h.orderQuotaScan(successors)
	var got []string
	for _, successor := range successors {
		got = append(got, successor.Job)
	}
	want := []string{
		// Sent inside the grace: never visited, oldest first; then by visit.
		"at-grace", "never-older", "never-newer", "dispatching", "visited-first", "visited-last",
		// All others.
		"past-grace", "queued",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("scan order = %v, want %v", got, want)
	}
	if _, kept := h.quotaVisited["gone"]; kept || len(h.quotaVisited) != 2 {
		t.Fatalf("visits after a list without the job = %v", h.quotaVisited)
	}
}

// Each pass has budget for one slow successor. Repeated passes must go round a
// group before they visit any of it again (hk 9760).
func TestQuotaScanPassesGoRoundEachGroup(t *testing.T) {
	const budget, slowRead = 200 * time.Millisecond, 250 * time.Millisecond
	for _, test := range []struct {
		name                  string
		sent, queued          int
		slowSent              bool
		sentEvery, sentRounds int
		queuedEvery           int
	}{
		// One slow queued successor each.
		{name: "queued", queued: 3, queuedEvery: 1},
		// A quick sent one is visited every pass and the slow queued ones rotate.
		{name: "queued behind a quick sent one", sent: 1, queued: 3, sentEvery: 1, queuedEvery: 1},
		// The sent group alone is more than a budget: it rotates, and the
		// queued one waits until the sent ones leave the grace.
		{name: "slow sent", sent: 3, queued: 1, slowSent: true, sentEvery: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newQuotaReplaceFixture(t, "reviewer", "mwr-9760-rotate-p1")
			jobs := useScanJobs(f)
			start := time.Now().Add(-5 * time.Minute)
			var sent, queued []string
			for i := range test.sent {
				old := fmt.Sprintf("mwr-9760-sent-%d-p1", i)
				addQuotaScanSuccessor(t, f, old, fmt.Sprint(100+i), start.Add(time.Duration(i)*time.Second), true)
				if test.slowSent {
					jobs.setDelay(old, slowRead)
				}
				sent = append(sent, old)
			}
			for i := range test.queued {
				old := fmt.Sprintf("mwr-9760-queued-%d-p1", i)
				addQuotaScanSuccessor(t, f, old, fmt.Sprint(200+i), start.Add(time.Duration(i)*time.Second), false)
				jobs.setDelay(old, slowRead)
				queued = append(queued, old)
			}
			f.hub.quotaScanBudget = budget
			all := append(slices.Clone(sent), queued...)
			for pass := range 2 * len(all) {
				f.hub.reconcileQuotaReplacements(t.Context())
				// A sent successor's predecessor is read twice in one visit.
				got := slices.Compact(jobs.takeReadsOf(all))
				var want []string
				if test.sentEvery > 0 {
					want = append(want, sent[pass%len(sent)])
				}
				if test.queuedEvery > 0 {
					want = append(want, queued[pass%len(queued)])
				}
				if !slices.Equal(got, want) {
					t.Fatalf("pass %d visited %v, want %v", pass, got, want)
				}
			}
		})
	}
}

// A budget that ends during a successor's work does not cancel the work: the
// pointer is written, nothing else is started and the replay still runs.
func TestQuotaScanBudgetDoesNotCutOffStartedWork(t *testing.T) {
	const job, next, other = "mwr-9760-slow-p1", "mwr-9760-slow-p1-q1", "mwr-9760-left-p1"
	logs := &lockedBuffer{}
	f := newQuotaReplaceFixtureLogged(t, "reviewer", job, nil, logs)
	h := f.hub
	t9656SaveAssignment(t, h, job, "machine-a", 1)
	t9640PlaceSuccessor(t, f, job, next, t9640Placed)
	jobs := useScanJobs(f)
	addQuotaScanSuccessor(t, f, other, "100", time.Now().Add(-time.Minute), false)
	t9656SaveAssignment(t, h, "mwr-9760-owed-p1", "machine-a", 1)
	saveTestQuotaSettlement(t, h, "mwr-9760-owed-p1", "machine-a", 1, true)
	h.quotaScanBudget = 40 * time.Millisecond

	wrote := make(chan int, 1)
	go func() { wrote <- h.reconcileQuotaReplacements(t.Context()) }()
	probe := nodeCommandRead(t, f.node)
	time.Sleep(100 * time.Millisecond) // Simulated latency: the budget ends here.
	roleReplyPanes(t, f.node, probe, []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case got := <-wrote:
		if got != 1 {
			t.Fatalf("wrote %d pointers, want 1", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quota reconcile did not finish")
	}
	if reads := jobs.takeReadsOf([]string{other}); len(reads) != 0 {
		t.Fatalf("the next successor was started after the budget: %v", reads)
	}
	var warned []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "replacement scan budget ended") {
			warned = append(warned, line)
		}
	}
	if len(warned) != 1 || !strings.Contains(warned[0], "level=WARN") || !strings.Contains(warned[0], "visited=1 left=1") {
		t.Fatalf("budget warnings = %q, want one WARN with visited=1 left=1", warned)
	}
	if rows := quotaSettlementRows(t, h); len(rows) != 0 {
		t.Fatalf("the replay did not run after the budget ended: %+v", rows)
	}
}

// A successor the budget left out keeps its ledger state, and a read site no
// visited successor used keeps its error.
func TestQuotaScanUnvisitedSuccessorKeepsLedgerState(t *testing.T) {
	const ended = "mwr-9760-ended-p1"
	const unreadable, pending, added = "mwr-9760-unreadable-p1", "mwr-9760-pending-p1", "mwr-9760-added-p1"
	f := newQuotaReplaceFixture(t, "reviewer", ended)
	h := f.hub
	// An ended predecessor's successor reads no site of the ledger, but the
	// pointer step still reads hk for it, which is where the budget ends.
	t9640PlaceSuccessor(t, f, ended, ended+"-q1", t9640Placed)
	if err := h.saveOwnerAssignment(hubOwnerAssignment{Job: ended, Node: "machine-a", Epoch: 1, Ended: true}, false); err != nil {
		t.Fatal(err)
	}
	jobs := useScanJobs(f)
	addQuotaScanSuccessor(t, f, unreadable, "100", time.Now().Add(-2*time.Minute), false)
	addQuotaScanSuccessor(t, f, pending, "101", time.Now().Add(-time.Minute), false)
	jobs.setFail(unreadable)
	ledger := func() loopStat { return h.loopSnapshot()[loopQuotaLadder] }

	h.reconcileQuotaReplacements(t.Context())
	first := ledger()
	if first.Made != 1 || first.Done != 0 || first.SilentErrors != 1 {
		t.Fatalf("after a full pass, ledger = %+v", first)
	}

	// A visit would now record pending as done and the added one as made.
	f.jobs.mu.Lock()
	f.jobs.records[pending]["state"] = "completed"
	f.jobs.mu.Unlock()
	addQuotaScanSuccessor(t, f, added, "102", time.Now(), false)
	jobs.takeReadsOf(nil)
	jobs.setDelay(ended, 100*time.Millisecond)
	h.quotaScanBudget = 50 * time.Millisecond
	h.reconcileQuotaReplacements(t.Context())
	if reads := jobs.takeReadsOf([]string{unreadable, pending, added}); len(reads) != 0 {
		t.Fatalf("the budget did not stop the pass: %v", reads)
	}
	if got := ledger(); got.Made != first.Made || got.Done != first.Done {
		t.Fatalf("unvisited successors changed the ledger: %+v, was %+v", got, first)
	}

	jobs.setDelay(ended, 0)
	h.quotaScanBudget = 0
	h.reconcileQuotaReplacements(t.Context())
	// The read error is still the same streak: a cleared one would count again.
	if got := ledger(); got.Made != 2 || got.Done != 1 || got.SilentErrors != 1 {
		t.Fatalf("after the next full pass, ledger = %+v", got)
	}
}
