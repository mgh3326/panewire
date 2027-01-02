package panewire

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// waitingWithdrawal claims the durable test request with a start condition on
// task 42 and a submitter other than its owner lane (parent), and leaves it
// waiting (hk 12551).
func waitingWithdrawal(t *testing.T, h *HubServer) hubSpawnTask {
	t.Helper()
	request := durableSpawnRequest()
	request.Args = append(slices.Clone(request.Args), "--requested-by", "requester-lane")
	request.StartConditions = []fleet.StartCondition{{Kind: "task", TaskID: "42", State: "merged"}}
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, "test-job", "parent", h.now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "waiting" || task.Node != nil {
		t.Fatalf("fixture is not an unbound waiting request: %+v", task)
	}
	return task
}

// withdrawalNoticeLanes returns the lanes that were told how the request ended,
// one entry per notice, sorted.
func withdrawalNoticeLanes(t *testing.T, h *HubServer, requestID string) []string {
	t.Helper()
	rows, err := h.inbox.store.db.QueryContext(t.Context(), `SELECT owner,result FROM spawn_notifications WHERE request_id=? ORDER BY owner`, requestID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var lanes []string
	for rows.Next() {
		var lane, result string
		if err := rows.Scan(&lane, &result); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(result, spawnWithdrawnReason+": parked too long") || !strings.Contains(result, spawnWithdrawEnd.unboundFix) {
			t.Fatalf("notice to %s does not name the withdrawal: %s", lane, result)
		}
		lanes = append(lanes, lane)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return lanes
}

func TestSpawnWithdrawEndsWaitingRequestCancelled_t12551(t *testing.T) {
	newStartConditionSnapshot(t)
	h, _ := conditionedSpawnHub(t)
	id := waitingWithdrawal(t, h).Request.RequestID
	const reason = spawnWithdrawnReason + ": parked too long"

	recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if recorder.Code != http.StatusOK {
		t.Fatalf("withdrawal status=%d body=%s", recorder.Code, recorder.Body)
	}
	if body := withdrawBody(t, recorder); body["request_id"] != id || body["job_id"] != "test-job" || body["status"] != "cancelled" || body["reason"] != reason {
		t.Fatalf("withdrawal body=%v", body)
	}
	if saved := spawnStatusOf(t, h, id); saved.Status != "cancelled" || saved.Node != nil || saved.Outcome.Reason != reason || saved.Outcome.RC != 84 {
		t.Fatalf("stored row after withdrawal: %+v", saved)
	}

	status := httptest.NewRecorder()
	read := httptest.NewRequest(http.MethodGet, "/v1/spawns/"+id, nil)
	read.Header.Set(hubAuthorizationHeader, "Bearer "+t14OperatorToken)
	h.Handler().ServeHTTP(status, read)
	if status.Code != http.StatusOK || !strings.Contains(status.Body.String(), `"status":"cancelled"`) {
		t.Fatalf("status read after withdrawal status=%d body=%s", status.Code, status.Body)
	}

	again := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if body := withdrawBody(t, again); again.Code != http.StatusConflict || body["error"] != "spawn_not_pending" || body["status"] != "cancelled" {
		t.Fatalf("second withdrawal status=%d body=%v", again.Code, body)
	}

	// The same task and role is free for a request under a new job name.
	next := roleSecondRequest()
	if task, claimed, err := h.inbox.store.claimSpawn(t.Context(), next, "test-job-r2", "parent", h.now().UTC()); err != nil || !claimed || task.Status != "accepted" {
		t.Fatalf("reservation of a withdrawn request is still held: claimed=%v task=%+v err=%v", claimed, task, err)
	}
}

// The notices match an accepted unbound withdrawal's, and a later
// start-condition check whose condition now holds starts and changes nothing.
func TestSpawnWithdrawWaitingIsFinalForTheStartConditionCheck_t12551(t *testing.T) {
	hk := newStartConditionSnapshot(t)
	h, clock := conditionedSpawnHub(t)
	id := waitingWithdrawal(t, h).Request.RequestID
	// A second waiting request keeps the later check reading hk.
	other := waitingSpawnFixture(t, h, 1, []fleet.StartCondition{{Kind: "task", TaskID: "42", State: "merged"}})
	h.checkWaitingSpawns(t.Context())

	if recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane"); recorder.Code != http.StatusOK {
		t.Fatalf("withdrawal status=%d body=%s", recorder.Code, recorder.Body)
	}
	want := []string{"parent", "requester-lane"}
	if lanes := withdrawalNoticeLanes(t, h, id); !slices.Equal(lanes, want) {
		t.Fatalf("withdrawal notices went to %v, want %v", lanes, want)
	}
	stored := func() (row string) {
		t.Helper()
		if err := h.inbox.store.db.QueryRowContext(t.Context(), `SELECT status||'|'||result||'|'||attempt||'|'||deadline_ms||'|'||conditions_met_ms||'|'||condition_result||'|'||terminal_ms||'|'||COALESCE(node_id,'') FROM spawn_operations WHERE request_id=?`, id).Scan(&row); err != nil {
			t.Fatal(err)
		}
		return row
	}
	before := stored()

	hk.setState("42", "merged")
	clock.Advance(waitingSpawnPoll)
	h.checkWaitingSpawns(t.Context())
	if got := spawnStatusOf(t, h, other.Request.RequestID); got.Status != "accepted" {
		t.Fatalf("the check did not release the other request: %s", got.Status)
	}
	if after := stored(); after != before {
		t.Fatalf("the check changed the withdrawn row\nbefore %s\nafter  %s", before, after)
	}
	if lanes := withdrawalNoticeLanes(t, h, id); !slices.Equal(lanes, want) {
		t.Fatalf("notices after another check went to %v, want %v", lanes, want)
	}
}

// An accepted unbound withdrawal tells the same lanes, once each.
func TestSpawnWithdrawWaitingNoticesMatchAccepted_t12551(t *testing.T) {
	h, _ := conditionedSpawnHub(t)
	request := durableSpawnRequest()
	request.Args = append(slices.Clone(request.Args), "--requested-by", "requester-lane")
	if _, _, err := h.inbox.store.claimSpawn(t.Context(), request, "test-job", "parent", h.now().UTC()); err != nil {
		t.Fatal(err)
	}
	if recorder := postWithdraw(t, h, request.RequestID, t14OperatorToken, "requester-lane"); recorder.Code != http.StatusOK {
		t.Fatalf("withdrawal status=%d body=%s", recorder.Code, recorder.Body)
	}
	if lanes := withdrawalNoticeLanes(t, h, request.RequestID); !slices.Equal(lanes, []string{"parent", "requester-lane"}) {
		t.Fatalf("accepted withdrawal notices went to %v", lanes)
	}
}

// betweenReadAndWrite runs step once, between the withdrawal's read of the
// request and its write: the handler first asks the hub's clock for the time of
// that write.
func betweenReadAndWrite(h *HubServer, step func(now time.Time)) (ran *bool) {
	ran = new(bool)
	now := h.now
	h.now = func() time.Time {
		at := now()
		if !*ran {
			*ran = true
			step(at)
		}
		return at
	}
	return ran
}

func TestSpawnWithdrawWaitingReleasedMeanwhile_t12551(t *testing.T) {
	h, _ := conditionedSpawnHub(t)
	task := waitingWithdrawal(t, h)
	id := task.Request.RequestID
	ran := betweenReadAndWrite(h, func(now time.Time) {
		if released, err := h.inbox.store.releaseWaitingSpawn(t.Context(), task, now); err != nil || !released {
			t.Errorf("release fixture: released=%v err=%v", released, err)
		}
	})
	recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if !*ran {
		t.Fatal("the race step did not run")
	}
	if body := withdrawBody(t, recorder); recorder.Code != http.StatusOK || body["status"] != "cancelled" {
		t.Fatalf("withdrawal of a just released request status=%d body=%v", recorder.Code, body)
	}
	// rc 75 at placement is the accepted path's outcome, not the waiting one's.
	if saved := spawnStatusOf(t, h, id); saved.Status != "cancelled" || saved.Outcome.RC != 75 || saved.Outcome.Stage != "placement" {
		t.Fatalf("released request was not withdrawn by the accepted path: %+v", saved)
	}
	if lanes := withdrawalNoticeLanes(t, h, id); !slices.Equal(lanes, []string{"parent", "requester-lane"}) {
		t.Fatalf("notices went to %v", lanes)
	}
}

func TestSpawnWithdrawWaitingEndedMeanwhile_t12551(t *testing.T) {
	h, _ := conditionedSpawnHub(t)
	task := waitingWithdrawal(t, h)
	id := task.Request.RequestID
	ran := betweenReadAndWrite(h, func(now time.Time) {
		if ended, err := h.inbox.store.endWaitingSpawn(t.Context(), task, "refused", "task:42=missing", "fixture", 78, now); err != nil || !ended {
			t.Errorf("end fixture: ended=%v err=%v", ended, err)
		}
	})
	recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if !*ran {
		t.Fatal("the race step did not run")
	}
	if body := withdrawBody(t, recorder); recorder.Code != http.StatusConflict || body["error"] != "spawn_not_pending" || body["status"] != "refused" {
		t.Fatalf("withdrawal of a just ended request status=%d body=%v", recorder.Code, body)
	}
	if saved := spawnStatusOf(t, h, id); saved.Status != "refused" || saved.Outcome.Reason != "task:42=missing" {
		t.Fatalf("withdrawal changed the ended row: %+v", saved)
	}
}

func TestSpawnWithdrawWaitingRefusals_t12551(t *testing.T) {
	h, _ := conditionedSpawnHub(t)
	id := waitingWithdrawal(t, h).Request.RequestID

	// The owner lane is not the submitter here, and neither is a third lane.
	for _, lane := range []string{"parent", "someone-else"} {
		recorder := postWithdraw(t, h, id, t14OperatorToken, lane)
		body := withdrawBody(t, recorder)
		if recorder.Code != http.StatusForbidden || body["error"] != "not_requester" || body["status"] != "" {
			t.Fatalf("withdrawal by %s status=%d body=%v", lane, recorder.Code, body)
		}
	}

	if _, err := h.inbox.store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET claimed_host='machine-a' WHERE request_id=?`, id); err != nil {
		t.Fatal(err)
	}
	recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if body := withdrawBody(t, recorder); recorder.Code != http.StatusConflict || body["error"] != "spawn_abandon_refused" || body["reason"] != "claimed_host" || body["host"] != "machine-a" {
		t.Fatalf("claimed withdrawal status=%d body=%v", recorder.Code, body)
	}
	if saved := spawnStatusOf(t, h, id); saved.Status != "waiting" || saved.ClaimedHost != "machine-a" || saved.Outcome.Reason != "" {
		t.Fatalf("refused withdrawal changed the row: %+v", saved)
	}
	if role := reservationTaskRole(t, h, id); !role.Valid {
		t.Fatal("refused withdrawal released the reservation")
	}
	if lanes := withdrawalNoticeLanes(t, h, id); len(lanes) != 0 {
		t.Fatalf("refused withdrawal told %v", lanes)
	}
}

func TestSpawnWithdrawWaitingStoreErrorAnswersUnavailable_t12551(t *testing.T) {
	h, _ := conditionedSpawnHub(t)
	id := waitingWithdrawal(t, h).Request.RequestID
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `CREATE TRIGGER reject_end BEFORE UPDATE OF status ON spawn_operations BEGIN SELECT RAISE(FAIL, 'fixture store outage'); END`); err != nil {
		t.Fatal(err)
	}
	recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane")
	if body := withdrawBody(t, recorder); recorder.Code != http.StatusServiceUnavailable || body["error"] != "store_unavailable" {
		t.Fatalf("withdrawal on a failing store status=%d body=%v", recorder.Code, body)
	}
	if saved := spawnStatusOf(t, h, id); saved.Status != "waiting" {
		t.Fatalf("failed withdrawal left status %s", saved.Status)
	}
}

// The loop ledger closes a request its check counted, and counts no end for one
// no check has seen.
func TestSpawnWithdrawWaitingClosesItsLoopItem_t12551(t *testing.T) {
	for _, tc := range []struct {
		name    string
		checked bool
		want    int
	}{{"after a check", true, 1}, {"before any check", false, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			newStartConditionSnapshot(t)
			h, _ := conditionedSpawnHub(t)
			id := waitingWithdrawal(t, h).Request.RequestID
			if tc.checked {
				h.checkWaitingSpawns(t.Context())
			}
			if recorder := postWithdraw(t, h, id, t14OperatorToken, "requester-lane"); recorder.Code != http.StatusOK {
				t.Fatalf("withdrawal status=%d body=%s", recorder.Code, recorder.Body)
			}
			if got := h.loopSnapshot()[loopSpawnCoordinator]; int(got.Made) != tc.want || int(got.Done) != tc.want {
				t.Fatalf("made=%d done=%d, want %d and %d", got.Made, got.Done, tc.want, tc.want)
			}
		})
	}
}
