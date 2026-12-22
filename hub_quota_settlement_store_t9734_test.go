package panewire

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

var quotaSettlementStart = time.UnixMilli(1_700_000_000_000).UTC()

// quotaOwed is a complete row whose successor fields all carry tag, so a row
// mixed from two savers is visible.
func quotaOwed(job, tag string) quotaSettlement {
	return quotaSettlement{
		quotaSettlementKey: quotaSettlementKey{Job: job, Node: "node-a", Epoch: 3},
		Successor:          "successor-" + tag, SuccessorRequest: "request-" + tag, EndReason: "reason-" + tag,
		Data: quotaSettlementData{Label: "label-" + tag, Owner: "owner-" + tag, SpawnRequest: "spawn-" + tag},
	}
}

func quotaSave(t *testing.T, s *laneInboxStore, owed quotaSettlement, at time.Time) quotaSettlement {
	t.Helper()
	stored, err := s.saveQuotaSettlement(t.Context(), owed, at)
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func quotaDue(t *testing.T, s *laneInboxStore, limit int) []quotaSettlement {
	t.Helper()
	rows, err := s.dueQuotaSettlements(t.Context(), limit, false)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func quotaSettlementJobs(rows []quotaSettlement) []string {
	var jobs []string
	for _, row := range rows {
		jobs = append(jobs, row.Job)
	}
	return jobs
}

func TestQuotaSettlementSaveReplacesOnlyAnUnconfirmedRow_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		later := quotaSettlementStart.Add(time.Second)
		in := quotaOwed("job-a", "one")
		in.Confirmed, in.CreatedMS, in.UpdatedMS = true, 7, 7 // ignored by save
		want := quotaOwed("job-a", "one")
		want.CreatedMS, want.UpdatedMS = quotaSettlementStart.UnixMilli(), quotaSettlementStart.UnixMilli()
		if got := quotaSave(t, s, in, quotaSettlementStart); got != want {
			t.Fatalf("first save = %+v, want %+v", got, want)
		}

		want = quotaOwed("job-a", "two")
		want.CreatedMS, want.UpdatedMS = quotaSettlementStart.UnixMilli(), later.UnixMilli()
		if got := quotaSave(t, s, quotaOwed("job-a", "two"), later); got != want {
			t.Fatalf("replace = %+v, want %+v", got, want)
		}

		if ok, err := s.confirmQuotaSettlement(t.Context(), want.quotaSettlementKey, want.SuccessorRequest); err != nil || !ok {
			t.Fatalf("confirm = %v, %v", ok, err)
		}
		want.Confirmed = true
		if got := quotaSave(t, s, quotaOwed("job-a", "three"), later.Add(time.Second)); got != want {
			t.Fatalf("save over a confirmed row = %+v, want it unchanged %+v", got, want)
		}
		if rows := quotaDue(t, s, 10); !slices.Equal(rows, []quotaSettlement{want}) {
			t.Fatalf("stored = %+v, want %+v", rows, want)
		}

		// Node and epoch are part of the key.
		otherNode, otherEpoch := quotaOwed("job-a", "node"), quotaOwed("job-a", "epoch")
		otherNode.Node, otherEpoch.Epoch = "node-b", 4
		quotaSave(t, s, otherNode, later)
		quotaSave(t, s, otherEpoch, later)
		if rows := quotaDue(t, s, 10); len(rows) != 3 {
			t.Fatalf("rows = %+v, want one per key", rows)
		}
	})
}

// The store is closed, so a save that reached the database would return its
// error and not the refusal.
func TestQuotaSettlementSaveRefusesIncompleteRows_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		if err := s.close(); err != nil {
			t.Fatal(err)
		}
		for name, clear := range map[string]func(*quotaSettlement){
			"job":               func(q *quotaSettlement) { q.Job = "" },
			"node":              func(q *quotaSettlement) { q.Node = "" },
			"epoch":             func(q *quotaSettlement) { q.Epoch = 0 },
			"successor":         func(q *quotaSettlement) { q.Successor = "" },
			"successor request": func(q *quotaSettlement) { q.SuccessorRequest = "" },
			"end reason":        func(q *quotaSettlement) { q.EndReason = "" },
		} {
			owed := quotaOwed("job-a", "one")
			clear(&owed)
			if _, err := s.saveQuotaSettlement(t.Context(), owed, quotaSettlementStart); !errors.Is(err, errQuotaSettlementIncomplete) {
				t.Errorf("empty %s: err = %v, want the refusal", name, err)
			}
		}
	})
}

func TestQuotaSettlementConfirmAndDeleteMatchTheSuccessorRequest_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		row := quotaSave(t, s, quotaOwed("job-a", "one"), quotaSettlementStart)
		key := row.quotaSettlementKey
		otherNode, otherEpoch := key, key
		otherNode.Node, otherEpoch.Epoch = "node-b", 4
		for _, miss := range []struct {
			key     quotaSettlementKey
			request string
		}{{key, "request-other"}, {otherNode, row.SuccessorRequest}, {otherEpoch, row.SuccessorRequest}} {
			if ok, err := s.confirmQuotaSettlement(t.Context(), miss.key, miss.request); err != nil || ok {
				t.Fatalf("confirm %+v %s = %v, %v; want no match", miss.key, miss.request, ok, err)
			}
			if err := s.deleteQuotaSettlement(t.Context(), miss.key, miss.request); err != nil {
				t.Fatal(err)
			}
		}
		if rows := quotaDue(t, s, 10); !slices.Equal(rows, []quotaSettlement{row}) {
			t.Fatalf("after misses = %+v, want %+v", rows, row)
		}
		// The second confirm changes nothing and still matches (hk 9734).
		for i := range 2 {
			if ok, err := s.confirmQuotaSettlement(t.Context(), key, row.SuccessorRequest); err != nil || !ok {
				t.Fatalf("confirm %d = %v, %v", i, ok, err)
			}
		}
		for i := range 2 { // deleting a missing row is not an error
			if err := s.deleteQuotaSettlement(t.Context(), key, row.SuccessorRequest); err != nil {
				t.Fatalf("delete %d: %v", i, err)
			}
		}
		if rows := quotaDue(t, s, 10); len(rows) != 0 {
			t.Fatalf("after delete = %+v", rows)
		}
	})
}

func TestQuotaSettlementDueOrderFollowsUpdatesAndDefer_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		// Saved out of key order: job-a is the newest, job-b and job-c tie.
		quotaSave(t, s, quotaOwed("job-c", "one"), quotaSettlementStart)
		quotaSave(t, s, quotaOwed("job-a", "one"), quotaSettlementStart.Add(time.Second))
		quotaSave(t, s, quotaOwed("job-b", "one"), quotaSettlementStart)
		if got := quotaSettlementJobs(quotaDue(t, s, 10)); !slices.Equal(got, []string{"job-b", "job-c", "job-a"}) {
			t.Fatalf("due = %v", got)
		}
		if got := quotaSettlementJobs(quotaDue(t, s, 2)); !slices.Equal(got, []string{"job-b", "job-c"}) {
			t.Fatalf("due limit 2 = %v", got)
		}
		at := quotaSettlementStart.Add(time.Minute)
		if err := s.deferQuotaSettlement(t.Context(), quotaOwed("job-b", "one").quotaSettlementKey, at); err != nil {
			t.Fatal(err)
		}
		rows := quotaDue(t, s, 10)
		if got := quotaSettlementJobs(rows); !slices.Equal(got, []string{"job-c", "job-a", "job-b"}) {
			t.Fatalf("due after defer = %v", got)
		}
		if last := rows[2]; last.UpdatedMS != at.UnixMilli() || last.CreatedMS != quotaSettlementStart.UnixMilli() {
			t.Fatalf("deferred row = %+v", last)
		}
	})
}

func TestQuotaSettlementConcurrentSavesLeaveOneRow_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		for round := range 20 {
			job := "job-" + string(rune('a'+round))
			var wg sync.WaitGroup
			var got [2]quotaSettlement
			var errs [2]error
			start := make(chan struct{})
			for i, tag := range []string{"one", "two"} {
				wg.Go(func() {
					<-start
					got[i], errs[i] = s.saveQuotaSettlement(t.Context(), quotaOwed(job, tag), quotaSettlementStart)
				})
			}
			close(start)
			wg.Wait()
			if err := errors.Join(errs[0], errs[1]); err != nil {
				t.Fatal(err)
			}
			var stored []quotaSettlement
			for _, row := range quotaDue(t, s, 100) {
				if row.Job == job {
					stored = append(stored, row)
				}
			}
			whole := func(row quotaSettlement) bool {
				for _, tag := range []string{"one", "two"} {
					want := quotaOwed(job, tag)
					want.CreatedMS, want.UpdatedMS = quotaSettlementStart.UnixMilli(), quotaSettlementStart.UnixMilli()
					if row == want {
						return true
					}
				}
				return false
			}
			if len(stored) != 1 || !whole(stored[0]) || !whole(got[0]) || !whole(got[1]) {
				t.Fatalf("round %d: stored %+v, returned %+v", round, stored, got)
			}
		}
	})
}

func TestQuotaSettlementSurvivesReopen_t9734(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		s := open()
		open1 := quotaSave(t, s, quotaOwed("job-a", "one"), quotaSettlementStart)
		done := quotaSave(t, s, quotaOwed("job-b", "one"), quotaSettlementStart)
		if ok, err := s.confirmQuotaSettlement(t.Context(), done.quotaSettlementKey, done.SuccessorRequest); err != nil || !ok {
			t.Fatalf("confirm = %v, %v", ok, err)
		}
		done.Confirmed = true
		if err := s.close(); err != nil {
			t.Fatal(err)
		}
		if rows := quotaDue(t, open(), 10); !slices.Equal(rows, []quotaSettlement{open1, done}) {
			t.Fatalf("after reopen = %+v", rows)
		}
	})
}
