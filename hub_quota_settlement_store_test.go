package panewire

import (
	"database/sql"
	"errors"
	"testing"
)

func TestLaneInboxStoreQuotaSettlementLoadsByKey(t *testing.T) {
	forEachLaneInboxBackend(t, func(t *testing.T, open func() *laneInboxStore) {
		store := open()
		want := quotaSave(t, store, quotaOwed("job-a", "closed"), quotaSettlementStart)
		otherNode := quotaOwed(want.Job, "other-node")
		otherNode.Node = "node-b"
		quotaSave(t, store, otherNode, quotaSettlementStart)
		otherEpoch := quotaOwed(want.Job, "other-epoch")
		otherEpoch.Epoch++
		quotaSave(t, store, otherEpoch, quotaSettlementStart)
		quotaSave(t, store, quotaOwed("job-b", "other-job"), quotaSettlementStart)

		key := want.quotaSettlementKey
		if matched, err := store.confirmQuotaSettlement(t.Context(), key, want.SuccessorRequest); err != nil || !matched {
			t.Fatalf("confirm = %v, %v; want a match", matched, err)
		}
		want.Confirmed = true
		if got, err := store.loadQuotaSettlement(t.Context(), key); err != nil || got != want {
			t.Fatalf("load = %+v, %v; want %+v", got, err, want)
		}
		if err := store.deleteQuotaSettlement(t.Context(), key, want.SuccessorRequest); err != nil {
			t.Fatal(err)
		}
		if got, err := store.loadQuotaSettlement(t.Context(), key); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("load after delete = %+v, %v; want sql.ErrNoRows", got, err)
		}
	})
}
