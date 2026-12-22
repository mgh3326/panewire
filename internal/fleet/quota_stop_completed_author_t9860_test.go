package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func quotaCompletedLedger(t *testing.T, a *App, job string) map[string]string {
	t.Helper()
	dir := filepath.Join(a.Jobs, job, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		got[entry.Name()] = string(b)
	}
	return got
}

func quotaCompletedAttempt(t *testing.T, a *App) string {
	t.Helper()
	attempt, err := CurrentAttempt(a.Jobs, "j")
	if err != nil {
		t.Fatal(err)
	}
	return attempt
}

// Acceptance 1 (hk 9860): a completed ledger on the same pane and attempt
// returns ErrQuotaStopJobCompleted, writes no job.lost, and still matches the
// superseded sentinel other callers drop.
func TestQuotaStopCompletedAuthorAnnounceReturnsCompletedError_t9860(t *testing.T) {
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "I stopped here.\n")
	attempt := quotaCompletedAttempt(t, a)
	putEvent(t, a, "j", "job.completed", map[string]any{})
	before := quotaCompletedLedger(t, a, "j")

	err := AnnounceQuotaStop(context.Background(), a.Jobs, "j", "w:p1", "", attempt, quotastop.Stop{Pool: "claude"})
	if !errors.Is(err, ErrQuotaStopJobCompleted) {
		t.Fatalf("AnnounceQuotaStop on a completed ledger = %v, want ErrQuotaStopJobCompleted", err)
	}
	if !errors.Is(err, errQuotaStopSuperseded) {
		t.Fatalf("ErrQuotaStopJobCompleted must wrap errQuotaStopSuperseded: %v", err)
	}
	after := quotaCompletedLedger(t, a, "j")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("completed announcement changed the ledger: before=%v after=%v", before, after)
	}
}

// Acceptance 2 (hk 9860): every other superseded ledger still drops the
// announcement as nil and writes nothing, as on b210a9bb.
func TestQuotaStopCompletedAuthorOtherLedgersStayDropped_t9860(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events []struct {
			kind    string
			payload map[string]any
		}
		emptyAttempt bool
	}{
		{
			name: "revoked after completion",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.revoked", map[string]any{"pane_id": "w:p1"}},
			},
		},
		{
			name: "reaped after completion",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.reaped", map[string]any{"pane_id": "w:p1"}},
			},
		},
		{
			name: "handed off",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.handed_off", map[string]any{"pane_id": "w:p1"}},
			},
		},
		{
			name: "joined",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.joined", map[string]any{"pane_id": "w:p1"}},
			},
		},
		{
			name: "re-prompted to another attempt",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.reprompted", map[string]any{"pane_id": "w:p1"}},
			},
		},
		{
			name: "other pane",
			events: []struct {
				kind    string
				payload map[string]any
			}{
				{"job.spawned", map[string]any{"pane_id": "w:p2", "label": "agent-a", "role": "implementer", "adopted_from": "brief_sent"}},
			},
		},
		{
			name:         "empty attempt",
			emptyAttempt: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "I stopped here.\n")
			attempt := quotaCompletedAttempt(t, a)
			putEvent(t, a, "j", "job.completed", map[string]any{})
			for _, ev := range tc.events {
				putEvent(t, a, "j", ev.kind, ev.payload)
			}
			if tc.emptyAttempt {
				attempt = ""
			}
			before := quotaCompletedLedger(t, a, "j")
			err := AnnounceQuotaStop(context.Background(), a.Jobs, "j", "w:p1", "", attempt, quotastop.Stop{Pool: "claude"})
			if err != nil {
				t.Fatalf("AnnounceQuotaStop = %v, want nil", err)
			}
			if after := quotaCompletedLedger(t, a, "j"); !reflect.DeepEqual(before, after) {
				t.Fatalf("announcement wrote to the ledger: before=%v after=%v", before, after)
			}
		})
	}
}
