package panewire

import (
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 7362: one stop, one hand-over decision. A stop is its quota window, and an
// announced stop also carries the pane state it was seen in: two different
// sequences are two stops.

// seedFailedHandover stores a failed hand-over row for job, as a refused stop
// leaves it: durable, final, and with the owner already told once.
func seedFailedHandover(t *testing.T, f *quotaReplaceFixture, job string, exhaustion poolExhaustion, stopSeq *int64) {
	t.Helper()
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	row := poolAction{ID: id, Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionRefused, Data: poolActionData{
		Owner: "parent", Kind: poolActionKindHandover,
		Handover: &poolHandover{Pool: exhaustion.Pool, Cause: exhaustion.Cause, Account: exhaustion.Account, Reset: exhaustionResetUnix(exhaustion),
			StopSeq: stopSeq, Outcome: handoverFailed, Reason: handoverDirty},
	}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
}

func TestStopHandedOverFailedMatchesOnlyTheSameStop_t7362(t *testing.T) {
	seq := func(v int64) *int64 { return &v }
	window := window5h()
	nextWindow := window
	nextWindow.Reset = window.Reset.Add(time.Hour)
	for _, tc := range []struct {
		name      string
		stored    *int64
		queried   *int64
		exhaust   poolExhaustion
		wantMatch bool
	}{
		{"a sweep row, the same sweep", nil, nil, window, true},
		{"a sweep row, an announced stop in the window", nil, seq(5), window, true},
		{"an announced row, the same sequence", seq(5), seq(5), window, true},
		{"an announced row, the pane moved on", seq(5), seq(7), window, false},
		{"an announced row, a sweep in the window", seq(5), nil, window, true},
		{"the next quota window", nil, nil, nextWindow, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "one-stop-job"
			f := handoverFixture(t, job, 1, 0)
			seedFailedHandover(t, f, job, window, tc.stored)
			tc.exhaust.StopSeq = tc.queried
			got, err := f.hub.stopHandedOverFailed(t.Context(), job, tc.exhaust)
			if err != nil || got != tc.wantMatch {
				t.Fatalf("stopHandedOverFailed=%v err=%v, want %v", got, err, tc.wantMatch)
			}
		})
	}
}

// A pane-state refusal names its rule in the owner's notice, with what the hub
// will and will not do next.
func TestPoolHandoverPaneChangeRefusalNamesItsRule_t7362(t *testing.T) {
	const job = "pane-changed-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub),
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "idle"),
		idlePane(job, "/work/project.checkout", "idle"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpRefused, "replayed": false, "reason": handoverPaneChanged}},
	); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Data.Handover.Reason != handoverPaneChanged {
		t.Fatalf("rows=%+v, want the refusal's own reason kept", rows)
	}
	lines := ownerLines(t, f.hub, "pool-handover:")
	if len(lines) != 1 || !strings.Contains(lines[0], "("+handoverPaneChanged+")") || !strings.Contains(lines[0], "will not retry") {
		t.Fatalf("notice=%q, want the pane_changed reason and that the hub will not retry", lines)
	}
}
