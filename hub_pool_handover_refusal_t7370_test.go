package panewire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestLegacyRefusalMatchesItsStopAfterUpgrade_t7370(t *testing.T) {
	const job = "refusal-legacy-7370"
	f := handoverFixture(t, job, 1, 0)
	seq := int64(7)
	exhaustion := poolExhaustion{
		Pool: "claude", Account: "acct", Cause: "quota_stop", Reset: time.Unix(1_800_000_000, 0).UTC(),
		StopSeq: &seq, StopEvent: "event-current", StopAttempt: "00002-job.spawned.json",
	}
	if result := f.hub.notifyPoolExhaustedAs(t.Context(), exhaustion, f.holder, "implementer", handoverDirty, poolStopNoticeID(job, "event-legacy")); !result.acted() {
		t.Fatalf("seed legacy notice=%+v", result)
	}
	row := poolAction{ID: "legacy-refusal-7370", Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionDone, Data: poolActionData{
		Owner: "parent", Kind: poolActionKindRefusal,
		Handover: &poolHandover{Pool: "claude", Cause: "quota_stop", StopSeq: &seq, Outcome: handoverFailed, Reason: handoverDirty},
	}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now()); err != nil {
		t.Fatal(err)
	}
	if result := f.hub.queueImplementerHandover(t.Context(), exhaustion, f.holder, fleet.Spawn{}, nil, nil, "", false); result.why != handedOverStopWhy {
		t.Fatalf("same stop after upgrade=%+v, want refusal to suppress it", result)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%+v err=%v, want only the legacy refusal", rows, err)
	}
	if notices := ownerLines(t, f.hub, "pool-exhausted:"); len(notices) != 1 {
		t.Fatalf("owner notices=%q, want no duplicate notice", notices)
	}
}

func TestConfirmedReboundSettlesWhenCloseAttemptIsUnavailable_t7370(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status map[string]any
		error  bool
		why    string
	}{
		{name: "close status failure", error: true, why: "close_status_unavailable"},
		{name: "empty attempt", status: map[string]any{"state": nodeCloseOpNone, "attempt": ""}, why: "attempt_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "refusal-rebound-7370"
			f := announcedFixture(t, job)
			f.hub.handoverInputs = func(_ context.Context, _ string) handoverInputs {
				return handoverInputs{bound: "another-job"}
			}
			serve := func() {
				command := nodeCommandRead(t, f.node)
				if string(command["op"]) != `"pane.close_status"` {
					t.Fatalf("command=%s, want pane.close_status", command["op"])
				}
				if tc.error {
					nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "close_failed"})
				} else {
					nodeCommandReplyTo(t, f.node, command, map[string]any{"result": tc.status})
				}
			}
			settled, filed := deliver(t, f, stopEvent(job, "ev-rebound"), serve)
			if settled != 1 || filed != 0 {
				t.Fatalf("settled=%d filed=%d, want settled refusal", settled, filed)
			}
			rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
			if err != nil || len(rows) != 1 || rows[0].Data.Kind != poolActionKindRefusal || rows[0].Data.Handover.Reason != tc.why {
				t.Fatalf("rows=%+v err=%v, want refusal reason %q", rows, err, tc.why)
			}
			notices := ownerLines(t, f.hub, "pool-exhausted:")
			if len(notices) != 1 || !strings.Contains(notices[0], tc.why) {
				t.Fatalf("owner notices=%q, want one notice with reason %q", notices, tc.why)
			}
			settled, filed = deliver(t, f, stopEvent(job, "ev-rebound"), nil)
			if settled != 1 || filed != 0 || len(ownerLines(t, f.hub, "pool-exhausted:")) != 1 {
				t.Fatalf("replay settled=%d filed=%d notices=%q", settled, filed, ownerLines(t, f.hub, "pool-exhausted:"))
			}
		})
	}
}
