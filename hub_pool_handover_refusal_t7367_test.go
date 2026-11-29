package panewire

import (
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestRefusedStopDecisionSurvivesReannouncementAndHubRestart_t7367(t *testing.T) {
	const job = "refusal-redecide-7367"
	f := handoverFixture(t, job, 1, 0)
	seq := int64(7)
	exhaustion := poolExhaustion{
		Pool: "claude", Account: "acct", Cause: "quota_stop", Reset: time.Unix(1_800_000_000, 0).UTC(),
		StopSeq: &seq, StopEvent: "event-original", StopAttempt: "00002-job.spawned.json",
	}
	if result := f.hub.refuseAnnouncedHandover(t.Context(), exhaustion, f.holder, "implementer", handoverDirty); result.action != poolJobNotified {
		t.Fatalf("first refusal=%+v, want one owner notice", result)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 {
		t.Fatalf("refusal rows=%+v err=%v, want one durable row", rows, err)
	}
	stored := rows[0].Data.Handover
	if stored.Account != exhaustion.Account || stored.Reset != exhaustionResetUnix(exhaustion) || stored.Attempt != exhaustion.StopAttempt {
		t.Fatalf("refusal identity=%+v, want account, reset and attempt persisted", stored)
	}

	restartPoolActionHub(t, f)
	exhaustion.StopEvent = "event-after-restart"
	if result := f.hub.queueImplementerHandover(t.Context(), exhaustion, f.holder, fleet.Spawn{}, nil, nil, "", false); result.why != handedOverStopWhy {
		t.Fatalf("re-announced refused stop=%+v, want the original decision to suppress it", result)
	}
	rows, err = f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows after reannouncement=%+v err=%v, want the original row only", rows, err)
	}
	if lines := ownerLines(t, f.hub, "pool-exhausted:"); len(lines) != 1 {
		t.Fatalf("owner decisions=%q, want exactly the original notice", lines)
	}
}

func TestRefusedStopIdentityAllowsANewStopOrAttempt_t7367(t *testing.T) {
	const job = "refusal-identity-7367"
	f := handoverFixture(t, job, 1, 0)
	seq := int64(7)
	exhaustion := poolExhaustion{
		Pool: "claude", Account: "acct", Cause: "quota_stop", Reset: time.Unix(1_800_000_000, 0).UTC(),
		StopSeq: &seq, StopEvent: "event-original", StopAttempt: "00002-job.spawned.json",
	}
	if result := f.hub.refuseAnnouncedHandover(t.Context(), exhaustion, f.holder, "implementer", handoverDirty); result.action != poolJobNotified {
		t.Fatalf("refusal=%+v", result)
	}
	for _, tc := range []struct {
		name    string
		mutate  func(*poolExhaustion)
		wantHit bool
	}{
		{"same stop, new event id", func(e *poolExhaustion) { e.StopEvent = "event-new" }, true},
		{"new stop sequence", func(e *poolExhaustion) { n := int64(8); e.StopSeq = &n }, false},
		{"new attempt", func(e *poolExhaustion) { e.StopAttempt = "00009-job.reprompted.json" }, false},
		{"new reset", func(e *poolExhaustion) { e.Reset = e.Reset.Add(time.Hour) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := exhaustion
			tc.mutate(&query)
			got, err := f.hub.stopHandedOverFailed(t.Context(), job, query)
			if err != nil || got != tc.wantHit {
				t.Fatalf("stop decision match=%v err=%v, want %v", got, err, tc.wantHit)
			}
		})
	}
}
