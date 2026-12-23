package panewire

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/jobowner"
)

// fixedJobStore is an hk that holds one state for every job, and no record when
// the state is empty.
type fixedJobStore struct{ state string }

func (fixedJobStore) Claim(context.Context, string, string, string) error { return nil }

func (fixedJobStore) Put(context.Context, string, map[string]any) error { return nil }

func (s fixedJobStore) Get(context.Context, string) (map[string]any, error) {
	if s.state == "" {
		return nil, fleet.ErrJobNotFound
	}
	return map[string]any{"state": s.state}, nil
}

// emptyHerdrRunner lists no agent, pane, tab or workspace.
type emptyHerdrRunner struct{}

func (emptyHerdrRunner) Run(_ context.Context, c fleet.Command) fleet.Result {
	if c.Name == "herdr" && len(c.Args) > 1 && c.Args[1] == "list" {
		return fleet.Result{Out: `{"result":{"` + c.Args[0] + `s":[]}}`}
	}
	return fleet.Result{}
}

// The final job.lost the pane sweep writes for a failed spawn (hk 10039) is one
// the node's relay sends to the hub, with the job's owner lane.
func TestFailedSpawnFinalLossReachesTheRelay(t *testing.T) {
	// Epoch 2 as well as 1: the relay takes an absent epoch for 1.
	for _, epoch := range []uint64{1, 2} {
		sent := relayedFailedSpawnLosses(t, fixedJobStore{}, epoch, nil)
		if len(sent) != 1 {
			t.Fatalf("epoch %d: relayed job.lost events = %d", epoch, len(sent))
		}
		got := sent[0]
		if got.JobID != "j" || got.OwnerLane != "owner" || got.AgentLabel != "agent-j" || got.Epoch != epoch || !got.Final || got.Reason != fleet.SweepFailedSpawn || got.PaneID != "p-j" {
			t.Fatalf("epoch %d: relayed = %+v", epoch, got)
		}
	}
}

// A hub revocation that lands while the end is being written takes the job: the
// node sends no loss for it.
func TestFailedSpawnRevokedDuringItsEndRelaysNoLoss(t *testing.T) {
	revoke := func(jobs string) {
		if err := jobowner.Revoke(jobs, "j", 2); err != nil {
			t.Fatal(err)
		}
	}
	if sent := relayedFailedSpawnLosses(t, fixedJobStore{}, 1, revoke); len(sent) != 0 {
		t.Fatalf("relayed = %+v", sent)
	}
}

// The end of a job hk already holds completed sends the hub no loss.
func TestFailedSpawnOfACompletedRecordRelaysNoLoss(t *testing.T) {
	if sent := relayedFailedSpawnLosses(t, fixedJobStore{state: "completed"}, 1, nil); len(sent) != 0 {
		t.Fatalf("relayed = %+v", sent)
	}
}

// relayedFailedSpawnLosses runs one pass over a day-old failed spawn of the
// given owner epoch and returns the job.lost events the node's relay would send.
// beforeLoss, if set, runs right before the pass appends its job.lost.
func relayedFailedSpawnLosses(t *testing.T, jobStore fleet.JobStore, epoch uint64, beforeLoss func(jobs string)) []hubScannedRelayEvent {
	t.Helper()
	root := t.TempDir()
	// No producer may reach the developer's hk.
	t.Setenv("HOME", root)
	t.Setenv("PANEWIRE_HK_ENV", filepath.Join(root, "absent-hk.env"))
	t.Setenv("HANDOFFKEEP_URL", "")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "")
	jobs := filepath.Join(root, "work", "herdr-inbox", "jobs")
	ledger := &arbiter.Store{DB: arbiter.StatePath(filepath.Join(root, ".local", "share")), Inbox: jobs}
	if _, err := ledger.Claim(t.Context(), arbiter.Claim{Job: "j", Lane: "owner", T: "T1", Role: "implementer", TaskID: "42", AgentLabel: "agent-j"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.AppendEvent(t.Context(), "j", "job.cleanup_pending", map[string]any{"pane_id": "p-j"}, nil); err != nil {
		t.Fatal(err)
	}
	if epoch > 1 {
		if err := jobowner.Assign(jobs, "j", epoch); err != nil {
			t.Fatal(err)
		}
	}
	policy, err := fleet.LoadPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	app := &fleet.App{
		Runner: emptyHerdrRunner{}, Policy: policy, Home: root, Jobs: jobs, Arbiter: ledger, JobStore: jobStore,
		Now:   func() time.Time { return time.Now().Add(25 * time.Hour) },
		Sleep: func(context.Context, time.Duration) error { return nil },
		Out:   io.Discard, Err: io.Discard,
	}
	sweeper := &fleet.TaskPaneSweeper{}
	if beforeLoss != nil {
		sweeper.BeforeFailedSpawnLoss = func() { beforeLoss(jobs) }
	}
	if err := sweeper.Pass(t.Context(), app); err != nil {
		t.Fatal(err)
	}
	var sent []hubScannedRelayEvent
	for _, event := range scanHubRelayEvents(filepath.Dir(jobs)) {
		if event.Kind == "job.lost" {
			sent = append(sent, event)
		}
	}
	return sent
}
