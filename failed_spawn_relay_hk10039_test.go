package panewire

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
	"github.com/mgh3326/panewire/internal/fleet"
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
	sent := relayedFailedSpawnLosses(t, fixedJobStore{})
	if len(sent) != 1 {
		t.Fatalf("relayed job.lost events = %d", len(sent))
	}
	got := sent[0]
	if got.JobID != "j" || got.OwnerLane != "owner" || got.AgentLabel != "agent-j" || got.Epoch != 1 || !got.Final || got.Reason != fleet.SweepFailedSpawn || got.PaneID != "p-j" {
		t.Fatalf("relayed = %+v", got)
	}
}

// The end of a job hk already holds completed sends the hub no loss.
func TestFailedSpawnOfACompletedRecordRelaysNoLoss(t *testing.T) {
	if sent := relayedFailedSpawnLosses(t, fixedJobStore{state: "completed"}); len(sent) != 0 {
		t.Fatalf("relayed = %+v", sent)
	}
}

// relayedFailedSpawnLosses runs one pass over a day-old failed spawn and returns
// the job.lost events the node's relay would send.
func relayedFailedSpawnLosses(t *testing.T, jobStore fleet.JobStore) []hubScannedRelayEvent {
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
	if err := (&fleet.TaskPaneSweeper{}).Pass(t.Context(), app); err != nil {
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
