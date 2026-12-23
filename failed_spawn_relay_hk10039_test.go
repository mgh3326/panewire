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

// unrecordedJobStore is an hk with no record of any job.
type unrecordedJobStore struct{}

func (unrecordedJobStore) Claim(context.Context, string, string, string) error { return nil }

func (unrecordedJobStore) Put(context.Context, string, map[string]any) error { return nil }

func (unrecordedJobStore) Get(context.Context, string) (map[string]any, error) {
	return nil, fleet.ErrJobNotFound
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
		Runner: emptyHerdrRunner{}, Policy: policy, Home: root, Jobs: jobs, Arbiter: ledger, JobStore: unrecordedJobStore{},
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
	if len(sent) != 1 {
		t.Fatalf("relayed job.lost events = %d", len(sent))
	}
	got := sent[0]
	if got.JobID != "j" || got.OwnerLane != "owner" || got.AgentLabel != "agent-j" || got.Epoch != 1 || !got.Final || got.Reason != fleet.SweepFailedSpawn || got.PaneID != "p-j" {
		t.Fatalf("relayed = %+v", got)
	}
}
