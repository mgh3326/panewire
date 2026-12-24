package panewire

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 10434: the stall net reads a completed job's record through the real
// fleet.ReadJobRecord. The hk endpoint is a tailnet address over plain HTTP,
// which needs no [quota] setting; an httptest server answers every dial the
// test's transport makes, so no connection leaves the test.
func TestStallCompletedJobNewOrderReadsRecordOverTailnetEndpoint(t *testing.T) {
	home := isolateRootSvcCred(t)
	hk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/job-active":
			_, _ = io.WriteString(w, `{"job_id":"job-active","state":"completed","task_id":42}`)
		case "/v1/tasks/42":
			_, _ = io.WriteString(w, `{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(hk.Close)
	routeTailnetDialsTo(t, hk.Listener.Addr().String())
	writeRootSvcCredFile(t, filepath.Join(home, ".config", "panewire", "hk-svc.env"),
		"HANDOFFKEEP_URL=http://100.64.1.2:8080\nHANDOFFKEEP_TOKEN_SVC_PANEWIRE=svc-panewire-token-10434\n")

	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	m.hkJob = fleet.ReadJobRecord
	m.hkTask = func(ctx context.Context, task string) ([]byte, error) { return fleet.HKTaskAnswer(ctx, task) }
	notes := 0
	m.record = func(context.Context, string, string, string) error {
		notes++
		return nil
	}
	reads := 0
	m.read = func(context.Context, string) (string, error) {
		reads++
		return "idle screen\nlast screen lines", nil
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	// A failed read defers the examination; once it has failed for the 10
	// minute grace, the examination proceeds. 41 minutes starts that grace
	// and 55 minutes is past it.
	for _, at := range []time.Duration{41 * time.Minute, 55 * time.Minute} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 0 || len(rig.owner) != 0 {
		t.Fatalf("a completed job with a merged task raised a stall: design=%+v owner=%+v", design, rig.owner)
	}
	if reads != 0 || notes != 0 {
		t.Fatalf("screen reads=%d examination notes=%d, want 0 and 0", reads, notes)
	}
}

// routeTailnetDialsTo replaces http.DefaultTransport for the test with a
// *http.Transport whose every dial lands on target. The hk client clones the
// default transport for plain HTTP, so it must be a *http.Transport.
func routeTailnetDialsTo(t *testing.T, target string) {
	t.Helper()
	previous := http.DefaultTransport
	http.DefaultTransport = &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, target)
	}}
	t.Cleanup(func() { http.DefaultTransport = previous })
}
