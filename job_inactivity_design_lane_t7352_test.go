package panewire

import (
	"context"
	"strings"
	"testing"
	"time"
)

// runStallDesignScan drives the unrecognised-stall path of an idle job on pane
// workspace:pane-1 (owner "owner") through the same three scans as
// TestStallSafetyActiveJobExamination, and returns the hk examination notes.
// configure may adjust the manager before the scans run.
func runStallDesignScan(t *testing.T, rig *roleStopRig, configure func(*stallSafetyManager)) []string {
	t.Helper()
	ctx := context.Background()
	rig.observe("idle", 1, rig.now)
	var notes []string
	rig.q.hk.note = func(_ context.Context, key, job, body string) error {
		notes = append(notes, key+" "+job+" "+body)
		return nil
	}
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) {
		return strings.Repeat("x", 3000) + "\nlast screen lines\x1b[0m", nil
	}
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	if configure != nil {
		configure(m)
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	for _, at := range []time.Time{rig.now, rig.now.Add(31 * time.Minute), rig.now.Add(32 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
			t.Fatal(err)
		}
	}
	return notes
}

// stallNoticesByLane splits the events a stall enqueued: the design lane's
// notices, the owner's notices, and whether the owner received a blocked event.
func stallNoticesByLane(events []hubScannedRelayEvent, design, owner string) (designNotices, ownerNotices []hubScannedRelayEvent, blockedToOwner bool) {
	for _, e := range events {
		switch e.HubActiveJob.OwnerLane {
		case design:
			designNotices = append(designNotices, e)
		case owner:
			ownerNotices = append(ownerNotices, e)
			if e.NotifyType == "blocked" {
				blockedToOwner = true
			}
		}
	}
	return designNotices, ownerNotices, blockedToOwner
}

// stallNoticeKey is the examination key a notice names: the hash after
// "stall-examination/" in a design notice, or after "(examination " in an
// owner info line.
func stallNoticeKey(t *testing.T, text string) string {
	t.Helper()
	for _, marker := range []string{"stall-examination/", "(examination "} {
		if i := strings.Index(text, marker); i >= 0 {
			rest := text[i+len(marker):]
			if j := strings.IndexAny(rest, ":) "); j >= 0 {
				return rest[:j]
			}
			return rest
		}
	}
	t.Fatalf("notice names no examination key: %q", text)
	return ""
}

func TestStallDesignLaneRouting(t *testing.T) {
	t.Run("owner gets one info line, design lane the blocked event", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
		stallSafetyWatcherJournal(t, rig)
		runStallDesignScan(t, rig, nil)
		design, info, blockedToOwner := stallNoticesByLane(rig.owner, "panewire-design", "owner")
		if len(rig.owner) != 2 || len(design) != 1 || len(info) != 1 || blockedToOwner {
			t.Fatalf("events=%+v", rig.owner)
		}
		if design[0].NotifyType != "blocked" || design[0].PaneID != "workspace:pane-1" || !validLaneEventText(design[0].Text) {
			t.Fatalf("design event=%+v", design[0])
		}
		for _, want := range []string{"[stall] job job-active pane workspace:pane-1 owner owner idle 31 min examination stall-examination/", "last screen lines"} {
			if !strings.Contains(design[0].Text, want) {
				t.Fatalf("design text %q lacks %q", design[0].Text, want)
			}
		}
		if info[0].NotifyType != "info" || !strings.HasPrefix(info[0].Text, "[stall] job-active pane workspace:pane-1: idle 31 min, not recognised; panewire-design has it (examination ") {
			t.Fatalf("owner info=%+v", info[0])
		}
		if dk, ik := stallNoticeKey(t, design[0].Text), stallNoticeKey(t, info[0].Text); dk == "" || dk != ik {
			t.Fatalf("design key %q, owner key %q", dk, ik)
		}
	})

	t.Run("design lane as owner gets exactly one event", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
		stallSafetyWatcherJournal(t, rig)
		runStallDesignScan(t, rig, func(m *stallSafetyManager) { m.designLane = "owner" })
		if len(rig.owner) != 1 || rig.owner[0].HubActiveJob.OwnerLane != "owner" || rig.owner[0].NotifyType != "blocked" || !strings.Contains(rig.owner[0].Text, "owner owner idle") {
			t.Fatalf("events=%+v", rig.owner)
		}
	})
}

func TestStallWorkerWaitingOnOwnLane(t *testing.T) {
	for _, tc := range []struct {
		name    string
		askAgo  time.Duration
		stalled bool
	}{
		// The worker asked its owner after its last delivery (the spawn an hour
		// ago): it is waiting, so nothing is sent.
		{name: "ask after last delivery", askAgo: 20 * time.Minute, stalled: false},
		// The ask predates the spawn, so it is not waiting on anything now.
		{name: "ask before last delivery", askAgo: 2 * time.Hour, stalled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "blocked", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-ask", Text: "need a decision", Epoch: 1, CreatedAt: rig.now.Add(-tc.askAgo).UTC().Format(time.RFC3339)}); err != nil {
				t.Fatal(err)
			}
			notes := runStallDesignScan(t, rig, nil)
			if tc.stalled {
				if design, info, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner"); len(design) != 1 || len(info) != 1 {
					t.Fatalf("stalled worker events=%+v", rig.owner)
				}
				return
			}
			if len(rig.owner) != 0 {
				t.Fatalf("waiting worker got events: %+v", rig.owner)
			}
			if len(notes) == 0 || !strings.Contains(notes[len(notes)-1], "worker waiting on its own lane") {
				t.Fatalf("examination did not record the wait: %v", notes)
			}
		})
	}
}

func TestLaneOwnerAskAt(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	at := func(d time.Duration) string { return base.Add(d).Format(time.RFC3339) }
	records := []emitRecord{
		{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: "p1", EventID: "emit-old", CreatedAt: at(0)},
		{Type: "lane.event", NotifyType: "info", OwnerLane: "owner", PaneID: "p1", EventID: "emit-info", CreatedAt: at(time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "owner", PaneID: "p2", EventID: "emit-other-pane", CreatedAt: at(2 * time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "elsewhere", PaneID: "p1", EventID: "emit-other-lane", CreatedAt: at(2 * time.Minute)},
		{Type: "lane.event", NotifyType: "blocked", OwnerLane: "owner", PaneID: "p1", EventID: "stall:abc", CreatedAt: at(3 * time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "owner", PaneID: "p1", EventID: "emit-no-time", CreatedAt: "not a time"},
		{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: "p1", EventID: "emit-ready", CreatedAt: at(4 * time.Minute)},
	}
	for _, r := range records {
		r.Epoch = 1
		if _, err := writeLaneEmitRecord(root, r); err != nil {
			t.Fatal(err)
		}
	}
	got, ok, err := laneOwnerAskAt(root, "p1", "owner")
	if err != nil || !ok || !got.Equal(base.Add(4*time.Minute)) {
		t.Fatalf("newest ask=%v ok=%t err=%v", got, ok, err)
	}
	if _, ok, err := laneOwnerAskAt(root, "p3", "owner"); err != nil || ok {
		t.Fatalf("unknown pane: ok=%t err=%v", ok, err)
	}
	if _, ok, err := laneOwnerAskAt(t.TempDir(), "p1", "owner"); err != nil || ok {
		t.Fatalf("no events-lane dir: ok=%t err=%v", ok, err)
	}
}

func TestStallDesignTextIsBounded(t *testing.T) {
	key := strings.Repeat("a", 64)
	text := stallDesignText("job-x", "w:p", "owner", 45, key, strings.Repeat("screen ", 2000)+"tail")
	if !validLaneEventText(text) || len(text) > laneEventTextLimit || !strings.HasSuffix(text, "tail") {
		t.Fatalf("len=%d", len(text))
	}
	if !strings.HasPrefix(text, "[stall] job job-x pane w:p owner owner idle 45 min examination stall-examination/"+key+": ") {
		t.Fatalf("prefix lost: %.200q", text)
	}
}
