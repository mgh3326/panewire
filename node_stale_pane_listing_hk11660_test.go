package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 11660: the node lists its panes left without use after its own local
// pass, writes the list to ops/stale-panes/<machine>, and no reader takes the
// notice's ledger record for activity. The jobs root is under t.TempDir(),
// herdr and panewire are fixture scripts, and no test writes to the real hk.

func writeStaleLedger(t *testing.T, jobs, job string, at time.Time, kinds ...string) string {
	t.Helper()
	events := filepath.Join(jobs, job, "events")
	if err := os.MkdirAll(events, 0700); err != nil {
		t.Fatal(err)
	}
	for i, kind := range kinds {
		body := fmt.Sprintf(`{"job_id":%q,"seq":%d,"kind":%q,"payload":{"owner_lane":"owner","task_id":"7","role":"builder","pane_id":"p-j","label":%q},"created_at":%q}`,
			job, i+1, kind, job, at.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano))
		path := filepath.Join(events, fmt.Sprintf("%05d-%s.json", i+1, kind))
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	return events
}

// nodeNoteKinds are the node's own notes: each reader below skips them all.
var nodeNoteKinds = []string{fleet.StalePaneToldKind, fleet.LongRunToldKind}

// addStaleRecord appends the node note kind to a ledger of two events, an hour
// after at.
func addStaleRecord(t *testing.T, events string, at time.Time, kind string) {
	t.Helper()
	path := filepath.Join(events, "00003-"+kind+".json")
	body := fmt.Sprintf(`{"seq":3,"kind":%q,"payload":{},"created_at":%q}`, kind, at.Add(time.Hour).Format(time.RFC3339Nano))
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at.Add(time.Hour), at.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
}

func TestNodeStalePaneStepRunsAfterTheLocalPassOnly_hk11660(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CONFIG_HOME"} {
		t.Setenv(name, filepath.Join(root, name))
	}
	t.Setenv("PANEWIRE_HK_ENV", filepath.Join(root, "absent-hk.env"))
	t.Setenv("PANEWIRE_POLICY", "")
	t.Setenv("ARBITER_INBOX_ROOT", "")
	emits := filepath.Join(root, "emits")
	script := func(name, body string) string {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0700); err != nil {
			t.Fatal(err)
		}
		return path
	}
	t.Setenv("HERDR_BIN", script("herdr", `case "$1 $2" in
"agent list") echo '{"result":{"agents":[{"pane_id":"p-j","name":"j","agent_status":"idle"}]}}' ;;
"pane list") echo '{"result":{"panes":[{"pane_id":"p-j","label":"j","name":"j"}]}}' ;;
"workspace list") echo '{"result":{"workspaces":[]}}' ;;
esac
`))
	t.Setenv("PANEWIRE_BIN", script("panewire", `echo "$*" >> '`+emits+"'\n"))

	client := newTaskPaneSweepClient(t, time.Minute)
	client.nodeJobs = &quotaJobs{records: map[string]map[string]any{}}
	client.nodeTaskState = func(context.Context, string) (fleet.TaskStatus, error) {
		return fleet.TaskStatus{State: "developing"}, nil
	}
	client.nodePR = func(context.Context, string) ([]fleet.PRChange, error) { return nil, nil }
	client.outbox = NewMemoryStore(t)
	var writes []string
	client.stalePaneListing.put = func(_ context.Context, key, kind, job, body string) error {
		writes = append(writes, key+" "+kind+" "+job+" "+body)
		return nil
	}
	jobs := filepath.Join(client.jobsInboxRoot, "jobs")
	events := writeStaleLedger(t, jobs, "j", time.Now().Add(-48*time.Hour), "job.claim", "job.spawned")
	untouched := func() {
		t.Helper()
		if _, err := os.Lstat(emits); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a notice was emitted: %v", err)
		}
		if found, _ := filepath.Glob(filepath.Join(events, "*"+fleet.StalePaneToldKind+".json")); len(found) != 0 || len(writes) != 0 {
			t.Fatalf("records %v, writes %v", found, writes)
		}
	}

	if _, code := client.nodePaneSweep(context.Background(), nodePaneSweepArgs{AgeS: 3600}); code != "" {
		t.Fatalf("hub sweep: %q", code)
	}
	untouched()

	client.sweepTaskPanes(context.Background(), client.nodeTaskPaneSweeper())
	sent, err := os.ReadFile(emits)
	if err != nil || strings.Count(string(sent), "\n") != 1 || !strings.Contains(string(sent), "--lane owner --type findings --event-id stale-pane-j-") {
		t.Fatalf("emits = %q %v", sent, err)
	}
	if len(writes) != 1 || !strings.HasPrefix(writes[0], "ops/stale-panes/node-a note  {") || !strings.Contains(writes[0], `"count":1,"panes":[{"job":"j"`) {
		t.Fatalf("writes = %q", writes)
	}
	if found, _ := filepath.Glob(filepath.Join(events, "*"+fleet.StalePaneToldKind+".json")); len(found) != 1 {
		t.Fatalf("records = %v", found)
	}
}

func TestNodeStalePaneListingWritesOnChangeAndDaily_hk11660(t *testing.T) {
	logs := captureListingLogs(t)
	clock := &listingClock{now: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}
	client := newTaskPaneSweepClient(t, time.Minute)
	client.now = clock.Now
	var bodies []string
	fail := false
	client.stalePaneListing.put = func(_ context.Context, _, _, _, body string) error {
		if fail {
			return errors.New("hk down")
		}
		bodies = append(bodies, body)
		return nil
	}
	start := clock.now
	one := []fleet.StalePane{{Job: "j", Owner: "owner", Reason: "no end recorded"}}
	step := func(after time.Duration, panes []fleet.StalePane, writes int) {
		t.Helper()
		clock.now = start.Add(after)
		client.writeStalePaneListing(context.Background(), panes)
		if len(bodies) != writes {
			t.Fatalf("after %s: %d writes, want %d", after, len(bodies), writes)
		}
	}
	step(0, nil, 1) // an empty list is written: its time says the step runs
	step(5*time.Minute, nil, 1)
	step(24*time.Hour-time.Second, nil, 1)
	step(24*time.Hour, nil, 2)
	step(25*time.Hour, one, 3)
	step(26*time.Hour, one, 3)

	fail = true
	step(27*time.Hour, nil, 3)
	step(28*time.Hour, nil, 3)
	if got := strings.Count(logs.String(), "stale pane list write failed"); got != 1 {
		t.Fatalf("%d warnings for one failure streak:\n%s", got, logs)
	}
	fail = false
	step(29*time.Hour, nil, 4)
	if !strings.Contains(bodies[3], `"at":"2026-03-02T05:00:00Z","machine":"node-a","count":0,"panes":[]`) {
		t.Fatalf("body = %s", bodies[3])
	}
}

// The hub job index takes neither its last event nor its dormancy age from the
// record.
func TestHubJobIndexSkipsTheStalePaneRecord_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
		events := writeStaleLedger(t, t.TempDir(), "j", at, "job.claim", "job.spawned")
		read := func() *hubIndexedJob {
			t.Helper()
			load, ok := loadHubJobEvents(events)
			if !ok {
				t.Fatal("ledger unread")
			}
			return newHubIndexedJob("j", nil, true, load)
		}
		before := read()
		addStaleRecord(t, events, at, kind)
		after := read()
		if len(after.events) != len(before.events)+1 {
			t.Fatal("record not loaded")
		}
		if !after.newest.Equal(before.newest) || !after.reduction.lastEvent.Equal(before.reduction.lastEvent) || after.reduction.lastEventKind != "job.spawned" {
			t.Fatalf("newest %v → %v, last %v %s → %v %s", before.newest, after.newest,
				before.reduction.lastEvent, before.reduction.lastEventKind, after.reduction.lastEvent, after.reduction.lastEventKind)
		}
	}
}

// Neither stall clock moves for the record.
func TestStallScanSkipsTheStalePaneRecord_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
		root := t.TempDir()
		events := writeStaleLedger(t, filepath.Join(root, "jobs"), "j", at, "job.claim", "job.spawned")
		read := func() (stallJobScan, time.Time) {
			t.Helper()
			scan, ok := scanStallJobEvents(events, "j")
			if !ok {
				t.Fatal("ledger unread")
			}
			return scan, stallLastFileActivity(root, stallJobRow{JobID: "j"}, os.Lstat)
		}
		before, fileBefore := read()
		addStaleRecord(t, events, at, kind)
		after, fileAfter := read()
		if !after.LastEventAt.Equal(before.LastEventAt) || !fileAfter.Equal(fileBefore) || len(after.Rejections) != 0 || before.LastEventAt.IsZero() {
			t.Fatalf("last event %v → %v, last file %v → %v", before.LastEventAt, after.LastEventAt, fileBefore, fileAfter)
		}
	}
}

// job.result counts no activity for the record, so a pane whose job never
// worked can still be released as unworked.
func TestNodeJobResultCountsNoActivityForTheStalePaneRecord_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		client := newTaskPaneSweepClient(t, time.Minute)
		at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
		events := writeStaleLedger(t, filepath.Join(client.jobsInboxRoot, "jobs"), "j", at, "job.claim", "job.pane_opened")
		read := func() int {
			t.Helper()
			got, code := client.nodeJobResult(nodeJobResultArgs{Job: "j"})
			if code != "" {
				t.Fatal(code)
			}
			return *got.(nodeJobResult).ActivityEvents
		}
		before := read()
		addStaleRecord(t, events, at, kind)
		if after := read(); before != 0 || after != 0 {
			t.Fatalf("activity events %d → %d", before, after)
		}
	}
}
