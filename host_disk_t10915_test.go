package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The host disk record (hk 10915, docs/host-disk.md): each node reports the
// free space of its inbox file system, the hub keeps a daily hk document and
// tells the configured lanes when a host is below the floor.

const hostDiskTestTotal = 932 * hostDiskGiB

func hostDiskBare() *HubClient {
	return &HubClient{
		assignedJobs: map[string]uint64{}, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{},
		hostLoadCollector:   func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, errors.New("unavailable") },
		hostMemoryCollector: func(context.Context) (*HubHostMemory, error) { return nil, errors.New("unavailable") },
	}
}

func hostDiskPeer(accepts bool) *hubClientConnection {
	peer := &hubClientConnection{}
	peer.acceptsHostDisk.Store(accepts)
	return peer
}

func TestHostDiskNodeSendsOnlyToAHubThatListsTheFeature(t *testing.T) {
	root := t.TempDir()
	client := hostDiskBare()
	client.jobsInboxRoot = root
	var asked []string
	client.hostDiskStat = func(path string) (HubHostDisk, error) {
		asked = append(asked, path)
		return HubHostDisk{FreeBytes: 40, TotalBytes: 100}, nil
	}
	for _, peer := range []*hubClientConnection{nil, hostDiskPeer(false)} {
		client.signalsPeer.Store(peer)
		if payload := client.heartbeatEvent(t.Context()).Payload; strings.Contains(string(payload), "host_disk") {
			t.Fatalf("sent to a hub that does not list the feature: %s", payload)
		}
	}
	if len(asked) != 0 {
		t.Fatalf("read the disk for a hub that does not list the feature: %v", asked)
	}
	client.signalsPeer.Store(hostDiskPeer(true))
	payload := client.heartbeatEvent(t.Context()).Payload
	if !strings.Contains(string(payload), `"host_disk":{"free_bytes":40,"total_bytes":100}`) {
		t.Fatalf("not sent to a hub that lists the feature: %s", payload)
	}
	if !slices.Equal(asked, []string{root}) {
		t.Fatalf("read %v, want the inbox root %q", asked, root)
	}
	if !slices.Contains(hubFeaturesFrame().Features, hubFeatureHostDisk) {
		t.Fatalf("hub.features=%v lacks %s", hubFeaturesFrame().Features, hubFeatureHostDisk)
	}
}

func TestHostDiskNodeOmitsAFailedReadAndStillBeats(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	client := hostDiskBare()
	client.signalsPeer.Store(hostDiskPeer(true))
	var path string
	for name, read := range map[string]func(string) (HubHostDisk, error){
		"error":           func(string) (HubHostDisk, error) { return HubHostDisk{}, errors.New("statfs") },
		"free over total": func(string) (HubHostDisk, error) { return HubHostDisk{FreeBytes: 2, TotalBytes: 1}, nil },
		"no total":        func(string) (HubHostDisk, error) { return HubHostDisk{}, nil },
	} {
		client.hostDiskStat = func(got string) (HubHostDisk, error) { path = got; return read(got) }
		payload := client.heartbeatEvent(t.Context()).Payload
		if heartbeat, ok := decodeHubHeartbeatPayload(payload); !ok || heartbeat.HostDisk != nil {
			t.Fatalf("%s: ok=%t payload=%s; want a heartbeat without host_disk", name, ok, payload)
		}
	}
	if path != home {
		t.Fatalf("with no inbox root the node read %q, want the home directory %q", path, home)
	}
}

// A read stuck on a mount costs one bounded wait, then nothing: later
// heartbeats leave at once and start no second read.
func TestHostDiskNodeDoesNotWaitForAStuckRead(t *testing.T) {
	client := hostDiskBare()
	client.jobsInboxRoot = t.TempDir()
	client.signalsPeer.Store(hostDiskPeer(true))
	release := make(chan struct{})
	var reads atomic.Int32
	client.hostDiskStat = func(string) (HubHostDisk, error) {
		reads.Add(1)
		<-release
		return HubHostDisk{FreeBytes: 1, TotalBytes: 2}, nil
	}
	for range 3 {
		if got := client.hostDiskForHeartbeat(t.Context()); got != nil {
			t.Fatalf("a stuck read reported %+v", got)
		}
	}
	if got := reads.Load(); got != 1 {
		t.Fatalf("reads=%d, want 1 in flight", got)
	}
	close(release)
	eventually(t, 10*time.Second, "a read after the stuck one returned", func() bool {
		return client.hostDiskForHeartbeat(t.Context()) != nil
	})
}

func TestHostDiskStatReadsTheFileSystem(t *testing.T) {
	disk, err := statHostDisk(t.TempDir())
	if err != nil || !disk.valid() {
		t.Fatalf("disk=%+v err=%v", disk, err)
	}
	if _, err := statHostDisk(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("a missing path was read")
	}
	if got, err := hostDiskFromBlocks(10, 4, 512); err != nil || got != (HubHostDisk{FreeBytes: 2048, TotalBytes: 5120}) {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	if _, err := hostDiskFromBlocks(1<<62, 1, 4096); err == nil {
		t.Fatal("an overflowing size was accepted")
	}
}

// End to end over a real socket: the hub advertises, the node reports, and the
// hub records the reading for the status row and the daily record.
func TestHostDiskHandshakeEndToEnd(t *testing.T) {
	hub, server := fsHub(t, "")
	fsRunNode(t, server.URL, func(client *HubClient) {
		client.hostDiskStat = func(string) (HubHostDisk, error) { return HubHostDisk{FreeBytes: 7, TotalBytes: 9}, nil }
	})
	eventually(t, 10*time.Second, "host_disk reached the hub", func() bool {
		hub.hostDisk.mu.Lock()
		defer hub.hostDisk.mu.Unlock()
		for _, day := range hub.hostDisk.days {
			if row := day.hosts["node-a"]; row != nil && row.FreeBytes == 7 && row.TotalBytes == 9 {
				return true
			}
		}
		return false
	})
	if got := hub.liveHostDisks()["node-a"]; got != (HubHostDisk{FreeBytes: 7, TotalBytes: 9}) {
		t.Fatalf("live disk=%+v", got)
	}
}

func TestHostDiskHeartbeatDecode(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		accepted    bool
		want        *HubHostDisk
	}{
		{"valid", `,"host_disk":{"free_bytes":1,"total_bytes":2}`, true, &HubHostDisk{FreeBytes: 1, TotalBytes: 2}},
		{"nothing free", `,"host_disk":{"free_bytes":0,"total_bytes":2}`, true, &HubHostDisk{TotalBytes: 2}},
		{"all free", `,"host_disk":{"free_bytes":2,"total_bytes":2}`, true, &HubHostDisk{FreeBytes: 2, TotalBytes: 2}},
		{"absent", ``, true, nil},
		{"null", `,"host_disk":null`, false, nil},
		{"empty", `,"host_disk":{}`, false, nil},
		{"negative free", `,"host_disk":{"free_bytes":-1,"total_bytes":2}`, false, nil},
		{"negative total", `,"host_disk":{"free_bytes":0,"total_bytes":-2}`, false, nil},
		{"free over total", `,"host_disk":{"free_bytes":3,"total_bytes":2}`, false, nil},
		{"total zero", `,"host_disk":{"free_bytes":0,"total_bytes":0}`, false, nil},
		{"a string", `,"host_disk":{"free_bytes":"1","total_bytes":2}`, false, nil},
		{"a fraction", `,"host_disk":{"free_bytes":1.5,"total_bytes":2}`, false, nil},
		{"null number", `,"host_disk":{"free_bytes":null,"total_bytes":2}`, false, nil},
		{"missing number", `,"host_disk":{"total_bytes":2}`, false, nil},
		{"unknown inner key", `,"host_disk":{"free_bytes":1,"total_bytes":2,"mount":"/"}`, false, nil},
		{"unknown key instead", `,"host_disk":{"free":1,"total_bytes":2}`, false, nil},
		{"not an object", `,"host_disk":3`, false, nil},
	} {
		heartbeat, ok := decodeHubHeartbeatPayload([]byte(`{"status":"alive"` + tc.field + `}`))
		if ok != tc.accepted {
			t.Errorf("%s: accepted=%t, want %t", tc.name, ok, tc.accepted)
			continue
		}
		if (heartbeat.HostDisk == nil) != (tc.want == nil) || tc.want != nil && *heartbeat.HostDisk != *tc.want {
			t.Errorf("%s: host_disk=%+v, want %+v", tc.name, heartbeat.HostDisk, tc.want)
		}
	}
}

// hostDiskStore is the hk documents a test hub reads and writes.
type hostDiskStore struct {
	docs     map[string]string
	writes   []string
	reads    int
	readErr  error
	writeErr error
}

func (s *hostDiskStore) attach(h *HubServer) {
	h.hostDiskDocRead = func(_ context.Context, key string) (string, bool, error) {
		s.reads++
		if s.readErr != nil {
			return "", false, s.readErr
		}
		body, found := s.docs[key]
		return body, found, nil
	}
	h.loopsDocPublish = func(_ context.Context, key, body string) error {
		s.writes = append(s.writes, key)
		if s.writeErr != nil {
			return s.writeErr
		}
		s.docs[key] = body
		return nil
	}
}

func (s *hostDiskStore) record(t *testing.T, date string) hostDiskRecord {
	t.Helper()
	body, found := s.docs[hostDiskDocPrefix+date]
	if !found {
		t.Fatalf("no record for %s; writes=%v", date, s.writes)
	}
	var record hostDiskRecord
	if err := json.Unmarshal([]byte(body), &record); err != nil {
		t.Fatal(err)
	}
	return record
}

type hostDiskFixture struct {
	config HubServerConfig
	now    time.Time
	logs   strings.Builder
}

func newHostDiskFixture(t *testing.T, lanes ...string) *hostDiskFixture {
	t.Helper()
	f := &hostDiskFixture{now: time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)}
	f.config = HubServerConfig{
		Tokens:              map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		InboxStorePath:      filepath.Join(t.TempDir(), "inbox.sqlite3"),
		DeliveryPolicyPath:  "default",
		ReportRelayPath:     r20LanesFile(t, `{"lanes":{}}`),
		HostDiskNoticeLanes: lanes,
		Now:                 func() time.Time { return f.now },
		Logger:              slog.New(slog.NewTextHandler(&f.logs, nil)),
	}
	return f
}

func (f *hostDiskFixture) hub(t *testing.T, store *hostDiskStore) *HubServer {
	t.Helper()
	h, err := NewHubServer(f.config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	store.attach(h)
	return h
}

// read is one heartbeat reading at the fixture's clock.
func (f *hostDiskFixture) read(h *HubServer, machine string, free int64) {
	h.observeHostDisk(machine, &HubHostDisk{FreeBytes: free, TotalBytes: hostDiskTestTotal}, f.now)
}

func TestHostDiskDailyRecordKeepsLatestAndMinimum(t *testing.T) {
	f := newHostDiskFixture(t)
	store := &hostDiskStore{docs: map[string]string{}}
	h := f.hub(t, store)
	f.read(h, "machine-b", 500*hostDiskGiB)
	f.read(h, "machine-a", 50*hostDiskGiB)
	f.now = f.now.Add(time.Minute)
	minimumAt := f.now
	f.read(h, "machine-a", 20*hostDiskGiB)
	f.now = f.now.Add(time.Minute)
	latestAt := f.now
	f.read(h, "machine-a", 40*hostDiskGiB)
	h.flushHostDisk(t.Context())

	record := store.record(t, "2026-11-18")
	if record.V != 1 || !record.At.Equal(f.now) || len(record.Hosts) != 2 || record.Hosts[0].Machine != "machine-a" || record.Hosts[1].Machine != "machine-b" {
		t.Fatalf("record=%+v; want v 1, two hosts sorted by machine", record)
	}
	want := hostDiskRow{Machine: "machine-a", FreeBytes: 40 * hostDiskGiB, TotalBytes: hostDiskTestTotal, SampledAt: latestAt,
		MinFreeBytes: 20 * hostDiskGiB, MinAt: minimumAt, FloorBytes: 25 * hostDiskGiB, BelowFloor: false}
	if record.Hosts[0] != want {
		t.Fatalf("row=%+v\nwant %+v", record.Hosts[0], want)
	}
	for _, name := range []string{`"v":1`, `"at":`, `"hosts":`, `"machine":`, `"free_bytes":`, `"total_bytes":`, `"sampled_at":`, `"min_free_bytes":`, `"min_at":`, `"floor_bytes":`, `"below_floor":false`} {
		if !strings.Contains(store.docs[hostDiskDocPrefix+"2026-11-18"], name) {
			t.Errorf("record lacks %s", name)
		}
	}
}

func TestHostDiskRecordMergesTheStoredDocumentAfterARestart(t *testing.T) {
	f := newHostDiskFixture(t)
	store := &hostDiskStore{docs: map[string]string{}}
	first := f.hub(t, store)
	minimumAt := f.now
	f.read(first, "machine-a", 20*hostDiskGiB)
	f.read(first, "only-stored", 300*hostDiskGiB)
	first.flushHostDisk(t.Context())
	stored := store.docs[hostDiskDocPrefix+"2026-11-18"]
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	f.now = f.now.Add(10 * time.Minute)
	restarted := f.hub(t, store)
	f.read(restarted, "machine-a", 60*hostDiskGiB)
	store.writes, store.readErr = nil, errors.New("hk unreachable")
	restarted.flushHostDisk(t.Context())
	restarted.flushHostDisk(t.Context())
	if len(store.writes) != 0 || store.docs[hostDiskDocPrefix+"2026-11-18"] != stored {
		t.Fatalf("wrote without reading the stored record: %v", store.writes)
	}

	f.now = f.now.Add(time.Hour)
	store.readErr = nil
	restarted.flushHostDisk(t.Context())
	record := store.record(t, "2026-11-18")
	if len(record.Hosts) != 2 || record.Hosts[1].Machine != "only-stored" || record.Hosts[1].FreeBytes != 300*hostDiskGiB {
		t.Fatalf("hosts=%+v; want the stored-only host kept", record.Hosts)
	}
	row := record.Hosts[0]
	if row.MinFreeBytes != 20*hostDiskGiB || !row.MinAt.Equal(minimumAt) || row.FreeBytes != 60*hostDiskGiB {
		t.Fatalf("row=%+v; want minimum 20 GiB at %s and latest 60 GiB", row, minimumAt)
	}

	reads := store.reads
	f.now = f.now.Add(time.Hour)
	f.read(restarted, "machine-a", 70*hostDiskGiB)
	restarted.flushHostDisk(t.Context())
	if store.reads != reads {
		t.Fatalf("read the stored record again: %d reads, want %d", store.reads, reads)
	}
}

// A stored document that is not a record is not overwritten.
func TestHostDiskRecordKeepsAnUnreadableDocument(t *testing.T) {
	for _, body := range []string{"not json", `{"v":2,"hosts":[]}`} {
		f := newHostDiskFixture(t)
		store := &hostDiskStore{docs: map[string]string{hostDiskDocPrefix + "2026-11-18": body}}
		h := f.hub(t, store)
		f.read(h, "machine-a", 60*hostDiskGiB)
		h.flushHostDisk(t.Context())
		if len(store.writes) != 0 {
			t.Fatalf("overwrote %q", body)
		}
	}
}

func TestHostDiskRecordWritesOncePerClockHour(t *testing.T) {
	f := newHostDiskFixture(t)
	store := &hostDiskStore{docs: map[string]string{}}
	h := f.hub(t, store)
	today := hostDiskDocPrefix + "2026-11-18"
	flush := func(want ...string) {
		t.Helper()
		store.writes = nil
		h.flushHostDisk(t.Context())
		if !slices.Equal(store.writes, want) {
			t.Fatalf("at %s writes=%v, want %v", f.now.Format(time.RFC3339), store.writes, want)
		}
	}
	flush()
	f.read(h, "machine-a", 60*hostDiskGiB)
	flush(today)
	for range 30 {
		f.now = f.now.Add(time.Minute)
		f.read(h, "machine-a", 60*hostDiskGiB)
		flush()
	}
	f.now = time.Date(2026, 11, 18, 13, 0, 0, 0, time.UTC)
	flush(today) // the readings since 12:00
	f.now = f.now.Add(time.Hour)
	flush() // nothing new was read
	f.now = time.Date(2026, 11, 18, 23, 59, 0, 0, time.UTC)
	f.read(h, "machine-a", 61*hostDiskGiB)
	flush(today)
	f.now = time.Date(2026, 11, 19, 0, 0, 30, 0, time.UTC)
	flush(today) // the last write of the ended date
	flush()
	f.now = f.now.Add(2 * time.Hour)
	flush()
	f.read(h, "machine-a", 62*hostDiskGiB)
	flush(hostDiskDocPrefix + "2026-11-19")
	if row := store.record(t, "2026-11-19").Hosts[0]; row.MinFreeBytes != 62*hostDiskGiB {
		t.Fatalf("the new date carried the old minimum: %+v", row)
	}
}

func TestHostDiskRecordLogsAWriteFailureStreakOnceAndRetriesHourly(t *testing.T) {
	f := newHostDiskFixture(t)
	store := &hostDiskStore{docs: map[string]string{}, writeErr: errors.New("hk unreachable")}
	h := f.hub(t, store)
	f.read(h, "machine-a", 60*hostDiskGiB)
	h.flushHostDisk(t.Context())
	h.flushHostDisk(t.Context())
	// The date ends while hk is still down: the last write stays owed.
	for range 3 {
		f.now = f.now.Add(12 * time.Hour)
		h.flushHostDisk(t.Context())
		h.flushHostDisk(t.Context())
	}
	if len(store.writes) != 4 {
		t.Fatalf("attempts=%d, want one per hourly turn", len(store.writes))
	}
	if got := strings.Count(f.logs.String(), "host disk record not written"); got != 1 {
		t.Fatalf("logged %d times, want 1:\n%s", got, f.logs.String())
	}
	f.now = f.now.Add(time.Hour)
	store.writeErr = nil
	h.flushHostDisk(t.Context())
	if len(store.record(t, "2026-11-18").Hosts) != 1 {
		t.Fatal("the ended date was not written after hk returned")
	}
	f.now = f.now.Add(time.Hour)
	store.writes = nil
	h.flushHostDisk(t.Context())
	if len(store.writes) != 0 {
		t.Fatalf("an ended date was written again: %v", store.writes)
	}
}

func TestHostDiskFloor(t *testing.T) {
	for total, want := range map[int64]int64{
		932 * hostDiskGiB: 25 * hostDiskGiB,
		250 * hostDiskGiB: 25 * hostDiskGiB,
		117 * hostDiskGiB: 117 * hostDiskGiB / 10,
	} {
		if got := hostDiskFloorBytes(total); got != want {
			t.Errorf("floor(%d GiB)=%d, want %d", total/hostDiskGiB, got, want)
		}
	}
	if got := hostDiskNoticeText("m", "2026-11-18", HubHostDisk{FreeBytes: 9 * hostDiskGiB, TotalBytes: 117 * hostDiskGiB}, 9*hostDiskGiB, time.Time{}); !strings.Contains(got, "of 117 (floor 11.7)") {
		t.Errorf("text=%q", got)
	}
}

func hostDiskItems(t *testing.T, h *HubServer, lane string) []laneInboxItem {
	t.Helper()
	items, err := h.inbox.store.list(lane, false)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(items) // oldest first
	return items
}

func TestHostDiskNoticeOnlyBelowTheFloor(t *testing.T) {
	f := newHostDiskFixture(t, "panewire-design")
	h := f.hub(t, &hostDiskStore{docs: map[string]string{}})
	f.read(h, "machine-a", 25*hostDiskGiB)
	h.flushHostDisk(t.Context())
	if got := hostDiskItems(t, h, "panewire-design"); len(got) != 0 {
		t.Fatalf("a reading at the floor sent %+v", got)
	}
	f.read(h, "machine-a", 25*hostDiskGiB-1)
	h.flushHostDisk(t.Context())
	if got := hostDiskItems(t, h, "panewire-design"); len(got) != 1 {
		t.Fatalf("one byte below the floor sent %d notices, want 1", len(got))
	}
}

// A design lane keeps the notice in its inbox; any other lane takes the
// persist-and-inject path. Both get exactly one a day.
func TestHostDiskNoticeOncePerHostDayAndLane(t *testing.T) {
	_, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	f := newHostDiskFixture(t, "panewire-design", "ops-lane")
	f.config.handoffkeep = hk
	store := &hostDiskStore{docs: map[string]string{}}
	h := f.hub(t, store)

	for i := range 10 {
		f.now = f.now.Add(time.Minute)
		free := 17 * hostDiskGiB
		if i > 0 {
			free = 12 * hostDiskGiB
		}
		f.read(h, "machine-a", free)
		h.flushHostDisk(t.Context())
	}
	text := "host disk low: machine-a has 17.0 GiB free of 932 (floor 25.0); lowest today 17.0 at 2026-11-18T12:01:00Z | hk:doc/ops/host-disk/2026-11-18"
	for _, lane := range []string{"panewire-design", "ops-lane"} {
		items := hostDiskItems(t, h, lane)
		if len(items) != 1 {
			t.Fatalf("%s: %d notices for ten readings, want 1: %+v", lane, len(items), items)
		}
		event := items[0].Event
		if event.EventID != "host-disk:machine-a:2026-11-18:"+lane || event.NotifyType != "findings" || event.Text != text {
			t.Fatalf("%s: id=%q type=%q text=%q", lane, event.EventID, event.NotifyType, event.Text)
		}
	}

	// A second hub on the same inbox store, the same day.
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h = f.hub(t, store)
	f.now = f.now.Add(time.Hour)
	f.read(h, "machine-a", 10*hostDiskGiB)
	h.flushHostDisk(t.Context())
	for _, lane := range []string{"panewire-design", "ops-lane"} {
		if items := hostDiskItems(t, h, lane); len(items) != 1 {
			t.Fatalf("%s: a restarted hub added a row: %+v", lane, items)
		}
	}

	f.now = time.Date(2026, 11, 19, 1, 0, 0, 0, time.UTC)
	f.read(h, "machine-a", 11*hostDiskGiB)
	f.read(h, "machine-b", 24*hostDiskGiB)
	h.flushHostDisk(t.Context())
	for _, lane := range []string{"panewire-design", "ops-lane"} {
		var ids []string
		for _, item := range hostDiskItems(t, h, lane) {
			ids = append(ids, item.Event.EventID)
		}
		want := []string{"host-disk:machine-a:2026-11-18:" + lane, "host-disk:machine-a:2026-11-19:" + lane, "host-disk:machine-b:2026-11-19:" + lane}
		if !slices.Equal(ids, want) {
			t.Fatalf("%s: ids=%v, want %v", lane, ids, want)
		}
	}
}

func TestHostDiskNoticeRetriesAFailedPersistOnTheNextReading(t *testing.T) {
	f := newHostDiskFixture(t, "panewire-design")
	h := f.hub(t, &hostDiskStore{docs: map[string]string{}})
	exec := func(statement string) {
		t.Helper()
		if _, err := h.inbox.store.db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TRIGGER refuse_notice BEFORE INSERT ON lane_inbox BEGIN SELECT RAISE(FAIL, 'refused'); END`)
	f.read(h, "machine-a", 10*hostDiskGiB)
	h.flushHostDisk(t.Context())
	exec(`DROP TRIGGER refuse_notice`)
	h.flushHostDisk(t.Context())
	if got := hostDiskItems(t, h, "panewire-design"); len(got) != 0 {
		t.Fatalf("retried without a reading: %+v", got)
	}
	f.read(h, "machine-a", 10*hostDiskGiB)
	h.flushHostDisk(t.Context())
	if got := hostDiskItems(t, h, "panewire-design"); len(got) != 1 {
		t.Fatalf("notices after the next reading=%d, want 1", len(got))
	}
}

func TestHostDiskNoticeLanesFlag(t *testing.T) {
	root := t.TempDir()
	auth := filepath.Join(root, "hub-auth.env")
	if err := os.WriteFile(auth, []byte("HUB_TOKEN_"+hubOperatorMachineID+"="+controlPlaneOperatorToken+"\nHUB_TOKEN_machine-a="+controlPlaneMachineAToken+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{nil, []string{"panewire-design"}},
		{[]string{"--host-disk-notice-lanes", " lane-a, lane-b ,lane-a"}, []string{"lane-a", "lane-b"}},
		{[]string{"--host-disk-notice-lanes", ""}, nil},
	} {
		args := append([]string{"--hub-auth", auth, "--inbox-store", filepath.Join(t.TempDir(), "inbox.sqlite3")}, tc.args...)
		hub, _, code, err := newHubServerForCLI(args, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil || code != ExitOK {
			t.Fatalf("%v: code=%d err=%v", tc.args, code, err)
		}
		t.Cleanup(func() { _ = hub.Close() })
		if !slices.Equal(hub.hostDiskLanes, tc.want) {
			t.Fatalf("%v: lanes=%v, want %v", tc.args, hub.hostDiskLanes, tc.want)
		}
	}
	if hub, _, code, err := newHubServerForCLI([]string{"--hub-auth", auth, "--host-disk-notice-lanes", "no spaces"}, nil); hub != nil || code == ExitOK || err == nil {
		t.Fatalf("an invalid lane was accepted: code=%d err=%v", code, err)
	}

	// With the notice off, a low host is recorded and nobody is told.
	f := newHostDiskFixture(t)
	store := &hostDiskStore{docs: map[string]string{}}
	h := f.hub(t, store)
	f.read(h, "machine-a", hostDiskGiB)
	h.flushHostDisk(t.Context())
	if got := hostDiskItems(t, h, ""); len(got) != 0 {
		t.Fatalf("an empty flag sent %+v", got)
	}
	if !store.record(t, "2026-11-18").Hosts[0].BelowFloor {
		t.Fatal("the record does not say the host is below the floor")
	}
}

func TestHostDiskFleetStatusCarriesReportingHostsOnly(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	hub, server := r7HubServer(t, func() time.Time { return now }, &hubAlertLog{})
	server.Close()
	t.Cleanup(func() { _ = hub.Close() })
	agents := map[string]*hubAgent{"node-a": {}, "node-b": {}}
	connect := func(machine string) {
		hub.connect(machine, "test", "fixture", agents[machine], true)
	}
	beat := func(machine, disk string) {
		hub.handleAgentMessage(machine, "fixture", agents[machine], []byte(`{"type":"event","kind":"heartbeat","payload":{"status":"alive"`+disk+`}}`))
	}
	rows := func() string {
		t.Helper()
		encoded, err := json.Marshal(hub.fleetStatusHosts(nil))
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded)
	}
	connect("node-a")
	connect("node-b")
	beat("node-a", `,"host_disk":{"free_bytes":0,"total_bytes":9}`)
	beat("node-b", ``)
	beat("node-a", ``) // a failed read keeps the session's reading
	connect("node-a")  // so does a repeated hello on the same connection
	got := rows()
	if !strings.Contains(got, `"host":"node-a","connected":true,"version":"test","accepting":true,"lanes_used":0,"lanes_cap":64,"disk_free_bytes":0,"disk_total_bytes":9`) {
		t.Fatalf("rows=%s; want node-a with both disk fields", got)
	}
	if strings.Count(got, "disk_free_bytes") != 1 || strings.Count(got, "disk_total_bytes") != 1 {
		t.Fatalf("rows=%s; want no disk fields for node-b", got)
	}
	hub.disconnect("node-a", agents["node-a"])
	if got := rows(); strings.Contains(got, "disk_") {
		t.Fatalf("a disconnected machine kept its reading: %s", got)
	}
	agents["node-a"] = &hubAgent{}
	connect("node-a")
	if got := rows(); strings.Contains(got, "disk_") {
		t.Fatalf("a new session kept the old reading: %s", got)
	}
}
