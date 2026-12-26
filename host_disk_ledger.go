package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The hub's half of the host disk record (docs/host-disk.md): one hk document
// per UTC date with each machine's latest and lowest free space, and one
// lane.event per machine, date and lane when a reading is below the floor.

const (
	hostDiskDocPrefix = "ops/host-disk/"
	hostDiskVersion   = 1
	hostDiskNoticeJob = "host-disk"
	// defaultHostDiskNoticeLanes is --host-disk-notice-lanes when unset.
	defaultHostDiskNoticeLanes = "panewire-design"
	// hostDiskFlushEvery is how often owed notices and record writes are sent.
	hostDiskFlushEvery = 10 * time.Second

	hostDiskGiB = int64(1) << 30
	// hostDiskFloorCap is the floor of every disk of 250 GiB or more.
	hostDiskFloorCap = 25 * hostDiskGiB
)

var errHostDiskRecord = errors.New("stored host disk record is unreadable")

// hostDiskFloorBytes is the free space below which a host is low:
// min(25 GiB, 10 % of total). The check seat of the smallest-margin Mac closes
// itself at 15 GiB free, so 25 leaves time to act; a small disk gets a share
// instead.
func hostDiskFloorBytes(total int64) int64 {
	return min(hostDiskFloorCap, total/10)
}

// decodeHubHostDisk reads the heartbeat's host_disk object. It refuses null,
// an unknown or missing name, a non-integer and a value outside the contract.
func decodeHubHostDisk(raw json.RawMessage) (*HubHostDisk, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 2 {
		return nil, false
	}
	var disk HubHostDisk
	for name, target := range map[string]*int64{"free_bytes": &disk.FreeBytes, "total_bytes": &disk.TotalBytes} {
		value, ok := fields[name]
		if !ok || isJSONNull(value) || json.Unmarshal(value, target) != nil {
			return nil, false
		}
	}
	if !disk.valid() {
		return nil, false
	}
	return &disk, true
}

type hostDiskRecord struct {
	V     int           `json:"v"`
	At    time.Time     `json:"at"`
	Hosts []hostDiskRow `json:"hosts"`
}

type hostDiskRow struct {
	Machine      string    `json:"machine"`
	FreeBytes    int64     `json:"free_bytes"`
	TotalBytes   int64     `json:"total_bytes"`
	SampledAt    time.Time `json:"sampled_at"`
	MinFreeBytes int64     `json:"min_free_bytes"`
	MinAt        time.Time `json:"min_at"`
	FloorBytes   int64     `json:"floor_bytes"`
	BelowFloor   bool      `json:"below_floor"`
}

// merge folds a stored row for the same machine and date into row: the lower
// minimum wins, and the later sample is the latest reading.
func (row *hostDiskRow) merge(stored hostDiskRow) {
	if stored.MinFreeBytes < row.MinFreeBytes || stored.MinFreeBytes == row.MinFreeBytes && stored.MinAt.Before(row.MinAt) {
		row.MinFreeBytes, row.MinAt = stored.MinFreeBytes, stored.MinAt
	}
	if stored.SampledAt.After(row.SampledAt) {
		row.FreeBytes, row.TotalBytes, row.SampledAt = stored.FreeBytes, stored.TotalBytes, stored.SampledAt
	}
}

type hostDiskDay struct {
	hosts map[string]*hostDiskRow
	// dirty is set by a reading that no write has carried yet.
	dirty bool
	// merged is set once the stored document was read and folded in; until
	// then this process writes nothing for the date.
	merged bool
	// turn is the clock hour of the last read or write attempt.
	turn time.Time
	// closed is set by the last write of an ended date.
	closed bool
}

type hostDiskMachineDay struct{ machine, date string }

type hostDiskSent struct{ machine, date, lane string }

// hostDiskState is guarded by mu, which is never held across an hk call or a
// relay.
type hostDiskState struct {
	mu   sync.Mutex
	days map[string]*hostDiskDay
	// owed is the latest below-floor reading that still has a lane to tell.
	owed map[hostDiskMachineDay]HubHostDisk
	sent map[hostDiskSent]bool
	// failing marks a write failure streak, which is logged once.
	failing bool
}

// observeHostDisk records one reading in the UTC date of its receipt. It does
// no I/O: flushHostDisk sends what it owes.
func (h *HubServer) observeHostDisk(machine string, disk *HubHostDisk, received time.Time) {
	if disk == nil {
		return
	}
	received = received.UTC()
	date := loopDateOf(received)
	st := &h.hostDisk
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.days == nil {
		st.days, st.owed, st.sent = make(map[string]*hostDiskDay), make(map[hostDiskMachineDay]HubHostDisk), make(map[hostDiskSent]bool)
	}
	day := st.days[date]
	if day == nil {
		day = &hostDiskDay{hosts: make(map[string]*hostDiskRow)}
		st.days[date] = day
	}
	row := day.hosts[machine]
	if row == nil {
		row = &hostDiskRow{Machine: machine, MinFreeBytes: disk.FreeBytes, MinAt: received}
		day.hosts[machine] = row
	} else if disk.FreeBytes < row.MinFreeBytes {
		row.MinFreeBytes, row.MinAt = disk.FreeBytes, received
	}
	row.FreeBytes, row.TotalBytes, row.SampledAt = disk.FreeBytes, disk.TotalBytes, received
	day.dirty, day.closed = true, false
	if disk.FreeBytes >= hostDiskFloorBytes(disk.TotalBytes) {
		return
	}
	for _, lane := range h.hostDiskLanes {
		if !st.sent[hostDiskSent{machine, date, lane}] {
			st.owed[hostDiskMachineDay{machine, date}] = *disk
			return
		}
	}
}

// runHostDisk sends what the readings owe until the maintenance context ends.
// It has its own goroutine so a slow hk never holds the maintenance tick.
func (h *HubServer) runHostDisk(ctx context.Context) {
	ticker := time.NewTicker(hostDiskFlushEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.flushHostDisk(ctx)
		}
	}
}

// flushHostDisk writes the records whose hourly turn has come, sends the owed
// notices, then drops the ended dates that had their last write. The write goes
// first so a notice's lowest reading includes a stored one.
func (h *HubServer) flushHostDisk(ctx context.Context) {
	now := h.now().UTC()
	today, hour := loopDateOf(now), now.Truncate(time.Hour)
	st := &h.hostDisk
	st.mu.Lock()
	var due []string
	for date, day := range st.days {
		if (day.dirty || date < today) && !day.closed && !day.turn.Equal(hour) {
			day.turn = hour
			due = append(due, date)
		}
	}
	st.mu.Unlock()
	sort.Strings(due)
	for _, date := range due {
		h.writeHostDiskDay(ctx, date, now)
	}
	h.sendHostDiskNotices(ctx)
	st.mu.Lock()
	defer st.mu.Unlock()
	for date, day := range st.days {
		if day.closed {
			delete(st.days, date)
		}
	}
	for key := range st.sent {
		if key.date < today {
			delete(st.sent, key)
		}
	}
}

// writeHostDiskDay writes date's record. Before the first write of a date in
// this process it folds the stored document in, so a restart never loses the
// day's minimum.
func (h *HubServer) writeHostDiskDay(ctx context.Context, date string, now time.Time) {
	st := &h.hostDisk
	key := hostDiskDocPrefix + date
	st.mu.Lock()
	day := st.days[date]
	merged := day.merged
	st.mu.Unlock()
	var stored []hostDiskRow
	if !merged {
		var err error
		if stored, err = h.readHostDiskRows(ctx, key); err != nil {
			h.hostDiskFailed(key, "not read", err)
			return
		}
	}
	st.mu.Lock()
	for _, row := range stored {
		if have := day.hosts[row.Machine]; have != nil {
			have.merge(row)
		} else {
			day.hosts[row.Machine] = &row
		}
	}
	day.merged = true
	doc := hostDiskRecord{V: hostDiskVersion, At: now, Hosts: make([]hostDiskRow, 0, len(day.hosts))}
	for _, row := range day.hosts {
		out := *row
		out.FloorBytes = hostDiskFloorBytes(out.TotalBytes)
		out.BelowFloor = out.FreeBytes < out.FloorBytes
		doc.Hosts = append(doc.Hosts, out)
	}
	day.dirty = false
	st.mu.Unlock()
	slices.SortFunc(doc.Hosts, func(a, b hostDiskRow) int { return strings.Compare(a.Machine, b.Machine) })
	body, err := json.Marshal(doc)
	if err == nil {
		err = h.loopsPublish(ctx, key, string(body))
	}
	if err != nil {
		st.mu.Lock()
		day.dirty = true
		st.mu.Unlock()
		h.hostDiskFailed(key, "not written", err)
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.failing = false
	// A reading that landed during the write keeps the date for another turn.
	day.closed = date < loopDateOf(now) && !day.dirty
}

// hostDiskFailed logs the first failure of a streak; the next hourly turn
// tries again.
func (h *HubServer) hostDiskFailed(key, what string, err error) {
	h.hostDisk.mu.Lock()
	logged := h.hostDisk.failing
	h.hostDisk.failing = true
	h.hostDisk.mu.Unlock()
	if !logged {
		h.logger.Warn("host disk record "+what+"; retrying at the next hourly turn", "key", key, "error", err)
	}
}

// readHostDiskRows answers the stored record's rows, none when the document
// does not exist. Any other outcome is an error.
func (h *HubServer) readHostDiskRows(ctx context.Context, key string) ([]hostDiskRow, error) {
	read := h.hostDiskDocRead
	if read == nil {
		read = readHKDocumentBody
	}
	body, found, err := read(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	var doc hostDiskRecord
	if json.Unmarshal([]byte(body), &doc) != nil || doc.V != hostDiskVersion {
		return nil, errHostDiskRecord
	}
	rows := doc.Hosts[:0]
	for _, row := range doc.Hosts {
		if row.Machine != "" && row.TotalBytes > 0 {
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// readHKDocumentBody reads one hk document's body with the hub's credential.
// found is false only when hk says the document does not exist.
func readHKDocumentBody(ctx context.Context, key string) (body string, found bool, err error) {
	answer, err := fleet.HKDocumentAnswer(ctx, key)
	if fleet.HKDocumentMissing(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var doc struct {
		Body *string `json:"body"`
	}
	if json.Unmarshal(answer, &doc) != nil || doc.Body == nil {
		return "", false, errHostDiskRecord
	}
	return *doc.Body, true, nil
}

// sendHostDiskNotices sends one lane.event per owed (machine, date) to each
// lane not yet told. The event id is stable for the day, so a restarted hub
// adds no second row. A failed persist is not marked sent: the next
// below-floor reading owes it again.
func (h *HubServer) sendHostDiskNotices(ctx context.Context) {
	st := &h.hostDisk
	type notice struct {
		hostDiskSent
		text string
	}
	var notices []notice
	st.mu.Lock()
	for key, disk := range st.owed {
		delete(st.owed, key)
		day := st.days[key.date]
		if day == nil {
			continue
		}
		row := day.hosts[key.machine]
		text := hostDiskNoticeText(key.machine, key.date, disk, row.MinFreeBytes, row.MinAt)
		for _, lane := range h.hostDiskLanes {
			if sent := (hostDiskSent{key.machine, key.date, lane}); !st.sent[sent] {
				notices = append(notices, notice{sent, text})
			}
		}
	}
	st.mu.Unlock()
	sort.Slice(notices, func(i, j int) bool {
		a, b := notices[i], notices[j]
		return a.machine+"\x00"+a.date+"\x00"+a.lane < b.machine+"\x00"+b.date+"\x00"+b.lane
	})
	for _, n := range notices {
		result := h.relayLaneEventContext(ctx, hubJobEventPayload{
			EventID: hostDiskNoticeJob + ":" + n.machine + ":" + n.date + ":" + n.lane, JobID: hostDiskNoticeJob,
			OwnerLane: n.lane, NotifyType: "findings",
			Text: utf8PrefixWithin(n.text, laneEventTextLimit), Host: "hub", Epoch: 1,
		}, nil)
		if result.RejectedTooLong || result.PersistFailed {
			h.logger.Warn("host disk notice not persisted; retrying on the next reading", "machine", n.machine, "lane", n.lane)
			continue
		}
		st.mu.Lock()
		st.sent[n.hostDiskSent] = true
		st.mu.Unlock()
	}
}

func hostDiskNoticeText(machine, date string, disk HubHostDisk, lowest int64, lowestAt time.Time) string {
	gib := func(bytes int64) float64 { return float64(bytes) / float64(hostDiskGiB) }
	return fmt.Sprintf("host disk low: %s has %.1f GiB free of %.0f (floor %.1f); lowest today %.1f at %s | hk:doc/%s%s",
		machine, gib(disk.FreeBytes), gib(disk.TotalBytes), gib(hostDiskFloorBytes(disk.TotalBytes)),
		gib(lowest), lowestAt.UTC().Format(time.RFC3339), hostDiskDocPrefix, date)
}

// parseHostDiskNoticeLanes reads --host-disk-notice-lanes. An empty value
// turns the notice off.
func parseHostDiskNoticeLanes(csv string) ([]string, error) {
	var lanes []string
	for lane := range strings.SplitSeq(csv, ",") {
		lane = strings.TrimSpace(lane)
		if lane == "" || slices.Contains(lanes, lane) {
			continue
		}
		if !validLaneReference(lane) {
			return nil, errors.New("hub host disk notice lanes are invalid")
		}
		lanes = append(lanes, lane)
	}
	return lanes, nil
}

// liveHostDisks answers each connected machine's latest reading of its current
// session.
func (h *HubServer) liveHostDisks() map[string]HubHostDisk {
	h.mu.Lock()
	defer h.mu.Unlock()
	disks := make(map[string]HubHostDisk, len(h.nodes))
	for machine, record := range h.nodes {
		if record.state == "connected" && record.hostDisk != nil {
			disks[machine] = *record.hostDisk
		}
	}
	return disks
}
