package panewire

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// The node's half of the host disk record (docs/host-disk.md): each heartbeat
// carries the free and total bytes of the file system that holds the node's
// inbox root.

// hubFeatureHostDisk is listed in hub.features by a hub that reads the
// heartbeat's host_disk object. The heartbeat is a closed payload, so a node
// sends it only to a hub that advertised it, as with hubFeatureNodeLoops.
const hubFeatureHostDisk = "host_disk"

// hostDiskReadWait bounds how long a heartbeat waits for the file system to
// answer. The read is a local syscall, but it can hang on a stuck mount.
const hostDiskReadWait = 500 * time.Millisecond

var errHostDiskReading = errors.New("host disk reading is out of range")

// HubHostDisk is the heartbeat's host_disk object. FreeBytes is what an
// unprivileged user can use.
type HubHostDisk struct {
	FreeBytes  int64 `json:"free_bytes"`
	TotalBytes int64 `json:"total_bytes"`
}

// valid is the contract both ends hold: the hub refuses a heartbeat that
// breaks it, so a node never sends one that does.
func (disk HubHostDisk) valid() bool {
	return disk.TotalBytes > 0 && disk.FreeBytes >= 0 && disk.FreeBytes <= disk.TotalBytes
}

// statHostDisk reads the file system that holds path.
func statHostDisk(path string) (HubHostDisk, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return HubHostDisk{}, err
	}
	return hostDiskFromBlocks(uint64(stat.Blocks), uint64(stat.Bavail), uint64(stat.Bsize))
}

// hostDiskFromBlocks turns statfs block counts into bytes. A product that does
// not fit, or a reading outside the contract, is a failed read.
func hostDiskFromBlocks(blocks, available, size uint64) (HubHostDisk, error) {
	totalHigh, total := bits.Mul64(blocks, size)
	freeHigh, free := bits.Mul64(available, size)
	if totalHigh != 0 || freeHigh != 0 || total > math.MaxInt64 || free > math.MaxInt64 {
		return HubHostDisk{}, errHostDiskReading
	}
	disk := HubHostDisk{FreeBytes: int64(free), TotalBytes: int64(total)}
	if !disk.valid() {
		return HubHostDisk{}, errHostDiskReading
	}
	return disk, nil
}

// hostDiskForHeartbeat answers the heartbeat's host_disk object, or nil while
// the hub has not advertised hubFeatureHostDisk or the read failed. It never
// waits past hostDiskReadWait, and at most one read is in flight: while one is
// stuck, later heartbeats go out at once without the field.
func (client *HubClient) hostDiskForHeartbeat(ctx context.Context) *HubHostDisk {
	peer := client.signalsPeer.Load()
	if peer == nil || !peer.acceptsHostDisk.Load() {
		return nil
	}
	if !client.hostDiskReading.CompareAndSwap(false, true) {
		return nil
	}
	read := client.hostDiskStat
	if read == nil {
		read = statHostDisk
	}
	root := client.jobsInboxRoot
	type answer struct {
		disk HubHostDisk
		err  error
	}
	answered := make(chan answer, 1)
	go func() {
		defer client.hostDiskReading.Store(false)
		path, err := root, error(nil)
		if path == "" {
			path, err = os.UserHomeDir()
		}
		var disk HubHostDisk
		if err == nil {
			disk, err = read(path)
		}
		if err == nil && !disk.valid() {
			err = errHostDiskReading
		}
		answered <- answer{disk, err}
	}()
	wait := time.NewTimer(hostDiskReadWait)
	defer wait.Stop()
	var got answer
	select {
	case got = <-answered:
	case <-wait.C:
		got.err = context.DeadlineExceeded
	case <-ctx.Done():
		return nil
	}
	if got.err != nil {
		if !client.hostDiskWarned.Swap(true) && client.warn != nil {
			client.warn("host disk unavailable: " + got.err.Error())
		}
		return nil
	}
	client.hostDiskWarned.Store(false)
	return &got.disk
}
